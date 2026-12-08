//! Reconstruct isolated cohorts from existing broker records.
//! Wall clocks are checked against the per-job monotonic duration; these
//! measurements are observational, not a causal interference estimate.
use super::{Record, calibration::clean_memory, valid_label};
use serde::Serialize;
use std::collections::BTreeMap;

type Revision = (String, String);
type Session = (u32, u64, Revision);
type SoloKey = (Revision, String, u8);
type PairKey = (Revision, [String; 2], u8);

struct Run {
    label: String,
    start: u64,
    submitted: u64,
    queue_ms: Option<u64>,
    end: u64,
    duration: u64,
    peak: Option<usize>,
    clean: bool,
    in_window: bool,
    band: u8,
    read_band: u8,
    baseline_clean: bool,
}

#[derive(Default)]
pub(super) struct Interference {
    sessions: BTreeMap<Session, Vec<Run>>,
    rejected_records: u64,
}

#[derive(Default)]
struct PairEvidence {
    wall: Vec<u64>,
    overlap: Vec<u64>,
    clean_wall: Vec<u64>,
    clean_member_ms: [Vec<u64>; 2],
}

#[derive(Serialize)]
struct MemberTiming {
    label: String,
    clean_solo_runs: usize,
    clean_parallel_runs: usize,
    median_solo_ms: Option<u64>,
    median_parallel_ms: Option<u64>,
    observed_slowdown: Option<f64>,
}

#[derive(Serialize)]
struct PairReport {
    labels: [String; 2],
    runtime_version: String,
    runtime_revision: String,
    start_gpu_band: &'static str,
    pair_runs: usize,
    clean_pair_runs: usize,
    median_wall_ms: u64,
    median_overlap_ms: u64,
    clean_solo_runs: [usize; 2],
    median_serial_ms: Option<u64>,
    observed_speedup: Option<f64>,
    member_timing: Vec<MemberTiming>,
}

#[derive(Default)]
struct StaggeredEvidence {
    pairs: usize,
    wall: Vec<u64>,
    overlap: Vec<u64>,
    start_gap: Vec<u64>,
    arrival_after_start: Vec<u64>,
    leader_run: Vec<u64>,
    follower_run: Vec<u64>,
    follower_queue: Vec<u64>,
    follower_response: Vec<u64>,
}

#[derive(Serialize)]
struct StaggeredReport {
    leader_label: String,
    follower_label: String,
    runtime_version: String,
    runtime_revision: String,
    start_gpu_band: &'static str,
    pair_runs: usize,
    clean_pair_runs: usize,
    later_arrival_runs: usize,
    median_arrival_after_leader_start_ms: Option<u64>,
    median_start_gap_ms: Option<u64>,
    median_wall_ms: Option<u64>,
    median_overlap_ms: Option<u64>,
    median_leader_run_ms: Option<u64>,
    median_follower_run_ms: Option<u64>,
    follower_response_observed_runs: usize,
    median_follower_queue_ms: Option<u64>,
    median_follower_response_ms: Option<u64>,
    clean_leader_solo_runs: usize,
    median_leader_solo_ms: Option<u64>,
    observed_leader_slowdown: Option<f64>,
}

#[derive(Default)]
struct CohortEvidence {
    total: usize,
    clean_wall: Vec<u64>,
}

#[derive(Serialize)]
struct HomogeneousReport {
    label: String,
    runtime_version: String,
    runtime_revision: String,
    start_gpu_band: &'static str,
    concurrency: usize,
    cohorts: usize,
    clean_cohorts: usize,
    median_wall_ms: Option<u64>,
    observed_jobs_per_second: Option<f64>,
    best_smaller_concurrency: Option<usize>,
    throughput_ratio_vs_best_smaller: Option<f64>,
}

// Keep only the latest five observed groups per context and size. A bad
// observation stays in the window and prevents proposing a reference.
type ContextKey = (SoloKey, u8, usize);
#[derive(Default)]
struct ContextEvidence {
    recent: Vec<(u64, u64, bool)>,
}
impl ContextEvidence {
    fn add(&mut self, end: u64, wall: u64, clean: bool) {
        self.recent.push((end, wall, clean));
        self.recent.sort_unstable();
        if self.recent.len() > 5 {
            self.recent.remove(0);
        }
    }
}
#[derive(Serialize)]
struct ContextReport {
    label: String,
    runtime_version: String,
    runtime_revision: String,
    start_gpu_band: &'static str,
    sampled_read_band: &'static str,
    concurrency: usize,
    recent_cohorts: usize,
    clean_cohorts: usize,
    newest_finished_unix_ms: u64,
    median_wall_ms: Option<u64>,
    candidate_wall_ms: Option<u64>,
    observed_jobs_per_second: Option<f64>,
    throughput_ratio_vs_best_smaller: Option<f64>,
    best_smaller_concurrency: Option<usize>,
}

fn read_band(r: &Record) -> u8 {
    let Some(t) = r.tree_footprint.as_ref() else {
        return 3;
    };
    let Some(w) = t.sampled_work else {
        return 3;
    };
    if t.incomplete_samples != 0
        || t.work_samples < 3
        || !t
            .last_work_sample_run_ms
            .zip(r.run_ms)
            .is_some_and(|(last, run)| last <= run && run - last <= 250)
    {
        return 3;
    }
    match w.disk_read_bytes {
        0 => 0,
        1..=67_108_863 => 1,
        _ => 2,
    }
}

fn contextual_reports(contexts: BTreeMap<ContextKey, ContextEvidence>) -> Vec<ContextReport> {
    let mut best = BTreeMap::<(SoloKey, u8), (usize, f64)>::new();
    let mut rows = Vec::new();
    for ((key, read, n), e) in contexts {
        let count = e.recent.len();
        let mut walls = e
            .recent
            .iter()
            .filter(|r| r.2)
            .map(|r| r.1)
            .collect::<Vec<_>>();
        let clean = walls.len();
        let wall = median_optional(&mut walls);
        // Avoid learning from widely varying samples, even if memory was clean.
        let stable = walls
            .first()
            .zip(walls.last())
            .is_some_and(|(lo, hi)| *lo > 0 && *hi as f64 <= *lo as f64 * 1.25);
        let candidate =
            wall.filter(|_| clean >= 3 && clean == count && stable && key.2 < 3 && read < 3);
        let rate = candidate.map(|ms| n as f64 * 1000.0 / ms as f64);
        let k = (key.clone(), read);
        let baseline = best.get(&k).copied();
        let ratio = rate.zip(baseline).map(|(r, (_, b))| r / b);
        if let Some(r) = rate
            && baseline.is_none_or(|(_, b)| r > b)
        {
            best.insert(k, (n, r));
        }
        let ((version, revision), label, band) = key;
        rows.push(ContextReport {
            label,
            runtime_version: version,
            runtime_revision: revision,
            start_gpu_band: band_name(band),
            sampled_read_band: [
                "zero",
                "positive_under_64_mib",
                "at_least_64_mib",
                "unknown",
            ][read as usize],
            concurrency: n,
            recent_cohorts: count,
            clean_cohorts: clean,
            newest_finished_unix_ms: e.recent.last().unwrap().0,
            median_wall_ms: wall,
            candidate_wall_ms: candidate,
            observed_jobs_per_second: rate,
            throughput_ratio_vs_best_smaller: ratio,
            best_smaller_concurrency: baseline.map(|(n, _)| n),
        });
    }
    rows
}

#[derive(Default, Serialize)]
pub(super) struct Report {
    rejected_records: u64,
    other_cohorts: u64,
    isolated_solo_runs: u64,
    pairs: Vec<PairReport>,
    staggered_pairs: Vec<StaggeredReport>,
    homogeneous_cohorts: Vec<HomogeneousReport>,
    recent_contextual_cohorts: Vec<ContextReport>,
}

fn band(r: &Record) -> u8 {
    match r.at_start.as_ref().and_then(|s| s.gpu_busy_pct) {
        Some(0..=20) => 0,
        Some(21..=79) => 1,
        Some(80..=100) => 2,
        _ => 3,
    }
}

fn median(values: &mut [u64]) -> u64 {
    values.sort_unstable();
    values[(values.len() - 1) / 2].midpoint(values[values.len() / 2])
}

fn median_optional(values: &mut [u64]) -> Option<u64> {
    (!values.is_empty()).then(|| median(values))
}

fn band_name(band: u8) -> &'static str {
    ["low_0_20", "mid_21_79", "high_80_100", "unknown"][band as usize]
}

impl Interference {
    pub(super) fn observe(&mut self, r: &Record, cutoff: Option<u64>) {
        if r.source != "broker" || r.resource != "gpu" {
            return;
        }
        let Some(start) = r.started_unix_ms else {
            return;
        };
        let (Some(launcher), Some(revision)) = (r.launcher_start_us, r.runtime_revision.as_ref())
        else {
            self.rejected_records += 1;
            return;
        };
        let session = (
            r.launcher_pid,
            launcher,
            (r.runtime_version.clone(), revision.clone()),
        );
        let duration = r.run_ms.unwrap_or(0);
        // Unfinished or inconsistent records remain blockers rather than
        // disappearing and making a partially observed cohort look isolated.
        let end = r.finished_unix_ms.unwrap_or(u64::MAX);
        let valid = end > start && duration > 0 && (end - start).abs_diff(duration) <= 100;
        let finished = matches!(
            r.state.as_str(),
            "succeeded" | "failed" | "cancelled" | "launch_error"
        );
        if !valid && finished {
            self.rejected_records += 1;
        }
        let clean = valid
            && finished
            && r.state == "succeeded"
            && clean_memory(r) == Some(true)
            && valid_label(&r.label)
            && r.label != "unclassified";
        self.sessions.entry(session).or_default().push(Run {
            label: r.label.clone(),
            start,
            submitted: r.submitted_unix_ms,
            queue_ms: r.queue_ms.filter(|q| {
                start
                    .checked_sub(r.submitted_unix_ms)
                    .is_some_and(|elapsed| elapsed.abs_diff(*q) <= 100)
            }),
            end: if valid && finished { end } else { u64::MAX },
            duration,
            peak: r.broker_evidence.as_ref().and_then(|e| e.peak_gpu_children),
            clean,
            in_window: cutoff.is_none_or(|c| r.submitted_unix_ms >= c),
            band: band(r),
            read_band: read_band(r),
            baseline_clean: clean
                && r.tree_footprint.as_ref().is_some_and(|t| {
                    t.samples >= 3
                        && t.incomplete_samples == 0
                        && t.observed_peak_bytes()
                            .zip(r.broker_evidence.as_ref().and_then(|e| e.declared_peak_mib))
                            .is_some_and(|(b, m)| b > 0 && b <= m.saturating_mul(1024 * 1024))
                })
                && r.broker_evidence.as_ref().and_then(|e| e.class.as_deref())
                    == Some(r.label.as_str()),
        });
    }

    pub(super) fn summarize(self) -> Report {
        let mut report = Report {
            rejected_records: self.rejected_records,
            ..Default::default()
        };
        let mut solo = BTreeMap::<SoloKey, Vec<u64>>::new();
        let mut pairs = BTreeMap::<PairKey, PairEvidence>::new();
        let mut staggered = BTreeMap::<PairKey, StaggeredEvidence>::new();
        let mut homogeneous = BTreeMap::<(SoloKey, usize), CohortEvidence>::new();
        let mut contexts = BTreeMap::<ContextKey, ContextEvidence>::new();
        for ((_, _, revision), mut runs) in self.sessions {
            runs.sort_unstable_by_key(|r| (r.start, r.end));
            let mut i = 0;
            while i < runs.len() {
                let mut j = i + 1;
                let mut end = runs[i].end;
                while j < runs.len() && runs[j].start < end {
                    end = end.max(runs[j].end);
                    j += 1;
                }
                let cohort = &runs[i..j];
                i = j;
                if !cohort.iter().all(|r| r.in_window) {
                    continue;
                }
                let first = &cohort[0];
                let n = cohort.len();
                let start_gap = cohort[n - 1].start - first.start;
                let shortest = cohort.iter().map(|r| r.duration).min().unwrap();
                let full_overlap = cohort.iter().all(|r| r.end > cohort[n - 1].start);
                let same_class = (1..=8).contains(&n)
                    && valid_label(&first.label)
                    && first.label != "unclassified"
                    && end != u64::MAX
                    && full_overlap
                    && start_gap <= 100
                    && start_gap <= shortest / 10
                    && cohort
                        .iter()
                        .all(|r| r.label == first.label && r.peak == Some(n));
                if same_class {
                    let e = homogeneous
                        .entry(((revision.clone(), first.label.clone(), first.band), n))
                        .or_default();
                    e.total += 1;
                    let read = cohort.iter().map(|r| r.read_band).max().unwrap();
                    contexts
                        .entry(((revision.clone(), first.label.clone(), first.band), read, n))
                        .or_default()
                        .add(
                            end,
                            end - first.start,
                            cohort.iter().all(|r| r.baseline_clean),
                        );
                    if first.band < 3 && cohort.iter().all(|r| r.clean) {
                        e.clean_wall.push(end - first.start);
                    }
                }
                match cohort {
                    [a] if a.clean && a.peak == Some(1) && a.band < 3 => {
                        report.isolated_solo_runs += 1;
                        solo.entry((revision.clone(), a.label.clone(), a.band))
                            .or_default()
                            .push(a.duration);
                    }
                    [a, b]
                        if a.end != u64::MAX
                            && b.end != u64::MAX
                            && a.peak == Some(2)
                            && b.peak == Some(2)
                            && valid_label(&a.label)
                            && valid_label(&b.label)
                            && a.label != "unclassified"
                            && b.label != "unclassified" =>
                    {
                        let wall = end - a.start;
                        let overlap = a.end.min(b.end) - b.start;
                        let gap = b.start - a.start;
                        if gap <= 100 && gap <= a.duration.min(b.duration) / 10 {
                            let mut labels = [a.label.clone(), b.label.clone()];
                            labels.sort();
                            let same = labels[0] == labels[1];
                            let first_index = usize::from(a.label != labels[0]);
                            let e = pairs.entry((revision.clone(), labels, a.band)).or_default();
                            e.wall.push(wall);
                            e.overlap.push(overlap);
                            if a.clean && b.clean && a.band < 3 {
                                e.clean_wall.push(wall);
                                e.clean_member_ms[first_index].push(a.duration);
                                e.clean_member_ms[if same { 0 } else { 1 - first_index }]
                                    .push(b.duration);
                            }
                        } else {
                            // Preserve start order. Late admission and late
                            // arrival are distinct; never infer a queue wait
                            // from a gap between the two starts.
                            let e = staggered
                                .entry((
                                    revision.clone(),
                                    [a.label.clone(), b.label.clone()],
                                    a.band,
                                ))
                                .or_default();
                            e.pairs += 1;
                            if a.clean && b.clean {
                                e.wall.push(wall);
                                e.overlap.push(overlap);
                                e.start_gap.push(gap);
                                e.leader_run.push(a.duration);
                                e.follower_run.push(b.duration);
                                if let Some(q) = b.queue_ms {
                                    e.follower_queue.push(q);
                                    e.follower_response.push(q.saturating_add(b.duration));
                                    if let Some(lag) =
                                        b.submitted.checked_sub(a.start).filter(|lag| *lag > 0)
                                    {
                                        e.arrival_after_start.push(lag);
                                    }
                                }
                            }
                        }
                    }
                    _ => {
                        if !same_class {
                            report.other_cohorts += 1;
                        }
                    }
                }
            }
        }
        for ((revision, labels, band), mut e) in pairs {
            let mut counts = [0; 2];
            let mut medians = [0; 2];
            for (i, label) in labels.iter().enumerate() {
                if let Some(samples) = solo.get_mut(&(revision.clone(), label.clone(), band)) {
                    counts[i] = samples.len();
                    medians[i] = median(samples);
                }
            }
            let serial =
                (counts.iter().all(|&n| n >= 3)).then(|| medians[0].saturating_add(medians[1]));
            let speedup = if e.clean_wall.len() >= 3 && e.clean_wall.len() == e.wall.len() {
                serial.map(|s| s as f64 / median(&mut e.clean_wall) as f64)
            } else {
                None
            };
            let comparable = e.clean_wall.len() >= 3 && e.clean_wall.len() == e.wall.len();
            let member_count = if labels[0] == labels[1] { 1 } else { 2 };
            let member_timing = (0..member_count)
                .map(|i| {
                    let n = e.clean_member_ms[i].len();
                    let parallel = median_optional(&mut e.clean_member_ms[i]);
                    let solo = (counts[i] > 0).then_some(medians[i]);
                    let slowdown = if comparable && counts[i] >= 3 {
                        parallel.zip(solo).map(|(p, s)| p as f64 / s as f64)
                    } else {
                        None
                    };
                    MemberTiming {
                        label: labels[i].clone(),
                        clean_solo_runs: counts[i],
                        clean_parallel_runs: n,
                        median_solo_ms: solo,
                        median_parallel_ms: parallel,
                        observed_slowdown: slowdown,
                    }
                })
                .collect();
            report.pairs.push(PairReport {
                labels,
                runtime_version: revision.0,
                runtime_revision: revision.1,
                start_gpu_band: band_name(band),
                pair_runs: e.wall.len(),
                clean_pair_runs: e.clean_wall.len(),
                median_wall_ms: median(&mut e.wall),
                median_overlap_ms: median(&mut e.overlap),
                clean_solo_runs: counts,
                median_serial_ms: serial,
                observed_speedup: speedup,
                member_timing,
            });
        }
        for ((revision, [leader_label, follower_label], band), mut e) in staggered {
            let (solo_count, solo_ms) = solo
                .get_mut(&(revision.clone(), leader_label.clone(), band))
                .map_or((0, None), |samples| {
                    (samples.len(), median_optional(samples))
                });
            let clean = e.wall.len();
            let leader_ms = median_optional(&mut e.leader_run);
            let slowdown = if clean >= 3 && clean == e.pairs && solo_count >= 3 {
                leader_ms
                    .zip(solo_ms)
                    .map(|(run, baseline)| run as f64 / baseline as f64)
            } else {
                None
            };
            report.staggered_pairs.push(StaggeredReport {
                leader_label,
                follower_label,
                runtime_version: revision.0,
                runtime_revision: revision.1,
                start_gpu_band: band_name(band),
                pair_runs: e.pairs,
                clean_pair_runs: clean,
                later_arrival_runs: e.arrival_after_start.len(),
                median_arrival_after_leader_start_ms: median_optional(&mut e.arrival_after_start),
                median_start_gap_ms: median_optional(&mut e.start_gap),
                median_wall_ms: median_optional(&mut e.wall),
                median_overlap_ms: median_optional(&mut e.overlap),
                median_leader_run_ms: leader_ms,
                median_follower_run_ms: median_optional(&mut e.follower_run),
                follower_response_observed_runs: e.follower_response.len(),
                median_follower_queue_ms: median_optional(&mut e.follower_queue),
                median_follower_response_ms: median_optional(&mut e.follower_response),
                clean_leader_solo_runs: solo_count,
                median_leader_solo_ms: solo_ms,
                observed_leader_slowdown: slowdown,
            });
        }
        // The map is ordered by class/revision/load then ascending count.
        // Only repeated, entirely clean cohorts contribute a comparison.
        let mut best = BTreeMap::<SoloKey, (usize, f64)>::new();
        for ((key, n), mut e) in homogeneous {
            let clean = e.clean_wall.len();
            let wall = median_optional(&mut e.clean_wall);
            let rate = wall
                .filter(|&ms| ms > 0)
                .map(|ms| n as f64 * 1000.0 / ms as f64);
            let eligible = clean >= 3 && clean == e.total;
            let baseline = best.get(&key).copied();
            let ratio = if eligible {
                rate.zip(baseline).map(|(r, (_, b))| r / b)
            } else {
                None
            };
            if eligible
                && let Some(r) = rate
                && baseline.is_none_or(|(_, b)| r > b)
            {
                best.insert(key.clone(), (n, r));
            }
            let ((version, revision), label, band) = key;
            report.homogeneous_cohorts.push(HomogeneousReport {
                label,
                runtime_version: version,
                runtime_revision: revision,
                start_gpu_band: band_name(band),
                concurrency: n,
                cohorts: e.total,
                clean_cohorts: clean,
                median_wall_ms: wall,
                observed_jobs_per_second: rate,
                best_smaller_concurrency: baseline.map(|(n, _)| n),
                throughput_ratio_vs_best_smaller: ratio,
            });
        }
        report.recent_contextual_cohorts = contextual_reports(contexts);
        report
    }
}

#[cfg(test)]
mod context_tests {
    use super::*;
    #[test]
    fn context_candidates_require_recent_clean_stable_matching_evidence() {
        let key = (("v".to_string(), "r".to_string()), "a".to_string(), 0);
        let mut m = BTreeMap::<ContextKey, ContextEvidence>::new();
        let a = m.entry((key.clone(), 0, 1)).or_default();
        a.add(0, 9999, false);
        for i in 1..=5 {
            a.add(i, 1000, true);
        }
        let b = m.entry((key.clone(), 0, 2)).or_default();
        for i in 1..=3 {
            b.add(i, 1200, true);
        }
        let c = m.entry((key.clone(), 2, 1)).or_default();
        for i in 1..=3 {
            c.add(i, 3000, true);
        }
        let d = m.entry((key.clone(), 0, 3)).or_default();
        for (i, w) in [1300, 1300, 3000].into_iter().enumerate() {
            d.add(i as u64, w, true);
        }
        let e = m.entry((key, 0, 4)).or_default();
        e.add(1, 1400, true);
        e.add(2, 1400, true);
        e.add(3, 1400, false);
        let rows = contextual_reports(m);
        assert_eq!(rows[0].recent_cohorts, 5);
        assert_eq!(rows[0].candidate_wall_ms, Some(1000));
        assert_eq!(rows[1].candidate_wall_ms, Some(1200));
        assert!((rows[1].throughput_ratio_vs_best_smaller.unwrap() - 2.0 / 1.2).abs() < 1e-9);
        assert!(rows[2].candidate_wall_ms.is_none());
        assert!(rows[3].candidate_wall_ms.is_none());
        assert_eq!(rows[4].candidate_wall_ms, Some(3000));
        assert!(rows[4].throughput_ratio_vs_best_smaller.is_none());
    }
}
