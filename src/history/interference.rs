//! Reconstruct isolated cohorts from existing broker records.
//! Wall clocks are checked against the per-job monotonic duration; these
//! measurements are observational, not a causal interference estimate.
use super::{Record, calibration::clean_memory, read_band, valid_label};
mod context;
use context::{ContextEvidence, ContextKey, ContextReport, contextual_reports};
use serde::Serialize;
use std::collections::BTreeMap;

type Revision = (String, String);
type Session = (u32, u64, Revision);
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
struct Workload {
    label: String,
    key: Option<String>,
}
type SoloKey = (Revision, Workload, u8);
type PairKey = (Revision, [Workload; 2], u8);

struct Run {
    workload: Workload,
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
    cache_decile: Option<u8>,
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
    workload_key: Option<String>,
    clean_solo_runs: usize,
    clean_parallel_runs: usize,
    median_solo_ms: Option<u64>,
    median_parallel_ms: Option<u64>,
    observed_slowdown: Option<f64>,
}

#[derive(Serialize)]
struct PairReport {
    labels: [String; 2],
    workload_keys: [Option<String>; 2],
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
    leader_workload_key: Option<String>,
    follower_workload_key: Option<String>,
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
    workload_key: Option<String>,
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

// Per-member read and cache context is retained, including repeated members.
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Serialize)]
struct MixedMember {
    label: String,
    workload_key: Option<String>,
    sampled_read_band: u8,
    start_cache_decile: Option<u8>,
}
impl From<&Run> for MixedMember {
    fn from(r: &Run) -> Self {
        Self {
            label: r.workload.label.clone(),
            workload_key: r.workload.key.clone(),
            sampled_read_band: r.read_band,
            start_cache_decile: r.cache_decile,
        }
    }
}
#[derive(Serialize)]
struct MixedReport {
    members: Vec<MixedMember>,
    runtime_version: String,
    runtime_revision: String,
    start_gpu_band: &'static str,
    recent_cohorts: usize,
    clean_cohorts: usize,
    median_clean_wall_ms: Option<u64>,
    matched_serial_ms: Option<u64>,
    observed_speedup: Option<f64>,
}
type MixedSoloKey = (Revision, u8, MixedMember);
type MixedKey = (Revision, u8, Vec<MixedMember>);

#[derive(Default, Serialize)]
pub(super) struct Report {
    rejected_records: u64,
    other_cohorts: u64,
    isolated_solo_runs: u64,
    pairs: Vec<PairReport>,
    staggered_pairs: Vec<StaggeredReport>,
    homogeneous_cohorts: Vec<HomogeneousReport>,
    recent_contextual_cohorts: Vec<ContextReport>,
    recent_mixed_cohorts: Vec<MixedReport>,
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
            workload: Workload {
                label: r.label.clone(),
                key: r
                    .broker_evidence
                    .as_ref()
                    .and_then(|e| e.automatic_key.clone()),
            },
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
            cache_decile: r
                .broker_evidence
                .as_ref()
                .and_then(|e| e.cache_at_start.as_ref())
                .and_then(|p| p.resident_pct())
                .map(|pct| pct / 10),
            baseline_clean: clean
                && r.tree_footprint.as_ref().is_some_and(|t| {
                    t.samples >= 3
                        && t.incomplete_samples == 0
                        && t.observed_peak_bytes()
                            .zip(r.broker_evidence.as_ref().and_then(|e| e.declared_peak_mib))
                            .is_some_and(|(b, m)| b > 0 && b <= m.saturating_mul(1024 * 1024))
                })
                && r.broker_evidence.as_ref().is_some_and(|e| {
                    e.class.as_deref() == Some(r.label.as_str())
                        || e.automatic_key
                            .as_ref()
                            .is_some_and(|key| e.class.as_ref() == Some(key))
                }),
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
        let mut mixed = BTreeMap::<MixedKey, ContextEvidence>::new();
        let mut mixed_solos = BTreeMap::<MixedSoloKey, ContextEvidence>::new();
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
                let independent = (1..=8).contains(&n)
                    && cohort.iter().all(|r| {
                        valid_label(&r.workload.label) && r.workload.label != "unclassified"
                    })
                    && end != u64::MAX
                    && full_overlap
                    && start_gap <= 100
                    && start_gap <= shortest / 10
                    && cohort.iter().all(|r| r.peak == Some(n));
                let same_class = independent && cohort.iter().all(|r| r.workload == first.workload);
                if independent && n == 1 {
                    mixed_solos
                        .entry((revision.clone(), first.band, MixedMember::from(first)))
                        .or_default()
                        .add(end, first.duration, first.baseline_clean);
                } else if independent && !same_class {
                    let mut members = cohort.iter().map(MixedMember::from).collect::<Vec<_>>();
                    members.sort_unstable();
                    mixed
                        .entry((revision.clone(), first.band, members))
                        .or_default()
                        .add(
                            end,
                            end - first.start,
                            cohort.iter().all(|r| r.baseline_clean),
                        );
                }
                if same_class {
                    let e = homogeneous
                        .entry(((revision.clone(), first.workload.clone(), first.band), n))
                        .or_default();
                    e.total += 1;
                    let read = cohort.iter().map(|r| r.read_band).max().unwrap();
                    let cache = first
                        .cache_decile
                        .filter(|c| cohort.iter().all(|r| r.cache_decile == Some(*c)));
                    contexts
                        .entry((
                            (revision.clone(), first.workload.clone(), first.band),
                            read,
                            cache,
                            n,
                        ))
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
                        solo.entry((revision.clone(), a.workload.clone(), a.band))
                            .or_default()
                            .push(a.duration);
                    }
                    [a, b]
                        if a.end != u64::MAX
                            && b.end != u64::MAX
                            && a.peak == Some(2)
                            && b.peak == Some(2)
                            && valid_label(&a.workload.label)
                            && valid_label(&b.workload.label)
                            && a.workload.label != "unclassified"
                            && b.workload.label != "unclassified" =>
                    {
                        let wall = end - a.start;
                        let overlap = a.end.min(b.end) - b.start;
                        let gap = b.start - a.start;
                        if gap <= 100 && gap <= a.duration.min(b.duration) / 10 {
                            let mut labels = [a.workload.clone(), b.workload.clone()];
                            labels.sort();
                            let same = labels[0] == labels[1];
                            let first_index = usize::from(a.workload != labels[0]);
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
                                    [a.workload.clone(), b.workload.clone()],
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
                        label: labels[i].label.clone(),
                        workload_key: labels[i].key.clone(),
                        clean_solo_runs: counts[i],
                        clean_parallel_runs: n,
                        median_solo_ms: solo,
                        median_parallel_ms: parallel,
                        observed_slowdown: slowdown,
                    }
                })
                .collect();
            report.pairs.push(PairReport {
                workload_keys: labels.clone().map(|w| w.key),
                labels: labels.map(|w| w.label),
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
                leader_workload_key: leader_label.key,
                follower_workload_key: follower_label.key,
                leader_label: leader_label.label,
                follower_label: follower_label.label,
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
                label: label.label,
                workload_key: label.key,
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
        for (((version, revision), band, members), e) in mixed {
            let (recent, clean) = e.counts();
            // No extrapolation across identity, runtime revision, read
            // context or external GPU load. Missing read evidence is not a
            // performance reference. Cache probe absence stays explicit.
            let serial = if band < 3 && members.iter().all(|m| m.sampled_read_band < 3) {
                members.iter().try_fold(0u64, |sum, m| {
                    sum.checked_add(
                        mixed_solos
                            .get(&((version.clone(), revision.clone()), band, m.clone()))?
                            .stable_median()?,
                    )
                })
            } else {
                None
            };
            let ratio = serial
                .zip(e.stable_median())
                .map(|(s, w)| s as f64 / w as f64);
            report.recent_mixed_cohorts.push(MixedReport {
                members,
                runtime_version: version,
                runtime_revision: revision,
                start_gpu_band: band_name(band),
                recent_cohorts: recent,
                clean_cohorts: clean,
                median_clean_wall_ms: e.clean_median(),
                matched_serial_ms: serial,
                observed_speedup: ratio,
            });
        }
        report.recent_contextual_cohorts = contextual_reports(contexts);
        report
    }
}
