//! Reconstruct isolated two-job cohorts from existing broker records.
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
    end: u64,
    duration: u64,
    peak: Option<usize>,
    clean: bool,
    in_window: bool,
    band: u8,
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
}

#[derive(Default, Serialize)]
pub(super) struct Report {
    rejected_records: u64,
    other_cohorts: u64,
    isolated_solo_runs: u64,
    pairs: Vec<PairReport>,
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
            end: if valid && finished { end } else { u64::MAX },
            duration,
            peak: r.broker_evidence.as_ref().and_then(|e| e.peak_gpu_children),
            clean,
            in_window: cutoff.is_none_or(|c| r.submitted_unix_ms >= c),
            band: band(r),
        });
    }

    pub(super) fn summarize(self) -> Report {
        let mut report = Report {
            rejected_records: self.rejected_records,
            ..Default::default()
        };
        let mut solo = BTreeMap::<SoloKey, Vec<u64>>::new();
        let mut pairs = BTreeMap::<PairKey, PairEvidence>::new();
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
                        let mut labels = [a.label.clone(), b.label.clone()];
                        labels.sort();
                        let e = pairs.entry((revision.clone(), labels, a.band)).or_default();
                        let wall = end - a.start;
                        e.wall.push(wall);
                        e.overlap.push(a.end.min(b.end) - b.start);
                        // Staggered workloads are useful overlap evidence but
                        // not simultaneous-launch speed comparisons.
                        let stagger = b.start - a.start;
                        if a.clean
                            && b.clean
                            && a.band < 3
                            && stagger <= 100
                            && stagger <= a.duration.min(b.duration) / 10
                        {
                            e.clean_wall.push(wall);
                        }
                    }
                    _ => {
                        report.other_cohorts += 1;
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
            report.pairs.push(PairReport {
                labels,
                runtime_version: revision.0,
                runtime_revision: revision.1,
                start_gpu_band: ["low_0_20", "mid_21_79", "high_80_100", "unknown"][band as usize],
                pair_runs: e.wall.len(),
                clean_pair_runs: e.clean_wall.len(),
                median_wall_ms: median(&mut e.wall),
                median_overlap_ms: median(&mut e.overlap),
                clean_solo_runs: counts,
                median_serial_ms: serial,
                observed_speedup: speedup,
            });
        }
        report
    }
}
