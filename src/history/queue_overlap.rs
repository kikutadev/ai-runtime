//! Offline overlap of recorded queue intervals with foreground GPU runs.
//! Wall clock timestamps are approximate; no causal attribution is implied.
use super::Record;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy)]
enum Change {
    WaitStart,
    WaitEnd,
    RunStart(usize),
    RunEnd(usize),
}

#[derive(Default)]
pub(super) struct QueueOverlap {
    events: Vec<(u64, Change)>,
    holders: Vec<(String, Option<String>)>,
    wait_records: u64,
    rejected_wait_records: u64,
    rejected_run_records: u64,
}

#[derive(Serialize)]
struct Holder {
    label: String,
    runtime_revision: Option<String>,
    overlapping_wait_ms: u64,
}

#[derive(Default, Serialize)]
pub(super) struct OverlapReport {
    wait_records: u64,
    rejected_wait_records: u64,
    foreground_run_records: usize,
    rejected_foreground_run_records: u64,
    wait_interval_ms: u64,
    single_foreground_overlap_ms: u64,
    ambiguous_foreground_overlap_ms: u64,
    no_recorded_foreground_overlap_ms: u64,
    top_foreground_runs: Vec<Holder>,
}

// Ignore clock jumps and inconsistent records; a small fixed tolerance
// accommodates the timestamp and monotonic counter being captured separately.
fn interval(start: u64, end: Option<u64>, duration: Option<u64>) -> Option<(u64, u64)> {
    let end = end?;
    let elapsed = end.checked_sub(start)?;
    (elapsed > 0 && elapsed.abs_diff(duration?) <= 1000).then_some((start, end))
}

impl QueueOverlap {
    pub(super) fn observe(&mut self, r: &Record, cutoff: Option<u64>) {
        if r.resource != "gpu"
            || !matches!(
                r.state.as_str(),
                "succeeded" | "failed" | "cancelled" | "launch_error"
            )
        {
            return;
        }
        if cutoff.is_none_or(|c| r.submitted_unix_ms >= c) && r.queue_ms != Some(0) {
            if let Some((a, b)) = interval(
                r.submitted_unix_ms,
                r.started_unix_ms.or(r.finished_unix_ms),
                r.queue_ms,
            ) {
                self.wait_records += 1;
                self.events
                    .extend([(a, Change::WaitStart), (b, Change::WaitEnd)]);
            } else {
                self.rejected_wait_records += 1;
            }
        }
        // Include holders submitted before the cutoff: they may overlap a
        // waiter submitted inside the window. Never extend unfinished records.
        if r.source == "foreground"
            && let Some(start) = r.started_unix_ms
        {
            if r.run_ms == Some(0) {
                return;
            }
            if let Some((a, b)) = interval(start, r.finished_unix_ms, r.run_ms) {
                if cutoff.is_some_and(|c| b <= c) {
                    return;
                }
                let id = self.holders.len();
                self.holders
                    .push((r.label.clone(), r.runtime_revision.clone()));
                self.events
                    .extend([(a, Change::RunStart(id)), (b, Change::RunEnd(id))]);
            } else {
                self.rejected_run_records += 1;
            }
        }
    }

    pub(super) fn summarize(mut self) -> OverlapReport {
        let mut result = OverlapReport {
            wait_records: self.wait_records,
            rejected_wait_records: self.rejected_wait_records,
            foreground_run_records: self.holders.len(),
            rejected_foreground_run_records: self.rejected_run_records,
            ..Default::default()
        };
        self.events.sort_unstable_by_key(|e| e.0);
        let mut previous = 0;
        let mut waiting = 0u64;
        let mut running = BTreeSet::new();
        let mut scores = BTreeMap::<usize, u64>::new();
        for (at, change) in self.events {
            let elapsed = (at - previous).saturating_mul(waiting);
            result.wait_interval_ms = result.wait_interval_ms.saturating_add(elapsed);
            if elapsed > 0 {
                match running.len() {
                    0 => {
                        result.no_recorded_foreground_overlap_ms = result
                            .no_recorded_foreground_overlap_ms
                            .saturating_add(elapsed)
                    }
                    1 => {
                        result.single_foreground_overlap_ms =
                            result.single_foreground_overlap_ms.saturating_add(elapsed);
                        let score = scores.entry(*running.first().unwrap()).or_default();
                        *score = score.saturating_add(elapsed);
                    }
                    _ => {
                        result.ambiguous_foreground_overlap_ms = result
                            .ambiguous_foreground_overlap_ms
                            .saturating_add(elapsed)
                    }
                }
            }
            match change {
                Change::WaitStart => waiting += 1,
                Change::WaitEnd => waiting -= 1,
                Change::RunStart(id) => {
                    running.insert(id);
                }
                Change::RunEnd(id) => {
                    running.remove(&id);
                }
            }
            previous = at;
        }
        let mut grouped = BTreeMap::<(String, Option<String>), u64>::new();
        for (id, score) in scores {
            let total = grouped.entry(self.holders[id].clone()).or_default();
            *total = total.saturating_add(score);
        }
        let mut ranked: Vec<_> = grouped.into_iter().collect();
        ranked.sort_by_key(|(_, score)| std::cmp::Reverse(*score));
        result.top_foreground_runs = ranked
            .into_iter()
            .take(5)
            .map(|((label, runtime_revision), overlapping_wait_ms)| Holder {
                label,
                runtime_revision,
                overlapping_wait_ms,
            })
            .collect();
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn weighted_waits_and_ambiguous_holders_are_counted_once() {
        let mut q = QueueOverlap {
            holders: vec![("a".into(), None), ("b".into(), None)],
            ..Default::default()
        };
        q.events = vec![
            (0, Change::RunStart(0)),
            (10, Change::RunEnd(0)),
            (8, Change::RunStart(1)),
            (12, Change::RunEnd(1)),
            (3, Change::WaitStart),
            (14, Change::WaitEnd),
            (6, Change::WaitStart),
            (10, Change::WaitEnd),
        ];
        let r = q.summarize();
        assert_eq!(r.wait_interval_ms, 15);
        assert_eq!(r.single_foreground_overlap_ms, 9);
        assert_eq!(r.ambiguous_foreground_overlap_ms, 4);
        assert_eq!(r.no_recorded_foreground_overlap_ms, 2);
        assert_eq!(r.top_foreground_runs[0].overlapping_wait_ms, 7);
    }
    #[test]
    fn rejects_inconsistent_intervals() {
        assert!(interval(10, Some(9), Some(1)).is_none());
        assert!(interval(10, Some(5000), Some(1)).is_none());
        assert!(interval(10, None, Some(1)).is_none());
        assert_eq!(interval(10, Some(110), Some(100)), Some((10, 110)));
    }
}
