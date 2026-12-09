//! Bounded, context-specific candidate performance references.
use super::{SoloKey, band_name, median_optional};
use serde::Serialize;
use std::collections::BTreeMap;

// Keep only the latest five observed groups per context and size. A bad
// observation stays in the window and prevents proposing a reference.
pub(super) type ContextKey = (SoloKey, u8, Option<u8>, usize);
#[derive(Default)]
pub(super) struct ContextEvidence {
    recent: Vec<(u64, u64, bool)>,
}
impl ContextEvidence {
    pub(super) fn add(&mut self, end: u64, wall: u64, clean: bool) {
        self.recent.push((end, wall, clean));
        self.recent.sort_unstable();
        if self.recent.len() > 5 {
            self.recent.remove(0);
        }
    }
    pub(super) fn counts(&self) -> (usize, usize) {
        (
            self.recent.len(),
            self.recent.iter().filter(|r| r.2).count(),
        )
    }
    pub(super) fn clean_median(&self) -> Option<u64> {
        let mut walls = self
            .recent
            .iter()
            .filter(|r| r.2)
            .map(|r| r.1)
            .collect::<Vec<_>>();
        median_optional(&mut walls)
    }
    pub(super) fn stable_median(&self) -> Option<u64> {
        let mut walls = self
            .recent
            .iter()
            .filter(|r| r.2)
            .map(|r| r.1)
            .collect::<Vec<_>>();
        if walls.len() < 3 || walls.len() != self.recent.len() {
            return None;
        }
        let median = median_optional(&mut walls)?;
        (walls[0] > 0 && walls.last().copied()? as f64 <= walls[0] as f64 * 1.25).then_some(median)
    }
}
#[derive(Serialize)]
pub(super) struct ContextReport {
    label: String,
    workload_key: Option<String>,
    runtime_version: String,
    runtime_revision: String,
    start_gpu_band: &'static str,
    sampled_read_band: &'static str,
    start_cache_decile: Option<u8>,
    min_wall_ms: Option<u64>,
    max_wall_ms: Option<u64>,
    recommendation: &'static str,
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

pub(super) fn contextual_reports(
    contexts: BTreeMap<ContextKey, ContextEvidence>,
) -> Vec<ContextReport> {
    let mut best = BTreeMap::<(SoloKey, u8, Option<u8>), (usize, f64)>::new();
    let mut rows = Vec::new();
    for ((key, read, cache, n), e) in contexts {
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
        let k = (key.clone(), read, cache);
        let baseline = best.get(&k).copied();
        let ratio = rate.zip(baseline).map(|(r, (_, b))| r / b);
        let recommendation = match (candidate, ratio, cache) {
            (None, _, _) => "insufficient_or_unstable",
            (Some(_), _, None) => "cache_unobserved",
            (Some(_), None, Some(_)) => "no_matching_smaller",
            (_, Some(r), Some(_)) if r < 1.05 => "prefer_smaller",
            _ => "throughput_gain",
        };
        if let Some(r) = rate
            && baseline.is_none_or(|(_, b)| r > b)
        {
            best.insert(k, (n, r));
        }
        let ((version, revision), label, band) = key;
        rows.push(ContextReport {
            label: label.label,
            workload_key: label.key,
            runtime_version: version,
            runtime_revision: revision,
            start_gpu_band: band_name(band),
            sampled_read_band: [
                "zero",
                "positive_under_64_mib",
                "at_least_64_mib",
                "unknown",
            ][read as usize],
            start_cache_decile: cache,
            min_wall_ms: walls.first().copied(),
            max_wall_ms: walls.last().copied(),
            recommendation,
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

#[cfg(test)]
mod context_tests {
    use super::*;
    #[test]
    fn context_candidates_require_recent_clean_stable_matching_evidence() {
        let key = (
            ("v".to_string(), "r".to_string()),
            super::super::Workload {
                label: "a".into(),
                key: None,
            },
            0,
        );
        let mut m = BTreeMap::<ContextKey, ContextEvidence>::new();
        let a = m.entry((key.clone(), 0, Some(8), 1)).or_default();
        a.add(0, 9999, false);
        for i in 1..=5 {
            a.add(i, 1000, true);
        }
        let b = m.entry((key.clone(), 0, Some(8), 2)).or_default();
        for i in 1..=3 {
            b.add(i, 1200, true);
        }
        let c = m.entry((key.clone(), 2, Some(0), 1)).or_default();
        for i in 1..=3 {
            c.add(i, 3000, true);
        }
        let d = m.entry((key.clone(), 0, Some(8), 3)).or_default();
        for (i, w) in [1300, 1300, 3000].into_iter().enumerate() {
            d.add(i as u64, w, true);
        }
        let e = m.entry((key.clone(), 0, Some(8), 4)).or_default();
        e.add(1, 1400, true);
        e.add(2, 1400, true);
        e.add(3, 1400, false);
        let f = m.entry((key, 0, Some(9), 2)).or_default();
        for i in 1..=3 {
            f.add(i, 1200, true);
        }
        let rows = contextual_reports(m);
        assert_eq!(rows[0].recent_cohorts, 5);
        assert_eq!(rows[0].candidate_wall_ms, Some(1000));
        assert_eq!(rows[1].candidate_wall_ms, Some(1200));
        assert!((rows[1].throughput_ratio_vs_best_smaller.unwrap() - 2.0 / 1.2).abs() < 1e-9);
        assert!(rows[2].candidate_wall_ms.is_none());
        assert!(rows[3].candidate_wall_ms.is_none());
        assert_eq!(rows[4].candidate_wall_ms, Some(1200));
        assert!(rows[4].throughput_ratio_vs_best_smaller.is_none());
        assert_eq!(rows[4].recommendation, "no_matching_smaller");
        assert_eq!(rows[5].candidate_wall_ms, Some(3000));
        assert!(rows[5].throughput_ratio_vs_best_smaller.is_none());
    }
    #[test]
    fn prefer_smaller_requires_matching_repeated_measurements() {
        let key = (
            ("v".into(), "r".into()),
            super::super::Workload {
                label: "a".into(),
                key: None,
            },
            0,
        );
        let mut m = BTreeMap::<ContextKey, ContextEvidence>::new();
        for (n, wall) in [(2, 1000), (3, 1550), (4, 1700)] {
            let e = m.entry((key.clone(), 0, Some(8), n)).or_default();
            for i in 1..=3 {
                e.add(i, wall, true);
            }
        }
        let rows = contextual_reports(m);
        assert_eq!(rows[1].recommendation, "prefer_smaller");
        assert_eq!(rows[1].best_smaller_concurrency, Some(2));
        assert_eq!(rows[2].recommendation, "throughput_gain");
        assert_eq!(rows[2].best_smaller_concurrency, Some(2));
    }
}
