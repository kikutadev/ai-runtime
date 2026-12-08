//! Queue waiting and bounded backfill selection.
use super::{Job, Resource, State};
use crate::{history::BackfillEvidence, planner::Policy};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct BackfillSearch {
    pub selected: Option<(u64, BackfillEvidence)>,
    pub cache_vetoes: Vec<u64>,
}

// Backfill is an opportunistic estimate, not a deadline reservation.
// Keep the search bounded, and never bypass a higher-priority or aged head.
pub(super) fn backfill_candidate(
    jobs: &BTreeMap<u64, Job>,
    head: u64,
    policy: &Policy,
    now: Instant,
    running_classes: &[&str],
    memory: (
        Option<crate::planner::MemoryHeadroom>,
        Option<crate::planner::MemoryHeadroom>,
        u64,
    ),
    reason: &'static str,
) -> BackfillSearch {
    let mut result = BackfillSearch::default();
    let h = &jobs[&head];
    if policy.backfill_max_jobs == 0
        || h.evidence.bypassed_by_jobs >= u64::from(policy.backfill_max_jobs)
        || now.duration_since(h.submitted) >= Duration::from_secs(5)
        || !matches!(
            reason,
            "unknown_class"
                | "profile_cohort_limit"
                | "memory_budget"
                | "measured_interference"
                | "measured_throughput_saturation"
                | "cohort_headroom"
                | "live_headroom"
                | "outstanding_reservation"
        )
    {
        return result;
    }
    let mut window = f64::INFINITY;
    for j in jobs
        .values()
        .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
    {
        if j.state != State::Running || j.evidence.backfilled.is_some() {
            return result;
        }
        let Some(profile) = j.class.as_deref().and_then(|c| policy.profiles.get(c)) else {
            return result;
        };
        let Some(started) = j.started else {
            return result;
        };
        let elapsed = now.duration_since(started).as_secs_f64() * 1000.0;
        window = window.min(profile.solo_ms - elapsed);
    }
    if !window.is_finite() || window <= 0.0 {
        return result;
    }
    let rank = |j: &Job| u64::from(j.priority) + now.duration_since(j.submitted).as_secs() / 5;
    let mut probes = BTreeMap::new();
    // IDs follow submission order. Rank equality avoids jumping aged jobs.
    for j in jobs
        .values()
        .filter(|j| {
            j.id != head
                && j.state == State::Queued
                && j.resource == Resource::Gpu
                && j.priority == h.priority
                && rank(j) == rank(h)
        })
        .take(16)
    {
        let Some(class) = j.class.as_deref() else {
            continue;
        };
        let Some(p) = policy.profiles.get(class) else {
            continue;
        };
        let warm_cost = p.solo_ms * 1.5 + 250.0;
        let fits = |cost: f64| cost <= window && cost <= 5000.0;
        if !fits(warm_cost) {
            continue;
        }
        let mut classes = running_classes.to_vec();
        classes.push(class);
        if policy
            .admission_block(&classes, memory.0, memory.1, memory.2)
            .is_some()
        {
            continue;
        }
        let mut cost = warm_cost;
        let mut basis = None;
        let mut observed = None;
        if let Some(t) = &p.cache_timing {
            let cold_cost = t.cold_solo_ms * 1.5 + 250.0;
            if fits(cold_cost) {
                cost = cold_cost;
                basis = Some("cold_bound".to_owned());
            } else {
                let probe = probes
                    .entry(class)
                    .or_insert_with(|| crate::cache::probe(&p.cache_files));
                if !probe
                    .resident_pct()
                    .is_some_and(|pct| pct >= t.warm_min_pct)
                {
                    result.cache_vetoes.push(j.id);
                    continue;
                }
                basis = Some("resident".to_owned());
                observed = Some(probe.clone());
            }
        }
        result.selected = Some((
            j.id,
            BackfillEvidence {
                blocked_reason: reason.into(),
                estimated_window_ms: window.floor() as u64,
                estimated_cost_ms: cost.ceil() as u64,
                cache_cost_basis: basis,
                cache_at_selection: observed,
            },
        ));
        break;
    }
    result
}

pub(super) fn mark_waiting(
    jobs: &mut BTreeMap<u64, Job>,
    resource: Resource,
    head: u64,
    reason: &'static str,
    shared: bool,
) {
    let now = Instant::now();
    for job in jobs.values_mut().filter(|j| {
        j.state == State::Queued && (j.resource == Resource::Gpu) == (resource == Resource::Gpu)
    }) {
        job.wait_for(
            if shared || job.id == head {
                reason
            } else {
                "behind_head"
            },
            now,
        );
    }
}
