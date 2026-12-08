//! Queue waiting and bounded backfill selection.
use super::{Job, Resource, State};
use crate::{history::BackfillEvidence, planner::Policy};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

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
) -> Option<(u64, BackfillEvidence)> {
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
        return None;
    }
    let mut window = f64::INFINITY;
    for j in jobs
        .values()
        .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
    {
        if j.state != State::Running || j.evidence.backfilled.is_some() {
            return None;
        }
        let profile = policy.profiles.get(j.class.as_deref()?)?;
        let elapsed = now.duration_since(j.started?).as_secs_f64() * 1000.0;
        window = window.min(profile.solo_ms - elapsed);
    }
    if !window.is_finite() || window <= 0.0 {
        return None;
    }
    let rank = |j: &Job| u64::from(j.priority) + now.duration_since(j.submitted).as_secs() / 5;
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
        let cost = p.solo_ms * 1.5 + 250.0;
        if cost > window || cost > 5000.0 {
            continue;
        }
        let mut classes = running_classes.to_vec();
        classes.push(class);
        if policy
            .admission_block(&classes, memory.0, memory.1, memory.2)
            .is_none()
        {
            return Some((
                j.id,
                BackfillEvidence {
                    blocked_reason: reason.into(),
                    estimated_window_ms: window.floor() as u64,
                    estimated_cost_ms: cost.ceil() as u64,
                },
            ));
        }
    }
    None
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
