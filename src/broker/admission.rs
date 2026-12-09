//! Queue waiting and bounded backfill selection.
use super::{Job, Resource, State};
use crate::{
    history::{BackfillEvidence, Recorder},
    planner::Policy,
};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct BackfillSearch {
    pub selected: Option<(u64, BackfillEvidence)>,
    pub cache_vetoes: Vec<u64>,
}

pub(super) fn queue_rank(j: &Job, now: Instant) -> u64 {
    u64::from(j.priority) + now.saturating_duration_since(j.submitted).as_secs() / 5
}

/// A confirmed risk remains a veto until the current GPU cohort drains.
/// Host-wide evidence, never attributed to a particular process.
#[derive(Default)]
pub(super) struct HostRisk(Option<&'static str>);
impl HostRisk {
    pub(super) fn observe(
        &mut self,
        snapshot: crate::telemetry::Snapshot,
        initial: Option<crate::planner::MemoryHeadroom>,
    ) {
        self.update(
            snapshot.memory_pressure_raw,
            snapshot.swap_used_bytes,
            snapshot.swapout_pages,
            initial,
        );
    }
    pub(super) fn observe_pressure(&mut self, pressure: Option<u32>) {
        self.update(pressure, None, None, None);
    }
    pub(super) fn observe_headroom(
        &mut self,
        current: Option<crate::planner::MemoryHeadroom>,
        initial: Option<crate::planner::MemoryHeadroom>,
    ) {
        if let Some(m) = current {
            self.update(None, Some(m.swap_bytes), Some(m.swapouts), initial);
        }
    }
    fn update(
        &mut self,
        pressure: Option<u32>,
        swap: Option<u64>,
        swapouts: Option<u64>,
        initial: Option<crate::planner::MemoryHeadroom>,
    ) {
        if self.0.is_some() {
            return;
        }
        if pressure.is_some_and(|p| p != 1) {
            self.0 = Some("observed_host_pressure");
        } else if initial.is_some_and(|m| {
            swap.is_some_and(|v| v > m.swap_bytes) || swapouts.is_some_and(|v| v > m.swapouts)
        }) {
            self.0 = Some("observed_host_swap_growth");
        }
    }
    pub(super) fn reason(&self) -> Option<&'static str> {
        self.0
    }
}
/// Called only when a GPU candidate could occupy a free slot. Preserve
/// running work and stop refilling until the overdue member finishes.
pub(super) fn parallel_overrun(
    jobs: &mut BTreeMap<u64, Job>,
    policy: &Policy,
    now: Instant,
) -> bool {
    let mut blocked = false;
    for j in jobs
        .values_mut()
        .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
    {
        let Some(threshold) = j
            .class
            .as_ref()
            .and_then(|c| policy.profiles.get(c))
            .and_then(|p| p.parallel_overrun_ms)
        else {
            continue;
        };
        let peak = j.evidence.peak_gpu_children.unwrap_or(0);
        let Some(start) = j.started else {
            continue;
        };
        let elapsed = now
            .saturating_duration_since(start)
            .as_millis()
            .min(u64::MAX as u128) as u64;
        if peak >= 2 && elapsed >= threshold {
            blocked = true;
            j.evidence
                .parallel_overrun
                .get_or_insert(crate::history::ParallelOverrun {
                    threshold_ms: threshold,
                    elapsed_ms: elapsed,
                    peak_gpu_children: peak,
                });
        }
    }
    blocked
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
    let mut probes = BTreeMap::new();
    // IDs follow submission order. Rank equality avoids jumping aged jobs.
    for j in jobs
        .values()
        .filter(|j| {
            j.id != head
                && j.state == State::Queued
                && j.resource == Resource::Gpu
                && j.priority == h.priority
                && queue_rank(j, now) == queue_rank(h, now)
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
        if !fits(warm_cost)
            || result
                .selected
                .as_ref()
                .is_some_and(|(_, best)| best.estimated_cost_ms <= warm_cost.ceil() as u64)
        {
            continue;
        }
        let mut classes = running_classes.to_vec();
        classes.push(class);
        if policy
            .admission_block(&classes, memory.0, memory.1, memory.2, memory.3)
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
        if result
            .selected
            .as_ref()
            .is_some_and(|(_, best)| best.estimated_cost_ms <= cost.ceil() as u64)
        {
            continue;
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
        if policy.queue_order == crate::planner::QueueOrder::Fifo {
            break;
        }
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
    let blocker = if reason == "unknown_class" {
        let label = |j: &Job| {
            j.recorder
                .as_ref()
                .map(|r| r.label())
                .filter(|s| crate::history::valid_label(s))
                .unwrap_or("unclassified")
                .to_owned()
        };
        Some(
            if let Some(active) = jobs
                .values()
                .find(|j| j.resource == Resource::Gpu && j.child.is_some() && j.class.is_none())
            {
                format!("running:{}", label(active))
            } else {
                format!("queued:{}", label(&jobs[&head]))
            },
        )
    } else {
        None
    };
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
            if shared || job.id == head {
                blocker.as_deref()
            } else {
                None
            },
        );
    }
}

/// Scheduling output contains only the selected job and its reservation evidence.
/// The runtime owns leases, process creation and the transition to Running.
pub(super) enum Selection {
    Empty,
    Blocked,
    Retry,
    Ready(AdmissionGrant),
}

pub(super) struct AdmissionGrant {
    pub id: u64,
    pub allocated_credit: Option<u64>,
    pub released_mib: u64,
    pub tail_counterfactual_block: Option<&'static str>,
}

pub(super) fn select_next(
    jobs: &mut BTreeMap<u64, Job>,
    resource: Resource,
    running: usize,
    limit: usize,
    policy: Option<&Policy>,
    host_risk: &mut HostRisk,
    memory_at_group_start: Option<crate::planner::MemoryHeadroom>,
) -> Selection {
    let selection_time = Instant::now();
    let candidate = jobs
        .values()
        .filter(|j| {
            j.state == State::Queued
                && if resource == Resource::Gpu {
                    j.resource == Resource::Gpu
                } else {
                    j.resource != Resource::Gpu
                }
        })
        .max_by(|a, b| {
            // Evaluate both jobs at the same instant. Keep priority
            // and aging ahead of any predicted service time.
            let now = selection_time;
            let estimate = |j: &Job| {
                if resource == Resource::Gpu {
                    policy.map_or(f64::INFINITY, |p| p.queue_estimate_ms(j.class.as_deref()))
                } else {
                    f64::INFINITY
                }
            };
            queue_rank(a, now)
                .cmp(&queue_rank(b, now))
                .then_with(|| estimate(b).total_cmp(&estimate(a)))
                .then_with(|| b.id.cmp(&a.id))
        })
        .map(|j| j.id);
    let Some(mut id) = candidate else {
        return Selection::Empty;
    };
    if running >= limit {
        mark_waiting(jobs, resource, id, "slot_limit", true);
        return Selection::Blocked;
    }
    if jobs.values().any(|j| j.child.is_some()) {
        let pressure = crate::telemetry::memory_pressure_raw();
        if resource == Resource::Gpu && running > 0 {
            host_risk.observe_pressure(pressure);
        }
        if pressure != Some(1) {
            mark_waiting(jobs, resource, id, "memory_pressure_or_missing", true);
            return Selection::Blocked;
        }
    }
    // Only the candidate being considered for admission needs
    // filesystem revalidation; no repeated stats on the queue.
    if resource == Resource::Gpu && jobs.get_mut(&id).unwrap().refresh_identity(policy) {
        return Selection::Retry;
    }
    let mut allocated_credit = None;
    let mut released_mib = 0u64;
    let mut tail_counterfactual_block = None;
    if resource == Resource::Gpu && running > 0 {
        if let Some(reason) = host_risk.reason() {
            mark_waiting(jobs, resource, id, reason, true);
            return Selection::Blocked;
        }
        if policy.is_some_and(|p| p.checkpoint_error) {
            mark_waiting(jobs, resource, id, "adaptive_checkpoint_error", true);
            return Selection::Blocked;
        }
        if policy.is_some_and(|p| p.drain_after_risk) {
            mark_waiting(jobs, resource, id, "adaptive_cohort_drain", true);
            return Selection::Blocked;
        }

        if jobs
            .values()
            .any(|j| j.resource == Resource::Gpu && j.child.is_some() && j.tail_blocks())
        {
            mark_waiting(jobs, resource, id, "tail_reservation_unverified", true);
            return Selection::Blocked;
        }
        if policy.is_some_and(|p| jobs.values().any(|j| j.reservation_exceeded(p))) {
            mark_waiting(jobs, resource, id, "observed_reservation_exceeded", true);
            return Selection::Blocked;
        }
        if policy.is_some_and(|p| parallel_overrun(jobs, p, Instant::now())) {
            mark_waiting(jobs, resource, id, "parallel_overrun", true);
            return Selection::Blocked;
        }
        let running_classes: Option<Vec<&str>> = jobs
            .values()
            .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
            .map(|j| j.class.as_deref())
            .collect();
        let mut backfill = BackfillSearch::default();
        let reason = match (running_classes, policy) {
            (Some(mut classes), Some(p)) => {
                let current = if p.admission == crate::planner::Admission::MemoryFirst {
                    crate::telemetry::memory_headroom()
                } else {
                    None
                };
                host_risk.observe_headroom(current, memory_at_group_start);
                if let Some(reason) = host_risk.reason() {
                    mark_waiting(jobs, resource, id, reason, true);
                    return Selection::Blocked;
                }
                released_mib = jobs
                    .values()
                    .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
                    .filter_map(|j| j.evidence.tail_released_mib)
                    .fold(0u64, u64::saturating_add);
                let credit = if p.live_reservation_credit_pct > 0 {
                    let credit = jobs
                        .values()
                        .filter(|j| {
                            j.resource == Resource::Gpu
                                && j.child.is_some()
                                && j.evidence.tail_released_mib.is_none()
                        })
                        .map(|j| {
                            p.allocation_credit_mib(
                                j.class.as_deref().unwrap_or(""),
                                j.recorder.as_ref().map_or(0, Recorder::fresh_footprint_mib),
                            )
                        })
                        .fold(0u64, u64::saturating_add);
                    allocated_credit = Some(credit);
                    credit
                } else {
                    0
                };
                let block = if let Some(class) = jobs[&id].class.as_deref() {
                    classes.push(class);
                    let block = p.admission_block(
                        &classes,
                        memory_at_group_start,
                        current,
                        credit,
                        released_mib,
                    );
                    classes.pop();
                    block
                } else {
                    Some("unknown_class".into())
                };
                if let Some(ref block) = block {
                    backfill = backfill_candidate(
                        jobs,
                        id,
                        p,
                        selection_time,
                        &classes,
                        (memory_at_group_start, current, credit, released_mib),
                        block.reason,
                    );
                }
                // Same candidate, headroom and allocation credit.
                // Only run this diagnostic when a release exists and
                // the candidate actually passed admission.
                if released_mib > 0 {
                    let admitted = if block.is_none() {
                        Some(id)
                    } else {
                        backfill.selected.as_ref().map(|(id, _)| *id)
                    };
                    if let Some(class) = admitted.and_then(|id| jobs[&id].class.as_deref()) {
                        classes.push(class);
                        tail_counterfactual_block = p
                            .admission_block(&classes, memory_at_group_start, current, credit, 0)
                            .map(|b| b.reason);
                    }
                }
                block
            }
            _ => Some("unknown_class".into()),
        };
        if let Some(block) = reason {
            if let Some(gap) = block.shortfall {
                let slot = jobs
                    .get_mut(&id)
                    .unwrap()
                    .evidence
                    .admission_shortfalls
                    .entry(block.reason.into())
                    .or_insert(gap);
                if gap.deficit_mib() > slot.deficit_mib() {
                    *slot = gap;
                }
            }
            mark_waiting(jobs, resource, id, block.reason, false);
            for vetoed in backfill.cache_vetoes {
                jobs.get_mut(&vetoed)
                    .unwrap()
                    .evidence
                    .backfill_cache_vetoed = true;
            }
            if let Some((next, evidence)) = backfill.selected {
                let job = jobs.get_mut(&next).unwrap();
                if job.refresh_identity(policy) {
                    return Selection::Retry;
                }

                jobs.get_mut(&id).unwrap().evidence.bypassed_by_jobs += 1;
                jobs.get_mut(&next).unwrap().evidence.backfilled = Some(evidence);
                id = next;
            } else {
                return Selection::Blocked;
            }
        }
    }
    Selection::Ready(AdmissionGrant {
        id,
        allocated_credit,
        released_mib,
        tail_counterfactual_block,
    })
}

#[cfg(test)]
mod risk_tests {
    use super::*;
    #[test]
    fn transient_risk_latches_until_cohort_drains() {
        let baseline = Some(crate::planner::MemoryHeadroom {
            free_mib: 4096,
            cache_proxy_mib: 0,
            swap_bytes: 100,
            swapouts: 10,
        });
        let mut risk = HostRisk::default();
        risk.update(Some(1), Some(100), Some(10), baseline);
        risk.update(None, None, None, baseline);
        assert_eq!(risk.reason(), None);
        risk.update(Some(1), Some(101), Some(10), baseline);
        risk.update(Some(1), Some(90), Some(10), baseline);
        assert_eq!(risk.reason(), Some("observed_host_swap_growth"));
        let mut risk = HostRisk::default();
        risk.update(Some(2), None, None, baseline);
        risk.update(Some(1), Some(100), Some(10), baseline);
        assert_eq!(risk.reason(), Some("observed_host_pressure"));
        let mut risk = HostRisk::default();
        risk.update(Some(1), None, Some(11), baseline);
        assert_eq!(risk.reason(), Some("observed_host_swap_growth"));
    }
}
