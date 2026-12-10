//! Queue waiting and bounded backfill selection.
use super::{Job, Resource, State};
use crate::{
    history::{BackfillEvidence, Recorder},
    planner::{AdmissionBlock, AdmissionPolicy, MemoryHeadroom, Policy, ReservationSnapshot},
};
use std::{collections::BTreeMap, time::Instant};

#[derive(Default)]
pub(super) struct BackfillSearch {
    pub selected: Option<(u64, BackfillEvidence)>,
    pub cache_vetoes: Vec<u64>,
}

/// Read-only scheduling facts. No process handle, recorder, or filesystem state.
#[derive(Clone, Copy)]
struct SchedulingJob<'a> {
    id: u64,
    resource: Resource,
    state: State,
    priority: u8,
    class: Option<&'a str>,
    submitted: Instant,
    started: Option<Instant>,
    bypassed_by_jobs: u64,
    backfilled: bool,
    resident: bool,
}

impl<'a> From<&'a Job> for SchedulingJob<'a> {
    fn from(job: &'a Job) -> Self {
        Self {
            id: job.row.id,
            resource: job.row.resource,
            state: job.row.state,
            priority: job.row.priority,
            class: job.row.class.as_deref(),
            submitted: job.row.submitted,
            started: job.row.started,
            bypassed_by_jobs: job.row.evidence.bypassed_by_jobs,
            backfilled: job.row.evidence.backfilled.is_some(),
            resident: job.session.is_some(),
        }
    }
}

fn queue_rank(j: &SchedulingJob<'_>, now: Instant) -> u64 {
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
// Backfill is an opportunistic estimate, not a deadline reservation.
// Keep the search bounded. One head's bypass allowance is finite even after aging.
fn backfill_candidate<'a>(
    jobs: impl Iterator<Item = SchedulingJob<'a>>,
    head: SchedulingJob<'a>,
    policy: &AdmissionPolicy<'_>,
    observation: &ParallelObservation<'_>,
    reason: &'static str,
    mut probe_cache: impl FnMut(&[std::path::PathBuf]) -> crate::cache::CacheProbe,
) -> BackfillSearch {
    let mut result = BackfillSearch::default();
    let now = observation.now;
    let h = head;
    if policy.settings.backfill_max_jobs == 0
        || h.bypassed_by_jobs >= u64::from(policy.settings.backfill_max_jobs)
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
    for j in observation.active {
        if j.state != State::Running
            || j.backfilled
            || j.resident
            || j.resource == Resource::Cooperative
        {
            return result;
        }
        let Some(profile) = j.class.and_then(|c| policy.profile(c)) else {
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
    // IDs follow submission order. The head's bounded allowance and time window control bypass.
    for j in jobs
        .filter(|j| {
            j.id != head.id
                && j.state == State::Queued
                && j.resource == head.resource
                && j.priority == h.priority
                && !j.resident
                && j.resource != Resource::Cooperative
        })
        .take(16)
    {
        let Some(class) = j.class else {
            continue;
        };
        let Some(p) = policy.profile(class) else {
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
        if candidate_block(policy, observation, Some(class)).is_some() {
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
                    .or_insert_with(|| probe_cache(p.cache_files));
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
        if policy.settings.queue_order == crate::planner::QueueOrder::Fifo {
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
        Some(
            if let Some(active) = jobs
                .values()
                .find(|j| j.row.resource.uses_gpu() && j.child.is_some() && j.row.class.is_none())
            {
                format!("running:{}", active.row.label)
            } else {
                format!("queued:{}", jobs[&head].row.label)
            },
        )
    } else {
        None
    };
    for job in jobs.values_mut().filter(|j| {
        j.row.state == State::Queued && j.row.resource.uses_gpu() == resource.uses_gpu()
    }) {
        job.wait_for(
            if shared || job.row.id == head {
                reason
            } else {
                "behind_head"
            },
            now,
            if shared || job.row.id == head {
                blocker.as_deref()
            } else {
                None
            },
        );
    }
}

// Sample running reservation credit once; never discount the waiting candidate.
pub(super) fn observe_reservations(
    active: &[&Job],
    policy: &AdmissionPolicy<'_>,
    initial: Option<MemoryHeadroom>,
    current: Option<MemoryHeadroom>,
) -> ReservationSnapshot {
    let mut memory = ReservationSnapshot {
        initial,
        current,
        ..Default::default()
    };
    for (index, job) in active.iter().enumerate() {
        memory.phase_peaks[index] = job
            .row
            .evidence
            .phase_reservation
            .as_ref()
            .map(|p| p.current_mib);
        if policy.settings.live_reservation_credit_pct > 0 {
            let credit = policy.allocation_credit_mib(
                job.row.class.as_deref().unwrap_or(""),
                job.recorder
                    .as_ref()
                    .map_or(0, Recorder::fresh_footprint_mib)
                    .min(memory.phase_peaks[index].unwrap_or(u64::MAX)),
            );
            memory.allocated_credit_mib = memory.allocated_credit_mib.saturating_add(credit);
        }
    }
    memory
}

/// The active cohort and its single memory observation for one decision.
struct ParallelObservation<'a> {
    now: Instant,
    active: &'a [SchedulingJob<'a>],
    classes: &'a [&'a str],
    memory: ReservationSnapshot,
}

struct ParallelDecision {
    block: Option<AdmissionBlock>,
    backfill: BackfillSearch,
}

// The maximum policy cohort is eight. Both head and backfill go through
// the same bounded candidate construction without heap allocation.
fn candidate_block(
    policy: &AdmissionPolicy<'_>,
    observation: &ParallelObservation<'_>,
    class: Option<&str>,
) -> Option<AdmissionBlock> {
    let Some(class) = class else {
        return Some("unknown_class".into());
    };
    let n = observation.classes.len();
    if n >= 8 {
        return Some("slot_limit".into());
    }
    let mut classes = [""; 8];
    classes[..n].copy_from_slice(observation.classes);
    classes[n] = class;
    policy.admission_block(&classes[..=n], observation.memory)
}

/// Read-only decision over the same reservation observation. Cache access is
/// injected and remains lazy: only a viable warm-only backfill needs a probe.
fn evaluate_parallel<'a>(
    jobs: impl Iterator<Item = SchedulingJob<'a>>,
    head: SchedulingJob<'a>,
    policy: &AdmissionPolicy<'_>,
    observation: &ParallelObservation<'_>,
    probe_cache: impl FnMut(&[std::path::PathBuf]) -> crate::cache::CacheProbe,
) -> ParallelDecision {
    let block = candidate_block(policy, observation, head.class);
    let backfill = if let Some(ref block) = block {
        backfill_candidate(jobs, head, policy, observation, block.reason, probe_cache)
    } else {
        BackfillSearch::default()
    };
    ParallelDecision { block, backfill }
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
}

fn queue_head<'a>(
    jobs: impl Iterator<Item = SchedulingJob<'a>>,
    resource: Resource,
    policy: Option<&AdmissionPolicy<'_>>,
    now: Instant,
) -> Option<u64> {
    jobs.filter(|j| j.state == State::Queued && j.resource.uses_gpu() == resource.uses_gpu())
        .max_by(|a, b| {
            // Evaluate both jobs at the same instant. Keep priority
            // and aging ahead of any predicted service time.

            let estimate = |j: &SchedulingJob<'_>| {
                if resource.uses_gpu() && !j.resident && j.resource != Resource::Cooperative {
                    policy.map_or(f64::INFINITY, |p| p.queue_estimate_ms(j.class))
                } else {
                    f64::INFINITY
                }
            };
            queue_rank(a, now)
                .cmp(&queue_rank(b, now))
                .then_with(|| estimate(b).total_cmp(&estimate(a)))
                .then_with(|| b.id.cmp(&a.id))
        })
        .map(|j| j.id)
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
    let candidate = queue_head(
        jobs.values().map(SchedulingJob::from),
        resource,
        policy.map(Policy::admission_policy).as_ref(),
        selection_time,
    );
    let Some(mut id) = candidate else {
        return Selection::Empty;
    };
    if running >= limit {
        mark_waiting(jobs, resource, id, "slot_limit", true);
        return Selection::Blocked;
    }
    if jobs.values().any(|j| j.child.is_some()) {
        let pressure = crate::telemetry::memory_pressure_raw();
        if resource.uses_gpu() && running > 0 {
            host_risk.observe_pressure(pressure);
        }
        if pressure != Some(1) {
            mark_waiting(jobs, resource, id, "memory_pressure_or_missing", true);
            return Selection::Blocked;
        }
    }
    // Only the candidate being considered for admission needs
    // filesystem revalidation; no repeated stats on the queue.
    if resource.uses_gpu() && jobs.get_mut(&id).unwrap().refresh_identity(policy) {
        return Selection::Retry;
    }
    let mut allocated_credit = None;
    if resource.uses_gpu() && running > 0 {
        if let Some(reason) = host_risk.reason() {
            mark_waiting(jobs, resource, id, reason, true);
            return Selection::Blocked;
        }
        if policy.is_some_and(|p| p.learning.checkpoint_error) {
            mark_waiting(jobs, resource, id, "adaptive_checkpoint_error", true);
            return Selection::Blocked;
        }
        if policy.is_some_and(|p| p.learning.drain_after_risk) {
            mark_waiting(jobs, resource, id, "adaptive_cohort_drain", true);
            return Selection::Blocked;
        }

        if policy.is_some_and(|p| jobs.values().any(|j| j.reservation_exceeded(p))) {
            mark_waiting(jobs, resource, id, "observed_reservation_exceeded", true);
            return Selection::Blocked;
        }
        let active: Vec<_> = jobs
            .values()
            .filter(|j| j.row.resource.uses_gpu() && j.child.is_some())
            .collect();
        let candidate_mode = jobs[&id].row.resource;
        if active.iter().any(|j| j.row.resource != candidate_mode) {
            mark_waiting(jobs, resource, id, "execution_mode_conflict", false);
            return Selection::Blocked;
        }
        let running_classes: Option<Vec<&str>> =
            active.iter().map(|j| j.row.class.as_deref()).collect();
        let mut backfill = BackfillSearch::default();
        let reason = match (running_classes, policy) {
            (Some(classes), Some(p)) => {
                let current = if p.config.admission == crate::planner::Admission::MemoryFirst {
                    crate::telemetry::memory_headroom()
                } else {
                    None
                };
                host_risk.observe_headroom(current, memory_at_group_start);
                if let Some(reason) = host_risk.reason() {
                    mark_waiting(jobs, resource, id, reason, true);
                    return Selection::Blocked;
                }
                let memory = observe_reservations(
                    &active,
                    &p.admission_policy(),
                    memory_at_group_start,
                    current,
                );
                allocated_credit = (p.config.live_reservation_credit_pct > 0)
                    .then_some(memory.allocated_credit_mib);
                let active_facts: Vec<_> = active.iter().map(|j| SchedulingJob::from(*j)).collect();
                let decision = evaluate_parallel(
                    jobs.values().map(SchedulingJob::from),
                    SchedulingJob::from(&jobs[&id]),
                    &p.admission_policy(),
                    &ParallelObservation {
                        now: selection_time,
                        active: &active_facts,
                        classes: &classes,
                        memory,
                    },
                    crate::cache::probe,
                );
                backfill = decision.backfill;
                decision.block
            }
            _ => Some("unknown_class".into()),
        };
        if let Some(block) = reason {
            if let Some(gap) = block.shortfall {
                let slot = jobs
                    .get_mut(&id)
                    .unwrap()
                    .row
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
                    .row
                    .evidence
                    .backfill_cache_vetoed = true;
            }
            if let Some((next, evidence)) = backfill.selected {
                let job = jobs.get_mut(&next).unwrap();
                if job.refresh_identity(policy) {
                    return Selection::Retry;
                }

                jobs.get_mut(&id).unwrap().row.evidence.bypassed_by_jobs += 1;
                jobs.get_mut(&next).unwrap().row.evidence.backfilled = Some(evidence);
                id = next;
            } else {
                return Selection::Blocked;
            }
        }
    }
    Selection::Ready(AdmissionGrant {
        id,
        allocated_credit,
    })
}

#[cfg(test)]
mod decision_tests {
    use super::*;
    use std::time::Duration;

    fn job(id: u64, class: &str, now: Instant) -> SchedulingJob<'_> {
        SchedulingJob {
            id,
            resource: Resource::Gpu,
            state: State::Queued,
            priority: 0,
            class: Some(class),
            submitted: now,
            started: None,
            bypassed_by_jobs: 0,
            backfilled: false,
            resident: false,
        }
    }

    fn policy() -> Policy {
        serde_json::from_str(
            r#"{
            "admission":"memory_first", "max_gpu_jobs":4, "reserve_free_mib":0,
            "memory_budget_mib":900, "backfill_max_jobs":2, "queue_order":"shortest",
            "profiles":{
                "active":{"solo_ms":2000,"peak_mib":500},
                "large":{"solo_ms":500,"peak_mib":800},
                "small":{"solo_ms":100,"peak_mib":300},
                "cached":{"solo_ms":100,"peak_mib":300,"cache_files":["/fixture"],
                    "cache_timing":{"cold_solo_ms":2000,"warm_min_pct":90}}
            }
        }"#,
        )
        .unwrap()
    }

    fn memory() -> ReservationSnapshot {
        let m = MemoryHeadroom {
            free_mib: 2000,
            cache_proxy_mib: 0,
            swap_bytes: 0,
            swapouts: 0,
        };
        ReservationSnapshot {
            initial: Some(m),
            current: Some(m),
            ..Default::default()
        }
    }

    fn running(now: Instant) -> SchedulingJob<'static> {
        SchedulingJob {
            state: State::Running,
            started: Some(now - Duration::from_millis(100)),
            ..job(1, "active", now)
        }
    }

    #[test]
    fn head_order_respects_priority_age_and_resource() {
        let now = Instant::now();
        let p = policy();
        let view = p.admission_policy();
        let mut rows = [
            job(1, "large", now),
            job(2, "small", now),
            job(3, "small", now),
            SchedulingJob {
                resource: Resource::Cpu,
                priority: 9,
                ..job(4, "small", now)
            },
        ];
        let head =
            |rows: &[SchedulingJob<'_>], p| queue_head(rows.iter().copied(), Resource::Gpu, p, now);
        assert_eq!(head(&rows, Some(&view)), Some(2));
        assert_eq!(head(&rows, None), Some(1));
        rows[0].submitted = now - Duration::from_secs(5);
        assert_eq!(head(&rows, Some(&view)), Some(1));
        rows[2].priority = 2;
        assert_eq!(head(&rows, Some(&view)), Some(3));
        assert_eq!(
            queue_head(rows.iter().copied(), Resource::Cpu, Some(&view), now),
            Some(4)
        );
    }

    #[test]
    fn head_and_backfill_use_same_reservation() {
        let now = Instant::now();
        let p = policy();
        let head = job(2, "large", now);
        let queued = [head, job(3, "small", now)];
        let active = [running(now)];
        let obs = ParallelObservation {
            now,
            active: &active,
            classes: &["active"],
            memory: memory(),
        };
        let decision = evaluate_parallel(
            queued.iter().copied(),
            head,
            &p.admission_policy(),
            &obs,
            |_| panic!("no cache probe"),
        );
        let block = decision.block.unwrap();
        assert_eq!(block.reason, "memory_budget");
        assert_eq!(block.shortfall.unwrap().required_mib, 1300);
        assert_eq!(decision.backfill.selected.unwrap().0, 3);
    }

    #[test]
    fn missing_memory_does_not_allow_backfill() {
        let now = Instant::now();
        let mut p = policy();
        p.config.memory_budget_mib = 2000;
        let head = job(2, "large", now);
        let queued = [head, job(3, "small", now)];
        let active = [running(now)];
        let obs = ParallelObservation {
            now,
            active: &active,
            classes: &["active"],
            memory: ReservationSnapshot {
                current: None,
                ..memory()
            },
        };
        let decision = evaluate_parallel(
            queued.iter().copied(),
            head,
            &p.admission_policy(),
            &obs,
            |_| panic!("missing telemetry cannot probe"),
        );
        assert_eq!(decision.block.unwrap().reason, "memory_telemetry_missing");
        assert!(decision.backfill.selected.is_none());
    }

    #[test]
    fn cache_probe_is_lazy_shared_and_fairness_precedes_it() {
        let now = Instant::now();
        let p = policy();
        let head = job(2, "large", now);
        let queued = [head, job(3, "cached", now), job(4, "cached", now)];
        let active = [running(now)];
        let obs = ParallelObservation {
            now,
            active: &active,
            classes: &["active"],
            memory: memory(),
        };
        let mut probes = 0;
        let decision = evaluate_parallel(
            queued.iter().copied(),
            head,
            &p.admission_policy(),
            &obs,
            |_| {
                probes += 1;
                crate::cache::CacheProbe::default()
            },
        );
        assert_eq!(probes, 1);
        assert_eq!(decision.backfill.cache_vetoes, vec![3, 4]);
        assert!(decision.backfill.selected.is_none());
        let warm = evaluate_parallel(
            queued.iter().copied(),
            head,
            &p.admission_policy(),
            &obs,
            |_| crate::cache::CacheProbe {
                files_requested: 1,
                files_observed: 1,
                bytes_observed: 4096,
                pages_sampled: 1,
                pages_resident: 1,
                estimated_resident_bytes: 4096,
                sample_us: 0,
            },
        );
        let (id, evidence) = warm.backfill.selected.unwrap();
        assert_eq!(id, 3);
        assert_eq!(evidence.cache_cost_basis.as_deref(), Some("resident"));
        let aged = SchedulingJob {
            submitted: now - Duration::from_secs(5),
            ..head
        };
        let decision = evaluate_parallel(
            queued.iter().copied(),
            aged,
            &p.admission_policy(),
            &obs,
            |_| crate::cache::CacheProbe {
                files_requested: 1,
                files_observed: 1,
                bytes_observed: 4096,
                pages_sampled: 1,
                pages_resident: 1,
                estimated_resident_bytes: 4096,
                sample_us: 0,
            },
        );
        assert_eq!(decision.backfill.selected.unwrap().0, 3);
        let capped = SchedulingJob {
            bypassed_by_jobs: 2,
            ..head
        };
        let decision = evaluate_parallel(
            queued.iter().copied(),
            capped,
            &p.admission_policy(),
            &obs,
            |_| panic!("bypass cap must hold"),
        );
        assert!(decision.backfill.selected.is_none());
    }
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
