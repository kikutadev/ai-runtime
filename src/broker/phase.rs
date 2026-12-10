//! Live resource renegotiation at engine-owned synchronized boundaries.
use super::*;
use crate::history::PhaseReservation;

pub(super) struct Demand {
    pub id: u64,
    pub pid: u32,
    pub requested_mib: u64,
    pub metal_bytes: u64,
}
pub(super) fn renegotiate(
    jobs: &mut BTreeMap<u64, Job>,
    policy: Option<&Policy>,
    risk: &mut HostRisk,
    initial: Option<MemoryHeadroom>,
    demand: Demand,
) -> Value {
    let Demand {
        id,
        pid,
        requested_mib: requested,
        metal_bytes,
    } = demand;
    let Some(p) = policy.filter(|p| p.config.admission == crate::planner::Admission::MemoryFirst)
    else {
        return error("phase reservation requires memory-first policy");
    };
    let Some(job) = jobs.get_mut(&id).filter(|j| {
        j.row.state == State::Running
            && j.row.resource == Resource::Cooperative
            && j.child.as_ref().is_some_and(|c| c.id() == pid)
    }) else {
        return error("not a live cooperative direct child");
    };
    let Some(class) = job
        .row
        .class
        .as_deref()
        .filter(|c| !p.learning.automatic.contains_key(*c))
    else {
        return error("phase reservation requires explicit class");
    };
    let Some(profile) = p.profile(class) else {
        return error("missing phase profile");
    };
    let Some(maximum) = job.row.evidence.declared_peak_mib else {
        return error("missing initial reservation");
    };
    if requested == 0 || requested > maximum.min(profile.peak_mib) {
        return error("phase reservation outside qualified envelope");
    }
    let observed = job.recorder.as_mut().and_then(|r| r.observe_child_now(pid));
    let e = job
        .row
        .evidence
        .phase_reservation
        .get_or_insert(PhaseReservation {
            current_mib: maximum,
            minimum_mib: maximum,
            changes: 0,
            denials: 0,
            last_denial: None,
            max_boundary_observed_bytes: 0,
            overrun: false,
        });
    let prior = e.current_mib;
    let bytes = observed.map(|n| n.max(metal_bytes));
    if let Some(n) = bytes {
        e.max_boundary_observed_bytes = e.max_boundary_observed_bytes.max(n);
        e.overrun |= n > prior.saturating_mul(1024 * 1024);
    }
    let class = class.to_owned();
    let mut denial = if observed.is_none() {
        Some("phase_telemetry_missing")
    } else if e.overrun {
        Some("phase_reservation_exceeded")
    } else if bytes.is_some_and(|n| n > requested.saturating_mul(1024 * 1024)) {
        Some("phase_footprint_exceeds_request")
    } else {
        None
    };
    if denial.is_none() && requested > prior {
        let pressure = crate::telemetry::memory_pressure_raw();
        risk.observe_pressure(pressure);
        let current = crate::telemetry::memory_headroom();
        risk.observe_headroom(current, initial);
        denial = risk.reason();
        if denial.is_none() && pressure != Some(1) {
            denial = Some("memory_pressure_or_missing");
        }
        if denial.is_none() && (p.learning.checkpoint_error || p.learning.drain_after_risk) {
            denial = Some("adaptive_cohort_drain");
        }
        if denial.is_none() && jobs.values().any(|j| j.reservation_exceeded(p)) {
            denial = Some("observed_reservation_exceeded");
        }
        if denial.is_none() {
            let active: Vec<_> = jobs
                .values()
                .filter(|j| j.row.id != id && j.child.is_some() && j.row.resource.uses_gpu())
                .collect();
            let classes: Option<Vec<_>> = active
                .iter()
                .map(|j| j.row.class.as_deref())
                .chain(std::iter::once(Some(class.as_str())))
                .collect();
            if let Some(classes) = classes.filter(|c| c.len() <= 8) {
                let view = p.admission_policy();
                let mut memory = admission::observe_reservations(&active, &view, initial, current);
                memory.phase_peaks[active.len()] = Some(requested);
                denial = view.admission_block(&classes, memory).map(|b| b.reason);
            } else {
                denial = Some("unknown_class");
            }
        }
    }
    let e = jobs
        .get_mut(&id)
        .unwrap()
        .row
        .evidence
        .phase_reservation
        .as_mut()
        .unwrap();
    if let Some(reason) = denial {
        e.denials = e.denials.saturating_add(1);
        e.last_denial = Some(reason.into());
        return ok(json!({"granted":false,"current_mib":prior,"reason":reason}));
    }
    if requested != prior {
        e.changes = e.changes.saturating_add(1);
        e.current_mib = requested;
        e.minimum_mib = e.minimum_mib.min(requested);
    }
    ok(json!({"granted":true,"current_mib":requested}))
}
