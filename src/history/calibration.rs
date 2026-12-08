//! Conservative, offline profile candidates. These are estimates for a
//! trial, never automatic proof of safe parallel execution.
use super::{Record, valid_label};
use serde::Serialize;
use std::collections::BTreeMap;

const MIN_RUNS: usize = 3;

#[derive(Default)]
pub(super) struct Calibration {
    groups: BTreeMap<(String, String, Option<String>), Evidence>,
}

#[derive(Default)]
struct Evidence {
    accepted_ms: Vec<u64>,
    max_observed_bytes: Option<u64>,
    successful_peak_bytes: Option<u64>,
    solo_host_gpu_growth_samples: usize,
    max_solo_host_gpu_allocated_growth_bytes: Option<u64>,
    successful_runs: u64,
    parallel_runs: u64,
    failed_started_runs: u64,
    risk_runs: u64,
    missing_runs: u64,
    unfinished_runs: u64,
}

#[derive(Serialize)]
struct TrialProfile {
    solo_ms: u64,
    peak_mib: u64,
}

#[derive(Serialize)]
pub(super) struct Candidate {
    label: String,
    runtime_version: String,
    runtime_revision: Option<String>,
    accepted_solo_runs: usize,
    successful_runs: u64,
    parallel_runs: u64,
    failed_started_runs: u64,
    risk_runs: u64,
    missing_runs: u64,
    unfinished_runs: u64,
    max_accepted_peak_bytes: Option<u64>,
    max_successful_observed_bytes: Option<u64>,
    solo_host_gpu_growth_samples: usize,
    max_solo_host_gpu_allocated_growth_bytes: Option<u64>,
    tree_only_trial_peak_mib: Option<u64>,
    host_gpu_growth_trial_floor_mib: Option<u64>,
    trial_profile: Option<TrialProfile>,
}

pub(super) fn clean_memory(r: &Record) -> Option<bool> {
    if r.broker_evidence.as_ref().is_some_and(|e| e.tail_violation) {
        return Some(false);
    }
    let start = r.at_start.as_ref()?;
    let a = r.during_run.as_ref();
    // A confirmed risk must not disappear when another counter is missing.
    if start.memory_pressure_raw.is_some_and(|p| p != 1)
        || a.and_then(|a| a.max_pressure_raw).is_some_and(|p| p != 1)
    {
        return Some(false);
    }
    let a = a?;
    let swap_start = start.swap_used_bytes.min(a.first_swap_bytes);
    // Compare available observations even when a separate counter is absent.
    let swap_growth = start
        .swap_used_bytes
        .zip(a.max_swap_bytes)
        .is_some_and(|(s, m)| m > s)
        || a.first_swap_bytes
            .zip(a.max_swap_bytes)
            .is_some_and(|(s, m)| m > s);
    let swapout_growth = start
        .swapout_pages
        .zip(a.max_swapout_pages)
        .is_some_and(|(s, m)| m > s)
        || a.first_swapout_pages
            .zip(a.max_swapout_pages)
            .is_some_and(|(s, m)| m > s);
    if swap_growth || swapout_growth {
        return Some(false);
    }
    let pressure = start.memory_pressure_raw?.max(a.max_pressure_raw?);
    let swap_start = swap_start?;
    let swap_max = a.max_swap_bytes?;
    let swapouts_start = start.swapout_pages.unwrap_or(a.first_swapout_pages?);
    let swapouts_max = a.max_swapout_pages?;
    Some(pressure == 1 && swap_max <= swap_start && swapouts_max == swapouts_start)
}

impl Calibration {
    pub(super) fn observe(&mut self, r: &Record) {
        if r.source != "broker"
            || r.resource != "gpu"
            || !valid_label(&r.label)
            || r.label == "unclassified"
        {
            return;
        }
        let e = self
            .groups
            .entry((
                r.label.clone(),
                r.runtime_version.clone(),
                r.runtime_revision.clone(),
            ))
            .or_default();
        if matches!(r.state.as_str(), "queued" | "running") {
            e.unfinished_runs += 1;
            return;
        }
        if r.state != "succeeded" {
            // A cancelled or failed job that never started cannot calibrate
            // a footprint. A started failure vetoes promotion.
            if r.started_unix_ms.is_some() {
                e.failed_started_runs += 1;
            }
            return;
        }
        e.successful_runs += 1;
        let tree = r.tree_footprint.as_ref();
        let peak = tree.and_then(|t| t.observed_peak_bytes());
        e.successful_peak_bytes = e.successful_peak_bytes.max(peak);
        let memory = clean_memory(r);
        if memory == Some(false) {
            e.risk_runs += 1;
        }
        let parallel = r.broker_evidence.as_ref().and_then(|b| b.peak_gpu_children);
        // System-wide allocation growth may include external clients or
        // cached driver allocations. It is a conservative trial hint only,
        // not per-process attribution or proof of future capacity.
        if parallel == Some(1)
            && memory == Some(true)
            && let Some((start, peak)) =
                r.at_start.as_ref().and_then(|s| s.gpu_allocated_bytes).zip(
                    r.during_run
                        .as_ref()
                        .and_then(|a| a.max_gpu_allocated_bytes),
                )
        {
            e.solo_host_gpu_growth_samples += 1;
            e.max_solo_host_gpu_allocated_growth_bytes = e
                .max_solo_host_gpu_allocated_growth_bytes
                .max(Some(peak.saturating_sub(start)));
        }
        if parallel.is_some_and(|n| n > 1) {
            e.parallel_runs += 1;
        }
        let Some((ms, peak)) = r.run_ms.zip(peak) else {
            e.missing_runs += 1;
            return;
        };
        if tree.is_none_or(|t| t.samples < 3 || t.incomplete_samples > 0)
            || memory.is_none()
            || parallel.is_none()
            || ms == 0
            || peak == 0
            || r.runtime_revision.is_none()
        {
            e.missing_runs += 1;
            return;
        }
        if memory != Some(true) || parallel != Some(1) {
            return;
        }
        e.accepted_ms.push(ms);
        e.max_observed_bytes = e.max_observed_bytes.max(Some(peak));
    }

    pub(super) fn summarize(self) -> Vec<Candidate> {
        self.groups
            .into_iter()
            .map(|((label, runtime_version, runtime_revision), mut e)| {
                let tree_only_trial_peak_mib = e
                    .successful_peak_bytes
                    .filter(|&bytes| bytes > 0)
                    .map(crate::planner::trial_reservation_mib);
                let host_gpu_growth_trial_floor_mib = e
                    .max_solo_host_gpu_allocated_growth_bytes
                    .filter(|&bytes| bytes > 0)
                    .map(crate::planner::trial_reservation_mib);
                let trial_profile = if e.accepted_ms.len() >= MIN_RUNS
                    && e.failed_started_runs == 0
                    && e.risk_runs == 0
                    && e.missing_runs == 0
                    && e.unfinished_runs == 0
                {
                    // Include larger observed successful parallel footprints too:
                    // calibration must never discard contrary memory evidence.
                    // The host counter and tree footprint may overlap in unified
                    // memory. Use the larger trial estimate, not their sum.
                    let peak_mib = tree_only_trial_peak_mib
                        .unwrap_or(0)
                        .max(host_gpu_growth_trial_floor_mib.unwrap_or(0));
                    e.accepted_ms.sort_unstable();
                    let n = e.accepted_ms.len();
                    Some(TrialProfile {
                        solo_ms: e.accepted_ms[(n - 1) / 2].midpoint(e.accepted_ms[n / 2]),
                        peak_mib,
                    })
                } else {
                    None
                };
                Candidate {
                    label,
                    runtime_version,
                    runtime_revision,
                    accepted_solo_runs: e.accepted_ms.len(),
                    successful_runs: e.successful_runs,
                    parallel_runs: e.parallel_runs,
                    failed_started_runs: e.failed_started_runs,
                    risk_runs: e.risk_runs,
                    missing_runs: e.missing_runs,
                    unfinished_runs: e.unfinished_runs,
                    max_accepted_peak_bytes: e.max_observed_bytes,
                    max_successful_observed_bytes: e.successful_peak_bytes,
                    solo_host_gpu_growth_samples: e.solo_host_gpu_growth_samples,
                    max_solo_host_gpu_allocated_growth_bytes: e
                        .max_solo_host_gpu_allocated_growth_bytes,
                    tree_only_trial_peak_mib,
                    host_gpu_growth_trial_floor_mib,
                    trial_profile,
                }
            })
            .collect()
    }
}
