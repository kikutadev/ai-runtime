//! Read-only aggregation of local execution records.
use super::{Record, directory, exceeds_reservation, now_ms, unfinished_kind};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

#[derive(Default, Serialize)]
struct ReservationEvidence {
    successful_runs: u64,
    unsuccessful_runs: u64,
    successful_observed_runs: u64,
    unsuccessful_observed_runs: u64,
    successful_exceeded_runs: u64,
    unsuccessful_exceeded_runs: u64,
    max_observed_bytes: Option<u64>,
    incomplete_observed_runs: u64,
}
impl ReservationEvidence {
    fn add(&mut self, success: bool, tree: Option<&super::TreeEvidence>, declared_mib: u64) {
        if success {
            self.successful_runs += 1;
        } else {
            self.unsuccessful_runs += 1;
        }
        let Some(tree) = tree else {
            return;
        };
        if tree.incomplete_samples > 0 {
            self.incomplete_observed_runs += 1;
        }
        let Some(peak) = tree.observed_peak_bytes() else {
            return;
        };
        self.max_observed_bytes = self.max_observed_bytes.max(Some(peak));
        let exceeded = exceeds_reservation(peak, declared_mib);
        if success {
            self.successful_observed_runs += 1;
            self.successful_exceeded_runs += u64::from(exceeded);
        } else {
            self.unsuccessful_observed_runs += 1;
            self.unsuccessful_exceeded_runs += u64::from(exceeded);
        }
    }
}

#[derive(Serialize)]
struct ShortfallSummary {
    jobs: u64,
    max_deficit_mib: u64,
    worst: crate::planner::MemoryShortfall,
}

#[derive(Default)]
struct CacheSummary {
    probes: u64,
    incomplete: u64,
    sample_us: Vec<u64>,
    run_by_residency: [Vec<u64>; 3],
}
impl CacheSummary {
    fn add(&mut self, p: &crate::cache::CacheProbe, run: Option<u64>) {
        self.probes += 1;
        self.sample_us.push(p.sample_us);
        let Some(pct) = p.resident_pct() else {
            self.incomplete += 1;
            return;
        };
        let band = if pct < 10 {
            0
        } else if pct < 90 {
            1
        } else {
            2
        };
        if let Some(ms) = run {
            self.run_by_residency[band].push(ms);
        }
    }
    fn json(&mut self) -> serde_json::Value {
        serde_json::json!({"probes":self.probes,"incomplete_probes":self.incomplete,
            "sample_us":counter_distribution(&mut self.sample_us),
            "run_ms_by_residency":{"under_10_pct":distribution(&mut self.run_by_residency[0]),
            "10_to_under_90_pct":distribution(&mut self.run_by_residency[1]),
            "at_least_90_pct":distribution(&mut self.run_by_residency[2])}})
    }
}

#[derive(Default)]
struct WorkSummary {
    read: Vec<u64>,
    write: Vec<u64>,
    pageins: Vec<u64>,
    cpu_ns: Vec<u64>,
    last_sample_gap_ms: Vec<u64>,
    run_by_read_band: [Vec<u64>; 3],
}
impl WorkSummary {
    fn add(&mut self, t: &super::TreeEvidence, run_ms: Option<u64>) {
        let Some(w) = t.sampled_work else {
            return;
        };
        self.read.push(w.disk_read_bytes);
        self.write.push(w.disk_write_bytes);
        self.pageins.push(w.pageins);
        if let Some(ns) = w.cpu_ns {
            self.cpu_ns.push(ns);
        }
        if let Some((last, run)) = t.last_work_sample_run_ms.zip(run_ms) {
            self.last_sample_gap_ms.push(run.saturating_sub(last));
            let band = match w.disk_read_bytes {
                0 => 0,
                1..=67_108_863 => 1,
                _ => 2,
            };
            self.run_by_read_band[band].push(run);
        }
    }
    fn json(&mut self) -> serde_json::Value {
        serde_json::json!({
            "observed_runs": self.read.len(),
            "max_sampled_live_tree_disk_read_bytes": counter_distribution(&mut self.read),
            "max_sampled_live_tree_disk_write_bytes": counter_distribution(&mut self.write),
            "max_sampled_live_tree_pageins": counter_distribution(&mut self.pageins),
            "max_sampled_live_tree_cpu_ns": counter_distribution(&mut self.cpu_ns),
            "last_sample_to_finish_ms": distribution(&mut self.last_sample_gap_ms),
            "run_ms_by_sampled_read_bytes": {
                "zero": distribution(&mut self.run_by_read_band[0]),
                "positive_under_64_mib": distribution(&mut self.run_by_read_band[1]),
                "at_least_64_mib": distribution(&mut self.run_by_read_band[2]),
            },
        })
    }
}

#[derive(Default)]
struct Summary {
    completed: u64,
    succeeded: u64,
    failed: u64,
    busy: u64,
    unfinished: u64,
    active: u64,
    orphaned: u64,
    unknown_unfinished: u64,
    cancelled: u64,
    successful_run_ms: Vec<u64>,
    successful_total_ms: Vec<u64>,
    successful_peak_rss_bytes: Vec<u64>,
    successful_observed_child_peak_footprint_bytes: Vec<u64>,
    successful_child_footprint_samples: u64,
    tree_observed_runs: u64,
    work: WorkSummary,
    cache: CacheSummary,
    tree_samples: u64,
    tree_incomplete_samples: u64,
    tree_max_processes: u64,
    tree_total_sample_us: u64,
    tree_max_sample_us: u64,
    tree_peak_sums: Vec<u64>,
    tree_largest_peaks: Vec<u64>,
    successful_pressure_samples: u64,
    successful_start_free_bytes: Vec<u64>,
    successful_min_free_bytes: Option<u64>,
    successful_free_observed_runs: u64,
    successful_pressure_events: u64,
    successful_swap_samples: u64,
    successful_swapout_observed_runs: u64,
    successful_max_swapout_growth_pages: Option<u64>,
    successful_max_swap_growth_bytes: Option<u64>,
    cancelled_queue_ms: Vec<u64>,
    busy_queue_ms: Vec<u64>,
    total_queue_ms: u64,
    total_run_ms: u64,
    max_swap_growth_bytes: Option<u64>,
    pressure_events: u64,
    gpu_samples: u64,
    gpu_sum: u64,
    cpu_samples: u64,
    cpu_sum: f64,
    successful_start_gpu_samples: u64,
    successful_start_gpu_sum: u64,
    successful_by_start_gpu_ms: [Vec<u64>; 4],
    queue_ms: Vec<u64>,
    run_ms: Vec<u64>,
    max_child_peak_rss_bytes: Option<u64>,
    max_system_gpu_allocated_bytes: Option<u64>,
    max_system_gpu_tiler_busy_pct: Option<u64>,
    max_system_gpu_renderer_busy_pct: Option<u64>,
    max_system_pressure_raw: Option<u32>,
    broker_evidence_runs: u64,
    backfilled_runs: u64,
    backfill_cache_vetoed_runs: u64,
    parallel_overrun_runs: u64,
    parallel_overrun_max_elapsed_ms: Option<u64>,
    memory_adaptation_events: BTreeMap<String, u64>,
    automatic_learning_events: BTreeMap<String, u64>,
    reservation_observation_bases: BTreeMap<String, u64>,
    engine_allocation_peaks: Vec<u64>,
    engine_command_counts: Vec<u64>,
    engine_work_runs: u64,
    engine_completed_requests: u64,
    engine_input_tokens: u64,
    engine_work_run_ms: u64,
    engine_encode_us: Vec<u64>,
    engine_commit_us: Vec<u64>,
    engine_host_wait_us: Vec<u64>,
    engine_gpu_us: Vec<u64>,
    engine_max_gpu_us: Vec<u64>,
    solo_gpu_growth: Vec<u64>,
    automatic_scale_events: BTreeMap<String, u64>,
    cohort_adaptation_events: BTreeMap<String, u64>,
    cohort_adaptation_rejections: BTreeMap<String, u64>,
    adaptive_checkpoint_writes: u64,
    adaptive_checkpoint_failures: u64,
    adaptive_checkpoint_max_write_us: Option<u64>,
    bypassed_runs: u64,
    bypassed_by_jobs: u64,
    backfill_over_estimate_runs: u64,
    live_reservation_credit_runs: u64,
    tail_released_runs: u64,
    tail_violation_runs: u64,
    max_tail_released_mib: Option<u64>,
    admissions_with_tail_release: u64,
    tail_release_counterfactual_blocks: BTreeMap<String, u64>,
    tail_release_remaining_ms: Vec<u64>,
    max_live_reservation_credit_mib: Option<u64>,
    reservations: BTreeMap<(String, u64), ReservationEvidence>,
    broker_queue_reason_us: BTreeMap<String, u64>,
    unknown_blocker_us: BTreeMap<String, u64>,
    admission_shortfalls: BTreeMap<String, ShortfallSummary>,
    successful_by_peak_gpu_children_ms: BTreeMap<usize, Vec<u64>>,
}
fn quantiles(v: &mut [u64]) -> (Option<u64>, Option<u64>) {
    v.sort_unstable();
    if v.is_empty() {
        return (None, None);
    }
    let median = v[(v.len() - 1) / 2].midpoint(v[v.len() / 2]);
    (Some(median), Some(v[(v.len() * 95).div_ceil(100) - 1]))
}
fn distribution(v: &mut [u64]) -> serde_json::Value {
    let (median, p95) = quantiles(v);
    serde_json::json!({"count": v.len(), "median_ms": median, "p95_ms": p95})
}
fn counter_distribution(v: &mut [u64]) -> serde_json::Value {
    let (median, p95) = quantiles(v);
    serde_json::json!({"count":v.len(),"median":median,"p95":p95,"max":v.last()})
}
pub fn report(root: &Path, since_hours: Option<u64>) -> io::Result<()> {
    let cutoff = since_hours.map(|h| now_ms().saturating_sub(h.saturating_mul(3_600_000)));
    let dir = directory(root)?;
    let mut groups = BTreeMap::<(String, String, String, String, Option<String>), Summary>::new();
    let mut unreadable = 0;
    let mut overlap = super::queue_overlap::QueueOverlap::default();
    let mut calibration = super::calibration::Calibration::default();
    let mut interference = super::interference::Interference::default();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.path().extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        if !entry.file_type()?.is_file() {
            unreadable += 1;
            continue;
        }
        let parsed = (|| -> io::Result<Record> {
            let file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(entry.path())?;
            if !file.metadata()?.is_file() {
                return Err(io::Error::other("invalid history record"));
            }
            crate::storage::read_json(file, crate::storage::HISTORY_JSON_LIMIT)
        })();
        let Ok(r) = parsed else {
            unreadable += 1;
            continue;
        };
        if r.schema != 1 {
            unreadable += 1;
            continue;
        }
        overlap.observe(&r, cutoff);
        interference.observe(&r, cutoff);
        if cutoff.is_some_and(|c| r.submitted_unix_ms < c) {
            continue;
        }
        calibration.observe(&r);
        let kind = if matches!(r.state.as_str(), "queued" | "running") {
            Some(unfinished_kind(&r))
        } else {
            None
        };
        let s = groups
            .entry((
                r.label,
                r.resource,
                r.source,
                r.runtime_version,
                r.runtime_revision,
            ))
            .or_default();
        if !matches!(r.state.as_str(), "queued" | "running")
            && let Some(e) = &r.broker_evidence
        {
            s.broker_evidence_runs += 1;
            if let Some(basis) = &e.reservation_observation_basis {
                *s.reservation_observation_bases
                    .entry(basis.clone())
                    .or_default() += 1;
            }
            if let Some(report) = &e.engine_allocation {
                s.engine_allocation_peaks.push(report.peak_allocated_bytes);
                if r.state == "succeeded"
                    && let Some(w) = &report.work
                    && w.valid()
                {
                    s.engine_work_runs += 1;
                    s.engine_completed_requests = s
                        .engine_completed_requests
                        .saturating_add(w.completed_requests);
                    s.engine_input_tokens = s.engine_input_tokens.saturating_add(w.input_tokens);
                    s.engine_work_run_ms =
                        s.engine_work_run_ms.saturating_add(r.run_ms.unwrap_or(0));
                }
                if let Some(t) = &report.command_timing {
                    let us = |ms: f64| (ms * 1000.0).round() as u64;
                    s.engine_command_counts.push(t.completed);
                    s.engine_encode_us.push(us(t.encode_ms));
                    s.engine_commit_us.push(us(t.commit_ms));
                    s.engine_host_wait_us.push(us(t.host_wait_ms));
                    if t.missing_gpu_times == 0 {
                        s.engine_gpu_us.push(us(t.gpu_ms));
                        s.engine_max_gpu_us.push(us(t.max_gpu_ms));
                    }
                }
            }
            if let Some(bytes) = e.solo_host_gpu_growth_bytes {
                s.solo_gpu_growth.push(bytes);
            }
            if let Some(event) = &e.automatic_scale {
                *s.automatic_scale_events
                    .entry(event.reason.clone())
                    .or_default() += 1;
                if let Some(saved) = event.checkpoint_saved {
                    s.adaptive_checkpoint_writes += 1;
                    s.adaptive_checkpoint_failures += u64::from(!saved);
                }
                s.adaptive_checkpoint_max_write_us = s
                    .adaptive_checkpoint_max_write_us
                    .max(event.checkpoint_write_us);
            }
            if let Some(event) = &e.automatic_learning {
                *s.automatic_learning_events
                    .entry(event.clone())
                    .or_default() += 1;
            }
            for (key, us) in &e.unknown_blocker_us {
                let total = s.unknown_blocker_us.entry(key.clone()).or_default();
                *total = total.saturating_add(*us);
            }
            if let Some(a) = &e.cohort_adaptation {
                if let Some(reason) = &a.rejection_reason {
                    *s.cohort_adaptation_rejections
                        .entry(reason.clone())
                        .or_default() += 1;
                }
                *s.cohort_adaptation_events
                    .entry(a.reason.clone())
                    .or_default() += 1;
                if let Some(saved) = a.checkpoint_saved {
                    s.adaptive_checkpoint_writes += 1;
                    s.adaptive_checkpoint_failures += u64::from(!saved);
                }
                s.adaptive_checkpoint_max_write_us = s
                    .adaptive_checkpoint_max_write_us
                    .max(a.checkpoint_write_us);
            }
            if let Some(a) = &e.memory_adaptation {
                if let Some(saved) = a.checkpoint_saved {
                    s.adaptive_checkpoint_writes += 1;
                    s.adaptive_checkpoint_failures += u64::from(!saved);
                }
                s.adaptive_checkpoint_max_write_us = s
                    .adaptive_checkpoint_max_write_us
                    .max(a.checkpoint_write_us);

                *s.memory_adaptation_events
                    .entry(a.reason.clone())
                    .or_default() += 1;
            }
            s.backfill_cache_vetoed_runs += u64::from(e.backfill_cache_vetoed);
            if let Some(overrun) = &e.parallel_overrun {
                s.parallel_overrun_runs += 1;
                s.parallel_overrun_max_elapsed_ms = s
                    .parallel_overrun_max_elapsed_ms
                    .max(Some(overrun.elapsed_ms));
            }
            if let Some(backfill) = &e.backfilled {
                s.backfilled_runs += 1;
                s.backfill_over_estimate_runs +=
                    u64::from(r.run_ms.is_some_and(|ms| ms > backfill.estimated_cost_ms));
            }
            if e.bypassed_by_jobs > 0 {
                s.bypassed_runs += 1;
                s.bypassed_by_jobs = s.bypassed_by_jobs.saturating_add(e.bypassed_by_jobs);
            }
            if let Some(mib) = e.tail_released_mib {
                s.tail_released_runs += 1;
                s.max_tail_released_mib = s.max_tail_released_mib.max(Some(mib));
            }
            s.tail_violation_runs += u64::from(e.tail_violation);
            s.admissions_with_tail_release +=
                u64::from(e.released_reservation_mib_at_start.is_some());
            if let Some(reason) = &e.tail_release_counterfactual_block {
                *s.tail_release_counterfactual_blocks
                    .entry(reason.clone())
                    .or_default() += 1;
            }
            if let Some(ms) = e.tail_release_remaining_ms {
                s.tail_release_remaining_ms.push(ms);
            }
            if let Some(credit) = e.live_reservation_credit_mib {
                s.live_reservation_credit_runs += 1;
                s.max_live_reservation_credit_mib =
                    s.max_live_reservation_credit_mib.max(Some(credit));
            }
            if let Some((class, mib)) = e.class.as_ref().zip(e.declared_peak_mib) {
                s.reservations.entry((class.clone(), mib)).or_default().add(
                    r.state == "succeeded",
                    r.tree_footprint.as_ref(),
                    mib,
                );
            }
            for (reason, gap) in &e.admission_shortfalls {
                let deficit = gap.deficit_mib();
                let entry =
                    s.admission_shortfalls
                        .entry(reason.clone())
                        .or_insert(ShortfallSummary {
                            jobs: 0,
                            max_deficit_mib: deficit,
                            worst: *gap,
                        });
                entry.jobs += 1;
                if deficit > entry.max_deficit_mib {
                    entry.max_deficit_mib = deficit;
                    entry.worst = *gap;
                }
            }
            for (reason, us) in &e.queue_reason_us {
                let total = s.broker_queue_reason_us.entry(reason.clone()).or_default();
                *total = total.saturating_add(*us);
            }
            if r.state == "succeeded"
                && let Some((n, ms)) = e.peak_gpu_children.zip(r.run_ms)
            {
                s.successful_by_peak_gpu_children_ms
                    .entry(n)
                    .or_default()
                    .push(ms);
            }
        }
        match r.state.as_str() {
            "queued" | "running" => {
                s.unfinished += 1;
                match kind {
                    Some("active") => s.active += 1,
                    Some("orphaned") => s.orphaned += 1,
                    _ => s.unknown_unfinished += 1,
                }
                continue;
            }
            "busy" => {
                s.busy += 1;
                if let Some(q) = r.queue_ms {
                    s.busy_queue_ms.push(q);
                }
                continue;
            }
            "succeeded" => {
                s.succeeded += 1;
                if let Some(p) = r
                    .broker_evidence
                    .as_ref()
                    .and_then(|e| e.cache_at_start.as_ref())
                {
                    s.cache.add(p, r.run_ms);
                }
                if let Some(t) = &r.tree_footprint {
                    s.tree_observed_runs += 1;
                    s.work.add(t, r.run_ms);
                    s.tree_samples += t.samples;
                    s.tree_incomplete_samples += t.incomplete_samples;
                    s.tree_max_processes = s.tree_max_processes.max(t.max_processes);
                    s.tree_total_sample_us =
                        s.tree_total_sample_us.saturating_add(t.total_sample_us);
                    s.tree_max_sample_us = s.tree_max_sample_us.max(t.max_sample_us);
                    if let Some(v) = t.peak_sampled_sum_bytes {
                        s.tree_peak_sums.push(v);
                    }
                    if let Some(v) = t.largest_observed_lifetime_peak_bytes {
                        s.tree_largest_peaks.push(v);
                    }
                }
                if let Some(peak) = r.observed_child_peak_footprint_bytes {
                    s.successful_observed_child_peak_footprint_bytes.push(peak);
                    s.successful_child_footprint_samples += r.child_footprint_samples;
                }
                if let Some(rss) = r.child_peak_rss_bytes {
                    s.successful_peak_rss_bytes.push(rss);
                }
                if let Some(free) = r.at_start.as_ref().and_then(|a| a.memory_free_bytes) {
                    s.successful_start_free_bytes.push(free);
                }
                if let Some(a) = &r.during_run {
                    if let Some(free) = a.min_free_memory_bytes {
                        s.successful_free_observed_runs += 1;
                        s.successful_min_free_bytes =
                            Some(s.successful_min_free_bytes.map_or(free, |m| m.min(free)));
                    }
                    if let Some(p) = a.max_pressure_raw {
                        s.successful_pressure_samples += 1;
                        if p > 1 {
                            s.successful_pressure_events += 1;
                        }
                    }
                    if let Some((first, max)) = a.first_swapout_pages.zip(a.max_swapout_pages) {
                        s.successful_swapout_observed_runs += 1;
                        s.successful_max_swapout_growth_pages = s
                            .successful_max_swapout_growth_pages
                            .max(Some(max.saturating_sub(first)));
                    }
                    if let Some((first, max)) = a.first_swap_bytes.zip(a.max_swap_bytes) {
                        s.successful_swap_samples += 1;
                        s.successful_max_swap_growth_bytes = s
                            .successful_max_swap_growth_bytes
                            .max(Some(max.saturating_sub(first)));
                    }
                }
                if let Some((q, t)) = r.queue_ms.zip(r.run_ms) {
                    s.successful_total_ms.push(q.saturating_add(t));
                }
                if let Some(t) = r.run_ms {
                    s.successful_run_ms.push(t);
                    let start_gpu = r
                        .at_start
                        .as_ref()
                        .and_then(|a| a.gpu_busy_pct)
                        .filter(|&v| v <= 100);
                    if let Some(v) = start_gpu {
                        s.successful_start_gpu_samples += 1;
                        s.successful_start_gpu_sum += v;
                    }
                    let band = match start_gpu {
                        Some(0..=20) => 0,
                        Some(80..=100) => 2,
                        Some(_) => 1,
                        None => 3,
                    };
                    s.successful_by_start_gpu_ms[band].push(t);
                }
            }
            "cancelled" => {
                s.cancelled += 1;
                if let Some(q) = r.queue_ms {
                    s.cancelled_queue_ms.push(q);
                }
            }
            _ => s.failed += 1,
        }
        s.completed += 1;
        if let Some(q) = r.queue_ms {
            s.queue_ms.push(q);
            s.total_queue_ms = s.total_queue_ms.saturating_add(q);
        }
        if let Some(t) = r.run_ms {
            s.run_ms.push(t);
            s.total_run_ms = s.total_run_ms.saturating_add(t);
        }
        s.max_child_peak_rss_bytes = s.max_child_peak_rss_bytes.max(r.child_peak_rss_bytes);
        if let Some(a) = r.during_run {
            s.max_system_gpu_allocated_bytes = s
                .max_system_gpu_allocated_bytes
                .max(a.max_gpu_allocated_bytes);
            s.max_system_gpu_tiler_busy_pct = s
                .max_system_gpu_tiler_busy_pct
                .max(a.max_gpu_tiler_busy_pct);
            s.max_system_gpu_renderer_busy_pct = s
                .max_system_gpu_renderer_busy_pct
                .max(a.max_gpu_renderer_busy_pct);
            s.max_system_pressure_raw = s.max_system_pressure_raw.max(a.max_pressure_raw);
            if a.max_pressure_raw.is_some_and(|v| v > 1) {
                s.pressure_events += 1;
            }
            s.max_swap_growth_bytes = s.max_swap_growth_bytes.max(
                a.first_swap_bytes
                    .zip(a.max_swap_bytes)
                    .map(|(first, max)| max.saturating_sub(first)),
            );
            s.gpu_samples = s.gpu_samples.saturating_add(a.gpu_samples);
            s.gpu_sum = s.gpu_sum.saturating_add(a.gpu_busy_sum);
            s.cpu_samples = s.cpu_samples.saturating_add(a.cpu_samples);
            s.cpu_sum += a.cpu_busy_sum_pct;
        }
    }
    let rows: Vec<_> = groups.into_iter().map(|((label, resource, source, runtime_version, runtime_revision), mut s)| {
        let (median_queue, p95_queue) = quantiles(&mut s.queue_ms);
        let (median_run, p95_run) = quantiles(&mut s.run_ms);
        let (successful_median, successful_p95) = quantiles(&mut s.successful_run_ms);
        let (rss_median, rss_p95) = quantiles(&mut s.successful_peak_rss_bytes);
        let (footprint_median, footprint_p95) = quantiles(&mut s.successful_observed_child_peak_footprint_bytes);
        let (free_median, _) = quantiles(&mut s.successful_start_free_bytes);
        let mut row = serde_json::json!({
            "label": label, "resource": resource, "source": source, "runtime_version": runtime_version, "runtime_revision": runtime_revision,
            "completed": s.completed, "succeeded": s.succeeded,
            "failed": s.failed, "cancelled": s.cancelled, "busy": s.busy,
            "unfinished": s.unfinished, "active": s.active,
            "orphaned": s.orphaned, "unknown_unfinished": s.unknown_unfinished,
            "median_queue_ms": median_queue, "p95_queue_ms": p95_queue,
            "median_run_ms": median_run, "p95_run_ms": p95_run,
            "successful_median_run_ms": successful_median,
            "successful_p95_run_ms": successful_p95,
            "max_child_peak_rss_bytes": s.max_child_peak_rss_bytes,
            "max_system_gpu_allocated_bytes": s.max_system_gpu_allocated_bytes,
            "max_system_gpu_tiler_busy_pct":s.max_system_gpu_tiler_busy_pct,
            "max_system_gpu_renderer_busy_pct":s.max_system_gpu_renderer_busy_pct,
            "max_system_pressure_raw": s.max_system_pressure_raw,
            "max_swap_growth_bytes": s.max_swap_growth_bytes,
            "pressure_events": s.pressure_events,
            "successful_run_samples": s.successful_run_ms.len(),
            "successful_start_gpu_samples": s.successful_start_gpu_samples,
            "mean_successful_start_gpu_pct": (s.successful_start_gpu_samples > 0).then(|| s.successful_start_gpu_sum as f64 / s.successful_start_gpu_samples as f64),
            "successful_run_by_start_gpu": {
                "low_0_20": distribution(&mut s.successful_by_start_gpu_ms[0]),
                "mid_21_79": distribution(&mut s.successful_by_start_gpu_ms[1]),
                "high_80_100": distribution(&mut s.successful_by_start_gpu_ms[2]),
                "unknown": distribution(&mut s.successful_by_start_gpu_ms[3])
            },
            "gpu_samples": s.gpu_samples,
            "cpu_samples": s.cpu_samples,
            "mean_sampled_cpu_busy_pct": (s.cpu_samples > 0).then(|| s.cpu_sum / s.cpu_samples as f64),
            "mean_sampled_gpu_busy_pct": (s.gpu_samples > 0).then(|| s.gpu_sum as f64 / s.gpu_samples as f64)
        });
        let evidence = serde_json::json!({
            "queue_samples": s.queue_ms.len(),
            "run_samples": s.run_ms.len(),
            "total_queue_ms": s.total_queue_ms,
            "total_run_ms": s.total_run_ms,
            "max_queue_ms": s.queue_ms.last(),
            "cancelled_queue": distribution(&mut s.cancelled_queue_ms),
            "busy_queue": distribution(&mut s.busy_queue_ms),
            "successful_queue_plus_run": distribution(&mut s.successful_total_ms),
            "successful_peak_rss_bytes": {
                "count": s.successful_peak_rss_bytes.len(), "median": rss_median,
                "p95": rss_p95, "max": s.successful_peak_rss_bytes.last()
            },
            "successful_start_free_memory_bytes": {
                "count": s.successful_start_free_bytes.len(), "median": free_median,
                "min": s.successful_start_free_bytes.first()
            },
            "successful_free_memory_observed_runs": s.successful_free_observed_runs,
            "successful_min_free_memory_bytes": s.successful_min_free_bytes,
            "successful_pressure_observed_runs": s.successful_pressure_samples,
            "successful_pressure_events": s.successful_pressure_events,
            "successful_swap_observed_runs": s.successful_swap_samples,
            "successful_swapout_observed_runs": s.successful_swapout_observed_runs,
            "successful_max_swapout_growth_pages": s.successful_max_swapout_growth_pages,
            "successful_max_swap_growth_bytes": s.successful_max_swap_growth_bytes,
        });
        let broker = serde_json::json!({
            "observed_runs": s.broker_evidence_runs,
            "backfilled_runs": s.backfilled_runs,
            "backfill_cache_vetoed_runs": s.backfill_cache_vetoed_runs,
            "parallel_overrun_runs":s.parallel_overrun_runs,
            "parallel_overrun_max_elapsed_ms":s.parallel_overrun_max_elapsed_ms,
            "memory_adaptation_events": s.memory_adaptation_events,
            "automatic_learning_events":s.automatic_learning_events,
            "reservation_observation_bases":s.reservation_observation_bases,
            "engine_allocation_peak_bytes":counter_distribution(&mut s.engine_allocation_peaks),
            "engine_work":{
                "reported_runs":s.engine_work_runs,
                "completed_requests":s.engine_completed_requests,
                "input_tokens":s.engine_input_tokens,
                "summed_run_ms":s.engine_work_run_ms,
                "requests_per_summed_run_second":(s.engine_work_run_ms>0).then(||s.engine_completed_requests as f64*1000.0/s.engine_work_run_ms as f64)
            },
            "engine_command_timing":{
                "completed":counter_distribution(&mut s.engine_command_counts),
                "encode_us":counter_distribution(&mut s.engine_encode_us),
                "commit_us":counter_distribution(&mut s.engine_commit_us),
                "host_wait_us":counter_distribution(&mut s.engine_host_wait_us),
                "gpu_execution_interval_sum_us":counter_distribution(&mut s.engine_gpu_us),
                "max_command_gpu_interval_us":counter_distribution(&mut s.engine_max_gpu_us)
            },
            "solo_host_gpu_growth_bytes":counter_distribution(&mut s.solo_gpu_growth),
            "automatic_scale_events":s.automatic_scale_events,
            "cohort_adaptation_events": s.cohort_adaptation_events,
            "cohort_adaptation_rejections": s.cohort_adaptation_rejections,
            "adaptive_checkpoint_writes": s.adaptive_checkpoint_writes,
            "adaptive_checkpoint_failures": s.adaptive_checkpoint_failures,
            "adaptive_checkpoint_max_write_us": s.adaptive_checkpoint_max_write_us,
            "bypassed_runs": s.bypassed_runs,
            "bypassed_by_jobs": s.bypassed_by_jobs,
            "backfill_over_estimate_runs": s.backfill_over_estimate_runs,
            "live_reservation_credit_runs": s.live_reservation_credit_runs,
            "tail_released_runs":s.tail_released_runs,
            "tail_violation_runs":s.tail_violation_runs,
            "max_tail_released_mib":s.max_tail_released_mib,
            "admissions_with_tail_release":s.admissions_with_tail_release,
            "tail_release_counterfactual_blocks":s.tail_release_counterfactual_blocks,
            "tail_release_remaining_ms":distribution(&mut s.tail_release_remaining_ms),
            "max_live_reservation_credit_mib": s.max_live_reservation_credit_mib,
            "reservations": s.reservations.iter().map(|((class,mib), evidence)| serde_json::json!({
                "class": class, "declared_peak_mib": mib, "evidence": evidence
            })).collect::<Vec<_>>(),
            "queue_reason_us": s.broker_queue_reason_us,
            "unknown_blocker_us":s.unknown_blocker_us,
            "admission_shortfalls": s.admission_shortfalls,
            "successful_run_by_peak_gpu_children": s.successful_by_peak_gpu_children_ms.iter_mut().map(|(n,ms)| (n.to_string(), distribution(ms))).collect::<BTreeMap<_,_>>(),
        });
        row["broker_evidence"] = broker;
        let (tree_median, tree_p95) = quantiles(&mut s.tree_peak_sums);
        let (largest_median, largest_p95) = quantiles(&mut s.tree_largest_peaks);
        row["successful_sampled_work"] = s.work.json();
        row["successful_cache_at_start"] = s.cache.json();
        row["successful_tree_footprint"] = serde_json::json!({
            "observed_runs": s.tree_observed_runs, "samples": s.tree_samples,
            "incomplete_samples": s.tree_incomplete_samples, "max_processes": s.tree_max_processes,
            "mean_sample_us": (s.tree_samples > 0).then(|| s.tree_total_sample_us as f64 / s.tree_samples as f64),
            "max_sample_us": s.tree_max_sample_us,
            "peak_sampled_sum_bytes": {"count":s.tree_peak_sums.len(),"median":tree_median,"p95":tree_p95,"max":s.tree_peak_sums.last()},
            "largest_observed_lifetime_peak_bytes": {"count":s.tree_largest_peaks.len(),"median":largest_median,"p95":largest_p95,"max":s.tree_largest_peaks.last()}
        });
        row["successful_observed_child_peak_footprint_bytes"] = serde_json::json!({
            "count": s.successful_observed_child_peak_footprint_bytes.len(),
            "samples": s.successful_child_footprint_samples,
            "median": footprint_median, "p95": footprint_p95,
            "max": s.successful_observed_child_peak_footprint_bytes.last()
        });
        if let (Some(row), serde_json::Value::Object(evidence)) = (row.as_object_mut(), evidence) {
            row.extend(evidence);
        }
        row
    }).collect();
    let mut queue_reasons = BTreeMap::<String, u64>::new();
    let mut unknown_blockers = BTreeMap::<String, u64>::new();
    let mut observed = 0u64;
    let mut total_queue = 0u64;
    let mut pressure_runs = 0u64;
    let mut risk_groups = Vec::new();
    let mut reservation_exceeded_groups = Vec::new();
    for row in &rows {
        if let Some(blockers) = row["broker_evidence"]["unknown_blocker_us"].as_object() {
            for (key, us) in blockers {
                let total = unknown_blockers.entry(key.clone()).or_default();
                *total = total.saturating_add(us.as_u64().unwrap_or(0));
            }
        }
        observed += row["broker_evidence"]["observed_runs"]
            .as_u64()
            .unwrap_or(0);
        total_queue = total_queue.saturating_add(row["total_queue_ms"].as_u64().unwrap_or(0));
        pressure_runs += row["successful_pressure_events"].as_u64().unwrap_or(0);
        if let Some(reasons) = row["broker_evidence"]["queue_reason_us"].as_object() {
            for (reason, us) in reasons {
                let total = queue_reasons.entry(reason.clone()).or_default();
                *total = total.saturating_add(us.as_u64().unwrap_or(0));
            }
        }
        if let Some(reservations) = row["broker_evidence"]["reservations"].as_array() {
            for reservation in reservations {
                let evidence = &reservation["evidence"];
                if evidence["successful_exceeded_runs"].as_u64().unwrap_or(0) > 0
                    || evidence["unsuccessful_exceeded_runs"].as_u64().unwrap_or(0) > 0
                {
                    reservation_exceeded_groups.push(serde_json::json!({
                        "label": row["label"], "runtime_revision": row["runtime_revision"],
                        "reservation": reservation
                    }));
                }
            }
        }
        if row["successful_pressure_events"].as_u64().unwrap_or(0) > 0
            || row["successful_max_swap_growth_bytes"]
                .as_u64()
                .unwrap_or(0)
                > 0
            || row["successful_max_swapout_growth_pages"]
                .as_u64()
                .unwrap_or(0)
                > 0
        {
            risk_groups.push(serde_json::json!({
                "label":row["label"],"source":row["source"],"runtime_revision":row["runtime_revision"],
                "successful_pressure_events":row["successful_pressure_events"],
                "successful_max_swap_growth_bytes":row["successful_max_swap_growth_bytes"],
                "successful_max_swapout_growth_pages":row["successful_max_swapout_growth_pages"]
            }));
        }
    }
    let mut wait_groups: Vec<_> = rows
        .iter()
        .filter(|r| r["total_queue_ms"].as_u64().unwrap_or(0) > 0)
        .collect();
    wait_groups.sort_by_key(|r| std::cmp::Reverse(r["total_queue_ms"].as_u64().unwrap_or(0)));
    let top_wait_groups: Vec<_> = wait_groups
        .into_iter()
        .take(5)
        .map(|r| {
            serde_json::json!({
                "label":r["label"],"source":r["source"],"runtime_revision":r["runtime_revision"],
                "total_queue_ms":r["total_queue_ms"],"completed":r["completed"]
            })
        })
        .collect();
    let attributed = unknown_blockers
        .values()
        .fold(0u64, |a, b| a.saturating_add(*b));
    let insights = serde_json::json!({
        "completed_queue_ms":total_queue,
        "broker_evidence_runs":observed,
        "unknown_blocker_us":unknown_blockers,
        "unknown_class_unattributed_us":queue_reasons.get("unknown_class").copied().unwrap_or(0).saturating_sub(attributed),
        "broker_queue_reason_us":queue_reasons,
        "top_wait_groups":top_wait_groups,
        "successful_pressure_events":pressure_runs,
        "successful_memory_risk_groups":risk_groups,
        "reservation_exceeded_groups": reservation_exceeded_groups,
        "foreground_queue_overlap": overlap.summarize(),
        "profile_calibration": calibration.summarize(),
        "interference": interference.summarize()
    });
    println!(
        "{}",
        serde_json::to_string_pretty(
            &serde_json::json!({"groups":rows,"unreadable_records":unreadable,"since_hours":since_hours,"insights":insights})
        )?
    );
    Ok(())
}
