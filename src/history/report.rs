//! Read-only aggregation of local execution records.
use super::{Record, directory, now_ms, unfinished_kind};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    path::Path,
};

#[derive(Default, Serialize)]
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
    max_system_pressure_raw: Option<u32>,
}
fn quantiles(v: &mut [u64]) -> (Option<u64>, Option<u64>) {
    v.sort_unstable();
    if v.is_empty() {
        return (None, None);
    }
    let median = v[(v.len() - 1) / 2].midpoint(v[v.len() / 2]);
    (Some(median), Some(v[(v.len() * 95).div_ceil(100) - 1]))
}
pub fn report(root: &Path, since_hours: Option<u64>) -> io::Result<()> {
    let cutoff = since_hours.map(|h| now_ms().saturating_sub(h.saturating_mul(3_600_000)));
    let dir = directory(root)?;
    let mut groups = BTreeMap::<(String, String, String, String, Option<String>), Summary>::new();
    let mut unreadable = 0;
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
            let file = File::open(entry.path())?;
            if file.metadata()?.len() > 64 * 1024 {
                return Err(io::Error::other("record too large"));
            }
            Ok(serde_json::from_reader(file)?)
        })();
        let Ok(r) = parsed else {
            unreadable += 1;
            continue;
        };
        if r.schema != 1 {
            unreadable += 1;
            continue;
        }
        if cutoff.is_some_and(|c| r.submitted_unix_ms < c) {
            continue;
        }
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
                continue;
            }
            "succeeded" => {
                s.succeeded += 1;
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
            "cancelled" => s.cancelled += 1,
            _ => s.failed += 1,
        }
        s.completed += 1;
        if let Some(q) = r.queue_ms {
            s.queue_ms.push(q);
        }
        if let Some(t) = r.run_ms {
            s.run_ms.push(t);
        }
        s.max_child_peak_rss_bytes = s.max_child_peak_rss_bytes.max(r.child_peak_rss_bytes);
        if let Some(a) = r.during_run {
            s.max_system_gpu_allocated_bytes = s
                .max_system_gpu_allocated_bytes
                .max(a.max_gpu_allocated_bytes);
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
    fn distribution(v: &mut [u64]) -> serde_json::Value {
        let (median, p95) = quantiles(v);
        serde_json::json!({"count": v.len(), "median_ms": median, "p95_ms": p95})
    }
    let rows: Vec<_> = groups.into_iter().map(|((label, resource, source, runtime_version, runtime_revision), mut s)| {
        let (median_queue, p95_queue) = quantiles(&mut s.queue_ms);
        let (median_run, p95_run) = quantiles(&mut s.run_ms);
        let (successful_median, successful_p95) = quantiles(&mut s.successful_run_ms);
        serde_json::json!({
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
        })
    }).collect();
    println!(
        "{}",
        serde_json::to_string_pretty(
            &serde_json::json!({"groups":rows,"unreadable_records":unreadable,"since_hours":since_hours})
        )?
    );
    Ok(())
}
