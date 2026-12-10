//! Small read-only summary of measurements. Raw records remain the source.
use super::{measured_memory, now_ms, records, unfinished_kind};
use serde_json::json;
use std::{collections::BTreeMap, io, path::Path};

#[derive(Default)]
struct Group {
    completed: u64,
    succeeded: u64,
    failed: u64,
    busy: u64,
    cancelled: u64,
    active: u64,
    orphaned: u64,
    unknown: u64,
    runs: Vec<u64>,
    queues: Vec<u64>,
    footprint: Vec<u64>,
    memory: Vec<u64>,
    parallel: u64,
}
fn distribution(x: &mut [u64]) -> serde_json::Value {
    x.sort_unstable();
    if x.is_empty() {
        return json!({"count":0});
    }
    let n = x.len();
    json!({"count":n,"min":x[0],"median":x[(n-1)/2].midpoint(x[n/2]),"p95":x[(n*95).div_ceil(100)-1],"max":x[n-1]})
}
pub fn report(root: &Path, since_hours: Option<u64>) -> io::Result<()> {
    let since = since_hours.map_or(0, |h| now_ms().saturating_sub(h.saturating_mul(3_600_000)));
    let mut groups = BTreeMap::<(String, String), Group>::new();
    for r in records(root)?.filter(|r| r.submitted_unix_ms >= since) {
        let measurement = measured_memory(&r, r.broker_evidence.as_ref()).map(|x| x.0);
        let g = groups
            .entry((r.label.clone(), r.resource.clone()))
            .or_default();
        match r.state.as_str() {
            "succeeded" => {
                g.completed += 1;
                g.succeeded += 1;
                g.runs.extend(r.run_ms);
                g.queues.extend(r.queue_ms);
                g.footprint.extend(r.observed_child_peak_footprint_bytes);
                g.memory.extend(measurement);
                if r.broker_evidence
                    .as_ref()
                    .and_then(|e| e.peak_gpu_children)
                    .is_some_and(|n| n > 1)
                {
                    g.parallel += 1;
                }
            }
            "cancelled" => {
                g.completed += 1;
                g.cancelled += 1;
            }
            "failed" | "launch_error" => {
                g.completed += 1;
                g.failed += 1;
            }
            "busy" => {
                g.busy += 1;
            }
            _ => match unfinished_kind(&r) {
                "active" => g.active += 1,
                "orphaned" => g.orphaned += 1,
                _ => g.unknown += 1,
            },
        }
    }
    let groups:Vec<_>=groups.into_iter().map(|((label,resource),mut g)|json!({
        "label":label,"resource":resource,"completed":g.completed,"succeeded":g.succeeded,"failed":g.failed,"busy":g.busy,
        "active":g.active,"orphaned":g.orphaned,"unknown":g.unknown,"unfinished":g.active+g.orphaned+g.unknown,"cancelled":g.cancelled,"parallel_runs":g.parallel,
        "run_ms":distribution(&mut g.runs),"queue_ms":distribution(&mut g.queues),
        "successful_observed_child_peak_footprint_bytes":distribution(&mut g.footprint),
        "measured_memory_mib":distribution(&mut g.memory)
    })).collect();
    println!("{}", json!({"groups":groups,"since_hours":since_hours}));
    Ok(())
}
