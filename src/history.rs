//! Local, bounded-size per-invocation records. Never store command arguments,
//! environment, prompts, or output. Atomic replacement makes incomplete runs
//! distinguishable from completed ones.
use crate::telemetry::{Sampler, Snapshot};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    mpsc,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
pub fn valid_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 96
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}
fn directory(root: &Path) -> io::Result<PathBuf> {
    let path = root.join("history");
    match fs::DirBuilder::new().mode(0o700).create(&path) {
        Ok(()) => (),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
        Err(e) => return Err(e),
    }
    let meta = fs::symlink_metadata(&path)?;
    if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
        return Err(io::Error::other(
            "history directory must be private and owned by current user",
        ));
    }
    Ok(path)
}
#[derive(Default, Clone, Serialize, Deserialize)]
struct Aggregate {
    samples: u64,
    gpu_samples: u64,
    gpu_busy_sum: u64,
    cpu_samples: u64,
    cpu_busy_sum_pct: f64,
    max_cpu_busy_pct: Option<f64>,
    max_gpu_busy_pct: Option<u64>,
    max_gpu_allocated_bytes: Option<u64>,
    max_gpu_in_use_bytes: Option<u64>,
    max_pressure_raw: Option<u32>,
    first_swap_bytes: Option<u64>,
    last_swap_bytes: Option<u64>,
    max_swap_bytes: Option<u64>,
}
impl Aggregate {
    fn add(&mut self, s: Snapshot) {
        self.samples += 1;
        if let Some(v) = s.gpu_busy_pct {
            self.gpu_samples += 1;
            self.gpu_busy_sum += v;
        }
        if let Some(v) = s.cpu_busy_pct {
            self.cpu_samples += 1;
            self.cpu_busy_sum_pct += v;
            self.max_cpu_busy_pct = Some(self.max_cpu_busy_pct.map_or(v, |m| m.max(v)));
        }
        self.max_gpu_busy_pct = self.max_gpu_busy_pct.max(s.gpu_busy_pct);
        self.max_gpu_allocated_bytes = self.max_gpu_allocated_bytes.max(s.gpu_allocated_bytes);
        self.max_gpu_in_use_bytes = self.max_gpu_in_use_bytes.max(s.gpu_in_use_bytes);
        self.max_pressure_raw = self.max_pressure_raw.max(s.memory_pressure_raw);
        if self.first_swap_bytes.is_none() {
            self.first_swap_bytes = s.swap_used_bytes;
        }
        if s.swap_used_bytes.is_some() {
            self.last_swap_bytes = s.swap_used_bytes;
        }
        self.max_swap_bytes = self.max_swap_bytes.max(s.swap_used_bytes);
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Record {
    schema: u32,
    runtime_version: String,
    label: String,
    resource: String,
    launcher_pid: u32,
    #[serde(default)]
    launcher_start_us: Option<u64>,
    #[serde(default = "foreground")]
    source: String,
    submitted_unix_ms: u64,
    started_unix_ms: Option<u64>,
    finished_unix_ms: Option<u64>,
    last_checkpoint_unix_ms: Option<u64>,
    state: String,
    queue_ms: Option<u64>,
    run_ms: Option<u64>,
    exit_code: Option<i32>,
    signal: Option<i32>,
    child_peak_rss_bytes: Option<u64>,
    before_queue: SnapshotRecord,
    during_run: Option<Aggregate>,
}
#[derive(Clone, Serialize, Deserialize)]
struct SnapshotRecord {
    gpu_busy_pct: Option<u64>,
    memory_pressure_raw: Option<u32>,
    swap_used_bytes: Option<u64>,
}
impl From<Snapshot> for SnapshotRecord {
    fn from(s: Snapshot) -> Self {
        Self {
            gpu_busy_pct: s.gpu_busy_pct,
            memory_pressure_raw: s.memory_pressure_raw,
            swap_used_bytes: s.swap_used_bytes,
        }
    }
}
fn foreground() -> String {
    "foreground".into()
}

fn process_start_us(pid: u32) -> Option<u64> {
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
    let n = unsafe {
        libc::proc_pidinfo(
            pid.try_into().ok()?,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if n != size || info.pbi_pid != pid {
        return None;
    }
    info.pbi_start_tvsec
        .checked_mul(1_000_000)?
        .checked_add(info.pbi_start_tvusec)
}

fn unfinished_kind(r: &Record) -> &'static str {
    if let Some(expected) = r.launcher_start_us {
        if let Some(actual) = process_start_us(r.launcher_pid) {
            return if actual == expected {
                "active"
            } else {
                "orphaned"
            };
        }
        if let Ok(pid) = i32::try_from(r.launcher_pid)
            && pid > 0
            && unsafe { libc::kill(pid, 0) } == -1
            && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
        {
            return "orphaned";
        }
    }
    "unknown"
}

fn persist_record(path: &Path, record: &Record) -> io::Result<()> {
    // Private sibling temp + atomic rename for every state transition.
    // One writer at a time per record; the sampler joins before final write.
    let target = path.with_extension("pending");
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&target)?;
    let result = (|| {
        serde_json::to_writer(&mut f, record)?;
        f.write_all(b"\n")?;
        f.sync_all()?;
        fs::rename(&target, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&target);
    }
    result
}
pub struct Recorder {
    path: PathBuf,
    record: Record,
    queued: Instant,
    running: Option<Instant>,
    stop: Option<mpsc::Sender<()>>,
    sampler: Option<std::thread::JoinHandle<Aggregate>>,
}
impl Recorder {
    pub fn new(root: &Path, label: &str, resource: &str) -> io::Result<Self> {
        Self::with_source(root, label, resource, "foreground")
    }
    pub fn with_source(root: &Path, label: &str, resource: &str, source: &str) -> io::Result<Self> {
        if !valid_label(label) {
            return Err(io::Error::other("invalid record label"));
        }
        let dir = directory(root)?;
        let submitted = now_ms();
        let pid = std::process::id();
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!("{stamp}-{pid}-{seq}.json"));
        let mut recorder = Self {
            path,
            record: Record {
                schema: 1,
                runtime_version: env!("CARGO_PKG_VERSION").into(),
                label: label.into(),
                resource: resource.into(),
                launcher_pid: pid,
                launcher_start_us: process_start_us(pid),
                source: source.into(),
                submitted_unix_ms: submitted,
                started_unix_ms: None,
                finished_unix_ms: None,
                last_checkpoint_unix_ms: None,
                state: "queued".into(),
                queue_ms: None,
                run_ms: None,
                exit_code: None,
                signal: None,
                child_peak_rss_bytes: None,
                before_queue: Sampler::new().sample().into(),
                during_run: None,
            },
            queued: Instant::now(),
            running: None,
            stop: None,
            sampler: None,
        };
        recorder.persist()?;
        Ok(recorder)
    }
    fn persist(&mut self) -> io::Result<()> {
        persist_record(&self.path, &self.record)
    }
    pub fn start(&mut self) -> io::Result<()> {
        self.record.state = "running".into();
        self.record.queue_ms = Some(self.queued.elapsed().as_millis() as u64);
        self.record.started_unix_ms = Some(now_ms());
        self.running = Some(Instant::now());
        self.record.last_checkpoint_unix_ms = Some(now_ms());
        self.persist()?;
        let (tx, rx) = mpsc::channel();
        let path = self.path.clone();
        let mut checkpoint = self.record.clone();
        let worker = std::thread::Builder::new()
            .name("runtime-telemetry".into())
            .spawn(move || {
                let mut sampler = Sampler::new();
                let mut agg = Aggregate::default();
                agg.add(sampler.sample());
                let mut last_checkpoint = Instant::now();
                loop {
                    match rx.recv_timeout(Duration::from_secs(1)) {
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            agg.add(sampler.sample());
                            if last_checkpoint.elapsed() >= Duration::from_secs(10) {
                                checkpoint.last_checkpoint_unix_ms = Some(now_ms());
                                checkpoint.during_run = Some(agg.clone());
                                if let Err(e) = persist_record(&path, &checkpoint) {
                                    eprintln!(
                                        "ai-runtime: could not checkpoint execution record: {e}"
                                    );
                                }
                                last_checkpoint = Instant::now();
                            }
                        }
                        _ => {
                            agg.add(sampler.sample());
                            break;
                        }
                    }
                }
                agg
            })?;
        self.stop = Some(tx);
        self.sampler = Some(worker);
        Ok(())
    }
    fn stop_sampling(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(worker) = self.sampler.take() {
            self.record.during_run = worker.join().ok();
        }
    }
    pub fn finish(self, result: &io::Result<ExitStatus>, busy: bool) -> io::Result<()> {
        let (state, code, signal) = match result {
            Ok(status) => (
                if status.success() {
                    "succeeded"
                } else {
                    "failed"
                },
                status.code(),
                status.signal(),
            ),
            Err(e) => (
                if busy { "busy" } else { "launch_error" },
                Some(if busy {
                    75
                } else if e.kind() == io::ErrorKind::NotFound {
                    127
                } else {
                    126
                }),
                None,
            ),
        };
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        let rss = if self.running.is_some()
            && unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut usage) } == 0
            && usage.ru_maxrss > 0
        {
            Some(usage.ru_maxrss as u64)
        } else {
            None
        };
        self.finish_outcome(state, code, signal, rss)
    }
    pub fn finish_outcome(
        mut self,
        state: &str,
        code: Option<i32>,
        signal: Option<i32>,
        rss: Option<u64>,
    ) -> io::Result<()> {
        self.record.run_ms = self.running.map(|t| t.elapsed().as_millis() as u64);
        self.record.finished_unix_ms = Some(now_ms());
        self.stop_sampling();
        if self.record.queue_ms.is_none() {
            self.record.queue_ms = Some(self.queued.elapsed().as_millis() as u64);
        }
        self.record.state = state.into();
        self.record.exit_code = code;
        self.record.signal = signal;
        self.record.child_peak_rss_bytes = rss;
        self.record.last_checkpoint_unix_ms = Some(now_ms());
        self.persist()
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        self.stop_sampling();
    }
}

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
pub fn report(root: &Path) -> io::Result<()> {
    let dir = directory(root)?;
    let mut groups = BTreeMap::<(String, String, String), Summary>::new();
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
        let kind = if matches!(r.state.as_str(), "queued" | "running") {
            Some(unfinished_kind(&r))
        } else {
            None
        };
        let s = groups.entry((r.label, r.resource, r.source)).or_default();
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
        }
    }
    let rows: Vec<_> = groups.into_iter().map(|((label, resource, source), mut s)| {
        let (median_queue, p95_queue) = quantiles(&mut s.queue_ms);
        let (median_run, p95_run) = quantiles(&mut s.run_ms);
        let (successful_median, successful_p95) = quantiles(&mut s.successful_run_ms);
        serde_json::json!({
            "label": label, "resource": resource, "source": source,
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
            "mean_sampled_gpu_busy_pct": (s.gpu_samples > 0).then(|| s.gpu_sum as f64 / s.gpu_samples as f64)
        })
    }).collect();
    println!(
        "{}",
        serde_json::to_string_pretty(
            &serde_json::json!({"groups":rows,"unreadable_records":unreadable})
        )?
    );
    Ok(())
}
