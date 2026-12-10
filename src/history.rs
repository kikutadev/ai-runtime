//! Local, bounded-size per-invocation records. Never store command arguments,
//! environment, prompts, or output. Atomic replacement makes incomplete runs
//! distinguishable from completed ones.
use crate::{
    execution::valid_label,
    storage::{HISTORY_JSON_LIMIT, persist_json},
    telemetry::{Sampler, Snapshot},
};
mod report;
pub use report::report;
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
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
#[derive(Default, Serialize, Deserialize)]
struct Aggregate {
    samples: u64,
    gpu_samples: u64,
    gpu_busy_sum: u64,
    cpu_samples: u64,
    cpu_busy_sum_pct: f64,
    max_cpu_busy_pct: Option<f64>,
    max_gpu_busy_pct: Option<u64>,
    #[serde(default)]
    max_gpu_tiler_busy_pct: Option<u64>,
    #[serde(default)]
    max_gpu_renderer_busy_pct: Option<u64>,
    max_gpu_allocated_bytes: Option<u64>,
    max_gpu_in_use_bytes: Option<u64>,
    max_pressure_raw: Option<u32>,
    #[serde(default)]
    min_free_memory_bytes: Option<u64>,
    #[serde(default)]
    first_swapout_pages: Option<u64>,
    #[serde(default)]
    max_swapout_pages: Option<u64>,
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
        self.max_gpu_tiler_busy_pct = self.max_gpu_tiler_busy_pct.max(s.gpu_tiler_busy_pct);
        self.max_gpu_renderer_busy_pct =
            self.max_gpu_renderer_busy_pct.max(s.gpu_renderer_busy_pct);
        self.max_gpu_allocated_bytes = self.max_gpu_allocated_bytes.max(s.gpu_allocated_bytes);
        self.max_gpu_in_use_bytes = self.max_gpu_in_use_bytes.max(s.gpu_in_use_bytes);
        self.max_pressure_raw = self.max_pressure_raw.max(s.memory_pressure_raw);
        if let Some(v) = s.memory_free_bytes {
            self.min_free_memory_bytes = Some(self.min_free_memory_bytes.map_or(v, |m| m.min(v)));
        }
        if self.first_swap_bytes.is_none() {
            self.first_swap_bytes = s.swap_used_bytes;
        }
        if s.swap_used_bytes.is_some() {
            self.last_swap_bytes = s.swap_used_bytes;
        }
        self.max_swap_bytes = self.max_swap_bytes.max(s.swap_used_bytes);
        if self.first_swapout_pages.is_none() {
            self.first_swapout_pages = s.swapout_pages;
        }
        self.max_swapout_pages = self.max_swapout_pages.max(s.swapout_pages);
    }
}
/// Optional command-buffer timing, collected inside the engine after completion.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EngineCommandTiming {
    pub completed: u64,
    pub missing_gpu_times: u64,
    pub encode_ms: f64,
    pub commit_ms: f64,
    pub host_wait_ms: f64,
    pub gpu_ms: f64,
    pub max_gpu_ms: f64,
}
impl EngineCommandTiming {
    fn valid(&self) -> bool {
        self.completed > 0
            && self.missing_gpu_times <= self.completed
            && [
                self.encode_ms,
                self.commit_ms,
                self.host_wait_ms,
                self.gpu_ms,
                self.max_gpu_ms,
            ]
            .into_iter()
            .all(|x| x.is_finite() && x >= 0.0)
            && self.max_gpu_ms <= self.gpu_ms
    }
}
/// Logical work completed by a single engine invocation. Unknown work
/// remains unknown; one broker child need not equal one request.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EngineWork {
    pub completed_requests: u64,
    pub input_tokens: u64,
}
impl EngineWork {
    fn valid(&self) -> bool {
        (1..=1_000_000).contains(&self.completed_requests)
            && (self.completed_requests..=1_000_000_000).contains(&self.input_tokens)
    }
}
/// Opt-in engine-side high-water observation of explicit Metal allocations.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EngineAllocation {
    pub version: u32,
    pub pid: u32,
    pub peak_allocated_bytes: u64,
    pub allocation_samples: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_timing: Option<EngineCommandTiming>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work: Option<EngineWork>,
}
// Reports are bounded, private, regular files written atomically by a
// direct child. Keep the same filesystem contract for allocation and work.
fn read_engine_report<T: serde::de::DeserializeOwned>(path: &Path, limit: u64) -> io::Result<T> {
    use std::io::Read;
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let m = file.metadata()?;
    if !m.is_file()
        || m.uid() != unsafe { libc::geteuid() }
        || m.mode() & 0o077 != 0
        || m.nlink() != 1
        || m.len() > limit
    {
        return Err(io::Error::other("invalid engine report"));
    }
    let mut bytes = Vec::new();
    (&mut file).take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(io::Error::other("oversized engine report"));
    }
    Ok(serde_json::from_slice(&bytes)?)
}

impl EngineAllocation {
    pub(crate) fn read(path: &Path, pid: u32) -> io::Result<Self> {
        let r: Self = read_engine_report(path, 1024)?;
        if r.version != 1
            || r.pid != pid
            || r.peak_allocated_bytes == 0
            || r.allocation_samples == 0
            || r.command_timing.as_ref().is_some_and(|t| !t.valid())
            || r.work.as_ref().is_some_and(|w| !w.valid())
        {
            return Err(io::Error::other("invalid engine allocation counters"));
        }
        Ok(r)
    }
}
/// A completion is emitted only after its independent result is published
/// and its GPU work has finished. No request text or result paths are stored.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RequestCompletion {
    pub index: u16,
    pub elapsed_us: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RequestProgress {
    pub version: u32,
    pub pid: u32,
    pub total_requests: u16,
    pub completed: Vec<RequestCompletion>,
}
impl RequestProgress {
    pub(crate) fn valid(&self) -> bool {
        if !(1..=128).contains(&self.total_requests)
            || self.completed.len() > usize::from(self.total_requests)
        {
            return false;
        }
        let mut seen = [false; 128];
        let mut elapsed = 0;
        for item in &self.completed {
            if item.index >= self.total_requests
                || seen[usize::from(item.index)]
                || item.elapsed_us < elapsed
            {
                return false;
            }
            seen[usize::from(item.index)] = true;
            elapsed = item.elapsed_us;
        }
        true
    }
    pub(crate) fn read(
        path: &Path,
        pid: u32,
        elapsed_us: u64,
        previous: Option<&Self>,
    ) -> io::Result<Self> {
        let r: Self = read_engine_report(path, 8192)?;
        if r.version != 1
            || r.pid != pid
            || !r.valid()
            || r.completed
                .last()
                .is_some_and(|c| c.elapsed_us > elapsed_us.saturating_add(1_000_000))
            || previous.is_some_and(|p| {
                p.total_requests != r.total_requests || !r.completed.starts_with(&p.completed)
            })
        {
            return Err(io::Error::other("invalid request progress"));
        }
        Ok(r)
    }
}
/// Execution observations only. No learned scheduler state.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct BrokerEvidence {
    #[serde(default)]
    pub queue_reason_us: std::collections::BTreeMap<String, u64>,
    pub gpu_children_at_start: Option<usize>,
    pub peak_gpu_children: Option<usize>,
    #[serde(default)]
    pub expected_mib: Option<u64>,
    #[serde(default)]
    pub observed_peak_mib: Option<u64>,
    #[serde(default)]
    pub memory_measurement: Option<String>,
    #[serde(default)]
    pub engine_allocation: Option<EngineAllocation>,
    #[serde(default)]
    pub engine_report_status: Option<String>,
    #[serde(default)]
    pub request_progress: Option<RequestProgress>,
    #[serde(default)]
    pub request_progress_status: Option<String>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct TreeEvidence {
    peak_sampled_sum_bytes: Option<u64>,
    largest_observed_lifetime_peak_bytes: Option<u64>,
    max_processes: u64,
    samples: u64,
    incomplete_samples: u64,
    total_sample_us: u64,
    max_sample_us: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sampled_work: Option<crate::telemetry::SampledWork>,
    #[serde(default)]
    work_samples: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_work_sample_run_ms: Option<u64>,
}
impl TreeEvidence {
    fn observed_peak_bytes(&self) -> Option<u64> {
        self.peak_sampled_sum_bytes
            .max(self.largest_observed_lifetime_peak_bytes)
    }
}
#[derive(Serialize, Deserialize)]
struct Record {
    schema: u32,
    runtime_version: String,
    #[serde(default)]
    runtime_revision: Option<String>,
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
    #[serde(default)]
    observed_child_peak_footprint_bytes: Option<u64>,
    #[serde(default)]
    child_footprint_samples: u64,
    #[serde(default)]
    tree_footprint: Option<TreeEvidence>,
    before_queue: SnapshotRecord,
    #[serde(default)]
    at_start: Option<SnapshotRecord>,
    during_run: Option<Aggregate>,
    #[serde(default)]
    broker_evidence: Option<BrokerEvidence>,
}
#[derive(Serialize, Deserialize)]
struct SnapshotRecord {
    gpu_busy_pct: Option<u64>,
    #[serde(default)]
    gpu_tiler_busy_pct: Option<u64>,
    #[serde(default)]
    gpu_renderer_busy_pct: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gpu_allocated_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gpu_in_use_bytes: Option<u64>,
    #[serde(default)]
    memory_file_backed_bytes: Option<u64>,
    #[serde(default)]
    memory_inactive_bytes: Option<u64>,
    #[serde(default)]
    memory_free_bytes: Option<u64>,
    memory_pressure_raw: Option<u32>,
    swap_used_bytes: Option<u64>,
    #[serde(default)]
    swapout_pages: Option<u64>,
}
impl From<Snapshot> for SnapshotRecord {
    fn from(s: Snapshot) -> Self {
        Self {
            gpu_busy_pct: s.gpu_busy_pct,
            gpu_tiler_busy_pct: s.gpu_tiler_busy_pct,
            gpu_renderer_busy_pct: s.gpu_renderer_busy_pct,
            gpu_allocated_bytes: s.gpu_allocated_bytes,
            gpu_in_use_bytes: s.gpu_in_use_bytes,
            memory_file_backed_bytes: s.memory_file_backed_bytes,
            memory_inactive_bytes: s.memory_inactive_bytes,
            memory_free_bytes: s.memory_free_bytes,
            memory_pressure_raw: s.memory_pressure_raw,
            swap_used_bytes: s.swap_used_bytes,
            swapout_pages: s.swapout_pages,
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

pub struct Recorder {
    path: PathBuf,
    record: Record,
    queued: Instant,
    running: Option<Instant>,
    last_footprint_sample: Option<Instant>,
    latest_complete_footprint_bytes: Option<u64>,
    last_host_checkpoint: Option<Instant>,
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
                runtime_revision: option_env!("AI_RUNTIME_REVISION").map(str::to_owned),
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
                observed_child_peak_footprint_bytes: None,
                child_footprint_samples: 0,
                tree_footprint: None,
                before_queue: Sampler::new().sample().into(),
                at_start: None,
                during_run: None,
                broker_evidence: None,
            },
            queued: Instant::now(),
            running: None,
            last_footprint_sample: None,
            latest_complete_footprint_bytes: None,
            last_host_checkpoint: None,
        };
        recorder.persist()?;
        Ok(recorder)
    }
    fn persist(&mut self) -> io::Result<()> {
        persist_json(&self.path, &self.record, HISTORY_JSON_LIMIT)
    }
    pub(crate) fn observe_child(&mut self, pid: u32) {
        let now = Instant::now();
        if self
            .last_footprint_sample
            .is_some_and(|t| now.duration_since(t) < Duration::from_millis(200))
        {
            return;
        }
        self.observe_child_now(pid);
    }
    pub(crate) fn observe_child_now(&mut self, pid: u32) -> Option<u64> {
        self.last_footprint_sample = Some(Instant::now());
        let sample = crate::telemetry::tree_footprint(pid);
        self.latest_complete_footprint_bytes =
            if sample.incomplete || sample.root_lifetime_peak.is_none() {
                None
            } else {
                sample.current_sum
            };
        if let Some(peak) = sample.root_lifetime_peak {
            self.record.child_footprint_samples += 1;
            self.record.observed_child_peak_footprint_bytes = self
                .record
                .observed_child_peak_footprint_bytes
                .max(Some(peak));
        }
        let tree = self
            .record
            .tree_footprint
            .get_or_insert_with(TreeEvidence::default);
        tree.samples += 1;
        tree.incomplete_samples += u64::from(sample.incomplete);
        tree.peak_sampled_sum_bytes = tree.peak_sampled_sum_bytes.max(sample.current_sum);
        tree.largest_observed_lifetime_peak_bytes = tree
            .largest_observed_lifetime_peak_bytes
            .max(sample.largest_lifetime_peak);
        tree.max_processes = tree.max_processes.max(sample.processes);
        tree.total_sample_us = tree.total_sample_us.saturating_add(sample.sample_us);
        tree.max_sample_us = tree.max_sample_us.max(sample.sample_us);
        // Only complete tree observations are comparable. These maxima are
        // lower bounds of lifetime work, not exact exit-time counters.
        if !sample.incomplete
            && let Some(work) = sample.work
        {
            tree.sampled_work
                .get_or_insert_with(Default::default)
                .merge_max(work);
            tree.work_samples += 1;
            tree.last_work_sample_run_ms = self.running.map(|t| t.elapsed().as_millis() as u64);
        }
        self.latest_complete_footprint_bytes
    }
    pub(crate) fn current_footprint_bytes(&self) -> Option<u64> {
        self.last_footprint_sample
            .filter(|t| t.elapsed() <= Duration::from_millis(500))
            .and(self.latest_complete_footprint_bytes)
    }
    pub(crate) fn current_mib(&self) -> u64 {
        self.current_footprint_bytes().unwrap_or(0) / (1024 * 1024)
    }
    pub(crate) fn peak_mib(&self) -> u64 {
        self.record
            .tree_footprint
            .as_ref()
            .and_then(TreeEvidence::observed_peak_bytes)
            .unwrap_or(0)
            .div_ceil(1024 * 1024)
    }
    pub(crate) fn set_broker_evidence(&mut self, evidence: BrokerEvidence) {
        self.record.broker_evidence = Some(evidence);
    }
    fn begin(&mut self, snapshot: Snapshot) -> io::Result<()> {
        self.record.state = "running".into();
        self.record.queue_ms = Some(self.queued.elapsed().as_millis() as u64);
        self.record.started_unix_ms = Some(now_ms());
        self.running = Some(Instant::now());
        self.record.last_checkpoint_unix_ms = Some(now_ms());
        self.record.at_start = Some(snapshot.into());
        self.persist()
    }
    /// Host samples belong to the execution loop, not the recorder.
    pub(crate) fn start(&mut self, snapshot: Snapshot) -> io::Result<()> {
        self.begin(snapshot)?;
        self.last_host_checkpoint = Some(Instant::now());
        self.observe_host(snapshot);
        Ok(())
    }
    pub(crate) fn observe_host(&mut self, snapshot: Snapshot) {
        if self.running.is_none() {
            return;
        }
        self.record
            .during_run
            .get_or_insert_with(Aggregate::default)
            .add(snapshot);
        if self
            .last_host_checkpoint
            .is_some_and(|t| t.elapsed() >= Duration::from_secs(10))
        {
            self.record.last_checkpoint_unix_ms = Some(now_ms());
            if let Err(e) = self.persist() {
                eprintln!("ai-runtime: could not checkpoint execution record: {e}");
            }
            self.last_host_checkpoint = Some(Instant::now());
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
        self.finalize(state, code, signal, rss);
        self.persist()
    }
    /// Finish the observation before control runs; no policy mutation or
    /// checkpoint I/O is performed by the recorder.
    pub(crate) fn finalize_broker(
        &mut self,
        state: &str,
        code: Option<i32>,
        signal: Option<i32>,
        rss: Option<u64>,
    ) {
        self.finalize(state, code, signal, rss);
    }
    pub(crate) fn memory_measurement(
        &self,
        evidence: &BrokerEvidence,
    ) -> Option<(u64, &'static str)> {
        measured_memory(&self.record, Some(evidence))
    }
    pub(crate) fn persist_broker(mut self, evidence: &BrokerEvidence) -> io::Result<()> {
        self.set_broker_evidence(evidence.clone());
        self.persist()
    }
    fn finalize(&mut self, state: &str, code: Option<i32>, signal: Option<i32>, rss: Option<u64>) {
        self.record.run_ms = self.running.map(|t| t.elapsed().as_millis() as u64);
        self.record.finished_unix_ms = Some(now_ms());
        if self.record.queue_ms.is_none() {
            self.record.queue_ms = Some(self.queued.elapsed().as_millis() as u64);
        }
        self.record.state = state.into();
        self.record.exit_code = code;
        self.record.signal = signal;
        self.record.child_peak_rss_bytes = rss;
        self.record.last_checkpoint_unix_ms = Some(now_ms());
    }
}

const MIB: u64 = 1024 * 1024;

fn clean_memory(r: &Record) -> bool {
    let (Some(s), Some(a)) = (&r.at_start, &r.during_run) else {
        return false;
    };
    s.memory_pressure_raw == Some(1)
        && a.max_pressure_raw == Some(1)
        && s.swapout_pages.is_some()
        && s.swapout_pages == a.max_swapout_pages
        && s.swap_used_bytes
            .zip(a.max_swap_bytes)
            .is_some_and(|(s, p)| p <= s)
}

fn measured_memory(r: &Record, e: Option<&BrokerEvidence>) -> Option<(u64, &'static str)> {
    if r.state != "succeeded" || r.resource != "gpu" || !clean_memory(r) {
        return None;
    }
    let tree = r.tree_footprint.as_ref()?;
    if tree.samples < 2
        || tree.incomplete_samples != 0
        || !valid_label(&r.label)
        || r.label == "unclassified"
    {
        return None;
    }
    let peak = tree.observed_peak_bytes()?;
    if peak == 0 {
        return None;
    }
    // Use the measured process footprint plus attributed Metal high-water as
    // two overlapping observations, not two independent allocations.
    let (bytes, basis) = if tree.max_processes == 1
        && let Some(a) = e.and_then(|e| e.engine_allocation.as_ref())
    {
        (peak.max(a.peak_allocated_bytes), "process_and_metal")
    } else if e.is_some_and(|e| e.peak_gpu_children == Some(1)) || r.source == "foreground" {
        // Uninstrumented engines: a solo host allocation increase may
        // include outside clients; keep it conservative, never double it.
        let growth = r
            .at_start
            .as_ref()?
            .gpu_allocated_bytes
            .zip(r.during_run.as_ref()?.max_gpu_allocated_bytes)
            .map(|(s, p)| p.saturating_sub(s))?;
        (peak.max(growth), "process_and_solo_gpu_growth")
    } else {
        return None;
    };
    Some((bytes.div_ceil(MIB), basis))
}

fn records(root: &Path) -> io::Result<impl Iterator<Item = Record>> {
    let dir = directory(root)?;
    Ok(fs::read_dir(dir)?.filter_map(|entry| {
        let entry = entry.ok()?;
        if entry.path().extension()?.to_str()? != "json" {
            return None;
        }
        let f = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(entry.path())
            .ok()?;
        if !f.metadata().ok()?.is_file() {
            return None;
        }
        crate::storage::read_json(f, HISTORY_JSON_LIMIT).ok()
    }))
}

/// Previous benchmark runs already in the history are usable immediately.
pub(crate) fn measured_catalog(root: &Path) -> io::Result<std::collections::BTreeMap<String, u64>> {
    let mut values = std::collections::BTreeMap::<String, u64>::new();
    for r in records(root)? {
        if let Some((peak, _)) = measured_memory(&r, r.broker_evidence.as_ref()) {
            let value = values.entry(r.label).or_default();
            *value = (*value).max(peak);
        }
    }
    Ok(values)
}
