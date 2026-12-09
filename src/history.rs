//! Local, bounded-size per-invocation records. Never store command arguments,
//! environment, prompts, or output. Atomic replacement makes incomplete runs
//! distinguishable from completed ones.
use crate::telemetry::{Sampler, Snapshot};
mod calibration;
mod interference;
mod queue_overlap;
mod report;
pub use report::report;
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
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
impl EngineAllocation {
    pub(crate) fn read(path: &Path, pid: u32) -> io::Result<Self> {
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
            || m.len() > 1024
        {
            return Err(io::Error::other("invalid engine allocation report"));
        }
        let mut bytes = Vec::new();
        (&mut file).take(1025).read_to_end(&mut bytes)?;
        if bytes.len() > 1024 {
            return Err(io::Error::other("oversized allocation report"));
        }
        let r: Self = serde_json::from_slice(&bytes)?;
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
fn reservation_observation(
    tree: Option<u64>,
    engine: Option<u64>,
    host: Option<u64>,
    single_process: bool,
) -> (Option<u64>, &'static str) {
    if let Some(engine) = engine.filter(|_| single_process) {
        (tree.map(|b| b.max(engine)), "engine_and_tree")
    } else if host.is_some() {
        (
            tree.zip(host).map(|(b, g)| b.max(g)),
            "host_growth_and_tree",
        )
    } else {
        (None, "tree_only")
    }
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct BrokerEvidence {
    pub queue_reason_us: std::collections::BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub unknown_blocker_us: std::collections::BTreeMap<String, u64>,
    pub gpu_children_at_start: Option<usize>,
    pub peak_gpu_children: Option<usize>,
    #[serde(default)]
    pub class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub automatic_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub automatic_learning: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_allocation: Option<EngineAllocation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_report_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reservation_observation_basis: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub solo_host_gpu_growth_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub automatic_scale: Option<crate::planner::ScaleEvent>,
    #[serde(skip)]
    pub(crate) occupancy_stamp: Option<(Instant, u128)>,
    #[serde(default)]
    pub declared_peak_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_peak_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_released_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_release_elapsed_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_max_observed_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tail_violation: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub released_reservation_mib_at_start: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_release_counterfactual_block: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_release_remaining_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_at_start: Option<crate::cache::CacheProbe>,
    #[serde(default)]
    pub live_reservation_credit_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_adaptation: Option<crate::planner::MemoryAdaptation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cohort_adaptation: Option<crate::planner::CohortAdaptation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backfilled: Option<BackfillEvidence>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub bypassed_by_jobs: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub backfill_cache_vetoed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallel_overrun: Option<ParallelOverrun>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub admission_shortfalls: std::collections::BTreeMap<String, crate::planner::MemoryShortfall>,
}

impl BrokerEvidence {
    /// Called only after a valid, explicit signal and a fresh complete
    /// process-tree sample. Do not undo a release on later samples:
    /// admissions already made using it cannot be revoked.
    pub(crate) fn observe_tail(&mut self, bytes: u64, elapsed_ms: Option<u64>) {
        let Some(limit) = self.tail_peak_mib else {
            return;
        };
        self.tail_max_observed_bytes = self.tail_max_observed_bytes.max(Some(bytes));
        if bytes > limit.saturating_mul(1024 * 1024) {
            if self.tail_released_mib.is_some() {
                self.tail_violation = true;
            }
            return;
        }
        if self.tail_released_mib.is_none()
            && let Some(full) = self.declared_peak_mib
        {
            self.tail_released_mib = Some(full.saturating_sub(limit));
            self.tail_release_elapsed_ms = elapsed_ms;
        }
    }
}
/// First observation that stopped additional GPU admission, not a timeout.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ParallelOverrun {
    pub threshold_ms: u64,
    pub elapsed_ms: u64,
    pub peak_gpu_children: usize,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct BackfillEvidence {
    pub blocked_reason: String,
    pub estimated_window_ms: u64,
    pub estimated_cost_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_cost_basis: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_at_selection: Option<crate::cache::CacheProbe>,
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
fn read_band(r: &Record) -> u8 {
    let Some(t) = r.tree_footprint.as_ref() else {
        return 3;
    };
    let Some(w) = t.sampled_work else {
        return 3;
    };
    if t.incomplete_samples != 0
        || t.work_samples < 3
        || !t
            .last_work_sample_run_ms
            .zip(r.run_ms)
            .is_some_and(|(last, run)| last <= run && run - last <= 250)
    {
        return 3;
    }
    match w.disk_read_bytes {
        0 => 0,
        1..=67_108_863 => 1,
        _ => 2,
    }
}

fn exceeds_reservation(peak_bytes: u64, declared_mib: u64) -> bool {
    peak_bytes > declared_mib.saturating_mul(1024 * 1024)
}
#[derive(Clone, Serialize, Deserialize)]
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
#[derive(Clone, Serialize, Deserialize)]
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

pub(crate) fn persist_json(path: &Path, record: &impl Serialize) -> io::Result<()> {
    // Private sibling temp + atomic rename for every state transition.
    // One writer at a time per record; the sampler joins before final write.
    // serde_json::to_writer emits many tiny writes. Serialize once, before
    // opening the file, then write the complete record in one operation.
    let mut bytes = serde_json::to_vec(record)?;
    bytes.push(b'\n');
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(io::Error::other("state JSON too large"));
    }
    // A crash may leave the previous writer's temporary file. Use a
    // process/sequence-specific sibling rather than blocking future writes.
    static WRITE_SEQ: AtomicU64 = AtomicU64::new(0);
    let target = path.with_extension(format!(
        "{}.{}.pending",
        std::process::id(),
        WRITE_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&target)?;
    let result = (|| {
        f.write_all(&bytes)?;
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
            stop: None,
            sampler: None,
            last_footprint_sample: None,
            latest_complete_footprint_bytes: None,
            last_host_checkpoint: None,
        };
        recorder.persist()?;
        Ok(recorder)
    }
    fn persist(&mut self) -> io::Result<()> {
        persist_json(&self.path, &self.record)
    }
    pub(crate) fn observe_child(&mut self, pid: u32) {
        let now = Instant::now();
        if self
            .last_footprint_sample
            .is_some_and(|t| now.duration_since(t) < Duration::from_millis(200))
        {
            return;
        }
        self.last_footprint_sample = Some(now);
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
    }
    pub(crate) fn footprint_since(&self, since: Instant) -> Option<u64> {
        self.last_footprint_sample
            .filter(|&t| t >= since && t.elapsed() <= Duration::from_millis(500))?;
        self.latest_complete_footprint_bytes
    }
    pub(crate) fn fresh_footprint_mib(&self) -> u64 {
        if self
            .last_footprint_sample
            .is_some_and(|t| t.elapsed() <= Duration::from_millis(500))
        {
            self.latest_complete_footprint_bytes.unwrap_or(0) / (1024 * 1024)
        } else {
            0
        }
    }
    pub(crate) fn exceeds_reservation(&self, declared_mib: u64) -> bool {
        self.record
            .tree_footprint
            .as_ref()
            .and_then(TreeEvidence::observed_peak_bytes)
            .is_some_and(|peak| exceeds_reservation(peak, declared_mib))
    }
    pub(crate) fn label(&self) -> &str {
        &self.record.label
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
    /// Broker-owned host samples; no per-job telemetry thread.
    pub(crate) fn start_gpu_pct(&self) -> Option<u64> {
        self.record.at_start.as_ref().and_then(|s| s.gpu_busy_pct)
    }
    pub(crate) fn start_broker(&mut self, snapshot: Snapshot) -> io::Result<()> {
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
    pub fn start(&mut self) -> io::Result<()> {
        let mut sampler = Sampler::new();
        self.begin(sampler.sample())?;
        let (tx, rx) = mpsc::channel();
        let path = self.path.clone();
        let mut checkpoint = self.record.clone();
        let worker = std::thread::Builder::new()
            .name("runtime-telemetry".into())
            .spawn(move || {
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
                                if let Err(e) = persist_json(&path, &checkpoint) {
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
        self.finalize(state, code, signal, rss);
        self.persist()
    }
    pub(crate) fn finish_broker_outcome(
        mut self,
        state: &str,
        code: Option<i32>,
        signal: Option<i32>,
        rss: Option<u64>,
        evidence: &mut BrokerEvidence,
        adaptation: Option<(
            &mut crate::planner::Policy,
            &mut crate::planner::RecoveryCohort,
        )>,
    ) -> io::Result<()> {
        self.finalize(state, code, signal, rss);
        if self.record.resource == "gpu"
            && self.record.started_unix_ms.is_some()
            && let Some((policy, cohort)) = adaptation
        {
            let tree = self.record.tree_footprint.as_ref();
            let peak = tree.and_then(TreeEvidence::observed_peak_bytes);
            let clean = if evidence.tail_violation {
                Some(false)
            } else {
                calibration::clean_memory(&self.record)
            };
            let complete = state == "succeeded"
                && tree.is_some_and(|t| t.samples >= 3 && t.incomplete_samples == 0);
            let clean_solo = complete && evidence.peak_gpu_children == Some(1);
            let io_band = read_band(&self.record);
            // Host allocation growth is meaningful as a conservative
            // floor only when this was the sole broker GPU job.
            let solo_gpu_growth = (evidence.peak_gpu_children == Some(1))
                .then(|| {
                    self.record
                        .at_start
                        .as_ref()
                        .and_then(|s| s.gpu_allocated_bytes)
                        .zip(
                            self.record
                                .during_run
                                .as_ref()
                                .and_then(|a| a.max_gpu_allocated_bytes),
                        )
                        .map(|(s, p)| p.saturating_sub(s))
                })
                .flatten();
            let single = tree.is_some_and(|t| t.max_processes == 1 && t.incomplete_samples == 0);
            let (measured, basis) = reservation_observation(
                peak,
                evidence
                    .engine_allocation
                    .as_ref()
                    .map(|e| e.peak_allocated_bytes),
                solo_gpu_growth,
                single,
            );
            evidence.solo_host_gpu_growth_bytes = solo_gpu_growth;
            if evidence.automatic_key.is_some() {
                evidence.reservation_observation_basis = Some(basis.into());
            }
            if evidence.class.is_none()
                && let Some(key) = evidence.automatic_key.as_deref()
            {
                evidence.automatic_learning = policy
                    .discover(
                        key,
                        &self.record.label,
                        clean_solo && clean == Some(true),
                        measured,
                        self.record.run_ms,
                        crate::planner::scale_context(
                            self.record.at_start.as_ref().and_then(|s| s.gpu_busy_pct),
                            io_band,
                        ),
                    )
                    .map(str::to_owned);
            }
            let adaptive_peak = if evidence.automatic_key.is_some() {
                measured.or(peak)
            } else {
                peak.map(|b| {
                    b.max(
                        evidence
                            .engine_allocation
                            .as_ref()
                            .map_or(0, |e| e.peak_allocated_bytes),
                    )
                })
            };
            evidence.memory_adaptation = policy.observe_memory(
                evidence.class.as_deref(),
                adaptive_peak,
                clean,
                clean_solo,
                evidence.declared_peak_mib,
            );
            let shrink = policy.requalify_attributed_reservation(
                evidence.class.as_deref(),
                (clean_solo
                    && clean == Some(true)
                    && basis == "engine_and_tree"
                    && evidence.memory_adaptation.is_none())
                .then_some(measured)
                .flatten(),
            );
            if evidence.memory_adaptation.is_none() {
                evidence.memory_adaptation = shrink;
            }
            let qualified = complete
                && clean == Some(true)
                && adaptive_peak
                    .zip(evidence.declared_peak_mib)
                    .is_some_and(|(b, m)| b > 0 && b <= m.saturating_mul(1024 * 1024));
            if let Some((n, wall, gpu_pct)) = cohort.service(
                evidence.occupancy_stamp,
                evidence.peak_gpu_children,
                Instant::now(),
            ) && let Some(key) = evidence.class.as_deref()
                && policy.automatic.contains_key(key)
            {
                evidence.automatic_scale = policy.observe_auto_service(
                    key,
                    n,
                    wall,
                    qualified,
                    crate::planner::scale_context(gpu_pct, io_band),
                );
            }
            evidence.cohort_adaptation = cohort.finish(
                policy,
                qualified,
                evidence.peak_gpu_children,
                self.record.run_ms,
            );
            if evidence.automatic_scale.is_some()
                || evidence.automatic_learning.is_some()
                || evidence.memory_adaptation.is_some()
                || evidence
                    .cohort_adaptation
                    .as_ref()
                    .is_some_and(|e| e.checkpoint_required)
                || policy.checkpoint_error
            {
                let started = Instant::now();
                let saved = policy.save_checkpoint();
                if let Some(event) = &mut evidence.automatic_scale {
                    event.checkpoint_saved = Some(saved.is_ok());
                    event.checkpoint_write_us = Some(started.elapsed().as_micros() as u64);
                }
                if let Some(event) = &mut evidence.memory_adaptation {
                    event.checkpoint_saved = Some(saved.is_ok());
                    event.checkpoint_write_us = Some(started.elapsed().as_micros() as u64);
                }
                if let Some(event) = &mut evidence.cohort_adaptation {
                    event.checkpoint_saved = Some(saved.is_ok());
                    event.checkpoint_write_us = Some(started.elapsed().as_micros() as u64);
                }
                if let Err(e) = saved {
                    eprintln!(
                        "ai-runtime: adaptive checkpoint write failed; additional GPU admission disabled: {e}"
                    );
                }
            }
        }
        self.set_broker_evidence(evidence.clone());
        self.persist()
    }
    fn finalize(&mut self, state: &str, code: Option<i32>, signal: Option<i32>, rss: Option<u64>) {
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
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        self.stop_sampling();
    }
}

#[cfg(test)]
mod tail_tests {
    use super::BrokerEvidence;
    #[test]
    fn tail_release_is_monotone_and_violation_is_sticky() {
        let mib = 1024 * 1024;
        let mut e = BrokerEvidence {
            declared_peak_mib: Some(512),
            tail_peak_mib: Some(64),
            ..Default::default()
        };
        e.observe_tail(96 * mib, Some(100));
        assert_eq!(e.tail_released_mib, None);
        e.observe_tail(32 * mib, Some(200));
        assert_eq!(e.tail_released_mib, Some(448));
        e.observe_tail(48 * mib, Some(300));
        assert_eq!(e.tail_release_elapsed_ms, Some(200));
        assert!(!e.tail_violation);
        e.observe_tail(65 * mib, Some(400));
        e.observe_tail(16 * mib, Some(500));
        assert!(e.tail_violation);
        assert_eq!(e.tail_released_mib, Some(448));
        assert_eq!(e.tail_max_observed_bytes, Some(96 * mib));
    }
}

#[cfg(test)]
mod allocation_tests {
    use super::*;
    #[test]
    fn attributed_allocation_is_distinct_from_host_growth() {
        assert_eq!(
            reservation_observation(Some(100), Some(300), Some(18000), true),
            (Some(300), "engine_and_tree")
        );
        assert_eq!(
            reservation_observation(Some(100), Some(300), Some(18000), false),
            (Some(18000), "host_growth_and_tree")
        );
        assert_eq!(
            reservation_observation(Some(100), None, Some(18000), true),
            (Some(18000), "host_growth_and_tree")
        );
        assert_eq!(
            reservation_observation(None, Some(300), Some(18000), true),
            (None, "engine_and_tree")
        );
    }
}
