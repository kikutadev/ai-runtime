//! Local, foreground broker. Kernel events drive admission and child reaping.
use crate::{
    GpuLease,
    execution::valid_label,
    history::{BrokerEvidence, Recorder},
    planner::{MemoryHeadroom, Policy, RecoveryCohort},
    telemetry::Sampler,
};
use crate::{
    execution::Resource,
    kernel::{SignalGuard, event, register},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod admission;
use admission::{AdmissionGrant, HostRisk, Selection, mark_waiting, select_next};
mod runtime;
use runtime::Runtime;
mod session;
use session::{Session, SessionSpec};
mod client;
mod phase;
pub(crate) use client::command;

const MAX_REQUEST_FRAME: u64 = 1024 * 1024;
const MAX_RESPONSE_FRAME: u64 = 8 * 1024 * 1024;
const MAX_JOBS: usize = 256;
const MAX_CONNECTIONS: usize = 64;
const SOCKET: &str = "broker.sock";
struct Reply {
    tx: mpsc::Sender<Value>,
    disconnected: Arc<AtomicBool>,
}
impl Reply {
    fn send(self, value: Value) -> Result<(), mpsc::SendError<Value>> {
        self.tx.send(value)
    }
}
fn wait_for_reply(
    stream: &UnixStream,
    recv: mpsc::Receiver<Value>,
    disconnected: &AtomicBool,
) -> Option<Value> {
    loop {
        match recv.recv_timeout(Duration::from_millis(250)) {
            Ok(value) => return Some(value),
            Err(mpsc::RecvTimeoutError::Disconnected) => return Some(error("broker stopped")),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                // The protocol is one request per connection. A closed peer
                // cannot receive the eventual response. Do not cancel its job.
                let mut byte = 0u8;
                let n = unsafe {
                    libc::recv(
                        stream.as_raw_fd(),
                        (&mut byte as *mut u8).cast(),
                        1,
                        libc::MSG_PEEK | libc::MSG_DONTWAIT,
                    )
                };
                if n >= 0
                    || (n < 0
                        && !matches!(
                            io::Error::last_os_error().kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ))
                {
                    disconnected.store(true, Ordering::Relaxed);
                    return None;
                }
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Submit {
        argv: Vec<String>,
        cwd: PathBuf,
        resource: Resource,
        priority: u8,
        class: Option<String>,
        #[serde(default)]
        record: Option<String>,
        #[serde(default)]
        environment: Option<BTreeMap<String, String>>,
        #[serde(default)]
        resident_session: Option<SessionSpec>,
    },
    SessionSend {
        id: u64,
        payload: Value,
    },
    SessionClose {
        id: u64,
    },
    ReservePhase {
        id: u64,
        pid: u32,
        requested_mib: u64,
        metal_bytes: u64,
    },
    Jobs,
    Job {
        id: u64,
    },
    Wait {
        id: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_index: Option<u16>,
    },
    Cancel {
        id: u64,
    },
    Reload,
    Policy,
    Shutdown,
}
struct Envelope {
    request: Request,
    reply: Reply,
}

fn error(message: impl ToString) -> Value {
    json!({"ok":false,"error":message.to_string()})
}
fn ok(value: Value) -> Value {
    Value::Object(
        [("ok".into(), Value::Bool(true)), ("result".into(), value)]
            .into_iter()
            .collect(),
    )
}
fn invalid(s: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, s)
}
fn read_frame<T: serde::de::DeserializeOwned>(stream: &UnixStream, limit: u64) -> io::Result<T> {
    let mut bytes = Vec::new();
    BufReader::new(stream)
        .take(limit + 1)
        .read_until(b'\n', &mut bytes)?;
    if bytes.last() != Some(&b'\n') || bytes.len() as u64 > limit {
        return Err(invalid("invalid or oversized frame"));
    }
    serde_json::from_slice(&bytes).map_err(|e| invalid(&e.to_string()))
}
fn encode_frame(value: &impl Serialize, limit: u64) -> io::Result<Vec<u8>> {
    crate::storage::encode_json(value, limit as usize)
}
fn send_frame(stream: &mut UnixStream, value: &impl Serialize) -> io::Result<()> {
    stream.write_all(&encode_frame(value, MAX_REQUEST_FRAME)?)
}
fn send_response(stream: &mut UnixStream, response: &Value) -> io::Result<()> {
    // Serialization failure is distinct from a partial socket write. Return
    // a small error frame instead of silently disconnecting a valid request.
    let data = match encode_frame(response, MAX_RESPONSE_FRAME) {
        Ok(data) => data,
        Err(_) => encode_frame(&error("response exceeds frame limit"), MAX_RESPONSE_FRAME)?,
    };
    stream.write_all(&data)
}
fn same_user(stream: &UnixStream) -> bool {
    let (mut uid, mut gid) = (0, 0);
    unsafe {
        libc::getpeereid(stream.as_raw_fd(), &mut uid, &mut gid) == 0 && uid == libc::geteuid()
    }
}
#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Queued,
    Running,
    Cancelling,
    Succeeded,
    Failed,
    Cancelled,
}
impl State {
    fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}
// Queryable state survives completion; execution-only fields do not.
struct JobRow {
    id: u64,
    resource: Resource,
    priority: u8,
    class: Option<String>,
    label: String,
    state: State,
    origin: Instant,
    submitted: Instant,
    started: Option<Instant>,
    ended: Option<Instant>,
    exit_code: Option<u8>,
    signal: Option<i32>,
    message: Option<String>,
    log_dir: PathBuf,
    evidence: BrokerEvidence,
    waiting: Option<(&'static str, Instant)>,
}
struct Waiter {
    reply: Reply,
    request_index: Option<u16>,
}
struct Job {
    row: JobRow,
    argv: Vec<String>,
    cwd: PathBuf,
    environment: Option<BTreeMap<String, String>>,
    child: Option<Child>,
    waiters: Vec<Waiter>,
    cancel_at: Option<Instant>,
    recorder: Option<Recorder>,
    peak_rss: Option<u64>,
    unknown_blocker: Option<String>,
    session: Option<Session>,
}
impl JobRow {
    fn request_accepted(&self, index: u16) -> bool {
        self.evidence
            .resident_session
            .as_ref()
            .is_some_and(|s| usize::from(index) < s.submitted_us.len())
    }
    fn request_completed(&self, index: u16) -> bool {
        self.evidence.request_progress_status.as_deref() != Some("invalid")
            && self
                .evidence
                .request_progress
                .as_ref()
                .is_some_and(|p| p.completed.iter().any(|c| c.index == index))
    }
    fn wait_result(&self, index: Option<u16>) -> Option<Value> {
        match index {
            None => self.state.terminal().then(|| ok(self.view())),
            Some(index) if !self.request_accepted(index) => {
                Some(error("unknown accepted request index"))
            }
            Some(index) if self.request_completed(index) => Some(ok(self.view())),
            Some(_) if self.state.terminal() => {
                Some(error("session ended without completing request"))
            }
            Some(_) => None,
        }
    }
    fn view(&self) -> Value {
        let now = Instant::now();
        json!({"id":self.id,"resource":self.resource,"priority":self.priority,"class":self.class,"label":self.label,"state":self.state,
            "submitted_us": self.submitted.duration_since(self.origin).as_micros(),
            "started_us": self.started.map(|t| t.duration_since(self.origin).as_micros()),
            "ended_us": self.ended.map(|t| t.duration_since(self.origin).as_micros()),
            "wait_reason": self.waiting.map(|(reason, _)| reason),
            "broker_evidence": self.evidence,
            "queue_ms":self.started.or(self.ended).unwrap_or(now).duration_since(self.submitted).as_millis(),
            "run_ms":self.started.map(|start|self.ended.unwrap_or(now).duration_since(start).as_millis()),
            "exit_code":self.exit_code,"signal":self.signal,"error":self.message,
            "stdout":self.log_dir.join("stdout.log"),"stderr":self.log_dir.join("stderr.log")})
    }
}
impl Job {
    fn refresh_identity(&mut self, policy: Option<&Policy>) -> bool {
        if self.session.is_some()
            || self.row.resource != Resource::Gpu
            || (self.row.evidence.automatic_key.is_none() && self.row.class.is_some())
        {
            return false;
        }
        if self.row.label == "unclassified" || !policy.is_some_and(|p| p.config.adaptive_memory) {
            return false;
        }
        let key = crate::planner::workload_key(
            &self.row.label,
            &self.argv,
            &self.cwd,
            self.environment.as_ref(),
        );
        let class = key.as_deref().and_then(|k| policy?.learned_class(k));
        let changed = self.row.class != class;
        self.row.class = class;
        self.row.evidence.automatic_key = key;
        changed
    }

    fn reservation_exceeded(&self, policy: &Policy) -> bool {
        self.row.resource.uses_gpu()
            && self.child.is_some()
            && (self
                .row
                .evidence
                .phase_reservation
                .as_ref()
                .is_some_and(|p| p.overrun)
                || self
                    .row
                    .class
                    .as_ref()
                    .and_then(|c| policy.profile(c))
                    .zip(self.recorder.as_ref())
                    .is_some_and(|(profile, recorder)| {
                        recorder.exceeds_reservation(
                            self.row
                                .evidence
                                .declared_peak_mib
                                .unwrap_or(profile.peak_mib)
                                .min(profile.peak_mib),
                        )
                    }))
    }
    fn close_wait(&mut self, now: Instant) {
        if let Some((reason, since)) = self.row.waiting.take() {
            let us = now.duration_since(since).as_micros().min(u64::MAX as u128) as u64;
            let value = self
                .row
                .evidence
                .queue_reason_us
                .entry(reason.into())
                .or_default();
            *value = value.saturating_add(us);
            if let Some(blocker) = self.unknown_blocker.take() {
                let map = &mut self.row.evidence.unknown_blocker_us;
                let key = if map.len() < 32 || map.contains_key(&blocker) {
                    blocker
                } else {
                    "other:".into()
                };
                let value = map.entry(key).or_default();
                *value = value.saturating_add(us);
            }
        }
    }
    fn wait_for(&mut self, reason: &'static str, now: Instant, blocker: Option<&str>) {
        if self.row.waiting.is_some_and(|(old, _)| old == reason)
            && self.unknown_blocker.as_deref() == blocker
        {
            return;
        }
        self.close_wait(now);
        self.row.waiting = Some((reason, now));
        self.unknown_blocker = blocker.map(str::to_owned);
    }
    fn view(&self) -> Value {
        self.row.view()
    }
    fn into_completed(mut self) -> JobRow {
        debug_assert!(self.row.state.terminal() && self.child.is_none() && self.recorder.is_none());
        // Job has a Drop guard for unreaped children; move only owned row fields.
        JobRow {
            class: self.row.class.take(),
            label: std::mem::take(&mut self.row.label),
            message: self.row.message.take(),
            log_dir: std::mem::take(&mut self.row.log_dir),
            evidence: std::mem::take(&mut self.row.evidence),
            ..self.row
        }
    }
    fn finish(
        &mut self,
        state: State,
        code: u8,
        signal: Option<i32>,
        message: Option<String>,
        adaptation: Option<(&mut Policy, &mut RecoveryCohort)>,
    ) {
        let mut state = state;
        let mut code = code;
        let mut message = message;
        if self.session.is_some() && state == State::Succeeded && !self.session_idle() {
            state = State::Failed;
            code = 1;
            message = Some("worker exited before completing accepted requests".into());
        }
        self.finish_session();
        self.close_wait(Instant::now());
        self.row.state = state;
        self.row.exit_code = Some(code);
        self.row.signal = signal;
        self.row.message = message;
        self.row.ended = Some(Instant::now());
        if let Some(mut recorder) = self.recorder.take() {
            let state = match state {
                State::Succeeded => "succeeded",
                State::Cancelled => "cancelled",
                _ => "failed",
            };
            recorder.finalize_broker(state, Some(code.into()), signal, self.peak_rss);
            if let Some((policy, cohort)) = adaptation
                && let Some(observation) = recorder.completion_observation(&self.row.evidence)
                && policy.observe_completion(
                    cohort,
                    observation,
                    &mut self.row.evidence,
                    Instant::now(),
                )
            {
                policy.checkpoint_completion(&mut self.row.evidence);
            }
            if let Err(e) = recorder.persist_broker(&self.row.evidence) {
                eprintln!("ai-runtime: could not finalize broker record: {e}");
            }
        }
        self.argv = Vec::new();
        self.cwd = PathBuf::new();
        self.environment = None;
        self.notify_waiters();
    }
    fn notify_waiters(&mut self) {
        // The event loop owns both lifecycle and progress. Use the same
        // bounded wait connection for a job or a specific accepted request.
        let row = &self.row;
        self.waiters.retain_mut(|waiter| {
            if waiter.reply.disconnected.load(Ordering::Relaxed) {
                return false;
            }
            let Some(value) = row.wait_result(waiter.request_index) else {
                return true;
            };
            let _ = waiter.reply.tx.send(value);
            false
        });
    }
    fn observe_request_progress(&mut self, pid: u32, terminal: bool) {
        if !self.row.resource.uses_gpu() {
            return;
        }
        let Some(started) = self.row.started else {
            return;
        };
        let elapsed_us = started.elapsed().as_micros().min(u64::MAX as u128) as u64;
        let path = self.row.log_dir.join("request-progress.json");
        match crate::history::RequestProgress::read(
            &path,
            pid,
            elapsed_us,
            self.row.evidence.request_progress.as_ref(),
        ) {
            Ok(progress) => {
                let planned = self
                    .row
                    .evidence
                    .resident_session
                    .as_ref()
                    .map_or(usize::from(progress.total_requests), |s| {
                        s.submitted_us.len()
                    });
                if self
                    .row
                    .evidence
                    .resident_session
                    .as_ref()
                    .is_some_and(|s| {
                        progress.total_requests != s.capacity
                            || progress.completed.len() > planned
                            || progress
                                .completed
                                .iter()
                                .enumerate()
                                .any(|(i, c)| usize::from(c.index) != i)
                    })
                {
                    self.row.evidence.request_progress_status = Some("invalid".into());
                    return;
                }
                let complete = progress.completed.len() == planned
                    && (terminal
                        || progress.completed.len() == usize::from(progress.total_requests));
                self.row.evidence.request_progress = Some(progress);
                self.row.evidence.request_progress_status = Some(
                    if complete {
                        "complete"
                    } else if terminal {
                        "partial"
                    } else {
                        "active"
                    }
                    .into(),
                );
            }
            Err(e)
                if e.kind() == io::ErrorKind::NotFound
                    && self.row.evidence.request_progress.is_none() => {}
            Err(_) => self.row.evidence.request_progress_status = Some("invalid".into()),
        }
    }
    fn reap(
        &mut self,
        adaptation: Option<(&mut Policy, &mut RecoveryCohort)>,
        sampler: &mut Sampler,
        host_risk: &mut HostRisk,
        initial: Option<MemoryHeadroom>,
    ) -> io::Result<()> {
        if let Some(child) = &self.child {
            let child_id = child.id();
            self.observe_request_progress(child_id, false);
            self.notify_waiters();
            if let Some(recorder) = &mut self.recorder {
                recorder.observe_child(child_id);
                if let Some(phase) = self.row.evidence.phase_reservation.as_mut() {
                    phase.overrun |= recorder
                        .current_footprint_bytes()
                        .is_some_and(|n| n > phase.current_mib.saturating_mul(1024 * 1024));
                }
            }
            let Some((status, peak_rss)) = crate::kernel::reap_group(
                self.child.as_ref().unwrap(),
                self.row.state == State::Cancelling
                    || self.session.is_some()
                    || self.row.resource == Resource::Cooperative,
            )?
            else {
                return Ok(());
            };
            let snapshot = sampler.sample();
            if self.row.resource.uses_gpu() {
                host_risk.observe(snapshot, initial);
            }
            if let Some(recorder) = &mut self.recorder {
                recorder.observe_host(snapshot);
            }
            self.peak_rss = peak_rss;
            self.observe_request_progress(child_id, true);
            if self.row.resource.uses_gpu()
                && status.success()
                && self.row.state != State::Cancelling
            {
                let path = self.row.log_dir.join("metal-allocation.json");
                match crate::history::EngineAllocation::read(&path, child_id) {
                    Ok(report) => {
                        self.row.evidence.engine_allocation = Some(report);
                        self.row.evidence.engine_report_status = Some("accepted".into());
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(_) => self.row.evidence.engine_report_status = Some("invalid".into()),
                }
            }

            self.child = None;
            let signal = status.signal();
            let code = status.code().unwrap_or(128 + signal.unwrap_or(0)) as u8;
            self.finish(
                if self.row.state == State::Cancelling {
                    State::Cancelled
                } else if status.success() {
                    State::Succeeded
                } else {
                    State::Failed
                },
                code,
                signal,
                None,
                adaptation,
            );
        }
        Ok(())
    }
    fn cancel(&mut self) {
        if self.row.state == State::Queued {
            self.finish(State::Cancelled, 130, None, None, None);
        }
        if self.row.state == State::Running {
            if let Some(child) = &self.child {
                // The direct child is unreaped, so this process group cannot
                // have been reassigned to a different job.
                crate::kernel::signal_group(child, libc::SIGTERM);
            }
            self.row.state = State::Cancelling;
            self.cancel_at = Some(Instant::now());
        }
    }
}
impl Drop for Job {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            crate::kernel::kill_and_reap_group(child);
        }
    }
}

fn open_log(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}
fn launch(
    job: &mut Job,
    dir: &Path,
    fd: i32,
    gpu_children: usize,
    sampler: &mut Sampler,
    lease: Option<&GpuLease>,
) -> io::Result<()> {
    job.close_wait(Instant::now());
    fs::DirBuilder::new().mode(0o700).create(&job.row.log_dir)?;
    let out = open_log(&job.row.log_dir.join("stdout.log"))?;
    let err = open_log(&job.row.log_dir.join("stderr.log"))?;
    // Launch inputs are needed only while queued. Transfer ownership once,
    // rather than retaining a second copy throughout inference.
    let mut argv = std::mem::take(&mut job.argv).into_iter();
    let mut command = Command::new(argv.next().unwrap());
    command.args(argv).current_dir(std::mem::take(&mut job.cwd));
    if let Some(environment) = job.environment.take() {
        command.env_clear().envs(environment);
    }
    command.env_remove("AI_RUNTIME_GPU_LEASE_HELD");
    command.env_remove("AI_RUNTIME_COOPERATIVE");
    job.row.resource.configure(&mut command);
    if job.row.resource == Resource::Cooperative {
        // All managed GPU jobs inherit the external exclusion lease. Only
        // cooperative workers use the inner stage lock, in this broker's
        // state directory (not a client-supplied environment override).
        command
            .env("AI_RUNTIME_GPU_LEASE_HELD", "1")
            .env("AI_RUNTIME_MANAGED_STAGE", "1")
            .env("AI_RUNTIME_STAGE_JOB_ID", job.row.id.to_string())
            .env("AI_RUNTIME_STATE_DIR", dir);
    }
    if job.row.resource.uses_gpu() {
        command.env(
            "AI_RUNTIME_METAL_REPORT",
            job.row.log_dir.join("metal-allocation.json"),
        );
        command.env(
            "AI_RUNTIME_REQUEST_REPORT",
            job.row.log_dir.join("request-progress.json"),
        );
    }
    job.prepare_session(&mut command)?;
    if let Some(recorder) = &mut job.recorder {
        recorder.set_broker_evidence(job.row.evidence.clone());
        if let Err(e) = recorder.start(sampler.sample()) {
            eprintln!("ai-runtime: could not start broker record: {e}");
        }
    }
    command
        .stdin(Stdio::null())
        .stdout(out)
        .stderr(err)
        .process_group(0);
    let child = if job.row.resource.uses_gpu() {
        lease
            .ok_or_else(|| io::Error::other("GPU launch without lease"))?
            .spawn_inheriting(command)?
    } else {
        command.spawn()?
    };
    let pid = child.id();
    if let Some(recorder) = &mut job.recorder {
        recorder.observe_child(pid);
    }
    job.child = Some(child);
    job.row.started = Some(Instant::now());
    job.row.state = State::Running;
    if job.row.resource.uses_gpu() {
        job.row.evidence.gpu_children_at_start = Some(gpu_children);
        job.row.evidence.peak_gpu_children = Some(gpu_children);
    }
    if let Err(e) = register(fd, event(pid as usize, libc::EVFILT_PROC, libc::NOTE_EXIT)) {
        // The periodic watchdog reaps through the same completion-feedback
        // path, including a child exiting during NOTE_EXIT registration.
        eprintln!(
            "ai-runtime: process notification unavailable for job {}: {e}",
            job.row.id
        );
    }
    Ok(())
}

struct SocketGuard(PathBuf);
impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
extern "C" fn noop(_: i32) {}
struct CountGuard(Arc<AtomicUsize>);
impl Drop for CountGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn serve(dir: &Path, policy_path: Option<&Path>) -> io::Result<()> {
    let singleton = GpuLease::open_named(dir, "broker.lock")?;
    if !singleton.acquire(true)? {
        return Err(io::Error::other("broker already running"));
    }
    let active_policy = policy_path
        .map(|p| Policy::load_for_broker(p, dir))
        .transpose()?;
    let path = dir.join(SOCKET);
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.file_type().is_socket() => fs::remove_file(&path)?,
        Ok(_) => return Err(invalid("broker socket path is not a socket")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    let listener = UnixListener::bind(&path)?;
    let _socket = SocketGuard(path.clone());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    listener.set_nonblocking(true)?;
    let session = dir.join(format!(
        "jobs-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    fs::DirBuilder::new().mode(0o700).create(&session)?;
    let queue = crate::kernel::open()?;
    let fd = queue.as_raw_fd();
    let (mut wake_read, wake_write) = UnixStream::pair()?;
    wake_read.set_nonblocking(true)?;
    wake_write.set_nonblocking(true)?;
    let wake_write = Arc::new(wake_write);
    register(
        fd,
        event(listener.as_raw_fd() as usize, libc::EVFILT_READ, 0),
    )?;
    register(
        fd,
        event(wake_read.as_raw_fd() as usize, libc::EVFILT_READ, 0),
    )?;
    let mut signals = SignalGuard::default();
    for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        register(fd, event(sig as usize, libc::EVFILT_SIGNAL, 0))?;
        signals.install(sig, noop, 0)?;
    }
    let (tx, rx) = mpsc::channel::<Envelope>();
    let connections = Arc::new(AtomicUsize::new(0));
    let mut runtime = Runtime::new(active_policy);
    loop {
        runtime.reap()?;
        for envelope in rx.try_iter() {
            runtime.handle(envelope, dir, &session, policy_path);
        }
        if runtime.acknowledge_shutdown() {
            // Let the connection thread flush the acknowledgement before exit.
            let deadline = Instant::now() + Duration::from_millis(200);
            while connections.load(Ordering::Relaxed) > 0 && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            return Ok(());
        }
        let blocked = runtime.schedule(dir, fd)?;
        let retry = blocked || runtime.has_cancellations();
        let active = runtime.has_children();
        let timeout = libc::timespec {
            tv_sec: if retry || active { 0 } else { 1 },
            tv_nsec: if retry {
                50_000_000
            } else if active {
                250_000_000
            } else {
                0
            },
        };
        let mut events: [libc::kevent; 32] = unsafe { std::mem::zeroed() };
        let count = unsafe {
            libc::kevent(
                fd,
                std::ptr::null(),
                0,
                events.as_mut_ptr(),
                events.len() as i32,
                if retry || active {
                    &timeout
                } else {
                    std::ptr::null()
                },
            )
        };
        if count < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }
        for ev in &events[..count as usize] {
            if ev.flags & libc::EV_ERROR != 0 {
                return Err(io::Error::from_raw_os_error(ev.data as i32));
            }
            if ev.filter == libc::EVFILT_SIGNAL {
                runtime.stop();
            } else if ev.filter == libc::EVFILT_READ && ev.ident == wake_read.as_raw_fd() as usize {
                let mut buffer = [0u8; 256];
                while matches!(wake_read.read(&mut buffer),Ok(n) if n>0) {}
            } else if ev.filter == libc::EVFILT_READ && ev.ident == listener.as_raw_fd() as usize {
                for _ in 0..32 {
                    let (mut stream, _) = match listener.accept() {
                        Ok(v) => v,
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) => return Err(e),
                    };
                    if !same_user(&stream) || connections.load(Ordering::Relaxed) >= MAX_CONNECTIONS
                    {
                        continue;
                    }
                    connections.fetch_add(1, Ordering::Relaxed);
                    let guard = CountGuard(connections.clone());
                    let tx = tx.clone();
                    let wake = wake_write.clone();
                    let _ = std::thread::Builder::new().spawn(move || {
                        let _guard = guard;
                        if stream.set_nonblocking(false).is_err()
                            || stream
                                .set_read_timeout(Some(Duration::from_secs(2)))
                                .is_err()
                            || stream
                                .set_write_timeout(Some(Duration::from_secs(2)))
                                .is_err()
                        {
                            return;
                        }
                        let response = match read_frame::<Request>(&stream, MAX_REQUEST_FRAME) {
                            Ok(request) => {
                                let (reply_tx, recv) = mpsc::channel();
                                let disconnected = Arc::new(AtomicBool::new(false));
                                let reply = Reply {
                                    tx: reply_tx,
                                    disconnected: disconnected.clone(),
                                };
                                let is_wait = matches!(request, Request::Wait { .. });
                                if tx.send(Envelope { request, reply }).is_err() {
                                    return;
                                }
                                loop {
                                    match (&*wake).write(&[1]) {
                                        Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                                            continue;
                                        }
                                        _ => break,
                                    }
                                }
                                if is_wait {
                                    let Some(response) =
                                        wait_for_reply(&stream, recv, &disconnected)
                                    else {
                                        return;
                                    };
                                    response
                                } else {
                                    recv.recv().unwrap_or_else(|_| error("broker stopped"))
                                }
                            }
                            Err(e) => error(e),
                        };
                        let _ = send_response(&mut stream, &response);
                    });
                }
            }
        }
    }
}
#[cfg(test)]
mod frame_tests {
    use super::*;
    #[test]
    fn ordinary_wait_has_no_request_index() {
        assert_eq!(
            serde_json::to_value(Request::Wait {
                id: 1,
                request_index: None
            })
            .unwrap(),
            json!({"op":"wait","id":1})
        );
        assert_eq!(
            serde_json::to_value(Request::Wait {
                id: 1,
                request_index: Some(0)
            })
            .unwrap(),
            json!({"op":"wait","id":1,"request_index":0})
        );
    }

    #[test]
    fn encoded_frame_limit_includes_newline() {
        assert_eq!(encode_frame(&123, 4).unwrap(), b"123\n");
        assert!(encode_frame(&123, 3).is_err());
    }

    #[test]
    fn oversized_response_returns_explicit_error_frame() {
        let (mut sender, receiver) = UnixStream::pair().unwrap();
        let response = Value::String("x".repeat(MAX_RESPONSE_FRAME as usize));
        send_response(&mut sender, &response).unwrap();
        let reply: Value = read_frame(&receiver, MAX_RESPONSE_FRAME).unwrap();
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["error"], "response exceeds frame limit");
    }
}
