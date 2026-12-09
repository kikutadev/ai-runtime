//! Local, foreground broker. Kernel events drive admission and child reaping.
use crate::{
    GpuLease,
    history::{BrokerEvidence, Recorder, valid_label},
    planner::{MemoryHeadroom, Policy, RecoveryCohort},
    telemetry::Sampler,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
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
use admission::{
    BackfillSearch, HostRisk, backfill_candidate, mark_waiting, parallel_overrun, queue_rank,
};
mod client;
pub(crate) use client::command;

const MAX_FRAME: u64 = 1024 * 1024;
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

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Resource {
    Gpu,
    Cpu,
    Cooperative,
}
impl Resource {
    fn label(self) -> &'static str {
        match self {
            Self::Gpu => "gpu",
            Self::Cpu => "cpu",
            Self::Cooperative => "cooperative",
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
    },
    Jobs,
    Job {
        id: u64,
    },
    Wait {
        id: u64,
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
    json!({"ok":true,"result":value})
}
fn invalid(s: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, s)
}
fn read_frame<T: serde::de::DeserializeOwned>(stream: &UnixStream) -> io::Result<T> {
    let mut bytes = Vec::new();
    BufReader::new(stream)
        .take(MAX_FRAME + 1)
        .read_until(b'\n', &mut bytes)?;
    if bytes.last() != Some(&b'\n') || bytes.len() as u64 > MAX_FRAME {
        return Err(invalid("invalid or oversized frame"));
    }
    serde_json::from_slice(&bytes).map_err(|e| invalid(&e.to_string()))
}
fn send_frame(stream: &mut UnixStream, value: &impl Serialize) -> io::Result<()> {
    let mut data = serde_json::to_vec(value)?;
    if data.len() as u64 >= MAX_FRAME {
        return Err(invalid("frame too large"));
    }
    data.push(b'\n');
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
struct Job {
    id: u64,
    argv: Vec<String>,
    cwd: PathBuf,
    environment: Option<BTreeMap<String, String>>,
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
    child: Option<Child>,
    waiters: Vec<Reply>,
    cancel_at: Option<Instant>,
    recorder: Option<Recorder>,
    peak_rss: Option<u64>,
    evidence: BrokerEvidence,
    waiting: Option<(&'static str, Instant)>,
    unknown_blocker: Option<String>,
    tail_seen: Option<Instant>,
}
impl Job {
    fn refresh_identity(&mut self, policy: Option<&Policy>) -> bool {
        if self.evidence.automatic_key.is_none() && self.class.is_some() {
            return false;
        }
        if self.label == "unclassified" || !policy.is_some_and(|p| p.adaptive_memory) {
            return false;
        }
        let key = crate::planner::workload_key(
            &self.label,
            &self.argv,
            &self.cwd,
            self.environment.as_ref(),
        );
        let class = key.as_deref().and_then(|k| policy?.learned_class(k));
        let changed = self.class != class;
        self.class = class;
        self.evidence.automatic_key = key;
        changed
    }

    fn reservation_exceeded(&self, policy: &Policy) -> bool {
        self.resource == Resource::Gpu
            && self.child.is_some()
            && self
                .class
                .as_ref()
                .and_then(|c| policy.profiles.get(c))
                .zip(self.recorder.as_ref())
                .is_some_and(|(profile, recorder)| {
                    recorder.exceeds_reservation(
                        self.evidence
                            .declared_peak_mib
                            .unwrap_or(profile.peak_mib)
                            .min(profile.peak_mib),
                    )
                })
    }
    fn observe_tail(&mut self) {
        if self.evidence.tail_peak_mib.is_none() {
            return;
        }
        if self.tail_seen.is_none() {
            // The signal is an empty, private, per-job marker. Never read
            // its contents. Engines are trusted to honor the contract.
            if !fs::symlink_metadata(self.log_dir.join("memory-tail")).is_ok_and(|m| {
                m.is_file()
                    && m.len() == 0
                    && m.uid() == unsafe { libc::geteuid() }
                    && m.mode() & 0o077 == 0
            }) {
                return;
            }
            self.tail_seen = Some(Instant::now());
        }
        let Some(bytes) = self
            .recorder
            .as_ref()
            .and_then(|r| r.footprint_since(self.tail_seen.unwrap()))
        else {
            return;
        };
        self.evidence
            .observe_tail(bytes, self.started.map(|t| t.elapsed().as_millis() as u64));
    }
    fn tail_blocks(&self) -> bool {
        self.evidence.tail_violation
            || (self.evidence.tail_released_mib.is_some()
                && self
                    .recorder
                    .as_ref()
                    .and_then(|r| r.footprint_since(self.tail_seen.unwrap()))
                    .is_none())
    }
    fn close_wait(&mut self, now: Instant) {
        if let Some((reason, since)) = self.waiting.take() {
            let us = now.duration_since(since).as_micros().min(u64::MAX as u128) as u64;
            let value = self
                .evidence
                .queue_reason_us
                .entry(reason.into())
                .or_default();
            *value = value.saturating_add(us);
            if let Some(blocker) = self.unknown_blocker.take() {
                let map = &mut self.evidence.unknown_blocker_us;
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
        if self.waiting.is_some_and(|(old, _)| old == reason)
            && self.unknown_blocker.as_deref() == blocker
        {
            return;
        }
        self.close_wait(now);
        self.waiting = Some((reason, now));
        self.unknown_blocker = blocker.map(str::to_owned);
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
    fn finish(
        &mut self,
        state: State,
        code: u8,
        signal: Option<i32>,
        message: Option<String>,
        adaptation: Option<(&mut Policy, &mut RecoveryCohort)>,
    ) {
        self.close_wait(Instant::now());
        self.state = state;
        self.exit_code = Some(code);
        self.signal = signal;
        self.message = message;
        self.ended = Some(Instant::now());
        self.evidence.tail_release_remaining_ms = self
            .started
            .zip(self.ended)
            .zip(self.evidence.tail_release_elapsed_ms)
            .map(|((start, end), released)| {
                (end.duration_since(start).as_millis().min(u64::MAX as u128) as u64)
                    .saturating_sub(released)
            });
        if let Some(recorder) = self.recorder.take() {
            let state = match state {
                State::Succeeded => "succeeded",
                State::Cancelled => "cancelled",
                _ => "failed",
            };
            if let Err(e) = recorder.finish_broker_outcome(
                state,
                Some(code.into()),
                signal,
                self.peak_rss,
                &mut self.evidence,
                adaptation,
            ) {
                eprintln!("ai-runtime: could not finalize broker record: {e}");
            }
        }
        self.argv = Vec::new();
        self.cwd = PathBuf::new();
        self.environment = None;
        let value = ok(self.view());
        for waiter in std::mem::take(&mut self.waiters) {
            let _ = waiter.send(value.clone());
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
            if let Some(recorder) = &mut self.recorder {
                recorder.observe_child(child_id);
            }
            self.observe_tail();
            // Exactly one reaper owns these children. wait4 obtains per-child
            // usage, unlike cumulative RUSAGE_CHILDREN in a long-lived broker.
            let mut raw = 0;
            let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
            let pid = unsafe { libc::wait4(child_id as i32, &mut raw, libc::WNOHANG, &mut usage) };
            if pid == 0 {
                return Ok(());
            }
            if pid < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    return Ok(());
                }
                return Err(e);
            }
            let snapshot = sampler.sample();
            if self.resource == Resource::Gpu {
                host_risk.observe(snapshot, initial);
            }
            if let Some(recorder) = &mut self.recorder {
                recorder.observe_host(snapshot);
            }
            let status = std::process::ExitStatus::from_raw(raw);
            self.peak_rss = (usage.ru_maxrss > 0).then_some(usage.ru_maxrss as u64);
            if self.resource == Resource::Gpu && status.success() && self.state != State::Cancelling
            {
                let path = self.log_dir.join("metal-allocation.json");
                match crate::history::EngineAllocation::read(&path, child_id) {
                    Ok(report) => {
                        self.evidence.engine_allocation = Some(report);
                        self.evidence.engine_report_status = Some("accepted".into());
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(_) => self.evidence.engine_report_status = Some("invalid".into()),
                }
            }

            self.child = None;
            let signal = status.signal();
            let code = status.code().unwrap_or(128 + signal.unwrap_or(0)) as u8;
            self.finish(
                if self.state == State::Cancelling {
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
        if self.state == State::Queued {
            self.finish(State::Cancelled, 130, None, None, None);
        }
        if self.state == State::Running {
            if let Some(child) = &self.child {
                // The direct child is unreaped, so this process group cannot
                // have been reassigned to a different job.
                unsafe {
                    libc::kill(-(child.id() as i32), libc::SIGTERM);
                }
            }
            self.state = State::Cancelling;
            self.cancel_at = Some(Instant::now());
        }
    }
}
impl Drop for Job {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            if matches!(child.try_wait(), Ok(None)) {
                unsafe {
                    libc::kill(-(child.id() as i32), libc::SIGKILL);
                }
            }
            let _ = child.wait();
        }
    }
}

fn event(id: usize, filter: i16, fflags: u32) -> libc::kevent {
    libc::kevent {
        ident: id,
        filter,
        flags: libc::EV_ADD | libc::EV_ENABLE,
        fflags,
        data: 0,
        udata: std::ptr::null_mut(),
    }
}
fn register(fd: i32, event: libc::kevent) -> io::Result<()> {
    if unsafe { libc::kevent(fd, &event, 1, std::ptr::null_mut(), 0, std::ptr::null()) } < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
fn open_log(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}
fn launch(job: &mut Job, fd: i32, gpu_children: usize, sampler: &mut Sampler) -> io::Result<()> {
    job.close_wait(Instant::now());
    fs::DirBuilder::new().mode(0o700).create(&job.log_dir)?;
    let out = open_log(&job.log_dir.join("stdout.log"))?;
    let err = open_log(&job.log_dir.join("stderr.log"))?;
    let mut command = Command::new(&job.argv[0]);
    if let Some(environment) = job.environment.take() {
        command.env_clear().envs(environment);
        command.env_remove("AI_RUNTIME_GPU_LEASE_HELD");
        command.env_remove("AI_RUNTIME_COOPERATIVE");
    }
    ai_runtime::configure_engine(
        &mut command,
        job.resource == Resource::Gpu,
        job.resource == Resource::Cooperative,
    );
    if job.resource == Resource::Gpu {
        command.env(
            "AI_RUNTIME_METAL_REPORT",
            job.log_dir.join("metal-allocation.json"),
        );
    }
    if job.evidence.tail_peak_mib.is_some() {
        command.env(
            "AI_RUNTIME_MEMORY_TAIL_SIGNAL",
            job.log_dir.join("memory-tail"),
        );
    }
    if let Some(recorder) = &mut job.recorder {
        recorder.set_broker_evidence(job.evidence.clone());
    }
    if let Some(recorder) = &mut job.recorder
        && let Err(e) = recorder.start_broker(sampler.sample())
    {
        eprintln!("ai-runtime: could not start broker record: {e}");
    }
    let child = command
        .args(&job.argv[1..])
        .current_dir(&job.cwd)
        .stdin(Stdio::null())
        .stdout(out)
        .stderr(err)
        .process_group(0)
        .spawn()?;
    let pid = child.id();
    if let Some(recorder) = &mut job.recorder {
        recorder.observe_child(pid);
    }
    job.child = Some(child);
    job.started = Some(Instant::now());
    job.state = State::Running;
    if job.resource == Resource::Gpu {
        job.evidence.gpu_children_at_start = Some(gpu_children);
        job.evidence.peak_gpu_children = Some(gpu_children);
    }
    if let Err(e) = register(fd, event(pid as usize, libc::EVFILT_PROC, libc::NOTE_EXIT)) {
        // The periodic watchdog reaps through the same completion-feedback
        // path, including a child exiting during NOTE_EXIT registration.
        eprintln!(
            "ai-runtime: process notification unavailable for job {}: {e}",
            job.id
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
struct SignalGuard(Vec<(i32, libc::sigaction)>);
impl Drop for SignalGuard {
    fn drop(&mut self) {
        for (sig, action) in &self.0 {
            unsafe {
                libc::sigaction(*sig, action, std::ptr::null_mut());
            }
        }
    }
}
struct CountGuard(Arc<AtomicUsize>);
impl Drop for CountGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn serve(dir: &Path, policy_path: Option<&Path>) -> io::Result<()> {
    let mut policy_generation = 1u64;
    let singleton = GpuLease::open_named(dir, "broker.lock")?;
    if !singleton.acquire(true)? {
        return Err(io::Error::other("broker already running"));
    }
    let mut active_policy = policy_path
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
    let fd = unsafe { libc::kqueue() };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let queue = unsafe { OwnedFd::from_raw_fd(fd) };
    if unsafe { libc::fcntl(queue.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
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
    let mut signals = SignalGuard(Vec::new());
    for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        register(fd, event(sig as usize, libc::EVFILT_SIGNAL, 0))?;
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut old: libc::sigaction = unsafe { std::mem::zeroed() };
        action.sa_sigaction = noop as *const () as usize;
        unsafe {
            libc::sigemptyset(&mut action.sa_mask);
        }
        if unsafe { libc::sigaction(sig, &action, &mut old) } < 0 {
            return Err(io::Error::last_os_error());
        }
        signals.0.push((sig, old));
    }
    let (tx, rx) = mpsc::channel::<Envelope>();
    let connections = Arc::new(AtomicUsize::new(0));
    // On error, drop/reap children before releasing the GPU lease.
    let mut lease = None;
    let mut memory_at_group_start = None;
    let origin = Instant::now();
    let mut jobs = BTreeMap::<u64, Job>::new();
    let mut next = 1u64;
    let mut stopping = false;
    let mut shutdown_reply = None;
    let mut recovery_cohort = RecoveryCohort::default();
    let mut host_sampler = Sampler::new();
    let mut last_host_sample: Option<Instant> = None;
    let mut host_risk = HostRisk::default();
    loop {
        if jobs.values().any(|j| j.child.is_some()) {
            if last_host_sample.is_none_or(|t| t.elapsed() >= Duration::from_millis(200)) {
                let snapshot = host_sampler.sample();
                last_host_sample = Some(Instant::now());
                if jobs
                    .values()
                    .any(|j| j.resource == Resource::Gpu && j.child.is_some())
                {
                    host_risk.observe(snapshot, memory_at_group_start);
                }
                for job in jobs.values_mut().filter(|j| j.child.is_some()) {
                    if let Some(recorder) = &mut job.recorder {
                        recorder.observe_host(snapshot);
                    }
                }
            }
        } else {
            last_host_sample = None;
            host_sampler.reset_cpu_baseline();
        }
        for job in jobs.values_mut() {
            job.reap(
                active_policy
                    .as_mut()
                    .filter(|p| p.adaptive_memory)
                    .map(|p| (p, &mut recovery_cohort)),
                &mut host_sampler,
                &mut host_risk,
                memory_at_group_start,
            )?;
            if job.state == State::Cancelling
                && job
                    .cancel_at
                    .is_some_and(|t| t.elapsed() >= Duration::from_secs(2))
                && let Some(child) = &job.child
            {
                unsafe {
                    libc::kill(-(child.id() as i32), libc::SIGKILL);
                }
            }
        }
        if !jobs
            .values()
            .any(|j| j.resource == Resource::Gpu && j.child.is_some())
        {
            lease = None;
            recovery_cohort = RecoveryCohort::default();
            host_risk = HostRisk::default();
            if let Some(p) = active_policy.as_mut() {
                p.drain_after_risk = false;
            }
        }
        for Envelope { request, reply } in rx.try_iter() {
            let policy = active_policy.as_ref();
            let value = match request {
                Request::Submit {
                    argv,
                    cwd,
                    resource,
                    priority,
                    class,
                    record,
                    environment,
                } => {
                    if stopping {
                        error("broker stopping")
                    } else if argv.is_empty()
                        || argv[0].is_empty()
                        || argv.iter().any(|a| a.contains('\0'))
                        || !cwd.is_absolute()
                        || priority > 9
                        || environment.as_ref().is_some_and(|vars| {
                            vars.iter().any(|(k, v)| {
                                k.is_empty() || k.contains(['=', '\0']) || v.contains('\0')
                            })
                        })
                    {
                        error("invalid job")
                    } else if record.as_ref().is_some_and(|r| !valid_label(r)) {
                        error("invalid record label")
                    } else if class.as_ref().is_some_and(|c| {
                        resource != Resource::Gpu
                            || policy.is_none_or(|p| {
                                !p.profiles.contains_key(c) || p.automatic.contains_key(c)
                            })
                    }) {
                        error("unknown GPU class or missing policy")
                    } else {
                        if jobs.len() >= MAX_JOBS
                            && let Some(id) = jobs
                                .iter()
                                .find(|(_, j)| j.state.terminal())
                                .map(|(&id, _)| id)
                        {
                            jobs.remove(&id);
                        }
                        if jobs.len() >= MAX_JOBS {
                            error("queue full")
                        } else {
                            // Explicit policy profiles override automatic learning.
                            // Unobserved configurations start with solo observation.
                            let class = class.or_else(|| {
                                if resource != Resource::Gpu {
                                    return None;
                                }
                                record
                                    .as_ref()
                                    .filter(|label| {
                                        policy.is_some_and(|p| {
                                            p.profiles.contains_key(*label)
                                                && !p.automatic.contains_key(*label)
                                        })
                                    })
                                    .cloned()
                            });
                            let automatic_key = if resource == Resource::Gpu
                                && class.is_none()
                                && policy.is_some_and(|p| p.adaptive_memory)
                            {
                                record.as_deref().and_then(|label| {
                                    crate::planner::workload_key(
                                        label,
                                        &argv,
                                        &cwd,
                                        environment.as_ref(),
                                    )
                                })
                            } else {
                                None
                            };
                            let class = class.or_else(|| {
                                automatic_key
                                    .as_deref()
                                    .and_then(|key| policy?.learned_class(key))
                            });
                            let id = next;
                            next += 1;
                            let label = record
                                .as_deref()
                                .or(class.as_deref().filter(|c| valid_label(c)))
                                .unwrap_or("unclassified");
                            let label = label.to_owned();
                            let recorder = match Recorder::with_source(
                                dir,
                                &label,
                                resource.label(),
                                "broker",
                            ) {
                                Ok(r) => r,
                                Err(e) => {
                                    let _ = reply.send(error(e));
                                    continue;
                                }
                            };
                            let submitted = Instant::now();
                            let job = Job {
                                id,
                                argv,
                                cwd,
                                environment,
                                resource,
                                priority,
                                class,
                                label,
                                state: State::Queued,
                                origin,
                                submitted,
                                started: None,
                                ended: None,
                                exit_code: None,
                                signal: None,
                                message: None,
                                log_dir: session.join(id.to_string()),
                                child: None,
                                waiters: Vec::new(),
                                cancel_at: None,
                                recorder: Some(recorder),
                                peak_rss: None,
                                evidence: BrokerEvidence {
                                    automatic_key,
                                    ..Default::default()
                                },
                                waiting: Some(("scheduling", submitted)),
                                tail_seen: None,
                                unknown_blocker: None,
                            };
                            let view = job.view();
                            jobs.insert(id, job);
                            ok(view)
                        }
                    }
                }
                Request::Jobs => ok(json!(jobs.values().map(Job::view).collect::<Vec<_>>())),
                Request::Job { id } => jobs
                    .get(&id)
                    .map(|j| ok(j.view()))
                    .unwrap_or_else(|| error("unknown job")),
                Request::Wait { id } => {
                    for job in jobs.values_mut() {
                        job.waiters
                            .retain(|r| !r.disconnected.load(Ordering::Relaxed));
                    }
                    let wait_count = jobs.values().map(|j| j.waiters.len()).sum::<usize>();
                    match jobs.get_mut(&id) {
                        Some(j) if j.state.terminal() => ok(j.view()),
                        Some(j) if wait_count < 48 => {
                            j.waiters.push(reply);
                            continue;
                        }
                        Some(_) => error("too many outstanding waits"),
                        None => error("unknown job"),
                    }
                }
                Request::Cancel { id } => match jobs.get_mut(&id) {
                    Some(j) => {
                        j.cancel();
                        ok(j.view())
                    }
                    None => error("unknown job"),
                },
                Request::Policy => ok(match policy {
                    Some(p) => {
                        json!({"policy_generation":policy_generation,"adaptive_memory":p.adaptive_memory,
                        "drain_after_risk":p.drain_after_risk,"checkpoint_error":p.checkpoint_error,"observed_host_risk":host_risk.reason(),"max_gpu_jobs":p.max_gpu_jobs,
                        "memory_budget_mib":p.memory_budget_mib,"reserve_free_mib":p.reserve_free_mib,"cache_credit_pct":p.cache_credit_pct,"profiles":p.profiles,"automatic":p.automatic})
                    }
                    None => Value::Null,
                }),
                Request::Reload => {
                    if stopping || jobs.values().any(|j| !j.state.terminal()) {
                        error("reload requires an idle broker")
                    } else if let Some(path) = policy_path {
                        match active_policy
                            .as_mut()
                            .filter(|p| p.checkpoint_error)
                            .map_or(Ok(()), Policy::save_checkpoint)
                            .and_then(|_| Policy::load_for_broker(path, dir))
                        {
                            Ok(next) => {
                                policy_generation = policy_generation.saturating_add(1);
                                let result = ok(
                                    json!({"reloaded":true,"policy_generation":policy_generation,
                                    "max_gpu_jobs":next.max_gpu_jobs,"memory_budget_mib":next.memory_budget_mib,
                                    "live_reservation_credit_pct":next.live_reservation_credit_pct}),
                                );
                                active_policy = Some(next);
                                memory_at_group_start = None;
                                result
                            }
                            Err(e) => error(e),
                        }
                    } else {
                        error("broker started without --policy")
                    }
                }
                Request::Shutdown => {
                    if jobs.values().any(|j| !j.state.terminal()) {
                        error("jobs outstanding; cancel or wait first")
                    } else if stopping {
                        error("broker stopping")
                    } else if let Err(e) = active_policy
                        .as_mut()
                        .filter(|p| p.checkpoint_error)
                        .map_or(Ok(()), Policy::save_checkpoint)
                    {
                        error(format!("adaptive checkpoint not saved: {e}"))
                    } else {
                        stopping = true;
                        shutdown_reply = Some(reply);
                        continue;
                    }
                }
            };
            let _ = reply.send(value);
        }
        if stopping && jobs.values().all(|j| j.state.terminal()) {
            if let Some(reply) = shutdown_reply.take() {
                let _ = reply.send(ok(json!({"stopped":true})));
            }
            // Let the connection thread flush the acknowledgement before exit.
            let deadline = Instant::now() + Duration::from_millis(200);
            while connections.load(Ordering::Relaxed) > 0 && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            return Ok(());
        }
        let policy = active_policy.as_ref();
        // A completion can promote jobs that were already queued.
        for j in jobs.values_mut().filter(|j| j.state == State::Queued) {
            if let Some(key) = j.evidence.automatic_key.as_deref() {
                j.class = policy.and_then(|p| p.learned_class(key));
            }
        }
        let mut blocked = false;
        if !stopping {
            for resource in [Resource::Gpu, Resource::Cpu] {
                let limit = if resource == Resource::Gpu {
                    policy.map_or(1, |p| p.max_gpu_jobs)
                } else {
                    2
                };
                let mut running = jobs
                    .values()
                    .filter(|j| {
                        j.child.is_some()
                            && if resource == Resource::Gpu {
                                j.resource == Resource::Gpu
                            } else {
                                j.resource != Resource::Gpu
                            }
                    })
                    .count();
                loop {
                    let selection_time = Instant::now();
                    let candidate = jobs
                        .values()
                        .filter(|j| {
                            j.state == State::Queued
                                && if resource == Resource::Gpu {
                                    j.resource == Resource::Gpu
                                } else {
                                    j.resource != Resource::Gpu
                                }
                        })
                        .max_by(|a, b| {
                            // Evaluate both jobs at the same instant. Keep priority
                            // and aging ahead of any predicted service time.
                            let now = selection_time;
                            let estimate = |j: &Job| {
                                if resource == Resource::Gpu {
                                    policy.map_or(f64::INFINITY, |p| {
                                        p.queue_estimate_ms(j.class.as_deref())
                                    })
                                } else {
                                    f64::INFINITY
                                }
                            };
                            queue_rank(a, now)
                                .cmp(&queue_rank(b, now))
                                .then_with(|| estimate(b).total_cmp(&estimate(a)))
                                .then_with(|| b.id.cmp(&a.id))
                        })
                        .map(|j| j.id);
                    let Some(mut id) = candidate else {
                        break;
                    };
                    if running >= limit {
                        mark_waiting(&mut jobs, resource, id, "slot_limit", true);
                        break;
                    }
                    if jobs.values().any(|j| j.child.is_some()) {
                        let pressure = crate::telemetry::memory_pressure_raw();
                        if resource == Resource::Gpu && running > 0 {
                            host_risk.observe_pressure(pressure);
                        }
                        if pressure != Some(1) {
                            mark_waiting(
                                &mut jobs,
                                resource,
                                id,
                                "memory_pressure_or_missing",
                                true,
                            );
                            break;
                        }
                    }
                    // Only the candidate being considered for admission needs
                    // filesystem revalidation; no repeated stats on the queue.
                    if resource == Resource::Gpu
                        && jobs.get_mut(&id).unwrap().refresh_identity(policy)
                    {
                        continue;
                    }
                    let mut allocated_credit = None;
                    let mut released_mib = 0u64;
                    let mut tail_counterfactual_block = None;
                    if resource == Resource::Gpu && running > 0 {
                        if let Some(reason) = host_risk.reason() {
                            mark_waiting(&mut jobs, resource, id, reason, true);
                            break;
                        }
                        if policy.is_some_and(|p| p.checkpoint_error) {
                            mark_waiting(
                                &mut jobs,
                                resource,
                                id,
                                "adaptive_checkpoint_error",
                                true,
                            );
                            break;
                        }
                        if policy.is_some_and(|p| p.drain_after_risk) {
                            mark_waiting(&mut jobs, resource, id, "adaptive_cohort_drain", true);
                            break;
                        }

                        if jobs.values().any(|j| {
                            j.resource == Resource::Gpu && j.child.is_some() && j.tail_blocks()
                        }) {
                            mark_waiting(
                                &mut jobs,
                                resource,
                                id,
                                "tail_reservation_unverified",
                                true,
                            );
                            break;
                        }
                        if policy.is_some_and(|p| jobs.values().any(|j| j.reservation_exceeded(p)))
                        {
                            mark_waiting(
                                &mut jobs,
                                resource,
                                id,
                                "observed_reservation_exceeded",
                                true,
                            );
                            break;
                        }
                        if policy.is_some_and(|p| parallel_overrun(&mut jobs, p, Instant::now())) {
                            mark_waiting(&mut jobs, resource, id, "parallel_overrun", true);
                            break;
                        }
                        let running_classes: Option<Vec<&str>> = jobs
                            .values()
                            .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
                            .map(|j| j.class.as_deref())
                            .collect();
                        let mut backfill = BackfillSearch::default();
                        let reason = match (running_classes, policy) {
                            (Some(mut classes), Some(p)) => {
                                let current =
                                    if p.admission == crate::planner::Admission::MemoryFirst {
                                        crate::telemetry::memory_headroom()
                                    } else {
                                        None
                                    };
                                host_risk.observe_headroom(current, memory_at_group_start);
                                if let Some(reason) = host_risk.reason() {
                                    mark_waiting(&mut jobs, resource, id, reason, true);
                                    break;
                                }
                                released_mib = jobs
                                    .values()
                                    .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
                                    .filter_map(|j| j.evidence.tail_released_mib)
                                    .fold(0u64, u64::saturating_add);
                                let credit = if p.live_reservation_credit_pct > 0 {
                                    let credit = jobs
                                        .values()
                                        .filter(|j| {
                                            j.resource == Resource::Gpu
                                                && j.child.is_some()
                                                && j.evidence.tail_released_mib.is_none()
                                        })
                                        .map(|j| {
                                            p.allocation_credit_mib(
                                                j.class.as_deref().unwrap_or(""),
                                                j.recorder
                                                    .as_ref()
                                                    .map_or(0, Recorder::fresh_footprint_mib),
                                            )
                                        })
                                        .fold(0u64, u64::saturating_add);
                                    allocated_credit = Some(credit);
                                    credit
                                } else {
                                    0
                                };
                                let block = if let Some(class) = jobs[&id].class.as_deref() {
                                    classes.push(class);
                                    let block = p.admission_block(
                                        &classes,
                                        memory_at_group_start,
                                        current,
                                        credit,
                                        released_mib,
                                    );
                                    classes.pop();
                                    block
                                } else {
                                    Some("unknown_class".into())
                                };
                                if let Some(ref block) = block {
                                    backfill = backfill_candidate(
                                        &jobs,
                                        id,
                                        p,
                                        selection_time,
                                        &classes,
                                        (memory_at_group_start, current, credit, released_mib),
                                        block.reason,
                                    );
                                }
                                // Same candidate, headroom and allocation credit.
                                // Only run this diagnostic when a release exists and
                                // the candidate actually passed admission.
                                if released_mib > 0 {
                                    let admitted = if block.is_none() {
                                        Some(id)
                                    } else {
                                        backfill.selected.as_ref().map(|(id, _)| *id)
                                    };
                                    if let Some(class) =
                                        admitted.and_then(|id| jobs[&id].class.as_deref())
                                    {
                                        classes.push(class);
                                        tail_counterfactual_block = p
                                            .admission_block(
                                                &classes,
                                                memory_at_group_start,
                                                current,
                                                credit,
                                                0,
                                            )
                                            .map(|b| b.reason);
                                    }
                                }
                                block
                            }
                            _ => Some("unknown_class".into()),
                        };
                        if let Some(block) = reason {
                            if let Some(gap) = block.shortfall {
                                let slot = jobs
                                    .get_mut(&id)
                                    .unwrap()
                                    .evidence
                                    .admission_shortfalls
                                    .entry(block.reason.into())
                                    .or_insert(gap);
                                if gap.deficit_mib() > slot.deficit_mib() {
                                    *slot = gap;
                                }
                            }
                            mark_waiting(&mut jobs, resource, id, block.reason, false);
                            for vetoed in backfill.cache_vetoes {
                                jobs.get_mut(&vetoed)
                                    .unwrap()
                                    .evidence
                                    .backfill_cache_vetoed = true;
                            }
                            if let Some((next, evidence)) = backfill.selected {
                                let job = jobs.get_mut(&next).unwrap();
                                if job.refresh_identity(policy) {
                                    continue;
                                }

                                jobs.get_mut(&id).unwrap().evidence.bypassed_by_jobs += 1;
                                jobs.get_mut(&next).unwrap().evidence.backfilled = Some(evidence);
                                id = next;
                            } else {
                                break;
                            }
                        }
                    }
                    if resource == Resource::Gpu && lease.is_none() {
                        let candidate = GpuLease::open(dir)?;
                        if !candidate.acquire(true)? {
                            blocked = true;
                            mark_waiting(&mut jobs, resource, id, "external_lease", true);
                            break;
                        }
                        lease = Some(candidate);
                    }
                    if resource == Resource::Gpu && running == 0 {
                        host_risk = HostRisk::default();
                        memory_at_group_start = policy
                            .filter(|p| p.admission == crate::planner::Admission::MemoryFirst)
                            .and_then(|_| crate::telemetry::memory_headroom());
                    }
                    let job = jobs.get_mut(&id).unwrap();
                    if resource == Resource::Gpu {
                        job.evidence.policy_generation = policy.map(|_| policy_generation);
                        job.evidence.live_reservation_credit_mib = allocated_credit;
                        job.evidence.class = job.class.as_ref().filter(|c| valid_label(c)).cloned();
                        job.evidence.declared_peak_mib = policy
                            .and_then(|p| p.profiles.get(job.evidence.class.as_deref()?))
                            .map(|profile| profile.peak_mib);
                        job.evidence.tail_peak_mib = policy
                            .and_then(|p| p.profiles.get(job.evidence.class.as_deref()?))
                            .and_then(|p| p.tail_peak_mib);
                        job.evidence.released_reservation_mib_at_start =
                            (released_mib > 0).then_some(released_mib);
                        job.evidence.tail_release_counterfactual_block =
                            tail_counterfactual_block.map(str::to_owned);
                        job.evidence.cache_at_start = policy
                            .and_then(|p| p.profiles.get(job.evidence.class.as_deref()?))
                            .filter(|p| !p.cache_files.is_empty())
                            .map(|p| crate::cache::probe(&p.cache_files));
                    }
                    if let Err(e) = launch(job, fd, running + 1, &mut host_sampler) {
                        if let Some(mut child) = job.child.take() {
                            if matches!(child.try_wait(), Ok(None)) {
                                unsafe {
                                    libc::kill(-(child.id() as i32), libc::SIGKILL);
                                }
                            }
                            let _ = child.wait();
                        }
                        job.finish(
                            State::Failed,
                            if e.kind() == io::ErrorKind::NotFound {
                                127
                            } else {
                                126
                            },
                            None,
                            Some(e.to_string()),
                            None,
                        );
                    }
                    if job.child.is_some() {
                        running += 1;
                        if resource == Resource::Gpu {
                            if policy.is_some_and(|p| p.adaptive_memory) {
                                recovery_cohort.start(
                                    job.recorder.as_ref().and(job.class.as_deref()),
                                    job.started.unwrap_or_else(Instant::now),
                                );
                                recovery_cohort.set_initial_gpu(
                                    job.recorder.as_ref().and_then(Recorder::start_gpu_pct),
                                );
                                job.evidence.occupancy_stamp = recovery_cohort.stamp();
                            }
                            for active in jobs
                                .values_mut()
                                .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
                            {
                                active.evidence.peak_gpu_children = Some(
                                    active.evidence.peak_gpu_children.unwrap_or(0).max(running),
                                );
                            }
                        }
                    }
                    // Re-evaluate the next candidate in this same scheduling pass.
                }
            }
        }
        if !jobs
            .values()
            .any(|j| j.resource == Resource::Gpu && j.child.is_some())
        {
            lease = None;
        }
        let retry = blocked || jobs.values().any(|j| j.state == State::Cancelling);
        let active = jobs.values().any(|j| j.child.is_some());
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
        let has_children = jobs.values().any(|j| j.child.is_some());
        let mut events: [libc::kevent; 32] = unsafe { std::mem::zeroed() };
        let count = unsafe {
            libc::kevent(
                fd,
                std::ptr::null(),
                0,
                events.as_mut_ptr(),
                events.len() as i32,
                if retry || has_children {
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
                stopping = true;
                for job in jobs.values_mut() {
                    job.cancel();
                }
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
                        let response = match read_frame::<Request>(&stream) {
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
                        let _ = send_frame(&mut stream, &response);
                    });
                }
            }
        }
    }
}
