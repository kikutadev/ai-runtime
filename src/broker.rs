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
use admission::{AdmissionGrant, HostRisk, Selection, mark_waiting, select_next};
mod runtime;
use runtime::Runtime;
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
        let has_children = runtime.has_children();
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
