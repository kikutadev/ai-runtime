//! Local, foreground broker. Kernel events drive admission and child reaping.
use crate::{
    GpuLease,
    history::{BackfillEvidence, BrokerEvidence, Recorder, valid_label},
    planner::{Policy, RecoveryCohort},
    state_dir,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering},
    mpsc,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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
fn request_stream(request: &Request) -> io::Result<UnixStream> {
    let mut stream = UnixStream::connect(state_dir()?.join(SOCKET))?;
    if !same_user(&stream) {
        return Err(invalid("unexpected broker user"));
    }
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    if !matches!(request, Request::Wait { .. }) {
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    }
    send_frame(&mut stream, request)?;
    Ok(stream)
}
fn response(stream: &UnixStream) -> io::Result<Value> {
    let response: Value = read_frame(stream)?;
    if response["ok"] == true {
        Ok(response["result"].clone())
    } else {
        Err(io::Error::other(
            response["error"].as_str().unwrap_or("broker error"),
        ))
    }
}
fn client(request: Request) -> io::Result<Value> {
    response(&request_stream(&request)?)
}

pub fn command(action: &str, args: Vec<std::ffi::OsString>) -> io::Result<u8> {
    let args: Vec<String> = args
        .into_iter()
        .map(|s| {
            s.into_string()
                .map_err(|_| invalid("broker arguments must be UTF-8"))
        })
        .collect::<Result<_, _>>()?;
    if action == "serve" {
        let policy_path = match args.as_slice() {
            [] => None,
            [flag, path] if flag == "--policy" => Some(Path::new(path)),
            _ => return Err(invalid("serve [--policy PROFILE.json]")),
        };
        serve(&state_dir()?, policy_path)?;
        return Ok(0);
    }
    let id = || -> io::Result<u64> {
        if args.len() != 1 {
            return Err(invalid("expected job ID"));
        }
        args[0].parse().map_err(|_| invalid("invalid job ID"))
    };
    let synchronous = matches!(action, "run" | "dispatch");
    let request = match action {
        "submit" | "run" | "dispatch" => {
            let mut resource = Resource::Gpu;
            let mut priority = 0;
            let mut class = None;
            let mut record = None;
            let mut iter = args.into_iter();
            let argv = loop {
                match iter.next().as_deref() {
                    Some("--resource") => {
                        resource = match iter.next().as_deref() {
                            Some("gpu") => Resource::Gpu,
                            Some("cpu") => Resource::Cpu,
                            Some("cooperative") => Resource::Cooperative,
                            _ => return Err(invalid("expected gpu, cpu or cooperative")),
                        }
                    }
                    Some("--priority") => {
                        priority = iter
                            .next()
                            .and_then(|s| s.parse().ok())
                            .filter(|&v| v <= 9)
                            .ok_or_else(|| invalid("priority must be 0..9"))?
                    }
                    Some("--class") => {
                        class = Some(iter.next().ok_or_else(|| invalid("missing class"))?)
                    }
                    Some("--record") => {
                        record = Some(iter.next().ok_or_else(|| invalid("missing record label"))?)
                    }
                    Some("--") => break iter.collect(),
                    _ => {
                        return Err(invalid(
                            "submit [--resource gpu|cpu|cooperative] [--priority 0..9] [--class CLASS] [--record LABEL] -- COMMAND [ARGS...]",
                        ));
                    }
                }
            };
            let environment = if synchronous {
                if std::env::var_os("AI_RUNTIME_GPU_LEASE_HELD").as_deref()
                    == Some(std::ffi::OsStr::new("1"))
                {
                    return Err(invalid("run cannot submit inside a GPU lease"));
                }
                let vars = std::env::vars_os()
                    .map(|(k, v)| {
                        Ok((
                            k.into_string()
                                .map_err(|_| invalid("non-UTF-8 environment key"))?,
                            v.into_string()
                                .map_err(|_| invalid("non-UTF-8 environment value"))?,
                        ))
                    })
                    .collect::<io::Result<BTreeMap<_, _>>>()?;
                Some(vars)
            } else {
                None
            };
            Request::Submit {
                argv,
                cwd: std::env::current_dir()?,
                resource,
                priority,
                class,
                record,
                environment,
            }
        }
        "jobs" if args.is_empty() => Request::Jobs,
        "job" => Request::Job { id: id()? },
        "wait" => Request::Wait { id: id()? },
        "cancel" => Request::Cancel { id: id()? },
        "reload" if args.is_empty() => Request::Reload,
        "policy" if args.is_empty() => Request::Policy,
        "shutdown" if args.is_empty() => Request::Shutdown,
        _ => return Err(invalid("invalid broker command")),
    };
    if synchronous {
        return dispatch(request);
    }
    let result = client(request)?;
    println!("{}", serde_json::to_string(&result)?);
    if action == "wait" {
        Ok(if result["state"] == "cancelled" {
            130
        } else {
            result["exit_code"].as_u64().unwrap_or(1).min(255) as u8
        })
    } else {
        Ok(0)
    }
}

// The synchronous client preserves caller environment and exit status,
// and follows the private logs while waiting for completion.
static DISPATCH_SIGNAL: AtomicI32 = AtomicI32::new(0);
extern "C" fn dispatch_signal(sig: i32) {
    DISPATCH_SIGNAL.store(sig, Ordering::Relaxed);
}
fn terminal_row(row: &Value) -> bool {
    matches!(
        row["state"].as_str(),
        Some("succeeded" | "failed" | "cancelled")
    )
}
struct OutputTail {
    path: Option<PathBuf>,
    file: Option<File>,
}
impl OutputTail {
    fn new(path: Option<&str>) -> Self {
        Self {
            path: path.map(PathBuf::from),
            file: None,
        }
    }
    fn drain(&mut self, dest: &mut impl Write, finished: bool, started: bool) -> io::Result<()> {
        if self.file.is_none() {
            let Some(path) = &self.path else {
                return Ok(());
            };
            match File::open(path) {
                Ok(file) => self.file = Some(file),
                Err(e) if e.kind() == io::ErrorKind::NotFound && (!finished || !started) => {
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
        }
        let file = self.file.as_mut().unwrap();
        if finished {
            io::copy(file, dest)?;
        } else {
            io::copy(&mut file.take(64 * 1024), dest)?;
        }
        dest.flush()
    }
}
fn dispatch(request: Request) -> io::Result<u8> {
    let mut signals = SignalGuard(Vec::new());
    for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut old: libc::sigaction = unsafe { std::mem::zeroed() };
        action.sa_sigaction = dispatch_signal as *const () as usize;
        action.sa_flags = libc::SA_RESTART;
        unsafe { libc::sigemptyset(&mut action.sa_mask) };
        if unsafe { libc::sigaction(sig, &action, &mut old) } < 0 {
            return Err(io::Error::last_os_error());
        }
        signals.0.push((sig, old));
    }
    // Never retry a submission after an ambiguous transport error.
    let mut row = client(request)?;
    let id = row["id"]
        .as_u64()
        .ok_or_else(|| invalid("missing job id"))?;
    let mut stdout = OutputTail::new(row["stdout"].as_str());
    let mut stderr = OutputTail::new(row["stderr"].as_str());
    let mut output_error = None;
    if !terminal_row(&row) {
        let mut cancelled = false;
        // One pending Wait instead of repeatedly asking the broker for Job.
        // Poll only this local FD so signals can still request cancellation.
        // The broker's wait capacity is bounded; retain a polling fallback
        // for saturation without ever resubmitting the command.
        let stream = request_stream(&Request::Wait { id })?;
        loop {
            if output_error.is_none() {
                output_error = stdout
                    .drain(&mut io::stdout().lock(), false, false)
                    .and_then(|_| stderr.drain(&mut io::stderr().lock(), false, false))
                    .err();
            }
            if !cancelled
                && (DISPATCH_SIGNAL.load(Ordering::Relaxed) != 0 || output_error.is_some())
            {
                client(Request::Cancel { id })?;
                cancelled = true;
            }
            let mut fd = libc::pollfd {
                fd: stream.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let ready = unsafe { libc::poll(&mut fd, 1, 200) };
            if ready < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(io::Error::other(format!("dispatch poll: {e}")));
            }
            if ready == 0 {
                continue;
            }
            match response(&stream) {
                Ok(result) => {
                    row = result;
                    break;
                }
                Err(e) if e.to_string() == "too many outstanding waits" => {
                    drop(stream);
                    loop {
                        if output_error.is_none() {
                            output_error = stdout
                                .drain(&mut io::stdout().lock(), false, false)
                                .and_then(|_| stderr.drain(&mut io::stderr().lock(), false, false))
                                .err();
                        }
                        if !cancelled
                            && (DISPATCH_SIGNAL.load(Ordering::Relaxed) != 0
                                || output_error.is_some())
                        {
                            client(Request::Cancel { id })?;
                            cancelled = true;
                        }
                        row = client(Request::Job { id })?;
                        if terminal_row(&row) {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(200));
                    }
                    break;
                }
                Err(e) => return Err(e),
            }
        }
    }
    if let Some(error) = output_error {
        return Err(error);
    }
    let started = !row["started_us"].is_null();
    stdout.drain(&mut io::stdout().lock(), true, started)?;
    stderr.drain(&mut io::stderr().lock(), true, started)?;
    if let Some(message) = row["error"].as_str() {
        eprintln!("ai-runtime: {message}");
    }
    Ok(if row["state"] == "cancelled" {
        130
    } else {
        row["exit_code"].as_u64().unwrap_or(1).min(255) as u8
    })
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
}
impl Job {
    fn reservation_exceeded(&self, policy: &Policy) -> bool {
        self.resource == Resource::Gpu
            && self.child.is_some()
            && self
                .class
                .as_ref()
                .and_then(|c| policy.profiles.get(c))
                .zip(self.recorder.as_ref())
                .is_some_and(|(profile, recorder)| recorder.exceeds_reservation(profile.peak_mib))
    }
    fn close_wait(&mut self, now: Instant) {
        if let Some((reason, since)) = self.waiting.take() {
            let value = self
                .evidence
                .queue_reason_us
                .entry(reason.into())
                .or_default();
            *value = value
                .saturating_add(now.duration_since(since).as_micros().min(u64::MAX as u128) as u64);
        }
    }
    fn wait_for(&mut self, reason: &'static str, now: Instant) {
        if self.waiting.is_some_and(|(old, _)| old == reason) {
            return;
        }
        self.close_wait(now);
        self.waiting = Some((reason, now));
    }
    fn view(&self) -> Value {
        let now = Instant::now();
        json!({"id":self.id,"resource":self.resource,"priority":self.priority,"class":self.class,"state":self.state,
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
    fn reap(&mut self, adaptation: Option<(&mut Policy, &mut RecoveryCohort)>) -> io::Result<()> {
        if let Some(child) = &self.child {
            if let Some(recorder) = &mut self.recorder {
                recorder.observe_child(child.id());
            }
            // Exactly one reaper owns these children. wait4 obtains per-child
            // usage, unlike cumulative RUSAGE_CHILDREN in a long-lived broker.
            let mut raw = 0;
            let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
            let pid =
                unsafe { libc::wait4(child.id() as i32, &mut raw, libc::WNOHANG, &mut usage) };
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
            let status = std::process::ExitStatus::from_raw(raw);
            self.peak_rss = (usage.ru_maxrss > 0).then_some(usage.ru_maxrss as u64);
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
fn launch(job: &mut Job, fd: i32, gpu_children: usize) -> io::Result<()> {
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
    if let Some(recorder) = &mut job.recorder {
        recorder.set_broker_evidence(job.evidence.clone());
    }
    if let Some(recorder) = &mut job.recorder
        && let Err(e) = recorder.start()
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

// Backfill is an opportunistic estimate, not a deadline reservation.
// Keep the search bounded, and never bypass a higher-priority or aged head.
fn backfill_candidate(
    jobs: &BTreeMap<u64, Job>,
    head: u64,
    policy: &Policy,
    now: Instant,
    running_classes: &[&str],
    memory: (
        Option<crate::planner::MemoryHeadroom>,
        Option<crate::planner::MemoryHeadroom>,
        u64,
    ),
    reason: &'static str,
) -> Option<(u64, BackfillEvidence)> {
    let h = &jobs[&head];
    if policy.backfill_max_jobs == 0
        || h.evidence.bypassed_by_jobs >= u64::from(policy.backfill_max_jobs)
        || now.duration_since(h.submitted) >= Duration::from_secs(5)
        || !matches!(
            reason,
            "unknown_class"
                | "profile_cohort_limit"
                | "memory_budget"
                | "measured_interference"
                | "measured_throughput_saturation"
                | "cohort_headroom"
                | "live_headroom"
                | "outstanding_reservation"
        )
    {
        return None;
    }
    let mut window = f64::INFINITY;
    for j in jobs
        .values()
        .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
    {
        if j.state != State::Running || j.evidence.backfilled.is_some() {
            return None;
        }
        let profile = policy.profiles.get(j.class.as_deref()?)?;
        let elapsed = now.duration_since(j.started?).as_secs_f64() * 1000.0;
        window = window.min(profile.solo_ms - elapsed);
    }
    if !window.is_finite() || window <= 0.0 {
        return None;
    }
    let rank = |j: &Job| u64::from(j.priority) + now.duration_since(j.submitted).as_secs() / 5;
    // IDs follow submission order. Rank equality avoids jumping aged jobs.
    for j in jobs
        .values()
        .filter(|j| {
            j.id != head
                && j.state == State::Queued
                && j.resource == Resource::Gpu
                && j.priority == h.priority
                && rank(j) == rank(h)
        })
        .take(16)
    {
        let Some(class) = j.class.as_deref() else {
            continue;
        };
        let Some(p) = policy.profiles.get(class) else {
            continue;
        };
        let cost = p.solo_ms * 1.5 + 250.0;
        if cost > window || cost > 5000.0 {
            continue;
        }
        let mut classes = running_classes.to_vec();
        classes.push(class);
        if policy
            .admission_block(&classes, memory.0, memory.1, memory.2)
            .is_none()
        {
            return Some((
                j.id,
                BackfillEvidence {
                    blocked_reason: reason.into(),
                    estimated_window_ms: window.floor() as u64,
                    estimated_cost_ms: cost.ceil() as u64,
                },
            ));
        }
    }
    None
}

fn mark_waiting(
    jobs: &mut BTreeMap<u64, Job>,
    resource: Resource,
    head: u64,
    reason: &'static str,
    shared: bool,
) {
    let now = Instant::now();
    for job in jobs.values_mut().filter(|j| {
        j.state == State::Queued && (j.resource == Resource::Gpu) == (resource == Resource::Gpu)
    }) {
        job.wait_for(
            if shared || job.id == head {
                reason
            } else {
                "behind_head"
            },
            now,
        );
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
    loop {
        for job in jobs.values_mut() {
            job.reap(
                active_policy
                    .as_mut()
                    .filter(|p| p.adaptive_memory)
                    .map(|p| (p, &mut recovery_cohort)),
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
                            || policy.is_none_or(|p| !p.profiles.contains_key(c))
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
                            // Exact label match only; unknown configurations remain
                            // unclassified in the same queue and execute alone.
                            let class = class.or_else(|| {
                                if resource != Resource::Gpu {
                                    return None;
                                }
                                record
                                    .as_ref()
                                    .filter(|label| {
                                        policy.is_some_and(|p| p.profiles.contains_key(*label))
                                    })
                                    .cloned()
                            });
                            let id = next;
                            next += 1;
                            let label = record
                                .as_deref()
                                .or(class.as_deref().filter(|c| valid_label(c)))
                                .unwrap_or("unclassified");
                            let recorder =
                                match Recorder::with_source(dir, label, resource.label(), "broker")
                                {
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
                                evidence: BrokerEvidence::default(),
                                waiting: Some(("scheduling", submitted)),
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
                        "drain_after_risk":p.drain_after_risk,"checkpoint_error":p.checkpoint_error,"max_gpu_jobs":p.max_gpu_jobs,
                        "memory_budget_mib":p.memory_budget_mib,"profiles":p.profiles})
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
                            let rank = |j: &Job| {
                                u64::from(j.priority)
                                    + now.duration_since(j.submitted).as_secs() / 5
                            };
                            let estimate = |j: &Job| {
                                if resource == Resource::Gpu {
                                    policy.map_or(f64::INFINITY, |p| {
                                        p.queue_estimate_ms(j.class.as_deref())
                                    })
                                } else {
                                    f64::INFINITY
                                }
                            };
                            rank(a)
                                .cmp(&rank(b))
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
                    if jobs.values().any(|j| j.child.is_some())
                        && !crate::telemetry::pressure_normal()
                    {
                        mark_waiting(&mut jobs, resource, id, "memory_pressure_or_missing", true);
                        break;
                    }
                    let mut allocated_credit = None;
                    if resource == Resource::Gpu && running > 0 {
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
                        let running_classes: Option<Vec<&str>> = jobs
                            .values()
                            .filter(|j| j.resource == Resource::Gpu && j.child.is_some())
                            .map(|j| j.class.as_deref())
                            .collect();
                        let mut backfill = None;
                        let reason = match (running_classes, policy) {
                            (Some(mut classes), Some(p)) => {
                                let current =
                                    if p.admission == crate::planner::Admission::MemoryFirst {
                                        crate::telemetry::memory_headroom()
                                    } else {
                                        None
                                    };
                                let credit = if p.live_reservation_credit_pct > 0 {
                                    let credit = jobs
                                        .values()
                                        .filter(|j| {
                                            j.resource == Resource::Gpu && j.child.is_some()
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
                                        (memory_at_group_start, current, credit),
                                        block.reason,
                                    );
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
                            if let Some((next, evidence)) = backfill {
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
                    }
                    if let Err(e) = launch(job, fd, running + 1) {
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
