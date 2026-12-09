//! CLI request construction, synchronous run and output streaming.
use super::{
    MAX_RESPONSE_FRAME, Request, Resource, SOCKET, SignalGuard, invalid, read_frame, same_user,
    send_frame, serve,
};
use crate::state_dir;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read, Write},
    os::{fd::AsRawFd, unix::net::UnixStream},
    path::{Path, PathBuf},
    sync::atomic::{AtomicI32, Ordering},
    time::Duration,
};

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
    let mut response: Value = read_frame(stream, MAX_RESPONSE_FRAME)?;
    if response["ok"] == true {
        Ok(response["result"].take())
    } else {
        Err(io::Error::other(
            response["error"].as_str().unwrap_or("broker error"),
        ))
    }
}
fn client(request: Request) -> io::Result<Value> {
    response(&request_stream(&request)?)
}

pub(crate) fn command(action: &str, args: Vec<std::ffi::OsString>) -> io::Result<u8> {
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
    let synchronous = action == "run";
    let resident = action == "session-open";
    let read_payload = |path: &str| {
        crate::storage::read_json::<Value>(File::open(path)?, super::session::MAILBOX_LIMIT - 128)
    };
    let request = match action {
        "submit" | "run" | "session-open" => {
            let mut resource = Resource::Gpu;
            let mut priority = 0;
            let mut class = None;
            let mut record = None;
            let mut capacity = 8;
            let mut idle_ms = 5000;
            let mut first = None;
            let mut iter = args.into_iter();
            let argv = loop {
                match iter.next().as_deref() {
                    Some("--resource") => {
                        resource =
                            Resource::parse(iter.next().as_deref().map(std::ffi::OsStr::new))?;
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
                    Some("--count") if resident => {
                        capacity = iter
                            .next()
                            .and_then(|s| s.parse().ok())
                            .ok_or_else(|| invalid("invalid session count"))?;
                    }
                    Some("--idle-ms") if resident => {
                        idle_ms = iter
                            .next()
                            .and_then(|s| s.parse().ok())
                            .ok_or_else(|| invalid("invalid idle time"))?;
                    }
                    Some("--input") if resident => {
                        first = Some(read_payload(
                            &iter.next().ok_or_else(|| invalid("missing input file"))?,
                        )?);
                    }
                    Some("--") => break iter.collect(),
                    _ => {
                        return Err(invalid(
                            "submit [--resource gpu|cpu|cooperative] [--priority 0..9] [--class CLASS] [--record LABEL] -- COMMAND [ARGS...]",
                        ));
                    }
                }
            };
            let environment = if synchronous || resident {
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
                resident_session: if resident {
                    Some(super::SessionSpec {
                        capacity,
                        idle_ms,
                        first: first
                            .ok_or_else(|| invalid("session-open requires --input FILE"))?,
                    })
                } else {
                    None
                },
            }
        }
        "session-send" if args.len() == 2 => Request::SessionSend {
            id: args[0].parse().map_err(|_| invalid("invalid job ID"))?,
            payload: read_payload(&args[1])?,
        },
        "session-close" => Request::SessionClose { id: id()? },
        "jobs" if args.is_empty() => Request::Jobs,
        "job" => Request::Job { id: id()? },
        "wait" => Request::Wait {
            id: id()?,
            request_index: None,
        },
        "session-wait" if args.len() == 2 => Request::Wait {
            id: args[0].parse().map_err(|_| invalid("invalid job ID"))?,
            request_index: Some(
                args[1]
                    .parse()
                    .map_err(|_| invalid("invalid request index"))?,
            ),
        },
        "cancel" => Request::Cancel { id: id()? },
        "reload" if args.is_empty() => Request::Reload,
        "policy" if args.is_empty() => Request::Policy,
        "shutdown" if args.is_empty() => Request::Shutdown,
        _ => return Err(invalid("invalid broker command")),
    };
    if synchronous {
        return run(request);
    }
    let result = client(request)?;
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &result)?;
    writeln!(out)?;
    if action == "wait" {
        Ok(exit_code(&result))
    } else {
        Ok(0)
    }
}

// The synchronous client preserves caller environment and exit status,
// and follows the private logs while waiting for completion.
static RUN_SIGNAL: AtomicI32 = AtomicI32::new(0);
extern "C" fn run_signal(sig: i32) {
    RUN_SIGNAL.store(sig, Ordering::Relaxed);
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
fn run(request: Request) -> io::Result<u8> {
    let mut signals = SignalGuard::default();
    for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
        signals.install(sig, run_signal, libc::SA_RESTART)?;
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
        let mut stream = Some(request_stream(&Request::Wait {
            id,
            request_index: None,
        })?);
        loop {
            if output_error.is_none() {
                output_error = stdout
                    .drain(&mut io::stdout().lock(), false, false)
                    .and_then(|_| stderr.drain(&mut io::stderr().lock(), false, false))
                    .err();
            }
            if !cancelled && (RUN_SIGNAL.load(Ordering::Relaxed) != 0 || output_error.is_some()) {
                client(Request::Cancel { id })?;
                cancelled = true;
            }
            if let Some(wait) = &stream {
                let mut fd = libc::pollfd {
                    fd: wait.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                let ready = unsafe { libc::poll(&mut fd, 1, 200) };
                if ready < 0 {
                    let e = io::Error::last_os_error();
                    if e.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(io::Error::other(format!("run poll: {e}")));
                }
                if ready == 0 {
                    continue;
                }
                match response(wait) {
                    Ok(result) => {
                        row = result;
                        break;
                    }
                    Err(e) if e.to_string() == "too many outstanding waits" => {
                        stream = None;
                    }
                    Err(e) => return Err(e),
                }
            } else {
                row = client(Request::Job { id })?;
                if terminal_row(&row) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(200));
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
    Ok(exit_code(&row))
}

fn exit_code(row: &Value) -> u8 {
    if row["state"] == "cancelled" {
        130
    } else {
        row["exit_code"].as_u64().unwrap_or(1).min(255) as u8
    }
}
