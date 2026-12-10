#[cfg(target_os = "macos")]
mod broker;
#[cfg(target_os = "macos")]
mod cache;
mod execution;
#[cfg(target_os = "macos")]
mod history;
#[cfg(target_os = "macos")]
mod kernel;
mod planner;
mod statistics;
mod storage;
mod supervisor;
use execution::Resource;
#[cfg(target_os = "macos")]
mod telemetry;
use ai_runtime::{GpuLease, state_dir};
use std::env;
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

const USAGE: &str = "Usage: ai-runtime run [--resource gpu|cpu|cooperative] [--priority 0..9] [--record LABEL] -- COMMAND [ARGS...]\n       ai-runtime direct [--resource gpu|cpu|cooperative] [--try] [--supervise] [--record LABEL] -- COMMAND [ARGS...]\n       ai-runtime --version\n       ai-runtime status\n       ai-runtime history [--since-hours N]\n       ai-runtime serve [--policy PROFILE.json] | jobs | policy | reload | shutdown\n       ai-runtime submit [--resource gpu|cpu|cooperative] [--priority 0..9] [--class CLASS] [--record LABEL] -- COMMAND [ARGS...]\n       ai-runtime job|wait|cancel ID\n       ai-runtime session-open --record LABEL --input FILE [--class CLASS] [--count N] [--idle-ms MS] -- WORKER [ARGS...]\n       ai-runtime session-send ID FILE | session-wait ID INDEX | session-close ID\n       ai-runtime cache FILE [FILE...]\n       ai-runtime metrics [--samples N] [--interval-ms MS]\n\nGPU jobs share one per-user advisory lock; CPU jobs bypass it.\nAI_RUNTIME_STATE_DIR overrides the private state directory.";

enum Action {
    Direct {
        resource: Resource,
        nonblocking: bool,
        supervise: bool,
        record: Option<String>,
        argv: Vec<OsString>,
    },
    Status,
    Cache(Vec<PathBuf>),
    History {
        since_hours: Option<u64>,
    },
    Metrics {
        samples: u32,
        interval_ms: u64,
    },
    Help,
    Version,
}

fn parse(args: Vec<OsString>) -> Result<Action, String> {
    let mut iter = args.into_iter();
    let action = iter.next();
    match action.as_deref().and_then(OsStr::to_str) {
        Some("history") => {
            let since_hours = match iter.next() {
                None => None,
                Some(arg) if arg == "--since-hours" => {
                    let hours: u64 = iter
                        .next()
                        .and_then(|s| s.into_string().ok())
                        .ok_or("missing hour count")?
                        .parse()
                        .map_err(|_| "invalid hour count")?;
                    if hours == 0 {
                        return Err("hour count must be positive".into());
                    }
                    Some(hours)
                }
                _ => return Err("unknown history option".into()),
            };
            if iter.next().is_some() {
                return Err("unexpected extra arguments".into());
            }
            Ok(Action::History { since_hours })
        }
        Some("status") if iter.next().is_none() => Ok(Action::Status),
        Some("cache") => {
            let files: Vec<_> = iter.map(PathBuf::from).collect();
            if files.is_empty() || files.len() > 8 {
                return Err("cache requires 1..8 files".into());
            }
            Ok(Action::Cache(files))
        }
        Some("--version" | "-V") if iter.next().is_none() => Ok(Action::Version),
        Some("--help" | "-h" | "help") if iter.next().is_none() => Ok(Action::Help),
        Some("metrics") => {
            let mut samples = 1u32;
            let mut interval_ms = 250u64;
            while let Some(arg) = iter.next() {
                let value = iter.next().ok_or("missing metric option value")?;
                let value = value.to_str().ok_or("invalid metric option")?;
                match arg.to_str() {
                    Some("--samples") => {
                        samples = value.parse().map_err(|_| "invalid sample count")?
                    }
                    Some("--interval-ms") => {
                        interval_ms = value.parse().map_err(|_| "invalid interval")?
                    }
                    _ => return Err("unknown metric option".into()),
                }
            }
            if samples == 0 || !(10..=60000).contains(&interval_ms) {
                return Err("samples must be positive; interval 10..60000 ms".into());
            }
            Ok(Action::Metrics {
                samples,
                interval_ms,
            })
        }
        Some("direct") => {
            let mut resource = Resource::Gpu;
            let mut nonblocking = false;
            let mut supervise = false;
            let mut record = None;
            while let Some(arg) = iter.next() {
                match arg.to_str() {
                    Some("--resource") => {
                        resource =
                            Resource::parse(iter.next().as_deref()).map_err(|e| e.to_string())?;
                    }
                    Some("--try") => nonblocking = true,
                    Some("--supervise") => supervise = true,
                    Some("--record") => {
                        let label = iter
                            .next()
                            .and_then(|s| s.into_string().ok())
                            .ok_or("missing record label")?;
                        if !execution::valid_label(&label) {
                            return Err(
                                "record label must be 1..96 ASCII letters, digits, . _ -".into()
                            );
                        }
                        record = Some(label);
                    }
                    Some("--") => {
                        let argv: Vec<_> = iter.collect();
                        if argv.first().is_none_or(|s| s.is_empty()) {
                            return Err("missing command".into());
                        }
                        if nonblocking && resource == Resource::Cooperative {
                            return Err("--try is not a stage-level option".into());
                        }
                        return Ok(Action::Direct {
                            resource,
                            nonblocking,
                            supervise,
                            record,
                            argv,
                        });
                    }
                    _ => return Err("unknown option; use -- before command".into()),
                }
            }
            Err("missing -- COMMAND".into())
        }
        _ => Err("unknown or missing action".into()),
    }
}

fn execute(action: Action) -> io::Result<u8> {
    match action {
        Action::Version => {
            println!("ai-runtime {}", env!("CARGO_PKG_VERSION"));
            Ok(0)
        }
        Action::Help => {
            println!("{USAGE}");
            Ok(0)
        }
        Action::History { since_hours } => {
            #[cfg(target_os = "macos")]
            {
                history::report(&state_dir()?, since_hours)?;
                Ok(0)
            }
            #[cfg(not(target_os = "macos"))]
            {
                let _ = since_hours;
                Err(io::Error::other("history requires macOS"))
            }
        }
        Action::Cache(paths) => {
            #[cfg(target_os = "macos")]
            {
                let sample = cache::probe(&paths);
                println!("{}", serde_json::to_string(&sample)?);
                Ok(u8::from(sample.files_observed != sample.files_requested))
            }
            #[cfg(not(target_os = "macos"))]
            {
                let _ = paths;
                Err(io::Error::other("cache requires macOS"))
            }
        }
        Action::Status => {
            let lease = GpuLease::open(&state_dir()?)?;
            println!("{}", if lease.acquire(true)? { "idle" } else { "busy" });
            Ok(0)
        }
        Action::Metrics {
            samples,
            interval_ms,
        } => {
            #[cfg(target_os = "macos")]
            {
                telemetry::stream(samples, interval_ms)?;
                Ok(0)
            }
            #[cfg(not(target_os = "macos"))]
            {
                let _ = (samples, interval_ms);
                Err(io::Error::other("metrics requires macOS"))
            }
        }
        Action::Direct {
            resource,
            nonblocking,
            supervise,
            record,
            argv,
        } => {
            if resource == Resource::Gpu
                && env::var_os("AI_RUNTIME_GPU_LEASE_HELD").as_deref() == Some(OsStr::new("1"))
            {
                return Err(io::Error::other(
                    "nested whole-process GPU lease; run engine directly inside existing lease",
                ));
            }
            if let Some(label) = record {
                #[cfg(target_os = "macos")]
                {
                    return recorded_run(resource, nonblocking, &label, &argv);
                }
                #[cfg(not(target_os = "macos"))]
                {
                    let _ = label;
                    return Err(io::Error::other("recording requires macOS"));
                }
            }
            let lease = if resource == Resource::Gpu {
                let lease = GpuLease::open(&state_dir()?)?;
                if !lease.acquire(nonblocking)? {
                    eprintln!("ai-runtime: GPU lease busy");
                    return Ok(75);
                }
                if !supervise {
                    lease.inherit_on_exec()?;
                }
                Some(lease)
            } else {
                None
            };
            if supervise {
                let result = supervisor::run(&argv, resource, lease.as_ref());
                drop(lease);
                return match result {
                    Ok(status) => Ok(supervisor::exit_like(status)),
                    Err(error) => {
                        eprintln!("ai-runtime: supervisor: {error}");
                        Ok(if error.kind() == io::ErrorKind::NotFound {
                            127
                        } else {
                            126
                        })
                    }
                };
            }
            // exec replaces this process: original argv, stdio, signals, and
            // termination status survive unchanged. The GPU lease stays open.
            let mut command = Command::new(&argv[0]);
            command.args(&argv[1..]);
            resource.configure(&mut command);
            let error = command.exec();
            drop(lease);
            eprintln!("ai-runtime: exec failed: {error}");
            Ok(if error.kind() == io::ErrorKind::NotFound {
                127
            } else {
                126
            })
        }
    }
}

#[cfg(target_os = "macos")]
fn recorded_run(
    resource: Resource,
    nonblocking: bool,
    label: &str,
    argv: &[OsString],
) -> io::Result<u8> {
    let dir = state_dir()?;
    let mut record = history::Recorder::new(&dir, label, resource.label())?;
    let mut busy = false;
    let mut lease = None;
    let result = (|| {
        if resource == Resource::Gpu {
            let l = GpuLease::open(&dir)?;
            if !l.acquire(nonblocking)? {
                busy = true;
                return Err(io::Error::from(io::ErrorKind::WouldBlock));
            }
            lease = Some(l);
        }
        // Use the existing foreground event loop for both child and host
        // observations. No second thread or copy of the history record.
        let mut sampler = telemetry::Sampler::new();
        record.start(sampler.sample())?;
        let mut last_host = std::time::Instant::now();
        let result = supervisor::run_observed(argv, resource, lease.as_ref(), &mut |pid| {
            record.observe_child(pid);
            if last_host.elapsed() >= std::time::Duration::from_secs(1) {
                record.observe_host(sampler.sample());
                last_host = std::time::Instant::now();
            }
        });
        record.observe_host(sampler.sample());
        result
    })();
    drop(lease);
    if let Err(e) = record.finish(&result, busy) {
        eprintln!("ai-runtime: could not finalize execution record: {e}");
    }
    if busy {
        eprintln!("ai-runtime: GPU lease busy");
        return Ok(75);
    }
    match result {
        Ok(status) => Ok(supervisor::exit_like(status)),
        Err(e) => {
            eprintln!("ai-runtime: recorded run: {e}");
            Ok(if e.kind() == io::ErrorKind::NotFound {
                127
            } else {
                126
            })
        }
    }
}

fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    #[cfg(target_os = "macos")]
    if let Some(
        action @ ("serve" | "submit" | "run" | "jobs" | "job" | "wait" | "cancel" | "policy"
        | "reload" | "shutdown" | "session-open" | "session-send" | "session-close"
        | "session-wait"),
    ) = args.first().and_then(|s| s.to_str())
    {
        return match broker::command(action, args[1..].to_vec()) {
            Ok(code) => ExitCode::from(code),
            Err(error) => {
                eprintln!("ai-runtime: {error}");
                ExitCode::from(1)
            }
        };
    }
    let action = match parse(args) {
        Ok(action) => action,
        Err(error) => {
            eprintln!("ai-runtime: {error}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match execute(action) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("ai-runtime: {error}");
            ExitCode::from(1)
        }
    }
}
