//! Foreground supervisor: the parent retains the GPU lease, independent of
//! child file descriptors. macOS kqueue wakes on child exit or managed signals.
use std::ffi::OsString;
use std::io;
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;

#[cfg(target_os = "macos")]
fn run_scheduled_observed(
    commands: &[Vec<OsString>],
    full_lease: bool,
    cooperative: bool,
    mut admit: impl FnMut(&[usize], &[usize]) -> Vec<usize>,
    mut observe: Option<&mut dyn FnMut(u32)>,
) -> io::Result<Vec<ExitStatus>> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::process::Command;

    const SIGNALS: [i32; 4] = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP, libc::SIGQUIT];
    use std::sync::atomic::{AtomicU32, Ordering};
    static PENDING_SIGNALS: AtomicU32 = AtomicU32::new(0);
    extern "C" fn record_signal(sig: libc::c_int) {
        if (0..32).contains(&sig) {
            PENDING_SIGNALS.fetch_or(1u32 << sig, Ordering::Relaxed);
        }
    }
    fn forward_signals(children: &[(usize, std::process::Child)]) -> bool {
        let pending = PENDING_SIGNALS.swap(0, Ordering::Relaxed);
        for sig in SIGNALS {
            if pending & (1u32 << sig) != 0 {
                for (_, child) in children {
                    unsafe {
                        libc::kill(child.id() as i32, sig);
                    }
                }
            }
        }
        pending != 0
    }
    struct Handlers(Vec<(i32, libc::sigaction)>);
    impl Drop for Handlers {
        fn drop(&mut self) {
            for (sig, old) in &self.0 {
                unsafe {
                    libc::sigaction(*sig, old, std::ptr::null_mut());
                }
            }
        }
    }
    fn event(ident: usize, filter: i16, fflags: u32) -> libc::kevent {
        libc::kevent {
            ident,
            filter,
            flags: libc::EV_ADD | libc::EV_ENABLE,
            fflags,
            data: 0,
            udata: std::ptr::null_mut(),
        }
    }
    fn register(fd: i32, event: libc::kevent) -> io::Result<()> {
        if unsafe { libc::kevent(fd, &event, 1, std::ptr::null_mut(), 0, std::ptr::null()) } == -1 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
    let fd = unsafe { libc::kqueue() };
    if fd == -1 {
        return Err(io::Error::last_os_error());
    }
    let queue = unsafe { OwnedFd::from_raw_fd(fd) };
    if unsafe { libc::fcntl(queue.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
        return Err(io::Error::last_os_error());
    }
    PENDING_SIGNALS.store(0, Ordering::Relaxed);
    let mut handlers = Handlers(Vec::new());
    for sig in SIGNALS {
        register(fd, event(sig as usize, libc::EVFILT_SIGNAL, 0))?;
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut old: libc::sigaction = unsafe { std::mem::zeroed() };
        action.sa_sigaction = record_signal as *const () as usize;
        unsafe {
            libc::sigemptyset(&mut action.sa_mask);
        }
        if unsafe { libc::sigaction(sig, &action, &mut old) } == -1 {
            return Err(io::Error::last_os_error());
        }
        handlers.0.push((sig, old));
    }
    // Caught signal dispositions are reset by exec. No lease or kqueue FD
    // is inherited by the engine in supervisor mode.
    let mut children: Vec<(usize, std::process::Child)> = Vec::new();
    let result = (|| {
        let mut pending: Vec<usize> = (0..commands.len()).collect();
        let mut statuses = vec![None; commands.len()];
        let mut interrupted = false;
        loop {
            // Reap completed children before admitting replacements.
            let mut i = 0;
            while i < children.len() {
                if let Some(f) = observe.as_mut() {
                    f(children[i].1.id());
                }
                if let Some(status) = children[i].1.try_wait()? {
                    let (index, _) = children.swap_remove(i);
                    statuses[index] = Some(status);
                } else {
                    i += 1;
                }
            }
            let failed = statuses.iter().flatten().any(|s| !s.success());
            // Drain pending signal events before spawning any new children.
            let zero = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            let mut events: [libc::kevent; 8] = unsafe { std::mem::zeroed() };
            let count = unsafe {
                libc::kevent(
                    fd,
                    std::ptr::null(),
                    0,
                    events.as_mut_ptr(),
                    events.len() as i32,
                    &zero,
                )
            };
            if count < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }
            for ev in &events[..count as usize] {
                if ev.flags & libc::EV_ERROR != 0 {
                    return Err(io::Error::from_raw_os_error(ev.data as i32));
                }
            }
            interrupted |= forward_signals(&children);
            // A process event may have arrived since the reap; recheck first.
            if count > 0 {
                continue;
            }
            if children.is_empty() && (pending.is_empty() || failed || interrupted) {
                let statuses: Vec<_> = statuses.into_iter().flatten().collect();
                if interrupted && statuses.iter().all(ExitStatus::success) {
                    return Err(io::Error::new(
                        io::ErrorKind::Interrupted,
                        "batch interrupted",
                    ));
                }
                return Ok(statuses);
            }
            if !failed && !interrupted && !pending.is_empty() {
                let active: Vec<_> = children.iter().map(|(idx, _)| *idx).collect();
                let selected = admit(&pending, &active);
                if selected.is_empty() && children.is_empty() {
                    return Err(io::Error::other("scheduler stalled"));
                }
                let mut completed_fast = false;
                for index in selected {
                    let pos = pending
                        .iter()
                        .position(|&p| p == index)
                        .ok_or_else(|| io::Error::other("invalid scheduler selection"))?;
                    pending.remove(pos);
                    let argv = &commands[index];
                    let mut command = Command::new(&argv[0]);
                    command.args(&argv[1..]);
                    ai_runtime::configure_engine(&mut command, full_lease, cooperative);
                    let child = command.spawn()?;
                    children.push((index, child));
                    let child = &mut children.last_mut().unwrap().1;
                    if let Some(f) = observe.as_mut() {
                        f(child.id());
                    }
                    if let Some(status) = child.try_wait()? {
                        statuses[index] = Some(status);
                        children.pop();
                        completed_fast = true;
                        if !status.success() {
                            break;
                        }
                        continue;
                    }
                    if let Err(error) = register(
                        fd,
                        event(child.id() as usize, libc::EVFILT_PROC, libc::NOTE_EXIT),
                    ) {
                        if let Some(status) = child.try_wait()? {
                            statuses[index] = Some(status);
                            children.pop();
                            completed_fast = true;
                            if !status.success() {
                                break;
                            }
                        } else {
                            return Err(error);
                        }
                    }
                }
                // Avoid sleeping if a job completed synchronously.
                if children.is_empty() || completed_fast {
                    continue;
                }
            }
            if children.is_empty() {
                continue;
            }
            // Bound recovery latency if a process/signal notification is
            // missed. Normal operation is still event-driven.
            let watchdog = libc::timespec {
                tv_sec: if observe.is_some() { 0 } else { 1 },
                tv_nsec: if observe.is_some() { 250_000_000 } else { 0 },
            };
            let count = unsafe {
                libc::kevent(
                    fd,
                    std::ptr::null(),
                    0,
                    events.as_mut_ptr(),
                    events.len() as i32,
                    &watchdog,
                )
            };
            if count < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }
            for ev in &events[..count as usize] {
                if ev.flags & libc::EV_ERROR != 0 {
                    return Err(io::Error::from_raw_os_error(ev.data as i32));
                }
            }
            interrupted |= forward_signals(&children);
        }
    })();
    if result.is_err() {
        for (_, child) in &mut children {
            if matches!(child.try_wait(), Ok(None)) {
                let _ = child.kill();
            }
        }
        for (_, child) in &mut children {
            let _ = child.wait();
        }
    }
    result
}

#[cfg(target_os = "macos")]
pub fn run_scheduled(
    commands: &[Vec<OsString>],
    full_lease: bool,
    cooperative: bool,
    admit: impl FnMut(&[usize], &[usize]) -> Vec<usize>,
) -> io::Result<Vec<ExitStatus>> {
    run_scheduled_observed(commands, full_lease, cooperative, admit, None)
}

#[cfg(target_os = "macos")]
pub fn run_observed(
    argv: &[OsString],
    full_lease: bool,
    cooperative: bool,
    observe: &mut dyn FnMut(u32),
) -> io::Result<ExitStatus> {
    Ok(run_scheduled_observed(
        &[argv.to_vec()],
        full_lease,
        cooperative,
        |pending, _| pending.to_vec(),
        Some(observe),
    )?
    .remove(0))
}

pub fn run_wave(
    commands: &[Vec<OsString>],
    full_lease: bool,
    cooperative: bool,
) -> io::Result<Vec<ExitStatus>> {
    run_scheduled(commands, full_lease, cooperative, |pending, _| {
        pending.to_vec()
    })
}

pub fn run(argv: &[OsString], full_lease: bool, cooperative: bool) -> io::Result<ExitStatus> {
    Ok(run_wave(&[argv.to_vec()], full_lease, cooperative)?.remove(0))
}

#[cfg(not(target_os = "macos"))]
pub fn run_scheduled(
    _commands: &[Vec<OsString>],
    _full_lease: bool,
    _cooperative: bool,
    _admit: impl FnMut(&[usize], &[usize]) -> Vec<usize>,
) -> io::Result<Vec<ExitStatus>> {
    Err(io::Error::other("supervisor requires macOS"))
}

pub fn exit_like(status: ExitStatus) -> u8 {
    if let Some(code) = status.code() {
        return code as u8;
    }
    if let Some(signal) = status.signal() {
        unsafe {
            libc::signal(signal, libc::SIG_DFL);
            let mut set = std::mem::zeroed();
            libc::sigemptyset(&mut set);
            libc::sigaddset(&mut set, signal);
            libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut());
            libc::raise(signal);
        }
        return (128 + signal) as u8;
    }
    1
}
