//! Foreground supervision for one interactive or comparison command.
//! The broker alone schedules multiple children.
use crate::execution::Resource;
use std::ffi::OsString;
use std::io;
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;

#[cfg(target_os = "macos")]
fn run_child(
    argv: &[OsString],
    resource: Resource,
    lease: Option<&ai_runtime::GpuLease>,
    mut observe: Option<&mut dyn FnMut(u32)>,
) -> io::Result<ExitStatus> {
    use crate::kernel::{SignalGuard, event, register};
    use std::os::fd::AsRawFd;
    use std::process::Command;
    use std::sync::atomic::{AtomicU32, Ordering};

    const SIGNALS: [i32; 4] = [libc::SIGINT, libc::SIGTERM, libc::SIGHUP, libc::SIGQUIT];
    static PENDING: AtomicU32 = AtomicU32::new(0);
    extern "C" fn record_signal(sig: libc::c_int) {
        if (0..32).contains(&sig) {
            PENDING.fetch_or(1u32 << sig, Ordering::Relaxed);
        }
    }
    let queue = crate::kernel::open()?;
    let fd = queue.as_raw_fd();
    PENDING.store(0, Ordering::Relaxed);
    let mut handlers = SignalGuard::default();
    for sig in SIGNALS {
        register(fd, event(sig as usize, libc::EVFILT_SIGNAL, 0))?;
        handlers.install(sig, record_signal, 0)?;
    }
    let mut command = Command::new(&argv[0]);
    command.args(&argv[1..]);
    resource.configure(&mut command);
    let mut child = match lease {
        Some(lease) => lease.spawn_inheriting(command)?,
        None => command.spawn()?,
    };
    let result = (|| {
        let watchdog = libc::timespec {
            tv_sec: if observe.is_some() { 0 } else { 1 },
            tv_nsec: if observe.is_some() { 250_000_000 } else { 0 },
        };
        // A short-lived child may exit before registration. The watchdog
        // remains available even when notification registration fails.
        let _ = register(
            fd,
            event(child.id() as usize, libc::EVFILT_PROC, libc::NOTE_EXIT),
        );
        loop {
            if let Some(f) = observe.as_mut() {
                f(child.id());
            }
            if let Some(status) = child.try_wait()? {
                return Ok(status);
            }
            let pending = PENDING.swap(0, Ordering::Relaxed);
            for sig in SIGNALS {
                if pending & (1u32 << sig) != 0 {
                    unsafe {
                        libc::kill(child.id() as i32, sig);
                    }
                }
            }
            let mut events: [libc::kevent; 8] = unsafe { std::mem::zeroed() };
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
        }
    })();
    if result.is_err() {
        if matches!(child.try_wait(), Ok(None)) {
            let _ = child.kill();
        }
        let _ = child.wait();
    }
    result
}

#[cfg(target_os = "macos")]
pub fn run_observed(
    argv: &[OsString],
    resource: Resource,
    lease: Option<&ai_runtime::GpuLease>,
    observe: &mut dyn FnMut(u32),
) -> io::Result<ExitStatus> {
    run_child(argv, resource, lease, Some(observe))
}

#[cfg(target_os = "macos")]
pub fn run(
    argv: &[OsString],
    resource: Resource,
    lease: Option<&ai_runtime::GpuLease>,
) -> io::Result<ExitStatus> {
    run_child(argv, resource, lease, None)
}

#[cfg(not(target_os = "macos"))]
pub fn run(
    _argv: &[OsString],
    _resource: Resource,
    _lease: Option<&ai_runtime::GpuLease>,
) -> io::Result<ExitStatus> {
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
