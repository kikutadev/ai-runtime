//! Shared macOS process event primitives for foreground and broker execution.
use std::{
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
};
pub(crate) fn open() -> io::Result<OwnedFd> {
    let fd = unsafe { libc::kqueue() };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let queue = unsafe { OwnedFd::from_raw_fd(fd) };
    if unsafe { libc::fcntl(queue.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(queue)
}

pub(crate) fn event(id: usize, filter: i16, fflags: u32) -> libc::kevent {
    libc::kevent {
        ident: id,
        filter,
        flags: libc::EV_ADD | libc::EV_ENABLE,
        fflags,
        data: 0,
        udata: std::ptr::null_mut(),
    }
}
pub(crate) fn register(fd: i32, event: libc::kevent) -> io::Result<()> {
    if unsafe { libc::kevent(fd, &event, 1, std::ptr::null_mut(), 0, std::ptr::null()) } < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
#[derive(Default)]
pub(crate) struct SignalGuard(Vec<(i32, libc::sigaction)>);

impl SignalGuard {
    pub(crate) fn install(
        &mut self,
        sig: i32,
        handler: extern "C" fn(i32),
        flags: i32,
    ) -> io::Result<()> {
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        let mut old: libc::sigaction = unsafe { std::mem::zeroed() };
        action.sa_sigaction = handler as *const () as usize;
        action.sa_flags = flags;
        unsafe {
            libc::sigemptyset(&mut action.sa_mask);
        }
        if unsafe { libc::sigaction(sig, &action, &mut old) } < 0 {
            return Err(io::Error::last_os_error());
        }
        self.0.push((sig, old));
        Ok(())
    }
}
impl Drop for SignalGuard {
    fn drop(&mut self) {
        for (sig, old) in self.0.iter().rev() {
            unsafe {
                libc::sigaction(*sig, old, std::ptr::null_mut());
            }
        }
    }
}
/// Observe exit without reaping: the leader PID cannot yet be reused.
fn exit_pending(pid: u32) -> io::Result<bool> {
    loop {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if rc == 0 {
            return Ok(unsafe { info.si_pid() } != 0);
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

pub(crate) fn signal_group(child: &std::process::Child, signal: i32) {
    // Only call while this process owns the unreaped group leader.
    unsafe {
        libc::kill(-(child.id() as i32), signal);
    }
}

/// The broker is the only reaper. Preserve per-child rusage and, when
/// draining a group, kill remaining group members before releasing the PID.
pub(crate) fn reap_group(
    child: &std::process::Child,
    drain_group: bool,
) -> io::Result<Option<(std::process::ExitStatus, Option<u64>)>> {
    use std::os::unix::process::ExitStatusExt;
    if drain_group {
        if !exit_pending(child.id())? {
            return Ok(None);
        }
        signal_group(child, libc::SIGKILL);
    }
    let mut raw = 0;
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    let pid = unsafe { libc::wait4(child.id() as i32, &mut raw, libc::WNOHANG, &mut usage) };
    if pid == 0 {
        return Ok(None);
    }
    if pid < 0 {
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            return Ok(None);
        }
        return Err(err);
    }
    Ok(Some((
        std::process::ExitStatus::from_raw(raw),
        (usage.ru_maxrss > 0).then_some(usage.ru_maxrss as u64),
    )))
}

pub(crate) fn kill_and_reap_group(mut child: std::process::Child) {
    // Do not use try_wait here: it can reap the leader before group signalling.
    // If no longer our child, never signal a potentially reused PID.
    if exit_pending(child.id()).is_ok() {
        signal_group(&child, libc::SIGKILL);
        let _ = child.wait();
    }
}
