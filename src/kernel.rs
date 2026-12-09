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
