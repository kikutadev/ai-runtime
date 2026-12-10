//! Shared GPU lease for exclusive direct runs and managed GPU processes.
use std::os::{
    fd::AsRawFd,
    unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
};
use std::{
    env,
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
};

pub fn state_dir() -> io::Result<PathBuf> {
    let path = match env::var_os("AI_RUNTIME_STATE_DIR") {
        Some(p) => PathBuf::from(p),
        None => {
            PathBuf::from(env::var_os("HOME").ok_or_else(|| io::Error::other("HOME is unset"))?)
                .join(".ai-runtime")
        }
    };
    if !path.is_absolute() {
        return Err(io::Error::other("state directory must be absolute"));
    }
    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    match builder.create(&path) {
        Ok(()) => (),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
        Err(e) => return Err(e),
    }
    let meta = fs::symlink_metadata(&path)?;
    if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
        return Err(io::Error::other(
            "state directory must be owned by the current user, private, and not a symlink",
        ));
    }
    Ok(path)
}

pub struct GpuLease(File);

impl GpuLease {
    pub fn open(dir: &Path) -> io::Result<Self> {
        Self::open_named(dir, "gpu.lock")
    }
    pub fn open_named(dir: &Path, name: &str) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(dir.join(name))?;
        let meta = file.metadata()?;
        if !meta.is_file()
            || meta.uid() != unsafe { libc::geteuid() }
            || meta.mode() & 0o077 != 0
            || meta.nlink() != 1
        {
            return Err(io::Error::other("invalid GPU lock file"));
        }
        Ok(Self(file))
    }

    pub fn acquire(&self, nonblocking: bool) -> io::Result<bool> {
        let flags = libc::LOCK_EX | if nonblocking { libc::LOCK_NB } else { 0 };
        loop {
            // The kernel sleeps blocked callers; no user-space polling.
            if unsafe { libc::flock(self.0.as_raw_fd(), flags) } == 0 {
                return Ok(true);
            }
            let error = io::Error::last_os_error();
            match error.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock if nonblocking => return Ok(false),
                _ => return Err(error),
            }
        }
    }

    /// Spawn with this lease inherited by this child only. Keep the parent FD
    /// CLOEXEC so unrelated children cannot accidentally prolong the lease.
    pub fn spawn_inheriting(
        &self,
        mut command: std::process::Command,
    ) -> io::Result<std::process::Child> {
        use std::os::unix::process::CommandExt;
        let fd = self.0.as_raw_fd();
        // The lease remains borrowed until spawn returns. Only async-signal-safe
        // fcntl calls execute in the forked child before exec.
        unsafe {
            command.pre_exec(move || {
                let flags = libc::fcntl(fd, libc::F_GETFD);
                if flags < 0 || libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        command.spawn()
    }

    pub fn inherit_on_exec(&self) -> io::Result<()> {
        let fd = self.0.as_raw_fd();
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags == -1 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) } == -1
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

/// Advertise the launcher's lease mode to an engine. The marker is a
/// deadlock diagnostic, not proof of lock ownership or a security boundary.
pub fn configure_engine(command: &mut std::process::Command, full_lease: bool) {
    command.env_remove("AI_RUNTIME_MANAGED_STAGE");
    command.env_remove("AI_RUNTIME_STAGE_JOB_ID");
    command.env_remove("AI_RUNTIME_METAL_REPORT");
    command.env_remove("AI_RUNTIME_REQUEST_REPORT");
    command.env_remove("AI_RUNTIME_SESSION_DIR");
    command.env_remove("AI_RUNTIME_SESSION_CAPACITY");
    command.env_remove("AI_RUNTIME_SESSION_IDLE_MS");
    if full_lease {
        command.env("AI_RUNTIME_GPU_LEASE_HELD", "1");
    }
    command.env_remove("AI_RUNTIME_COOPERATIVE");
}
