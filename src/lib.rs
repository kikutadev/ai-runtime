//! Shared GPU lease and optional engine-side stage gate.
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

    fn release(&self) -> io::Result<()> {
        loop {
            if unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) } == 0 {
                return Ok(());
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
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

/// Opt-in gate for engines that can identify GPU completion boundaries.
/// Open once per engine; do not share or inherit the underlying descriptor.
/// All GPU work covered by a guard must complete before dropping it.
pub struct StageGate {
    lease: Option<GpuLease>,
    held: bool,
}

impl StageGate {
    /// Enable cooperative mode only when explicitly requested by the launcher.
    pub fn from_env() -> io::Result<Option<Self>> {
        match env::var("AI_RUNTIME_COOPERATIVE").as_deref() {
            Ok("1") => Self::open().map(Some),
            Ok("0") | Err(env::VarError::NotPresent) => Ok(None),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "AI_RUNTIME_COOPERATIVE must be 0 or 1",
            )),
        }
    }

    pub fn open() -> io::Result<Self> {
        if env::var_os("AI_RUNTIME_MANAGED_STAGE").as_deref() == Some(std::ffi::OsStr::new("1")) {
            if env::var_os("AI_RUNTIME_GPU_LEASE_HELD").as_deref()
                != Some(std::ffi::OsStr::new("1"))
            {
                return Err(io::Error::other(
                    "managed stage requires a whole-lifetime broker lease",
                ));
            }
            return Ok(Self {
                lease: Some(GpuLease::open_named(&state_dir()?, "stage.lock")?),
                held: false,
            });
        }
        if env::var_os("AI_RUNTIME_GPU_LEASE_HELD").as_deref() == Some(std::ffi::OsStr::new("1")) {
            return Err(io::Error::other(
                "whole-process GPU lease already held; use cooperative resource mode",
            ));
        }
        Self::open_in(&state_dir()?)
    }

    /// The caller must supply a trusted, private state directory.
    pub fn open_in(dir: &Path) -> io::Result<Self> {
        Ok(Self {
            lease: Some(GpuLease::open(dir)?),
            held: false,
        })
    }

    fn acquire_raw(&mut self, nonblocking: bool) -> io::Result<bool> {
        if self.held {
            return Err(io::Error::other("stage already acquired"));
        }
        let lease = self
            .lease
            .as_ref()
            .ok_or_else(|| io::Error::other("stage gate closed"))?;
        self.held = lease.acquire(nonblocking)?;
        Ok(self.held)
    }

    fn release_raw(&mut self) -> io::Result<()> {
        if !self.held {
            return Err(io::Error::other("stage not acquired"));
        }
        let result = self.lease.as_ref().unwrap().release();
        self.held = false;
        if result.is_err() {
            self.lease = None;
        }
        result
    }

    /// Request a new whole-process reservation at a synchronized boundary.
    /// All handles and GPU work must be idle. Before shrinking, release
    /// unneeded resources; before growing, wait for an affirmative grant.
    /// False means unchanged reservation. On IPC error, terminate the worker.
    pub fn try_reserve_mib(&mut self, requested_mib: u64, metal_bytes: u64) -> io::Result<bool> {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::os::unix::net::UnixStream;
        use std::time::Duration;
        if self.held || env::var("AI_RUNTIME_MANAGED_STAGE").as_deref() != Ok("1") {
            return Err(io::Error::other(
                "reservation requires an idle managed stage gate",
            ));
        }
        if self.lease.is_none() {
            return Err(io::Error::other("stage gate closed"));
        }
        let result = (|| {
            let id: u64 = env::var("AI_RUNTIME_STAGE_JOB_ID")
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| io::Error::other("missing managed stage job id"))?;
            let mut stream = UnixStream::connect(state_dir()?.join("broker.sock"))?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            stream.set_write_timeout(Some(Duration::from_secs(2)))?;
            serde_json::to_writer(
                &mut stream,
                &serde_json::json!({
                    "op":"reserve_phase","id":id,"pid":std::process::id(),
                    "requested_mib":requested_mib,"metal_bytes":metal_bytes
                }),
            )?;
            stream.write_all(b"\n")?;
            let mut raw = Vec::new();
            BufReader::new(stream)
                .take(4096)
                .read_until(b'\n', &mut raw)?;
            if raw.last() != Some(&b'\n') {
                return Err(io::Error::other("incomplete reservation response"));
            }
            let v: serde_json::Value = serde_json::from_slice(&raw)?;
            if v["ok"] != true {
                return Err(io::Error::other("invalid reservation request"));
            }
            v["result"]["granted"]
                .as_bool()
                .ok_or_else(|| io::Error::other("invalid reservation response"))
        })();
        if result.is_err() {
            // A lost reply may have changed the grant. Do not allow this
            // handle to submit more GPU work with an ambiguous reservation.
            self.lease = None;
        }
        result
    }

    /// Blocks in the kernel until the GPU lease is available.
    pub fn enter(&mut self) -> io::Result<StageGuard<'_>> {
        self.acquire_raw(false)?;
        Ok(StageGuard(self))
    }

    /// Returns None immediately when a different engine holds the lease.
    pub fn try_enter(&mut self) -> io::Result<Option<StageGuard<'_>>> {
        if self.acquire_raw(true)? {
            Ok(Some(StageGuard(self)))
        } else {
            Ok(None)
        }
    }
}

/// Releasing a guard does not synchronize GPU work: the engine must do so.
pub struct StageGuard<'a>(&'a mut StageGate);
impl Drop for StageGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.release_raw();
    }
}

/// C ABI, also usable by Swift. One thread per handle, no concurrent calls.
/// # Safety
/// The returned pointer must be closed exactly once with air_stage_close.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn air_stage_open() -> *mut StageGate {
    StageGate::open()
        .map(|g| Box::into_raw(Box::new(g)))
        .unwrap_or(std::ptr::null_mut())
}

/// Acquire a stage: 0 success, 1 busy (try only), -1 failure.
/// # Safety
/// handle must be a live exclusive pointer returned by air_stage_open.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn air_stage_acquire(handle: *mut StageGate, nonblocking: bool) -> i32 {
    let Some(gate) = (unsafe { handle.as_mut() }) else {
        return -1;
    };
    match gate.acquire_raw(nonblocking) {
        Ok(true) => 0,
        Ok(false) => 1,
        Err(_) => -1,
    }
}

/// Release after all submitted GPU commands have completed.
/// # Safety
/// handle must be a live exclusive pointer returned by air_stage_open.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn air_stage_release(handle: *mut StageGate) -> i32 {
    let Some(gate) = (unsafe { handle.as_mut() }) else {
        return -1;
    };
    if gate.release_raw().is_ok() { 0 } else { -1 }
}

/// Renegotiate at an idle synchronized boundary: 0 granted, 1 denied, -1 error.
/// # Safety
/// handle must be a live exclusive pointer returned by air_stage_open.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn air_stage_reserve_mib(
    handle: *mut StageGate,
    requested_mib: u64,
    metal_bytes: u64,
) -> i32 {
    let Some(gate) = (unsafe { handle.as_mut() }) else {
        return -1;
    };
    match gate.try_reserve_mib(requested_mib, metal_bytes) {
        Ok(true) => 0,
        Ok(false) => 1,
        Err(_) => -1,
    }
}

/// Close the gate, releasing any held lock.
/// # Safety
/// handle must be null or a live exclusive pointer returned by air_stage_open.
/// No further use is allowed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn air_stage_close(handle: *mut StageGate) {
    if !handle.is_null() {
        drop(unsafe { Box::from_raw(handle) });
    }
}

/// Estimate the next command-buffer size from the last completed buffer.
/// Durations use the same unit. Returns zero for a zero-sized limit.
/// The caller supplies a positive number of comparable operations per buffer.
/// Wait for the lease before starting the duration measurement.
pub fn next_stage_chunk(current: u32, elapsed: u64, target: u64, limit: u32) -> u32 {
    if limit == 0 {
        return 0;
    }
    let current = current.clamp(1, limit);
    if elapsed == 0 || target == 0 {
        return current;
    }
    let elapsed = u128::from(elapsed);
    let target = u128::from(target);
    // Deadband avoids reacting to small timing fluctuations.
    if elapsed * 5 >= target * 4 && elapsed * 5 <= target * 6 {
        return current;
    }
    let estimate = (u128::from(current) * target / elapsed).max(1);
    // Bound each adjustment even when a counter or workload is noisy.
    estimate.clamp(
        u128::from(current.div_ceil(2)),
        u128::from(current.saturating_mul(2).min(limit)),
    ) as u32
}

/// Stateless C/Swift entry point. See next_stage_chunk.
#[unsafe(no_mangle)]
pub extern "C" fn air_stage_next_chunk(current: u32, elapsed: u64, target: u64, limit: u32) -> u32 {
    next_stage_chunk(current, elapsed, target, limit)
}

/// Advertise the launcher's lease mode to an engine. The marker is a
/// deadlock diagnostic, not proof of lock ownership or a security boundary.
pub fn configure_engine(command: &mut std::process::Command, full_lease: bool, cooperative: bool) {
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
    if cooperative {
        command.env("AI_RUNTIME_COOPERATIVE", "1");
    }
}

#[cfg(test)]
mod stage_chunk_tests {
    use super::next_stage_chunk;
    #[test]
    fn adjusts_with_deadband_and_bounded_steps() {
        assert_eq!(next_stage_chunk(8, 5, 10, 64), 16);
        assert_eq!(next_stage_chunk(8, 20, 10, 64), 4);
        assert_eq!(next_stage_chunk(8, 11, 10, 64), 8);
        assert_eq!(next_stage_chunk(8, 1, 10, 12), 12);
        assert_eq!(next_stage_chunk(8, 1000, 10, 64), 4);
        assert_eq!(next_stage_chunk(1, 1000, 10, 64), 1);
    }
    #[test]
    fn handles_missing_and_extreme_measurements() {
        assert_eq!(next_stage_chunk(0, 0, 10, 64), 1);
        assert_eq!(next_stage_chunk(100, 1, 0, 64), 64);
        assert_eq!(next_stage_chunk(8, 1, 10, 0), 0);
        assert_eq!(next_stage_chunk(u32::MAX, 1, u64::MAX, u32::MAX), u32::MAX);
    }
}
