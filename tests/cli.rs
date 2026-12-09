use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        static N: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "ai-runtime-test-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
    fn cmd(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_ai-runtime"));
        cmd.env("AI_RUNTIME_STATE_DIR", &self.0);
        cmd
    }
    fn status(&self) -> String {
        let result = self.cmd().arg("status").output().unwrap();
        assert!(result.status.success());
        String::from_utf8(result.stdout).unwrap().trim().into()
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn preserves_argv_streams_exit_and_signal() {
    let s = Scratch::new();
    let result = s
        .cmd()
        .args([
            "direct",
            "--",
            "/bin/sh",
            "-c",
            "printf '%s' \"$1\"; printf err >&2; exit 42",
            "sh",
            "space ; $(false)",
        ])
        .output()
        .unwrap();
    assert_eq!(result.stdout, b"space ; $(false)");
    assert_eq!(result.stderr, b"err");
    assert_eq!(result.status.code(), Some(42));
    let signal = s
        .cmd()
        .args(["direct", "--", "/bin/sh", "-c", "kill -TERM $$"])
        .status()
        .unwrap();
    assert_eq!(signal.signal(), Some(libc::SIGTERM));
    assert_eq!(s.status(), "idle");
}

#[test]
fn exclusive_gpu_cpu_bypass_and_crash_releases() {
    let s = Scratch::new();
    let mut first = s
        .cmd()
        .args(["direct", "--", "/bin/sleep", "10"])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while s.status() != "busy" {
        assert!(start.elapsed() < Duration::from_secs(3));
        std::thread::sleep(Duration::from_millis(5));
    }
    let busy = s
        .cmd()
        .args(["direct", "--try", "--", "/usr/bin/true"])
        .output()
        .unwrap();
    assert_eq!(busy.status.code(), Some(75));
    assert!(
        s.cmd()
            .args(["direct", "--resource", "cpu", "--", "/usr/bin/true"])
            .status()
            .unwrap()
            .success()
    );
    let mut waiting = s
        .cmd()
        .args(["direct", "--", "/usr/bin/true"])
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    assert!(waiting.try_wait().unwrap().is_none());
    first.kill().unwrap();
    first.wait().unwrap();
    assert!(waiting.wait().unwrap().success());
    assert_eq!(s.status(), "idle");
}

#[test]
fn rejects_insecure_directory_and_symlink_lock() {
    let s = Scratch::new();
    fs::set_permissions(&s.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(!s.cmd().arg("status").output().unwrap().status.success());
    fs::set_permissions(&s.0, fs::Permissions::from_mode(0o700)).unwrap();
    let target = s.0.join("target");
    fs::write(&target, b"untouched").unwrap();
    std::os::unix::fs::symlink(&target, s.0.join("gpu.lock")).unwrap();
    assert!(!s.cmd().arg("status").output().unwrap().status.success());
    assert_eq!(fs::read(target).unwrap(), b"untouched");
}

#[test]
fn validates_arguments_and_exec_errors() {
    let s = Scratch::new();
    for args in [
        &["direct"][..],
        &["direct", "--resource", "other", "--", "true"][..],
        &["status", "extra"][..],
    ] {
        assert_eq!(s.cmd().args(args).output().unwrap().status.code(), Some(2));
    }
    assert_eq!(
        s.cmd()
            .args(["direct", "--", "/nonexistent-ai-runtime-command"])
            .output()
            .unwrap()
            .status
            .code(),
        Some(127)
    );
    assert_eq!(s.status(), "idle");
}

#[cfg(target_os = "macos")]
#[test]
fn supervisor_retains_lease_after_engine_closes_fds() {
    use std::io::{BufRead, BufReader};
    let s = Scratch::new();
    let mut first = s
        .cmd()
        .args([
            "direct",
            "--supervise",
            "--",
            "/bin/sh",
            "-c",
            "exec 3>&- 4>&- 5>&- 6>&- 7>&- 8>&- 9>&-; printf 'ready\n'; exec /bin/sleep 10",
        ])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut ready = String::new();
    BufReader::new(first.stdout.take().unwrap())
        .read_line(&mut ready)
        .unwrap();
    assert_eq!(ready.trim(), "ready");
    assert_eq!(s.status(), "busy");
    assert_eq!(
        s.cmd()
            .args(["direct", "--try", "--", "/usr/bin/true"])
            .output()
            .unwrap()
            .status
            .code(),
        Some(75)
    );
    assert_eq!(unsafe { libc::kill(first.id() as i32, libc::SIGTERM) }, 0);
    let deadline = Instant::now() + Duration::from_secs(3);
    let status = loop {
        if let Some(status) = first.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = first.kill();
            let _ = first.wait();
            panic!("supervisor did not forward SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(status.signal(), Some(libc::SIGTERM));
    assert_eq!(s.status(), "idle");
}

#[cfg(target_os = "macos")]
#[test]
fn unrecorded_supervisor_crash_preserves_child_lease() {
    use std::io::{BufRead, BufReader};
    let s = Scratch::new();
    let mut parent = s
        .cmd()
        .args([
            "direct",
            "--supervise",
            "--",
            "/bin/sh",
            "-c",
            "printf 'ready\\n'; exec /bin/sleep 1",
        ])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut ready = String::new();
    BufReader::new(parent.stdout.take().unwrap())
        .read_line(&mut ready)
        .unwrap();
    assert_eq!(ready.trim(), "ready");
    parent.kill().unwrap();
    parent.wait().unwrap();
    assert_eq!(s.status(), "busy");
    let deadline = Instant::now() + Duration::from_secs(3);
    while s.status() != "idle" {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(target_os = "macos")]
#[test]
fn supervisor_handles_fast_exit_and_errors() {
    let s = Scratch::new();
    for _ in 0..20 {
        assert_eq!(
            s.cmd()
                .args(["direct", "--supervise", "--", "/bin/sh", "-c", "exit 42"])
                .status()
                .unwrap()
                .code(),
            Some(42)
        );
    }
    assert_eq!(
        s.cmd()
            .args([
                "direct",
                "--supervise",
                "--",
                "/nonexistent-ai-runtime-command"
            ])
            .output()
            .unwrap()
            .status
            .code(),
        Some(127)
    );
    assert_eq!(s.status(), "idle");
}

#[cfg(target_os = "macos")]
#[test]
fn telemetry_streams_samples_without_requiring_gpu_counters() {
    let s = Scratch::new();
    let output = s
        .cmd()
        .args(["metrics", "--samples", "3", "--interval-ms", "10"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    let rows: Vec<_> = stdout.lines().collect();
    assert_eq!(rows.len(), 3);
    for row in &rows {
        assert!(row.starts_with('{') && row.ends_with('}'));
        assert!(row.contains("\"gpu_busy_pct\":") && row.contains("\"sample_us\":"));
        assert!(
            row.contains("\"gpu_last_submission_pid\":")
                && row.contains("\"gpu_tiler_busy_pct\":")
                && row.contains("\"gpu_renderer_busy_pct\":")
        );
    }
    assert!(rows[0].contains("\"cpu_busy_pct\":null"));
}

#[test]
fn obsolete_execution_commands_are_rejected() {
    let s = Scratch::new();
    for command in ["plan", "batch", "dispatch"] {
        assert_eq!(
            s.cmd().arg(command).output().unwrap().status.code(),
            Some(2)
        );
    }
}
