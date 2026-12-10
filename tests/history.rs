#![cfg(target_os = "macos")]
use serde_json::Value;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    fs,
    path::PathBuf,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "air-history-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
    fn cmd(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_ai-runtime"));
        cmd.env("AI_RUNTIME_STATE_DIR", &self.0)
            .env_remove("AI_RUNTIME_GPU_LEASE_HELD");
        cmd
    }
    fn records(&self) -> Vec<Value> {
        fs::read_dir(self.0.join("history"))
            .unwrap()
            .filter_map(|e| {
                let p = e.unwrap().path();
                (p.extension().and_then(|e| e.to_str()) == Some("json"))
                    .then(|| serde_json::from_slice(&fs::read(p).unwrap()).unwrap())
            })
            .collect()
    }
    fn history(&self) -> Value {
        let out = self.cmd().arg("history").output().unwrap();
        assert!(out.status.success());
        serde_json::from_slice(&out.stdout).unwrap()
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn records_success_failure_signal_and_no_arguments() {
    let s = Scratch::new();
    let secret = "private-example-prompt";
    let out = s
        .cmd()
        .args([
            "direct",
            "--record",
            "test",
            "--",
            "/bin/sh",
            "-c",
            "printf '%s' \"$1\"; exit 42",
            "sh",
            secret,
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(42));
    assert_eq!(out.stdout, secret.as_bytes());
    assert!(
        s.cmd()
            .args(["direct", "--record", "test", "--", "/bin/sleep", "1.1"])
            .status()
            .unwrap()
            .success()
    );
    let signal = s
        .cmd()
        .args([
            "direct",
            "--record",
            "test",
            "--",
            "/bin/sh",
            "-c",
            "kill -TERM $$",
        ])
        .status()
        .unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(signal.signal(), Some(libc::SIGTERM));
    let rows = s.records();
    assert_eq!(rows.len(), 3);
    assert!(!serde_json::to_string(&rows).unwrap().contains(secret));
    let ok = rows.iter().find(|r| r["state"] == "succeeded").unwrap();
    assert!(ok["during_run"]["samples"].as_u64().unwrap() >= 3);
    assert!(ok["run_ms"].as_u64().unwrap() >= 1000);
    assert!(ok["child_peak_rss_bytes"].as_u64().unwrap() > 0);
    assert!(ok["child_footprint_samples"].as_u64().unwrap() >= 2);
    assert!(ok["observed_child_peak_footprint_bytes"].as_u64().unwrap() > 0);
    assert!(ok["tree_footprint"]["work_samples"].as_u64().unwrap() > 0);
    assert!(ok["tree_footprint"]["sampled_work"]["cpu_ns"].is_u64());
    assert!(ok["tree_footprint"]["last_work_sample_run_ms"].is_u64());

    let report = s.history();
    assert_eq!(report["groups"][0]["completed"], 3);
    assert_eq!(report["groups"][0]["failed"], 2);
    let footprint = &report["groups"][0]["successful_observed_child_peak_footprint_bytes"];
    assert_eq!(footprint["count"], 1);

    assert!(footprint["max"].as_u64().unwrap() > 0);
}
#[test]
fn concurrent_recording_and_busy_state() {
    let s = Scratch::new();
    let mut first = s
        .cmd()
        .args(["direct", "--record", "pair", "--", "/bin/sleep", ".4"])
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while s.cmd().arg("status").output().unwrap().stdout != b"busy\n" {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    let busy = s
        .cmd()
        .args(["direct", "--record", "pair", "--try", "--", "/usr/bin/true"])
        .output()
        .unwrap();
    assert_eq!(busy.status.code(), Some(75));
    let second = s
        .cmd()
        .args(["direct", "--record", "pair", "--", "/usr/bin/true"])
        .status()
        .unwrap();
    assert!(second.success() && first.wait().unwrap().success());
    let rows = s.records();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().any(|r| r["state"] == "busy"));
    assert!(
        rows.iter()
            .any(|r| r["queue_ms"].as_u64().unwrap_or(0) > 50)
    );
    assert_eq!(s.history()["groups"][0]["busy"], 1);
}
#[test]
fn killed_supervisor_leaves_incomplete_record_and_child_lease() {
    let s = Scratch::new();
    let marker = s.0.join("ready");
    let mut p = s
        .cmd()
        .args([
            "direct",
            "--record",
            "crash",
            "--",
            "/bin/sh",
            "-c",
            "touch \"$1\"; exec /bin/sleep 1",
            "sh",
        ])
        .arg(&marker)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !marker.exists() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(s.history()["groups"][0]["active"], 1);
    p.kill().unwrap();
    p.wait().unwrap();
    assert_eq!(
        s.cmd()
            .args(["direct", "--try", "--", "/usr/bin/true"])
            .output()
            .unwrap()
            .status
            .code(),
        Some(75)
    );
    assert_eq!(s.history()["groups"][0]["unfinished"], 1);
    assert_eq!(s.history()["groups"][0]["orphaned"], 1);
    let deadline = Instant::now() + Duration::from_secs(3);
    while s.cmd().arg("status").output().unwrap().stdout != b"idle\n" {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
}
#[test]
fn rejects_untrusted_history_directory() {
    let s = Scratch::new();
    let dir = s.0.join("history");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(
        !s.cmd()
            .args(["direct", "--record", "test", "--", "/usr/bin/true"])
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn records_nested_process_tree_footprint() {
    let s = Scratch::new();
    let status = s
        .cmd()
        .args([
            "direct",
            "--resource",
            "cpu",
            "--record",
            "tree",
            "--",
            "/bin/sh",
            "-c",
            "/bin/sh -c '/bin/sleep 1 & /bin/sleep 1 & wait' & wait",
        ])
        .status()
        .unwrap();
    assert!(status.success());
    let rows = s.records();
    let tree = &rows[0]["tree_footprint"];
    assert!(tree["samples"].as_u64().unwrap() >= 2);
    assert!(tree["max_processes"].as_u64().unwrap() >= 4, "{tree}");
    assert!(tree["peak_sampled_sum_bytes"].as_u64().unwrap() > 0);
    assert!(
        tree["largest_observed_lifetime_peak_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert_eq!(s.history()["groups"][0]["succeeded"], 1);
}
