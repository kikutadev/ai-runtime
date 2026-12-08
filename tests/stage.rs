use ai_runtime::StageGate;
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "air-stage-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
    fn cmd(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ai-runtime"));
        command.env("AI_RUNTIME_STATE_DIR", &self.0);
        command
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn gate_shares_lease_with_cli_and_releases_on_drop() {
    let s = Scratch::new();
    let mut a = StageGate::open_in(&s.0).unwrap();
    let mut b = StageGate::open_in(&s.0).unwrap();
    let guard = a.enter().unwrap();
    assert!(b.try_enter().unwrap().is_none());
    assert_eq!(
        s.cmd()
            .args(["direct", "--try", "--", "/usr/bin/true"])
            .output()
            .unwrap()
            .status
            .code(),
        Some(75)
    );
    drop(guard);
    {
        let _other = b.try_enter().unwrap().unwrap();
        assert!(a.try_enter().unwrap().is_none());
    }
    assert!(
        s.cmd()
            .args(["direct", "--try", "--", "/usr/bin/true"])
            .status()
            .unwrap()
            .success()
    );
    let _again = a.enter().unwrap();
}

#[test]
fn gate_rejects_symlink_and_preserves_target() {
    let s = Scratch::new();
    fs::write(s.0.join("target"), b"original").unwrap();
    std::os::unix::fs::symlink(s.0.join("target"), s.0.join("gpu.lock")).unwrap();
    assert!(StageGate::open_in(&s.0).is_err());
    assert_eq!(fs::read(s.0.join("target")).unwrap(), b"original");
}

// Invoked in a separate process so environment configuration is isolated.
#[test]
fn child_gate_env_contract() {
    match std::env::var("AIR_STAGE_TEST_EXPECT").as_deref() {
        Ok("disabled") => assert!(StageGate::from_env().unwrap().is_none()),
        Ok("enabled") => {
            let mut gate = StageGate::from_env().unwrap().unwrap();
            let _guard = gate
                .try_enter()
                .unwrap()
                .expect("cooperative launcher must not hold whole lease");
        }
        Ok("rejected") => {
            let error = StageGate::from_env()
                .err()
                .expect("must reject nested lease");
            assert!(error.to_string().contains("whole-process GPU lease"));
        }
        Ok("invalid") => assert!(StageGate::from_env().is_err()),
        _ => (),
    }
}

#[test]
fn launchers_configure_stage_mode_and_reject_self_deadlock() {
    let s = Scratch::new();
    let exe = std::env::current_exe().unwrap();
    for supervise in [false, true] {
        for (resource, expected) in [
            ("gpu", "rejected"),
            ("cooperative", "enabled"),
            ("cpu", "disabled"),
        ] {
            let mut cmd = s.cmd();
            cmd.args(["direct", "--resource", resource]);
            if supervise {
                cmd.arg("--supervise");
            }
            let out = cmd
                .arg("--")
                .arg(&exe)
                .args(["--exact", "child_gate_env_contract"])
                .env_remove("AI_RUNTIME_GPU_LEASE_HELD")
                .env(
                    "AI_RUNTIME_COOPERATIVE",
                    if resource == "gpu" { "1" } else { "0" },
                )
                .env("AIR_STAGE_TEST_EXPECT", expected)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{resource}: {}",
                String::from_utf8_lossy(&out.stdout)
            );
        }
    }
    let out = Command::new(&exe)
        .args(["--exact", "child_gate_env_contract"])
        .env("AI_RUNTIME_COOPERATIVE", "invalid")
        .env("AIR_STAGE_TEST_EXPECT", "invalid")
        .output()
        .unwrap();
    assert!(out.status.success());
}
