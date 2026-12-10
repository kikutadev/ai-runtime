#![cfg(target_os = "macos")]
use serde_json::{Value, json};
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

struct Broker {
    dir: PathBuf,
    child: Child,
}
impl Broker {
    fn new(policy: Option<Value>) -> Self {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = PathBuf::from(format!(
            "/tmp/air-broker-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let mut cmd = Self::command(&dir);
        cmd.arg("serve").stdout(Stdio::null()).stderr(Stdio::null());
        if let Some(policy) = policy {
            let path = dir.join("policy.json");
            fs::write(&path, serde_json::to_vec(&policy).unwrap()).unwrap();
            cmd.arg("--policy").arg(path);
        }
        let child = cmd.spawn().unwrap();
        let mut broker = Self { dir, child };
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if broker.call(&["jobs"]).status.success() {
                break;
            }
            assert!(broker.child.try_wait().unwrap().is_none(), "broker exited");
            assert!(Instant::now() < deadline, "broker startup timeout");
            std::thread::sleep(Duration::from_millis(10));
        }
        broker
    }
    fn command(dir: &Path) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_ai-runtime"));
        cmd.env("AI_RUNTIME_STATE_DIR", dir);
        cmd
    }
    fn call(&self, args: &[&str]) -> Output {
        Self::command(&self.dir).args(args).output().unwrap()
    }
    fn get(&self, args: &[&str]) -> Value {
        let out = self.call(args);
        assert!(
            out.status.success(),
            "{args:?}: status={} stdout={} stderr={}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    }
    fn submit(&self, args: &[&str]) -> String {
        let mut argv = vec!["submit"];
        argv.extend_from_slice(args);
        self.get(&argv)["id"].as_u64().unwrap().to_string()
    }
    fn until(&self, id: &str, state: &str) {
        let deadline = Instant::now() + Duration::from_secs(3);
        while self.get(&["job", id])["state"] != state {
            assert!(Instant::now() < deadline, "job {id} did not reach {state}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    fn restart(&mut self) {
        self.shutdown();
        self.child = Self::command(&self.dir)
            .args(["serve", "--policy"])
            .arg(self.dir.join("policy.json"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while !self.call(&["jobs"]).status.success() {
            assert!(self.child.try_wait().unwrap().is_none());
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    fn shutdown(&mut self) {
        assert_eq!(self.get(&["shutdown"])["stopped"], true);
        assert!(self.child.wait().unwrap().success());
        assert!(!self.dir.join("broker.sock").exists());
    }
}
impl Drop for Broker {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            unsafe {
                libc::kill(self.child.id() as i32, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(4);
            loop {
                if !matches!(self.child.try_wait(), Ok(None)) {
                    break;
                }
                if Instant::now() >= deadline {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn priority_logs_wait_cancel_and_singleton() {
    let mut b = Broker::new(None);
    assert!(!b.call(&["serve"]).status.success());
    let marker = b.dir.join("release");
    let marker = marker.to_str().unwrap();
    let first = b.submit(&[
        "--",
        "/bin/sh",
        "-c",
        "i=0; while [ ! -e \"$1\" ]; do i=$((i+1)); [ $i -lt 250 ] || exit 9; sleep .02; done",
        "sh",
        marker,
    ]);
    b.until(&first, "running");
    let low = b.submit(&["--", "/bin/sh", "-c", "printf low"]);
    let high = b.submit(&[
        "--priority",
        "9",
        "--",
        "/bin/sh",
        "-c",
        "printf high; printf err >&2; sleep .1",
    ]);
    let queued = b.submit(&["--", "/usr/bin/true"]);
    assert_eq!(b.get(&["cancel", &queued])["state"], "cancelled");
    assert_eq!(b.call(&["wait", &queued]).status.code(), Some(130));
    assert!(!b.call(&["shutdown"]).status.success());
    fs::write(marker, b"").unwrap();
    b.until(&high, "running");
    assert_eq!(b.get(&["job", &low])["state"], "queued");
    let result = b.get(&["wait", &high]);
    assert_eq!(
        fs::read_to_string(result["stdout"].as_str().unwrap()).unwrap(),
        "high"
    );
    assert_eq!(
        fs::read_to_string(result["stderr"].as_str().unwrap()).unwrap(),
        "err"
    );
    assert_eq!(b.get(&["wait", &low])["state"], "succeeded");
    assert_eq!(b.get(&["wait", &first])["state"], "succeeded");
    let running = b.submit(&["--", "/bin/sleep", "10"]);
    b.until(&running, "running");
    b.get(&["cancel", &running]);
    let cancelled = b.call(&["wait", &running]);
    assert_eq!(cancelled.status.code(), Some(130));
    assert_eq!(
        serde_json::from_slice::<Value>(&cancelled.stdout).unwrap()["state"],
        "cancelled"
    );
    let missing = b.submit(&["--", "/nonexistent-ai-runtime-engine"]);
    assert_eq!(b.call(&["wait", &missing]).status.code(), Some(127));
    b.shutdown();
}

#[test]
fn broker_signal_drains_jobs_and_releases_lease() {
    let mut b = Broker::new(None);
    let running = b.submit(&["--record", "signal-running", "--", "/bin/sleep", "10"]);
    b.until(&running, "running");
    let marker = b.dir.join("must-not-run");
    let queued = b.submit(&[
        "--record",
        "signal-queued",
        "--",
        "/usr/bin/touch",
        marker.to_str().unwrap(),
    ]);
    assert_eq!(b.get(&["job", &queued])["state"], "queued");
    assert_eq!(
        String::from_utf8_lossy(&b.call(&["status"]).stdout).trim(),
        "busy"
    );

    assert_eq!(unsafe { libc::kill(b.child.id() as i32, libc::SIGTERM) }, 0);
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        if let Some(status) = b.child.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "broker failed to drain on SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(!marker.exists());
    assert!(!b.dir.join("broker.sock").exists());
    assert!(
        b.call(&["direct", "--try", "--", "/usr/bin/true"])
            .status
            .success()
    );
    let history = b.get(&["history"]);
    let groups = history["groups"].as_array().unwrap();
    for label in ["signal-running", "signal-queued"] {
        let group = groups.iter().find(|g| g["label"] == label).unwrap();
        assert_eq!(group["cancelled"], 1, "{group}");
    }
}

#[test]
fn terminal_retention_evicts_oldest_completed_not_live_job() {
    let mut b = Broker::new(None);
    if b.get(&["metrics"])["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let long = b.submit(&["--resource", "cpu", "--", "/bin/sleep", "60"]);
    b.until(&long, "running");
    for _ in 0..256 {
        let id = b.submit(&["--resource", "cpu", "--", "/usr/bin/true"]);
        assert_eq!(b.get(&["wait", &id])["state"], "succeeded");
    }
    let rows = b.get(&["jobs"]);
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 256);
    assert_eq!(rows[0]["id"], 1);
    assert_eq!(rows[0]["state"], "running");
    assert_eq!(rows[1]["id"], 3);
    assert_eq!(rows.last().unwrap()["id"], 257);
    assert!(
        rows.windows(2)
            .all(|p| p[0]["id"].as_u64() < p[1]["id"].as_u64())
    );
    assert!(!b.call(&["job", "2"]).status.success());
    assert_eq!(b.get(&["cancel", "257"])["state"], "succeeded");
    assert!(!b.call(&["shutdown"]).status.success());
    b.get(&["cancel", &long]);
    assert_eq!(b.call(&["wait", &long]).status.code(), Some(130));
    b.shutdown();
}

#[test]
fn broker_crash_preserves_gpu_lease_without_inheriting_into_cpu_jobs() {
    let mut b = Broker::new(None);
    let pressure = b.get(&["metrics"]);
    if pressure["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let gpu_ready = b.dir.join("gpu-ready");
    let cpu_ready = b.dir.join("cpu-ready");
    let gpu_release = b.dir.join("gpu-release");
    let cpu_release = b.dir.join("cpu-release");
    let source = "import pathlib,sys,time\nready,release=map(pathlib.Path,sys.argv[1:])\nready.touch()\nend=time.monotonic()+8\nwhile not release.exists() and time.monotonic()<end: time.sleep(.01)\nready.with_suffix('.done').touch()";
    let gpu = b.submit(&[
        "--",
        "/usr/bin/python3",
        "-c",
        source,
        gpu_ready.to_str().unwrap(),
        gpu_release.to_str().unwrap(),
    ]);
    b.until(&gpu, "running");
    let cpu = b.submit(&[
        "--resource",
        "cpu",
        "--",
        "/usr/bin/python3",
        "-c",
        source,
        cpu_ready.to_str().unwrap(),
        cpu_release.to_str().unwrap(),
    ]);
    b.until(&cpu, "running");
    let deadline = Instant::now() + Duration::from_secs(3);
    while !gpu_ready.exists() || !cpu_ready.exists() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    b.child.kill().unwrap();
    b.child.wait().unwrap();
    assert_eq!(
        b.call(&["direct", "--try", "--", "/usr/bin/true"])
            .status
            .code(),
        Some(75)
    );
    fs::write(&gpu_release, b"").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if b.call(&["direct", "--try", "--", "/usr/bin/true"])
            .status
            .success()
        {
            break;
        }
        assert!(Instant::now() < deadline, "CPU child retained GPU lease");
        std::thread::sleep(Duration::from_millis(10));
    }
    fs::write(&cpu_release, b"").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !cpu_ready.with_extension("done").exists() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn cancellation_kills_group_even_when_leader_exits_first() {
    let mut b = Broker::new(None);
    let ready = b.dir.join("descendant-ready");
    let late = b.dir.join("descendant-survived");
    // Descendant ignores TERM, leader uses the default disposition. Both
    // remain in the broker-created process group.
    let source = "import os,signal,sys,time,pathlib\nif os.fork()==0:\n signal.signal(signal.SIGTERM,signal.SIG_IGN)\n pathlib.Path(sys.argv[1]).touch()\n time.sleep(1.2)\n pathlib.Path(sys.argv[2]).touch()\n os._exit(0)\nelse: time.sleep(5)";
    let id = b.submit(&[
        "--",
        "/usr/bin/python3",
        "-c",
        source,
        ready.to_str().unwrap(),
        late.to_str().unwrap(),
    ]);
    let deadline = Instant::now() + Duration::from_secs(3);
    while !ready.exists() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    b.get(&["cancel", &id]);
    assert_eq!(b.call(&["wait", &id]).status.code(), Some(130));
    std::thread::sleep(Duration::from_millis(1300));
    assert!(!late.exists(), "cancelled descendant continued to execute");
    assert!(
        b.call(&["direct", "--try", "--", "/usr/bin/true"])
            .status
            .success()
    );
    b.shutdown();
}

#[test]
fn external_lease_is_respected_and_cpu_bypasses() {
    let mut b = Broker::new(None);
    let mut external = Broker::command(&b.dir)
        .args(["direct", "--", "/bin/sleep", ".6"])
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while String::from_utf8_lossy(&b.call(&["status"]).stdout).trim() != "busy" {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    let gpu = b.submit(&["--", "/usr/bin/true"]);
    let cpu = b.submit(&["--resource", "cpu", "--", "/usr/bin/true"]);
    assert_eq!(b.get(&["wait", &cpu])["state"], "succeeded");
    assert_eq!(b.get(&["job", &gpu])["state"], "queued");
    assert!(external.wait().unwrap().success());
    assert_eq!(b.get(&["wait", &gpu])["state"], "succeeded");
    b.shutdown();
}

#[test]
fn slow_socket_client_can_send_after_accept() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixStream;
    let mut b = Broker::new(None);
    for _ in 0..10 {
        let mut stream = UnixStream::connect(b.dir.join("broker.sock")).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        std::thread::sleep(Duration::from_millis(5));
        stream.write_all(b"{\"op\":\"jobs\"}\n").unwrap();
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).unwrap();
        let response: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["ok"], true);
    }
    b.shutdown();
}

#[test]
fn broker_persists_individual_history_across_shutdown() {
    let mut b = Broker::new(None);
    let first = b.submit(&["--record", "profile-a", "--", "/bin/sleep", ".3"]);
    b.until(&first, "running");
    let cancelled = b.submit(&["--record", "profile-b", "--", "/usr/bin/true"]);
    b.get(&["cancel", &cancelled]);
    assert_eq!(b.call(&["wait", &cancelled]).status.code(), Some(130));
    assert_eq!(b.get(&["wait", &first])["state"], "succeeded");
    let failed = b.submit(&["--record", "profile-a", "--", "/bin/sh", "-c", "exit 42"]);
    assert_eq!(b.call(&["wait", &failed]).status.code(), Some(42));
    b.shutdown();
    let h = b.get(&["history"]);
    let groups = h["groups"].as_array().unwrap();
    let a = groups.iter().find(|g| g["label"] == "profile-a").unwrap();
    assert_eq!(a["succeeded"], 1);
    assert_eq!(a["failed"], 1);
    assert!(
        a["successful_observed_child_peak_footprint_bytes"]["max"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(a["run_ms"]["median"].as_u64().unwrap() >= 250);
    let c = groups.iter().find(|g| g["label"] == "profile-b").unwrap();
    assert_eq!(c["cancelled"], 1);
    assert_eq!(c["failed"], 0);
}

#[test]
fn disconnected_waiters_release_capacity_without_cancelling_job() {
    use std::io::Write;
    use std::os::unix::net::UnixStream;
    let mut b = Broker::new(None);
    let marker = b.dir.join("release-wait");
    let id = b.submit(&[
        "--",
        "/bin/sh",
        "-c",
        "while [ ! -e \"$1\" ]; do sleep .05; done",
        "sh",
        marker.to_str().unwrap(),
    ]);
    b.until(&id, "running");
    for _ in 0..3 {
        let mut sockets = Vec::new();
        for _ in 0..45 {
            let mut stream = UnixStream::connect(b.dir.join("broker.sock")).unwrap();
            writeln!(
                stream,
                "{}",
                json!({"op":"wait","id":id.parse::<u64>().unwrap()})
            )
            .unwrap();
            sockets.push(stream);
        }
        std::thread::sleep(Duration::from_millis(100));
        drop(sockets);
        std::thread::sleep(Duration::from_millis(600));
        assert_eq!(b.get(&["job", &id])["state"], "running");
    }
    let mut waiter = Broker::command(&b.dir)
        .args(["wait", &id])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert!(waiter.try_wait().unwrap().is_none());
    fs::write(marker, b"").unwrap();
    assert!(waiter.wait_with_output().unwrap().status.success());
    b.shutdown();
}

#[test]
fn broker_reaps_short_lived_jobs_without_losing_exit_status() {
    let mut b = Broker::new(None);
    for i in 0..40 {
        let expected = if i % 3 == 0 { 42 } else { 0 };
        let code = expected.to_string();
        let id = b.submit(&[
            "--record",
            "fast-exit",
            "--",
            "/bin/sh",
            "-c",
            "exit \"$1\"",
            "sh",
            &code,
        ]);
        let out = b.call(&["wait", &id]);
        assert_eq!(
            out.status.code(),
            Some(expected),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
    b.shutdown();
}

#[test]
fn run_preserves_environment_cwd_output_and_exit() {
    let mut b = Broker::new(None);
    let out = Broker::command(&b.dir)
        .current_dir(&b.dir)
        .env("AIR_RUN_TEST", "caller value")
        .args([
            "run",
            "--resource",
            "cpu",
            "--record",
            "run-test",
            "--",
            "/bin/sh",
            "-c",
            "printf '%s|%s' \"$AIR_RUN_TEST\" \"$(pwd -P)\"; printf 'stderr' >&2; exit 7",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(7));
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        format!("caller value|{}", b.dir.canonicalize().unwrap().display())
    );
    assert_eq!(out.stderr, b"stderr");
    b.shutdown();
}

#[test]
fn run_signal_cancels_managed_job() {
    let mut b = Broker::new(None);
    let mut child = Broker::command(&b.dir)
        .args(["run", "--resource", "cpu", "--", "/bin/sleep", "30"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let jobs = b.get(&["jobs"]);
        if jobs
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["state"] == "running")
        {
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("run did not start");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    unsafe {
        libc::kill(child.id() as i32, libc::SIGTERM);
    }
    let deadline = Instant::now() + Duration::from_secs(4);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("run did not cancel");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(status.code(), Some(130));
    assert_eq!(b.get(&["job", "1"])["state"], "cancelled");
    b.shutdown();
}

#[test]
fn run_uses_one_completion_wait() {
    run_completion_protocol(false);
}

#[test]
fn run_falls_back_to_job_query_without_resubmitting() {
    run_completion_protocol(true);
}

fn run_completion_protocol(saturated: bool) {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;
    let dir = PathBuf::from(format!(
        "/tmp/air-run-wait-{}-{}",
        std::process::id(),
        saturated
    ));
    fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let listener = UnixListener::bind(dir.join("broker.sock")).unwrap();
    let worker = std::thread::spawn(move || {
        let mut ops = Vec::new();
        for i in 0..if saturated { 3 } else { 2 } {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut line = String::new();
            BufReader::new(&stream).read_line(&mut line).unwrap();
            let request: Value = serde_json::from_str(&line).unwrap();
            ops.push(request["op"].as_str().unwrap().to_owned());
            if i == 1 {
                std::thread::sleep(Duration::from_millis(350));
                if saturated {
                    writeln!(
                        stream,
                        "{}",
                        json!({"ok":false,"error":"too many outstanding waits"})
                    )
                    .unwrap();
                    continue;
                }
            }
            let row = json!({"ok":true,"result":{"id":1,
                "state":if i == 0 {"running"} else {"succeeded"},
                "exit_code":0}});
            writeln!(stream, "{row}").unwrap();
        }
        ops
    });
    let out = Broker::command(&dir)
        .args(["run", "--resource", "cpu", "--", "/usr/bin/true"])
        .output()
        .unwrap();
    let ops = worker.join().unwrap();
    fs::remove_dir_all(&dir).unwrap();
    assert!(out.status.success(), "{:?}", out);
    assert_eq!(
        ops,
        if saturated {
            vec!["submit", "wait", "job"]
        } else {
            vec!["submit", "wait"]
        }
    );
}

#[test]
fn run_streams_before_completion_without_duplicate_output() {
    use std::io::{BufRead, BufReader};
    let mut b = Broker::new(None);
    let release = b.dir.join("release");
    let mut child=Broker::command(&b.dir).args(["run","--resource","cpu","--","/bin/sh","-c",
        "printf 'first\n'; i=0; while [ ! -e \"$1\" ]; do i=$((i+1)); [ $i -lt 100 ] || exit 9; sleep .03; done; printf 'last\n'",
        "sh",release.to_str().unwrap()]).stdout(Stdio::piped()).spawn().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let out = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(out).lines() {
            if tx.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    let first = rx.recv_timeout(Duration::from_secs(2));
    fs::write(release, b"").unwrap();
    let status = child.wait().unwrap();
    reader.join().unwrap();
    assert_eq!(first.unwrap(), "first");
    assert!(status.success());
    assert_eq!(rx.into_iter().collect::<Vec<_>>(), ["last"]);
    b.shutdown();
}

#[test]
fn engine_allocation_report_is_attributed_to_direct_child() {
    let mut b = Broker::new(None);
    let script = "import json,os,time; p=os.environ['AI_RUNTIME_METAL_REPORT']; fd=os.open(p,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600); f=os.fdopen(fd,'w'); json.dump(dict(version=1,pid=os.getpid(),peak_allocated_bytes=268435456,allocation_samples=8,work=dict(completed_requests=4,input_tokens=18),command_timing=dict(completed=3,missing_gpu_times=0,encode_ms=1.25,commit_ms=.5,host_wait_ms=2.5,gpu_ms=2.0,max_gpu_ms=1.0)),f); f.close(); time.sleep(.6)";
    let id = b.submit(&[
        "--record",
        "engine-report",
        "--",
        "/usr/bin/python3",
        "-c",
        script,
    ]);
    let r = b.get(&["wait", &id]);
    assert_eq!(r["state"], "succeeded");
    assert_eq!(r["broker_evidence"]["engine_report_status"], "accepted");
    assert_eq!(
        r["broker_evidence"]["engine_allocation"]["peak_allocated_bytes"],
        268435456
    );
    assert_eq!(
        r["broker_evidence"]["engine_allocation"]["command_timing"]["completed"],
        3
    );
    let bad_work = script.replace("input_tokens=18", "input_tokens=0");
    let id = b.submit(&[
        "--record",
        "engine-report-invalid-work",
        "--",
        "/usr/bin/python3",
        "-c",
        &bad_work,
    ]);
    let r = b.get(&["wait", &id]);
    assert_eq!(r["state"], "succeeded");
    assert_eq!(r["broker_evidence"]["engine_report_status"], "invalid");
    let bad = script.replace("pid=os.getpid()", "pid=1");
    let id = b.submit(&[
        "--record",
        "engine-report-invalid",
        "--",
        "/usr/bin/python3",
        "-c",
        &bad,
    ]);
    let r = b.get(&["wait", &id]);
    assert_eq!(r["state"], "succeeded");
    assert_eq!(r["broker_evidence"]["engine_report_status"], "invalid");
    assert!(r["broker_evidence"]["engine_allocation"].is_null());
    b.shutdown();
}

#[test]
fn memory_fit_parallel_wait_and_release() {
    let mut b = Broker::new(Some(
        json!({"memory_budget_mib":768,"models":{"a":512,"b":256,"c":512}}),
    ));
    let release = b.dir.join("release");
    let release = release.to_str().unwrap();
    let a = b.submit(&[
        "--record",
        "a",
        "--",
        "/bin/sh",
        "-c",
        "while [ ! -f \"$1\" ]; do sleep .03; done",
        "sh",
        release,
    ]);
    b.until(&a, "running");
    let c = b.submit(&["--record", "c", "--", "/bin/sleep", ".2"]);
    let bb = b.submit(&["--record", "b", "--", "/bin/sleep", ".6"]);
    b.until(&bb, "running");
    assert_eq!(b.get(&["job", &c])["state"], "queued");
    assert_eq!(b.get(&["job", &c])["wait_reason"], "memory");
    let bb = b.get(&["wait", &bb]);
    assert_eq!(bb["broker_evidence"]["peak_gpu_children"], 2);
    fs::write(release, "").unwrap();
    let a = b.get(&["wait", &a]);
    let c = b.get(&["wait", &c]);
    assert_eq!(a["broker_evidence"]["peak_gpu_children"], 2);
    assert!(c["started_us"].as_u64().unwrap() >= a["ended_us"].as_u64().unwrap());
    assert_eq!(c["broker_evidence"]["expected_mib"], 512);
    b.shutdown();
}

#[test]
fn one_observation_is_enough_and_survives_restart() {
    let mut b = Broker::new(Some(
        json!({"memory_budget_mib":1024,"models":{"known":256}}),
    ));
    // Test the data path with an attributed allocation report, without
    // pretending that the Python sleeper is a real model benchmark.
    let source = "import json,os,time\nwith os.fdopen(os.open(os.environ['AI_RUNTIME_METAL_REPORT'],os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'w') as f: json.dump(dict(version=1,pid=os.getpid(),peak_allocated_bytes=268435456,allocation_samples=5),f)\ntime.sleep(.9)";
    let first = b.submit(&["--record", "new", "--", "/usr/bin/python3", "-c", source]);
    b.until(&first, "running");
    let second = b.submit(&["--record", "known", "--", "/bin/sleep", ".1"]);
    assert_eq!(b.get(&["job", &second])["state"], "queued");
    let first = b.get(&["wait", &first]);
    assert_eq!(first["broker_evidence"]["expected_mib"], Value::Null);
    assert_eq!(first["broker_evidence"]["observed_peak_mib"], 256);
    let second = b.get(&["wait", &second]);
    assert!(second["started_us"].as_u64().unwrap() >= first["ended_us"].as_u64().unwrap());
    assert_eq!(b.get(&["policy"])["models"]["new"], 256);
    b.restart();
    assert_eq!(b.get(&["policy"])["models"]["new"], 256);
    let first = b.submit(&["--record", "new", "--", "/usr/bin/python3", "-c", source]);
    b.until(&first, "running");
    let second = b.submit(&["--record", "known", "--", "/bin/sleep", ".3"]);
    let second = b.get(&["wait", &second]);
    let first = b.get(&["wait", &first]);
    assert_eq!(first["broker_evidence"]["peak_gpu_children"], 2);
    assert_eq!(second["broker_evidence"]["peak_gpu_children"], 2);
    b.shutdown();
}
