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
fn large_valid_policy_response_preserves_all_profiles() {
    let path = format!("/fixture/{}", "x".repeat(600));
    let profiles: serde_json::Map<String, Value> = (0..1800)
        .map(|i| {
            (
                format!("class-{i:04}"),
                json!({"solo_ms":1000, "peak_mib":128, "cache_files":[path]}),
            )
        })
        .collect();
    let mut b = Broker::new(Some(json!({"memory_budget_mib":2048, "profiles":profiles})));
    let out = b.call(&["policy"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.len() > 1024 * 1024);
    let policy: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(policy["profiles"].as_object().unwrap().len(), 1800);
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
fn profiled_jobs_from_distinct_clients_overlap() {
    let policy = json!({
        "memory_budget_mib":200,
        "profiles":{"a":{"solo_ms":1000,"peak_mib":100},"b":{"solo_ms":100,"peak_mib":100}},
        "groups":[{"classes":["a","b"],"wall_ms":1000}]
    });
    let mut b = Broker::new(Some(policy));
    assert!(
        !b.call(&["submit", "--class", "unknown", "--", "/usr/bin/true"])
            .status
            .success()
    );
    let pressure: Value = serde_json::from_slice(&b.call(&["metrics"]).stdout).unwrap();
    if pressure["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let marker = b.dir.join("overlap");
    let marker = marker.to_str().unwrap();
    let first = b.submit(&[
        "--record",
        "a",
        "--",
        "/bin/sh",
        "-c",
        "i=0; while [ ! -e \"$1\" ]; do i=$((i+1)); [ $i -lt 150 ] || exit 9; sleep .02; done",
        "sh",
        marker,
    ]);
    b.until(&first, "running");
    assert_eq!(b.get(&["job", &first])["class"], "a");
    let second = b.submit(&["--record", "b", "--", "/usr/bin/touch", marker]);
    let second = b.get(&["wait", &second]);
    assert_eq!(second["state"], "succeeded");
    assert_eq!(second["class"], "b");
    assert_eq!(b.get(&["wait", &first])["state"], "succeeded");
    assert!(Path::new(marker).exists());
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
fn broker_advertises_engine_mode() {
    let mut b = Broker::new(None);
    let gpu = b.submit(&[
        "--",
        "/bin/sh",
        "-c",
        "test \"$AI_RUNTIME_GPU_LEASE_HELD\" = 1",
    ]);
    assert_eq!(b.get(&["wait", &gpu])["state"], "succeeded");
    let cooperative = b.submit(&[
        "--resource",
        "cooperative",
        "--",
        "/bin/sh",
        "-c",
        "test \"$AI_RUNTIME_COOPERATIVE\" = 1 && test \"$AI_RUNTIME_GPU_LEASE_HELD\" = 1 && test \"$AI_RUNTIME_MANAGED_STAGE\" = 1",
    ]);
    assert_eq!(b.get(&["wait", &cooperative])["state"], "succeeded");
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
    assert_eq!(a["source"], "broker");
    assert_eq!(a["succeeded"], 1);
    assert_eq!(a["failed"], 1);
    assert!(a["max_child_peak_rss_bytes"].as_u64().unwrap() > 0);
    assert!(a["successful_median_run_ms"].as_u64().unwrap() >= 250);
    let c = groups.iter().find(|g| g["label"] == "profile-b").unwrap();
    assert_eq!(c["cancelled"], 1);
    assert_eq!(c["failed"], 0);
    assert_eq!(h["unreadable_records"], 0);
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
fn shortest_policy_orders_waiting_jobs_without_overriding_priority() {
    let policy = json!({
        "queue_order":"shortest",
        "memory_budget_mib": 100,
        "profiles": {
            "long":{"solo_ms":1000,"peak_mib":50},
            "short":{"solo_ms":100,"peak_mib":50}
        },
        "groups":[]
    });
    let mut b = Broker::new(Some(policy));
    let gate = b.dir.join("gate");
    let gate = gate.to_str().unwrap();
    let log = b.dir.join("order");
    let log = log.to_str().unwrap();
    let first = b.submit(&[
        "--",
        "/bin/sh",
        "-c",
        "while [ ! -e \"$1\" ]; do sleep .01; done",
        "sh",
        gate,
    ]);
    b.until(&first, "running");
    let long = b.submit(&[
        "--class",
        "long",
        "--",
        "/bin/sh",
        "-c",
        "echo long >> \"$1\"",
        "sh",
        log,
    ]);
    let short = b.submit(&[
        "--class",
        "short",
        "--",
        "/bin/sh",
        "-c",
        "echo short >> \"$1\"",
        "sh",
        log,
    ]);
    let priority = b.submit(&[
        "--class",
        "long",
        "--priority",
        "1",
        "--",
        "/bin/sh",
        "-c",
        "echo priority >> \"$1\"",
        "sh",
        log,
    ]);
    fs::write(gate, b"").unwrap();
    for id in [&first, &long, &short, &priority] {
        assert_eq!(b.get(&["wait", id])["state"], "succeeded");
    }
    assert_eq!(fs::read_to_string(log).unwrap(), "priority\nshort\nlong\n");
    b.shutdown();
}

#[test]
fn memory_first_runs_four_unmeasured_jobs_and_blocks_fifth() {
    let policy = json!({
        "admission":"memory_first", "max_gpu_jobs":8, "reserve_free_mib":0,
        "memory_budget_mib":256,
        "profiles":{"a":{"solo_ms":1000,"peak_mib":64}}, "groups":[]
    });
    let mut b = Broker::new(Some(policy));
    let metrics = b.get(&["metrics"]);
    if metrics["memory_pressure_raw"] != 1
        || metrics["memory_free_bytes"].as_u64().unwrap_or(0) < 256 * 1024 * 1024
    {
        b.shutdown();
        return;
    }
    let marker = b.dir.join("release");
    let marker = marker.to_str().unwrap();
    let ids: Vec<_> = (0..4)
        .map(|_| {
            b.submit(&[
        "--class","a","--","/bin/sh","-c",
        "i=0; while [ ! -e \"$1\" ]; do i=$((i+1)); [ $i -lt 300 ] || exit 9; sleep .02; done",
        "sh", marker
    ])
        })
        .collect();
    for id in &ids {
        b.until(id, "running");
    }
    let fifth = b.submit(&["--class", "a", "--", "/usr/bin/true"]);
    assert_eq!(b.get(&["job", &fifth])["state"], "queued");
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(b.get(&["job", &fifth])["wait_reason"], "memory_budget");
    fs::write(marker, b"").unwrap();
    let done: Vec<_> = ids.iter().map(|id| b.get(&["wait", id])).collect();
    for row in &done {
        assert_eq!(row["state"], "succeeded");
        assert!(row["submitted_us"].as_u64().unwrap() <= row["started_us"].as_u64().unwrap());
    }
    let last_start = done
        .iter()
        .map(|r| r["started_us"].as_u64().unwrap())
        .max()
        .unwrap();
    let first_end = done
        .iter()
        .map(|r| r["ended_us"].as_u64().unwrap())
        .min()
        .unwrap();
    assert!(last_start < first_end);
    let fifth = b.get(&["wait", &fifth]);
    assert_eq!(fifth["state"], "succeeded");
    assert!(fifth["started_us"].as_u64().unwrap() >= first_end);
    assert!(
        fifth["broker_evidence"]["queue_reason_us"]["memory_budget"]
            .as_u64()
            .unwrap()
            >= 50_000
    );
    assert_eq!(done[0]["broker_evidence"]["peak_gpu_children"], 4);
    let history = b.get(&["history"]);
    let rows = history["groups"].as_array().unwrap();
    let evidence = &rows.iter().find(|r| r["label"] == "a").unwrap()["broker_evidence"];
    assert_eq!(evidence["observed_runs"], 5);
    assert_eq!(
        fifth["broker_evidence"]["admission_shortfalls"]["memory_budget"],
        json!({"required_mib":320,"available_mib":256,"cohort_jobs":5})
    );
    assert_eq!(evidence["admission_shortfalls"]["memory_budget"]["jobs"], 1);
    assert_eq!(
        evidence["admission_shortfalls"]["memory_budget"]["max_deficit_mib"],
        64
    );

    let reservation = &evidence["reservations"][0];
    assert_eq!(reservation["class"], "a");
    assert_eq!(reservation["declared_peak_mib"], 64);
    assert_eq!(reservation["evidence"]["successful_runs"], 5);
    assert_eq!(reservation["evidence"]["unsuccessful_runs"], 0);
    assert!(
        evidence["queue_reason_us"]["memory_budget"]
            .as_u64()
            .unwrap()
            >= 50_000
    );
    // The fifth can overlap the three remaining children after the first
    // finishes, so either four or five records may observe a peak of four.
    assert!(
        (4..=5).contains(
            &evidence["successful_run_by_peak_gpu_children"]["4"]["count"]
                .as_u64()
                .unwrap()
        )
    );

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
fn broker_records_wrapped_child_tree() {
    let mut b = Broker::new(None);
    let id = b.submit(&[
        "--resource",
        "cpu",
        "--record",
        "tree",
        "--",
        "/bin/sh",
        "-c",
        "/bin/sleep .8 & /bin/sleep .8 & wait",
    ]);
    assert_eq!(b.get(&["wait", &id])["state"], "succeeded");
    let history = b.get(&["history"]);
    let tree = &history["groups"][0]["successful_tree_footprint"];
    assert_eq!(tree["observed_runs"], 1);
    assert!(tree["max_processes"].as_u64().unwrap() >= 3, "{tree}");
    assert!(tree["peak_sampled_sum_bytes"]["max"].as_u64().unwrap() > 0);
    b.shutdown();
}

#[test]
fn live_reservation_overrun_blocks_additions_until_exit() {
    let policy = json!({
        "admission":"memory_first", "max_gpu_jobs":4, "reserve_free_mib":0,
        "memory_budget_mib":256,
        "profiles":{
            "underestimated":{"solo_ms":1000,"peak_mib":1},
            "normal":{"solo_ms":1000,"peak_mib":64}
        }, "groups":[]
    });
    let mut b = Broker::new(Some(policy));
    let metrics = b.get(&["metrics"]);
    if metrics["memory_pressure_raw"] != 1
        || metrics["memory_free_bytes"].as_u64().unwrap_or(0) < 256 * 1024 * 1024
    {
        b.shutdown();
        return;
    }
    let ready = b.dir.join("ready");
    let release = b.dir.join("release");
    let first = b.submit(&[
        "--class",
        "underestimated",
        "--",
        "/usr/bin/python3",
        "-c",
        r#"import sys,time,pathlib
data=bytearray(32*1024*1024)
data[::4096]=b'x'*8192
pathlib.Path(sys.argv[1]).touch()
end=time.monotonic()+5
while not pathlib.Path(sys.argv[2]).exists() and time.monotonic()<end:
    time.sleep(.02)
"#,
        ready.to_str().unwrap(),
        release.to_str().unwrap(),
    ]);
    let deadline = Instant::now() + Duration::from_secs(3);
    while !ready.exists() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(350));
    let second = b.submit(&["--class", "normal", "--", "/bin/sleep", ".1"]);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let job = b.get(&["job", &second]);
        assert_eq!(job["state"], "queued");
        if job["wait_reason"] == "observed_reservation_exceeded" {
            break;
        }
        assert!(Instant::now() < deadline, "{job}");
        std::thread::sleep(Duration::from_millis(10));
    }
    fs::write(release, b"").unwrap();
    let first = b.get(&["wait", &first]);
    let second = b.get(&["wait", &second]);
    assert_eq!(first["state"], "succeeded");
    assert_eq!(second["state"], "succeeded");
    assert!(second["started_us"].as_u64().unwrap() >= first["ended_us"].as_u64().unwrap());
    assert!(
        second["broker_evidence"]["queue_reason_us"]["observed_reservation_exceeded"]
            .as_u64()
            .unwrap()
            > 0
    );
    let report = b.get(&["history"]);
    assert_eq!(
        report["insights"]["reservation_exceeded_groups"][0]["reservation"]["class"],
        "underestimated"
    );
    b.shutdown();
}

#[test]
fn run_unknown_label_uses_same_queue_and_does_not_require_profile() {
    let policy = json!({
        "memory_budget_mib":256,
        "profiles":{"known":{"solo_ms":1000,"peak_mib":64}},
        "groups":[]
    });
    let mut b = Broker::new(Some(policy));
    let first = b.submit(&["--record", "unknown", "--", "/bin/sleep", ".6"]);
    b.until(&first, "running");
    let second = b.submit(&["--record", "known", "--", "/bin/sleep", ".1"]);
    assert_eq!(b.get(&["job", &first])["class"], Value::Null);
    assert_eq!(b.get(&["job", &second])["class"], "known");
    assert_eq!(b.get(&["job", &second])["state"], "queued");
    let first = b.get(&["wait", &first]);
    let second = b.get(&["wait", &second]);
    assert!(second["started_us"].as_u64().unwrap() >= first["ended_us"].as_u64().unwrap());
    let cpu = b.submit(&[
        "--resource",
        "cpu",
        "--record",
        "known",
        "--",
        "/usr/bin/true",
    ]);
    assert_eq!(b.get(&["wait", &cpu])["class"], Value::Null);
    b.shutdown();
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
fn memory_first_rejects_measured_interference_and_records_wait() {
    let policy = json!({
        "admission":"memory_first","max_gpu_jobs":3,"reserve_free_mib":0,
        "memory_budget_mib":192,"cache_credit_pct":25,
        "profiles":{"a":{"solo_ms":800,"peak_mib":64},"b":{"solo_ms":100,"peak_mib":64},"c":{"solo_ms":100,"peak_mib":64}},
        "groups":[{"classes":["a","b"],"wall_ms":950}]
    });
    let mut b = Broker::new(Some(policy));
    if b.get(&["metrics"])["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let marker = b.dir.join("release");
    let a = b.submit(&[
        "--record",
        "a",
        "--",
        "/bin/sh",
        "-c",
        "i=0; while [ ! -e \"$1\" ]; do i=$((i+1)); [ $i -lt 150 ] || exit 9; sleep .02; done",
        "sh",
        marker.to_str().unwrap(),
    ]);
    b.until(&a, "running");
    let candidate = b.submit(&["--record", "b", "--", "/bin/sleep", ".1"]);
    std::thread::sleep(Duration::from_millis(80));
    let row = b.get(&["job", &candidate]);
    assert_eq!(row["state"], "queued");
    assert_eq!(row["wait_reason"], "measured_interference");
    fs::write(marker, b"").unwrap();
    let first = b.get(&["wait", &a]);
    let second = b.get(&["wait", &candidate]);
    assert_eq!(first["state"], "succeeded");
    assert_eq!(second["state"], "succeeded");
    assert!(second["started_us"].as_u64().unwrap() >= first["ended_us"].as_u64().unwrap());
    assert!(
        second["broker_evidence"]["queue_reason_us"]["measured_interference"]
            .as_u64()
            .unwrap()
            >= 50_000
    );
    b.shutdown();
}

#[test]
fn reload_policy_is_atomic_idle_only_and_preserves_job_ids() {
    let policy = json!({"admission":"memory_first","max_gpu_jobs":2,
        "memory_budget_mib":256,"profiles":{"a":{"solo_ms":100,"peak_mib":64}},
        "groups":[]});
    let mut b = Broker::new(Some(policy.clone()));
    let first = b.submit(&["--record", "a", "--", "/bin/sleep", ".5"]);
    b.until(&first, "running");
    let path = b.dir.join("policy.json");
    let mut next = policy.clone();
    next["profiles"] = json!({"b":{"solo_ms":100,"peak_mib":64}});
    fs::write(&path, serde_json::to_vec(&next).unwrap()).unwrap();
    assert!(!b.call(&["reload"]).status.success());
    let done = b.get(&["wait", &first]);
    assert_eq!(done["broker_evidence"]["policy_generation"], 1);
    fs::write(&path, b"invalid json").unwrap();
    assert!(!b.call(&["reload"]).status.success());
    let old = b.submit(&["--class", "a", "--", "/usr/bin/true"]);
    assert_eq!(
        b.get(&["wait", &old])["broker_evidence"]["policy_generation"],
        1
    );
    fs::write(&path, serde_json::to_vec(&next).unwrap()).unwrap();
    assert_eq!(b.get(&["reload"])["policy_generation"], 2);
    assert!(
        !b.call(&["submit", "--class", "a", "--", "/usr/bin/true"])
            .status
            .success()
    );
    let new = b.submit(&["--record", "b", "--", "/usr/bin/true"]);
    assert_eq!(new.parse::<u64>().unwrap(), old.parse::<u64>().unwrap() + 1);
    let done = b.get(&["wait", &new]);
    assert_eq!(done["class"], "b");
    assert_eq!(done["broker_evidence"]["policy_generation"], 2);
    assert_eq!(b.get(&["job", &first])["state"], "succeeded");
    b.shutdown();
    let mut b = Broker::new(None);
    assert!(!b.call(&["reload"]).status.success());
    b.shutdown();
}

#[test]
fn backfill_uses_spare_capacity_without_unbounded_bypass() {
    let policy = json!({"admission":"memory_first","max_gpu_jobs":3,"memory_budget_mib":256,
        "reserve_free_mib":0,"cache_credit_pct":25,"backfill_max_jobs":1,
        "profiles":{"leader":{"solo_ms":12000,"peak_mib":64},
                    "short":{"solo_ms":100,"peak_mib":64},
                    "large":{"solo_ms":100,"peak_mib":256}},
        "groups":[]});
    let mut b = Broker::new(Some(policy));
    if b.get(&["metrics"])["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let marker = b.dir.join("release");
    let leader = b.submit(&[
        "--record",
        "leader",
        "--",
        "/bin/sh",
        "-c",
        "i=0; while [ ! -e \"$1\" ]; do i=$((i+1)); [ $i -lt 250 ] || exit 9; sleep .02; done",
        "sh",
        marker.to_str().unwrap(),
    ]);
    b.until(&leader, "running");
    let head = b.submit(&[
        "--priority",
        "5",
        "--record",
        "exclusive",
        "--",
        "/bin/sleep",
        ".1",
    ]);
    let lower = b.submit(&[
        "--priority",
        "4",
        "--record",
        "short",
        "--",
        "/bin/sleep",
        ".1",
    ]);
    let large = b.submit(&[
        "--priority",
        "5",
        "--record",
        "large",
        "--",
        "/bin/sleep",
        ".1",
    ]);
    let first = b.submit(&[
        "--priority",
        "5",
        "--record",
        "short",
        "--",
        "/bin/sleep",
        ".1",
    ]);
    let done = b.get(&["wait", &first]);
    assert_eq!(done["state"], "succeeded");
    assert_eq!(
        done["broker_evidence"]["backfilled"]["blocked_reason"],
        "unknown_class"
    );
    assert_eq!(
        done["broker_evidence"]["backfilled"]["estimated_cost_ms"],
        400
    );
    assert_eq!(
        b.get(&["job", &head])["broker_evidence"]["bypassed_by_jobs"],
        1
    );
    assert_eq!(b.get(&["job", &leader])["state"], "running");
    for id in [&head, &lower, &large] {
        assert_eq!(b.get(&["job", id])["state"], "queued");
    }
    let second = b.submit(&[
        "--priority",
        "5",
        "--record",
        "short",
        "--",
        "/bin/sleep",
        ".1",
    ]);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(b.get(&["job", &second])["state"], "queued");
    fs::write(marker, b"").unwrap();
    let leader_done = b.get(&["wait", &leader]);
    let head_done = b.get(&["wait", &head]);
    assert_eq!(head_done["state"], "succeeded");
    assert!(head_done["started_us"].as_u64().unwrap() >= leader_done["ended_us"].as_u64().unwrap());
    for id in [&lower, &large, &second] {
        assert_eq!(b.get(&["wait", id])["state"], "succeeded");
    }
    let h = b.get(&["history"]);
    let rows = h["groups"].as_array().unwrap();
    assert_eq!(
        rows.iter().find(|r| r["label"] == "short").unwrap()["broker_evidence"]["backfilled_runs"],
        1
    );
    assert_eq!(
        rows.iter().find(|r| r["label"] == "exclusive").unwrap()["broker_evidence"]["bypassed_by_jobs"],
        1
    );
    b.shutdown();
}

#[test]
fn adaptive_memory_raises_reservation_and_requalifies_from_real_footprints() {
    let policy = json!({"admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":4,
        "reserve_free_mib":0,"cache_credit_pct":25,"memory_budget_mib":512,
        "profiles":{"a":{"solo_ms":1000,"peak_mib":1,"max_cohort_jobs":4},
                    "b":{"solo_ms":1000,"peak_mib":64,"max_cohort_jobs":4}},"groups":[]});
    let mut b = Broker::new(Some(policy));
    if b.get(&["metrics"])["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let args = [
        "--record",
        "a",
        "--",
        "/usr/bin/python3",
        "-c",
        "import time; x=bytearray(32*1024*1024); x[::4096]=b'x'*8192; time.sleep(0.8)",
    ];
    let first = b.submit(&args);
    let row = b.get(&["wait", &first]);
    let event = &row["broker_evidence"]["memory_adaptation"];
    assert_eq!(event["reason"], "reservation_exceeded");
    assert_eq!(event["cohort_limit_after"], 1);
    let corrected = event["peak_mib_after"].as_u64().unwrap();
    assert!((128..=512).contains(&corrected));
    assert_eq!(b.get(&["policy"])["profiles"]["a"]["max_cohort_jobs"], 1);
    b.restart();
    assert_eq!(b.get(&["policy"])["profiles"]["a"]["peak_mib"], corrected);
    assert_eq!(b.get(&["policy"])["profiles"]["a"]["max_cohort_jobs"], 1);
    // Quarantine blocks even the known class b from joining a.
    let a = b.submit(&args);
    b.until(&a, "running");
    let other = b.submit(&["--record", "b", "--", "/bin/sleep", ".1"]);
    assert_eq!(b.get(&["job", &other])["state"], "queued");
    let row = b.get(&["wait", &a]);
    assert_eq!(row["broker_evidence"]["declared_peak_mib"], corrected);
    assert_eq!(
        row["broker_evidence"]["memory_adaptation"]["clean_solos"],
        1
    );
    assert_eq!(b.get(&["wait", &other])["state"], "succeeded");
    b.restart();
    for n in 2..=3 {
        let id = b.submit(&args);
        let row = b.get(&["wait", &id]);
        assert_eq!(
            row["broker_evidence"]["memory_adaptation"]["clean_solos"],
            n
        );
    }
    let p = b.get(&["policy"]);
    assert_eq!(p["profiles"]["a"]["max_cohort_jobs"], 2);
    assert_eq!(p["profiles"]["a"]["peak_mib"], corrected);
    let h = b.get(&["history"]);
    let row = h["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["label"] == "a")
        .unwrap();
    assert_eq!(
        row["broker_evidence"]["memory_adaptation_events"]["reservation_exceeded"],
        1
    );
    assert_eq!(
        row["broker_evidence"]["memory_adaptation_events"]["requalified"],
        1
    );
    assert_eq!(b.get(&["reload"])["policy_generation"], 2);
    assert_eq!(b.get(&["policy"])["profiles"]["a"]["peak_mib"], corrected);
    b.restart();
    assert_eq!(b.get(&["policy"])["profiles"]["a"]["max_cohort_jobs"], 2);
    assert_eq!(b.get(&["policy"])["profiles"]["a"]["peak_mib"], corrected);
    // An explicit policy edit starts a new baseline; corrupt state refuses reload.
    let policy_path = b.dir.join("policy.json");
    let mut next: Value = serde_json::from_slice(&fs::read(&policy_path).unwrap()).unwrap();
    next["profiles"]["a"]["peak_mib"] = 256.into();
    fs::write(&policy_path, serde_json::to_vec(&next).unwrap()).unwrap();
    assert_eq!(b.get(&["reload"])["policy_generation"], 2);
    assert_eq!(b.get(&["policy"])["profiles"]["a"]["peak_mib"], 256);
    let checkpoint = b.dir.join("adaptive-memory.json");
    let saved = fs::read(&checkpoint).unwrap();
    fs::write(&checkpoint, b"invalid").unwrap();
    assert!(!b.call(&["reload"]).status.success());
    assert_eq!(b.get(&["policy"])["profiles"]["a"]["peak_mib"], 256);
    fs::write(checkpoint, saved).unwrap();
    b.shutdown();
}

#[test]
fn adaptive_checkpoint_write_failure_disables_additional_admission_until_saved() {
    let policy = json!({"admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":3,
        "reserve_free_mib":0,"memory_budget_mib":512,
        "profiles":{"a":{"solo_ms":1000,"peak_mib":1},
                    "b":{"solo_ms":1000,"peak_mib":64}},"groups":[]});
    let mut b = Broker::new(Some(policy));
    if b.get(&["metrics"])["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let path = b.dir.join("adaptive-memory.json");
    let saved = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    let id = b.submit(&[
        "--record",
        "a",
        "--",
        "/usr/bin/python3",
        "-c",
        "import time; x=bytearray(32*1024*1024); x[::4096]=b'x'*8192; time.sleep(.8)",
    ]);
    let row = b.get(&["wait", &id]);
    assert_eq!(
        row["broker_evidence"]["memory_adaptation"]["checkpoint_saved"],
        false
    );
    assert_eq!(b.get(&["policy"])["checkpoint_error"], true);
    assert!(!b.call(&["shutdown"]).status.success());
    let first = b.submit(&["--record", "b", "--", "/bin/sleep", ".5"]);
    b.until(&first, "running");
    let second = b.submit(&["--record", "b", "--", "/bin/sleep", ".1"]);
    let row = b.get(&["job", &second]);
    assert_eq!(row["state"], "queued");
    assert_eq!(row["wait_reason"], "adaptive_checkpoint_error");
    assert_eq!(b.get(&["wait", &first])["state"], "succeeded");
    assert_eq!(b.get(&["wait", &second])["state"], "succeeded");
    fs::remove_dir(&path).unwrap();
    fs::write(&path, saved).unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(b.get(&["reload"])["reloaded"], true);
    assert_eq!(b.get(&["policy"])["checkpoint_error"], false);
    assert_eq!(b.get(&["policy"])["profiles"]["a"]["max_cohort_jobs"], 1);
    b.shutdown();
}

#[test]
fn cache_residency_is_recorded_without_paths_and_missing_is_not_cold() {
    let mut b = Broker::new(Some(json!({"admission":"memory_first","max_gpu_jobs":2,
        "memory_budget_mib":512,"profiles":{"a":{"solo_ms":1000,"peak_mib":64}},"groups":[]})));
    let f = b.dir.join("private-model.bin");
    let missing = b.dir.join("missing-model.bin");
    let file = fs::File::create(&f).unwrap();
    file.set_len(8 * 1024 * 1024).unwrap();
    drop(file);
    let probe = b.get(&["cache", f.to_str().unwrap()]);
    assert_eq!(probe["files_observed"], 1);
    assert_eq!(probe["pages_sampled"], 128);
    assert_eq!(probe["pages_resident"], 0);
    fs::write(&f, vec![42; 8 * 1024 * 1024]).unwrap();
    let probe = b.get(&["cache", f.to_str().unwrap()]);
    assert_eq!(probe["pages_resident"], 128);
    assert!(
        !b.call(&["cache", missing.to_str().unwrap()])
            .status
            .success()
    );
    let policy = b.dir.join("policy.json");
    let mut p: Value = serde_json::from_slice(&fs::read(&policy).unwrap()).unwrap();
    p["profiles"]["a"]["cache_files"] = json!([f]);
    fs::write(&policy, serde_json::to_vec(&p).unwrap()).unwrap();
    b.get(&["reload"]);
    let id = b.submit(&["--record", "a", "--", "/bin/sleep", ".2"]);
    let result = b.get(&["wait", &id]);
    let sample = &result["broker_evidence"]["cache_at_start"];
    assert_eq!(sample["files_observed"], 1);
    assert_eq!(sample["pages_resident"], 128);
    assert!(!sample.to_string().contains("private-model"));
    let h = b.get(&["history"]);
    assert_eq!(
        h["groups"][0]["successful_cache_at_start"]["run_ms_by_residency"]["at_least_90_pct"]["count"],
        1
    );
    p["profiles"]["a"]["cache_files"] = json!([missing]);
    fs::write(&policy, serde_json::to_vec(&p).unwrap()).unwrap();
    b.get(&["reload"]);
    let id = b.submit(&["--record", "a", "--", "/bin/sleep", ".2"]);
    assert_eq!(
        b.get(&["wait", &id])["broker_evidence"]["cache_at_start"]["files_observed"],
        0
    );
    let h = b.get(&["history"]);
    assert_eq!(
        h["groups"][0]["successful_cache_at_start"]["incomplete_probes"],
        1
    );
    assert_eq!(
        h["groups"][0]["successful_cache_at_start"]["run_ms_by_residency"]["under_10_pct"]["count"],
        0
    );
    b.shutdown();
}

#[test]
fn cache_aware_backfill_uses_warm_cost_only_when_pages_are_resident() {
    let mut b = Broker::new(Some(json!({"admission":"memory_first","max_gpu_jobs":3,
        "memory_budget_mib":256,"reserve_free_mib":0,"cache_credit_pct":25,"backfill_max_jobs":1,
        "profiles":{"leader":{"solo_ms":12000,"peak_mib":64},
                    "short":{"solo_ms":100,"peak_mib":64}},"groups":[]})));
    if b.get(&["metrics"])["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let path = b.dir.join("cache.bin");
    fs::File::create(&path)
        .unwrap()
        .set_len(8 * 1024 * 1024)
        .unwrap();
    let policy = b.dir.join("policy.json");
    let mut p: Value = serde_json::from_slice(&fs::read(&policy).unwrap()).unwrap();
    p["profiles"]["short"]["cache_files"] = json!([path]);
    p["profiles"]["short"]["cache_timing"] = json!({"cold_solo_ms":4000,"warm_min_pct":80});
    fs::write(&policy, serde_json::to_vec(&p).unwrap()).unwrap();
    b.get(&["reload"]);
    let marker = b.dir.join("release");
    let leader = b.submit(&[
        "--record",
        "leader",
        "--",
        "/bin/sh",
        "-c",
        "i=0; while [ ! -e \"$1\" ]; do i=$((i+1)); [ $i -lt 250 ] || exit 9; sleep .02; done",
        "sh",
        marker.to_str().unwrap(),
    ]);
    b.until(&leader, "running");
    let head = b.submit(&["--record", "exclusive", "--", "/bin/sleep", ".1"]);
    let short = b.submit(&["--record", "short", "--", "/bin/sleep", ".1"]);
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let row = b.get(&["job", &short]);
        assert_eq!(row["state"], "queued");
        if row["broker_evidence"]["backfill_cache_vetoed"] == true {
            break;
        }
        assert!(Instant::now() < deadline, "{row}");
        std::thread::sleep(Duration::from_millis(25));
    }
    fs::write(&path, vec![42; 8 * 1024 * 1024]).unwrap();
    // A new request wakes scheduling without adding another GPU job.
    let row = b.get(&["wait", &short]);
    assert_eq!(row["state"], "succeeded");
    assert_eq!(
        row["broker_evidence"]["backfilled"]["cache_cost_basis"],
        "resident"
    );
    assert_eq!(
        row["broker_evidence"]["backfilled"]["estimated_cost_ms"],
        400
    );
    assert_eq!(
        row["broker_evidence"]["backfilled"]["cache_at_selection"]["pages_resident"],
        128
    );
    assert_eq!(row["broker_evidence"]["backfill_cache_vetoed"], true);
    assert_eq!(b.get(&["job", &head])["state"], "queued");
    assert_eq!(b.get(&["job", &leader])["state"], "running");
    fs::write(&marker, b"").unwrap();
    assert_eq!(b.get(&["wait", &leader])["state"], "succeeded");
    assert_eq!(b.get(&["wait", &head])["state"], "succeeded");
    let h = b.get(&["history"]);
    let row = h["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["label"] == "short")
        .unwrap();
    assert_eq!(row["broker_evidence"]["backfill_cache_vetoed_runs"], 1);
    b.shutdown();
}

#[test]
fn shortest_backfill_chooses_lower_effective_cost_without_bypassing_head_twice() {
    let mut b = Broker::new(Some(
        json!({"admission":"memory_first","queue_order":"shortest",
        "max_gpu_jobs":2,"memory_budget_mib":512,"reserve_free_mib":0,"cache_credit_pct":25,
        "backfill_max_jobs":1,"profiles":{
        "leader":{"solo_ms":4000,"peak_mib":256},
        "blocker":{"solo_ms":1000,"peak_mib":128},
        "head":{"solo_ms":20,"peak_mib":512},
        "medium":{"solo_ms":700,"peak_mib":128},
        "short":{"solo_ms":100,"peak_mib":128}},"groups":[]}),
    ));
    if b.get(&["metrics"])["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let release = b.dir.join("release");
    let finish = b.dir.join("finish");
    let hold = "import pathlib,sys,time; p=pathlib.Path(sys.argv[1]); exec('while not p.exists(): time.sleep(.02)')";
    let leader = b.submit(&[
        "--record",
        "leader",
        "--",
        "/usr/bin/python3",
        "-c",
        hold,
        finish.to_str().unwrap(),
    ]);
    b.until(&leader, "running");
    let blocker = b.submit(&[
        "--record",
        "blocker",
        "--",
        "/usr/bin/python3",
        "-c",
        hold,
        release.to_str().unwrap(),
    ]);
    b.until(&blocker, "running");
    let head = b.submit(&["--record", "head", "--", "/bin/sleep", ".1"]);
    let medium = b.submit(&["--record", "medium", "--", "/bin/sleep", ".7"]);
    let short = b.submit(&["--record", "short", "--", "/bin/sleep", ".1"]);
    for id in [&head, &medium, &short] {
        assert_eq!(b.get(&["job", id])["state"], "queued");
    }
    fs::write(&release, b"").unwrap();
    let done = b.get(&["wait", &short]);
    assert_eq!(done["state"], "succeeded");
    assert_eq!(
        done["broker_evidence"]["backfilled"]["estimated_cost_ms"],
        400
    );
    assert_eq!(
        b.get(&["job", &head])["broker_evidence"]["bypassed_by_jobs"],
        1
    );
    assert_eq!(b.get(&["job", &medium])["state"], "queued");
    fs::write(&finish, b"").unwrap();
    for id in [&leader, &blocker, &head, &medium] {
        assert_eq!(b.get(&["wait", id])["state"], "succeeded");
    }
    b.shutdown();
}

#[test]
fn unknown_wait_attribution_distinguishes_running_and_queued_labels() {
    let mut b = Broker::new(Some(json!({"admission":"memory_first","max_gpu_jobs":2,
        "memory_budget_mib":256,"reserve_free_mib":0,"cache_credit_pct":25,
        "profiles":{"known":{"solo_ms":1000,"peak_mib":64}},"groups":[]})));
    if b.get(&["metrics"])["memory_pressure_raw"] != 1 {
        b.shutdown();
        return;
    }
    let first = b.submit(&["--record", "unknown-running", "--", "/bin/sleep", ".5"]);
    b.until(&first, "running");
    let second = b.submit(&["--record", "known", "--", "/bin/sleep", ".5"]);
    let second_done = b.get(&["wait", &second]);
    assert!(
        second_done["broker_evidence"]["unknown_blocker_us"]["running:unknown-running"]
            .as_u64()
            .unwrap()
            > 0
    );
    let known = b.submit(&["--record", "known", "--", "/bin/sleep", ".5"]);
    b.until(&known, "running");
    let unknown = b.submit(&["--record", "unknown-queued", "--", "/bin/sleep", ".1"]);
    let done = b.get(&["wait", &unknown]);
    assert!(
        done["broker_evidence"]["unknown_blocker_us"]["queued:unknown-queued"]
            .as_u64()
            .unwrap()
            > 0
    );
    let report = b.get(&["history"]);
    assert!(
        report["insights"]["unknown_blocker_us"]["running:unknown-running"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert_eq!(report["insights"]["unknown_class_unattributed_us"], 0);
    b.shutdown();
}

#[test]
fn automatic_learning_without_profiles_survives_restart_and_engine_change() {
    let mut b = Broker::new(Some(
        json!({"admission":"memory_first","adaptive_memory":true,
        "max_gpu_jobs":3,"memory_budget_mib":2048,"reserve_free_mib":0,"cache_credit_pct":25}),
    ));
    let metrics = b.get(&["metrics"]);
    assert_eq!(
        metrics["memory_pressure_raw"], 1,
        "requires normal host pressure"
    );
    assert!(
        metrics["gpu_allocated_bytes"].as_u64().is_some(),
        "requires Metal host telemetry"
    );
    let script = b.dir.join("engine.py");
    // Synthetic allocation evidence isolates scheduler behavior from other
    // applications' GPU allocations; no actual GPU work is claimed.
    let source = "import json, os, time\nwith os.fdopen(os.open(os.environ['AI_RUNTIME_METAL_REPORT'],os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'w') as f: json.dump(dict(version=1,pid=os.getpid(),peak_allocated_bytes=33554432,allocation_samples=8),f)\ntime.sleep(1.2)\nprint('ok')\n";
    fs::write(&script, source).unwrap();
    let args = [
        "--record",
        "auto-integration",
        "--",
        "/usr/bin/python3",
        script.to_str().unwrap(),
    ];
    let first = b.submit(&args);
    let r = b.get(&["wait", &first]);
    assert_eq!(r["state"], "succeeded");
    assert_eq!(
        r["broker_evidence"]["automatic_learning"], "attributed_trial_ready",
        "{r}"
    );
    let key = r["broker_evidence"]["automatic_key"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(b.get(&["policy"])["profiles"][&key]["max_cohort_jobs"], 2);
    b.restart();
    assert_eq!(b.get(&["policy"])["automatic"][&key]["clean_solos"], 1);
    let a = b.submit(&args);
    let c = b.submit(&args);
    let a = b.get(&["wait", &a]);
    let c = b.get(&["wait", &c]);
    assert_eq!(a["class"], key);
    assert_eq!(c["class"], key);
    assert_eq!(a["broker_evidence"]["peak_gpu_children"], 2, "{a}");
    assert_eq!(c["broker_evidence"]["peak_gpu_children"], 2, "{c}");
    assert_eq!(a["state"], "succeeded");
    assert_eq!(c["state"], "succeeded");
    b.restart();
    assert_eq!(b.get(&["policy"])["profiles"][&key]["max_cohort_jobs"], 2);
    let a = b.submit(&args);
    let c = b.submit(&args);
    assert_eq!(
        b.get(&["wait", &a])["broker_evidence"]["peak_gpu_children"],
        2
    );
    assert_eq!(
        b.get(&["wait", &c])["broker_evidence"]["peak_gpu_children"],
        2
    );
    // The caller declares a new label for a new implementation version
    // hidden behind the interpreter; arbitrary request files are not versions.
    fs::write(&script, source.replace("print('ok')", "print('updated')")).unwrap();
    let next = b.submit(&[
        "--record",
        "auto-integration-v2",
        "--",
        "/usr/bin/python3",
        script.to_str().unwrap(),
    ]);
    let r = b.get(&["wait", &next]);
    assert!(r["class"].is_null());
    assert_ne!(r["broker_evidence"]["automatic_key"], key);
    assert_eq!(
        r["broker_evidence"]["automatic_learning"],
        "attributed_trial_ready"
    );
    b.shutdown();
}

#[test]
fn automatic_learning_measures_rolling_queue_without_barriers() {
    let mut b = Broker::new(Some(
        json!({"admission":"memory_first","adaptive_memory":true,
        "max_gpu_jobs":4,"memory_budget_mib":1024,"reserve_free_mib":0,"cache_credit_pct":25}),
    ));
    let m = b.get(&["metrics"]);
    assert_eq!(m["memory_pressure_raw"], 1);
    // This is a scheduling test, not an uninstrumented Metal measurement.
    // Use the same synthetic per-engine allocation contract as the adjacent
    // restart test so unrelated host GPU allocations cannot poison discovery.
    let source = "import json, os, sys, time\nwith os.fdopen(os.open(os.environ['AI_RUNTIME_METAL_REPORT'],os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'w') as f: json.dump(dict(version=1,pid=os.getpid(),peak_allocated_bytes=33554432,allocation_samples=8),f)\ntime.sleep(float(sys.argv[1]))\n";
    let args = [
        "--record",
        "auto-backlog",
        "--",
        "/usr/bin/python3",
        "-c",
        source,
        "1.2",
    ];
    let id = b.submit(&args);
    let r = b.get(&["wait", &id]);
    assert_eq!(
        r["broker_evidence"]["automatic_learning"], "attributed_trial_ready",
        "{r}"
    );
    let key = r["broker_evidence"]["automatic_key"]
        .as_str()
        .unwrap()
        .to_owned();
    let id = b.submit(&args);
    let r = b.get(&["wait", &id]);
    assert_eq!(r["class"], key);
    let ids = (0..10)
        .map(|i| {
            b.submit(&[
                "--record",
                "auto-backlog",
                "--",
                "/usr/bin/python3",
                "-c",
                source,
                if i % 2 == 0 { "1.0" } else { "1.2" },
            ])
        })
        .collect::<Vec<_>>();
    let rows = ids
        .iter()
        .map(|id| b.get(&["wait", id]))
        .collect::<Vec<_>>();
    assert!(
        rows.iter()
            .all(|r| r["state"] == "succeeded" && r["class"] == key)
    );
    let probes = rows
        .iter()
        .filter(|r| !r["broker_evidence"]["automatic_scale"].is_null())
        .count();
    assert!(probes >= 2, "{rows:?}");
    assert!(
        !rows.iter().any(
            |r| r["broker_evidence"]["queue_reason_us"]["adaptive_probe_boundary"]
                .as_u64()
                .unwrap_or(0)
                > 0
        ),
        "{rows:?}"
    );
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
    let h = b.get(&["history"]);
    let g = h["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["label"] == "engine-report")
        .unwrap();
    assert_eq!(
        g["broker_evidence"]["engine_command_timing"]["host_wait_us"]["median"],
        2500
    );
    assert_eq!(
        g["broker_evidence"]["engine_command_timing"]["gpu_execution_interval_sum_us"]["median"],
        2000
    );
    assert_eq!(g["broker_evidence"]["engine_work"]["reported_runs"], 1);
    assert_eq!(g["broker_evidence"]["engine_work"]["completed_requests"], 4);
    assert_eq!(g["broker_evidence"]["engine_work"]["input_tokens"], 18);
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
fn request_progress_preserves_published_results_after_partial_failure() {
    let mut b = Broker::new(None);
    let script = r#"
import json,os,tempfile,time,sys
p=os.environ["AI_RUNTIME_REQUEST_REPORT"]
def publish(completed,pid=os.getpid()):
    fd,tmp=tempfile.mkstemp(dir=os.path.dirname(p))
    with os.fdopen(fd,"w") as f:
        json.dump(dict(version=1,pid=pid,total_requests=2,completed=completed),f)
    os.replace(tmp,p)
publish([])
time.sleep(.15)
first=dict(index=0,elapsed_us=100000)
publish([first])
time.sleep(1.2)
if sys.argv[1]=="bad":
    publish([first,first])
else:
    sys.exit(2)
"#;
    let id = b.submit(&[
        "--record",
        "request-progress-partial",
        "--",
        "/usr/bin/python3",
        "-c",
        script,
        "partial",
    ]);
    b.until(&id, "running");
    let until = Instant::now() + Duration::from_secs(2);
    loop {
        let row = b.get(&["job", &id]);
        if row["broker_evidence"]["request_progress"]["completed"]
            .as_array()
            .is_some_and(|v| v.len() == 1)
        {
            assert_eq!(row["state"], "running");
            assert_eq!(row["broker_evidence"]["request_progress_status"], "active");
            break;
        }
        assert!(Instant::now() < until, "{row}");
        std::thread::sleep(Duration::from_millis(40));
    }
    let result = b.call(&["wait", &id]);
    assert_eq!(result.status.code(), Some(2));
    let row: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(row["state"], "failed");
    assert_eq!(row["broker_evidence"]["request_progress_status"], "partial");
    assert_eq!(
        row["broker_evidence"]["request_progress"]["completed"][0]["index"],
        0
    );
    let h = b.get(&["history"]);
    let g = h["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["label"] == "request-progress-partial")
        .unwrap();
    assert_eq!(
        g["broker_evidence"]["request_progress"]["planned_requests"],
        2
    );
    assert_eq!(
        g["broker_evidence"]["request_progress"]["completed_requests"],
        1
    );
    assert_eq!(g["broker_evidence"]["request_progress"]["partial_runs"], 1);
    let id = b.submit(&[
        "--record",
        "request-progress-invalid",
        "--",
        "/usr/bin/python3",
        "-c",
        script,
        "bad",
    ]);
    let row = b.get(&["wait", &id]);
    assert_eq!(row["broker_evidence"]["request_progress_status"], "invalid");
    assert_eq!(
        row["broker_evidence"]["request_progress"]["completed"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    b.shutdown();
}

const SESSION_WORKER: &str = r#"
import json,os,pathlib,tempfile,time,sys
root=pathlib.Path(os.environ["AI_RUNTIME_SESSION_DIR"])
capacity=int(os.environ["AI_RUNTIME_SESSION_CAPACITY"])
start=time.monotonic_ns()
completed=[]
def report():
    fd,p=tempfile.mkstemp(dir=root)
    with os.fdopen(fd,"w") as f:
        json.dump(dict(version=1,pid=os.getpid(),total_requests=capacity,completed=completed),f)
    os.replace(p,os.environ["AI_RUNTIME_REQUEST_REPORT"])
report()
for i in range(capacity):
    path=root/"session-request.json"
    deadline=time.monotonic()+int(os.environ["AI_RUNTIME_SESSION_IDLE_MS"])/1000+2
    while not path.exists():
        if (root/"session-close.json").exists() or time.monotonic()>deadline:sys.exit(0)
        time.sleep(.02)
    obj=json.loads(path.read_text());path.unlink()
    assert obj["index"]==i
    time.sleep(obj["payload"].get("delay",.05))
    if obj["payload"].get("fail"):sys.exit(3)
    if obj["payload"].get("unreported"):sys.exit(0)
    completed.append(dict(index=i,elapsed_us=(time.monotonic_ns()-start)//1000))
    report()
"#;

fn open_session(b: &Broker, input: &str, count: &str, idle: &str) -> String {
    b.get(&[
        "session-open",
        "--record",
        "resident-test",
        "--count",
        count,
        "--idle-ms",
        idle,
        "--input",
        input,
        "--",
        "/usr/bin/python3",
        "-c",
        SESSION_WORKER,
    ])["id"]
        .as_u64()
        .unwrap()
        .to_string()
}
fn wait_session_progress(b: &Broker, id: &str, count: usize) -> Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let row = b.get(&["job", id]);
        if row["broker_evidence"]["request_progress"]["completed"]
            .as_array()
            .is_some_and(|a| a.len() == count)
        {
            return row;
        }
        assert!(
            Instant::now() < deadline && row["state"] == "running",
            "{row}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn resident_session_reuses_process_and_yields_to_queued_gpu() {
    let mut b = Broker::new(Some(
        json!({"admission":"memory_first","memory_budget_mib":4096,
        "max_gpu_jobs":4,"profiles":{"resident-test":{"solo_ms":100,"peak_mib":128,"max_cohort_jobs":4}}}),
    ));
    let input = b.dir.join("input.json");
    fs::write(&input, r#"{"delay":0.3}"#).unwrap();
    let input = input.to_str().unwrap();
    let id = open_session(&b, input, "8", "5000");
    b.until(&id, "running");
    assert!(!b.call(&["session-send", &id, input]).status.success());
    let first = wait_session_progress(&b, &id, 1);
    assert!(first["class"].is_null());
    assert!(first["broker_evidence"]["automatic_key"].is_null());
    b.get(&["session-send", &id, input]);
    let second = wait_session_progress(&b, &id, 2);
    assert_eq!(
        first["broker_evidence"]["request_progress"]["pid"],
        second["broker_evidence"]["request_progress"]["pid"]
    );
    let next = b.submit(&["--", "/usr/bin/true"]);
    let row = b.get(&["wait", &id]);
    assert_eq!(row["state"], "succeeded");
    assert_eq!(
        row["broker_evidence"]["resident_session"]["close_reason"],
        "competing_gpu_job"
    );
    assert_eq!(
        row["broker_evidence"]["request_progress_status"],
        "complete"
    );
    assert_eq!(b.get(&["wait", &next])["state"], "succeeded");
    assert!(!b.call(&["session-send", &id, input]).status.success());
    let h = b.get(&["history"]);
    let g = h["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["label"] == "resident-test")
        .unwrap();
    assert_eq!(
        g["broker_evidence"]["request_progress"]["planned_requests"],
        2
    );
    assert_eq!(
        g["broker_evidence"]["request_progress"]["completed_requests"],
        2
    );
    assert_eq!(g["broker_evidence"]["request_progress"]["partial_runs"], 0);
    b.shutdown();
}

#[test]
fn resident_session_idle_close_failure_and_cancel_are_bounded() {
    let mut b = Broker::new(None);
    let input = b.dir.join("input.json");
    let p = input.to_str().unwrap();
    fs::write(&input, "{}").unwrap();
    let id = open_session(&b, p, "4", "1000");
    wait_session_progress(&b, &id, 1);
    let row = b.get(&["wait", &id]);
    assert_eq!(
        row["broker_evidence"]["resident_session"]["close_reason"],
        "idle_timeout"
    );
    assert_eq!(
        row["broker_evidence"]["request_progress_status"],
        "complete"
    );

    let id = open_session(&b, p, "4", "5000");
    wait_session_progress(&b, &id, 1);
    b.get(&["session-close", &id]);
    let row = b.get(&["wait", &id]);
    assert_eq!(
        row["broker_evidence"]["resident_session"]["close_reason"],
        "client_close"
    );

    let id = open_session(&b, p, "4", "5000");
    wait_session_progress(&b, &id, 1);
    fs::write(&input, r#"{"fail":true}"#).unwrap();
    b.get(&["session-send", &id, p]);
    let out = b.call(&["wait", &id]);
    assert_eq!(out.status.code(), Some(3));
    let row: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(row["broker_evidence"]["request_progress_status"], "partial");
    assert_eq!(
        row["broker_evidence"]["request_progress"]["completed"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    fs::write(&input, r#"{"unreported":true}"#).unwrap();
    let id = open_session(&b, p, "4", "5000");
    let out = b.call(&["wait", &id]);
    assert_eq!(out.status.code(), Some(1));
    let row: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(row["state"], "failed");

    fs::write(&input, "{}").unwrap();
    let id = open_session(&b, p, "4", "5000");
    wait_session_progress(&b, &id, 1);
    fs::write(&input, r#"{"delay":20}"#).unwrap();
    b.get(&["session-send", &id, p]);
    b.get(&["cancel", &id]);
    let out = b.call(&["wait", &id]);
    let row: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(row["state"], "cancelled");
    assert_eq!(
        row["broker_evidence"]["request_progress"]["completed"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let log = Path::new(row["stdout"].as_str().unwrap()).parent().unwrap();
    assert!(!log.join("session-request.json").exists());
    b.shutdown();
}

#[test]
fn resident_session_crash_releases_lease_at_worker_idle_deadline() {
    let mut b = Broker::new(None);
    let input = b.dir.join("input.json");
    fs::write(&input, "{}").unwrap();
    let id = open_session(&b, input.to_str().unwrap(), "4", "1000");
    wait_session_progress(&b, &id, 1);
    b.child.kill().unwrap();
    b.child.wait().unwrap();
    assert_eq!(
        b.call(&["direct", "--try", "--", "/usr/bin/true"])
            .status
            .code(),
        Some(75)
    );
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        if b.call(&["direct", "--try", "--", "/usr/bin/true"])
            .status
            .success()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "orphan session held GPU lease beyond idle deadline"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn resident_session_reaps_unexpected_descendants_on_worker_exit() {
    let mut b = Broker::new(None);
    let input = b.dir.join("input.json");
    fs::write(&input, "{}").unwrap();
    let marker = b.dir.join("escaped-child");
    let script=SESSION_WORKER.replace("completed.append(dict(index=i,elapsed_us=(time.monotonic_ns()-start)//1000))",
        "if os.fork()==0:\n        time.sleep(1.2)\n        pathlib.Path(sys.argv[1]).touch()\n        os._exit(0)\n    completed.append(dict(index=i,elapsed_us=(time.monotonic_ns()-start)//1000))");
    let id = b.get(&[
        "session-open",
        "--record",
        "resident-drain",
        "--count",
        "1",
        "--input",
        input.to_str().unwrap(),
        "--",
        "/usr/bin/python3",
        "-c",
        &script,
        marker.to_str().unwrap(),
    ])["id"]
        .as_u64()
        .unwrap()
        .to_string();
    assert_eq!(b.get(&["wait", &id])["state"], "succeeded");
    std::thread::sleep(Duration::from_millis(1400));
    assert!(
        !marker.exists(),
        "worker descendant continued after session exit"
    );
    b.shutdown();
}

#[test]
fn session_wait_returns_on_each_accepted_request_not_worker_exit() {
    let mut b = Broker::new(None);
    let input = b.dir.join("input.json");
    fs::write(&input, r#"{"delay":0.15}"#).unwrap();
    let path = input.to_str().unwrap();
    let id = open_session(&b, path, "4", "5000");
    assert!(!b.call(&["session-wait", &id, "1"]).status.success());
    let first = b.get(&["session-wait", &id, "0"]);
    assert_eq!(first["state"], "running");
    assert_eq!(
        first["broker_evidence"]["request_progress"]["completed"][0]["index"],
        0
    );
    b.get(&["session-send", &id, path]);
    let second = b.get(&["session-wait", &id, "1"]);
    assert_eq!(second["state"], "running");
    assert_eq!(
        second["broker_evidence"]["request_progress"]["completed"][1]["index"],
        1
    );
    assert_eq!(b.get(&["session-wait", &id, "0"])["state"], "running");
    fs::write(&input, r#"{"fail":true}"#).unwrap();
    b.get(&["session-send", &id, path]);
    assert!(!b.call(&["session-wait", &id, "2"]).status.success());
    assert_eq!(b.get(&["session-wait", &id, "1"])["state"], "failed");
    assert_eq!(b.call(&["wait", &id]).status.code(), Some(3));
    b.shutdown();
}

#[test]
fn qualified_resident_keeps_reservation_and_yields_only_to_blocked_work() {
    let mut b = Broker::new(Some(json!({
        "admission":"memory_first","memory_budget_mib":512,"max_gpu_jobs":3,
        "reserve_free_mib":0,"cache_credit_pct":25,"adaptive_memory":true,
        "profiles":{
            "resident":{"solo_ms":100,"peak_mib":256,"max_cohort_jobs":3},
            "small":{"solo_ms":100,"peak_mib":128,"max_cohort_jobs":3},
            "large":{"solo_ms":100,"peak_mib":384,"max_cohort_jobs":3}
        }
    })));
    let input = b.dir.join("input.json");
    fs::write(&input, r#"{"delay":0.1}"#).unwrap();
    let p = input.to_str().unwrap();
    let open = |class: &str| {
        b.call(&[
            "session-open",
            "--class",
            class,
            "--record",
            "qualified-resident",
            "--count",
            "8",
            "--idle-ms",
            "5000",
            "--input",
            p,
            "--",
            "/usr/bin/python3",
            "-c",
            SESSION_WORKER,
        ])
    };
    assert!(!open("missing-class").status.success());
    let out = open("resident");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let id = serde_json::from_slice::<Value>(&out.stdout).unwrap()["id"]
        .as_u64()
        .unwrap()
        .to_string();
    let first = b.get(&["session-wait", &id, "0"]);
    assert_eq!(first["broker_evidence"]["declared_peak_mib"], 256);
    assert!(first["broker_evidence"]["automatic_key"].is_null());
    let small = b.submit(&["--class", "small", "--", "/bin/sleep", "0.4"]);
    b.until(&small, "running");
    let row = b.get(&["job", &id]);
    assert_eq!(row["state"], "running");
    assert!(row["broker_evidence"]["resident_session"]["close_reason"].is_null());
    b.get(&["session-send", &id, p]);
    let second = b.get(&["session-wait", &id, "1"]);
    assert_eq!(
        first["broker_evidence"]["request_progress"]["pid"],
        second["broker_evidence"]["request_progress"]["pid"]
    );
    assert_eq!(
        b.get(&["wait", &small])["broker_evidence"]["peak_gpu_children"],
        2
    );
    let large = b.submit(&["--class", "large", "--", "/bin/sleep", "0.1"]);
    let end = b.get(&["wait", &id]);
    assert_eq!(
        end["broker_evidence"]["resident_session"]["close_reason"],
        "competing_gpu_job"
    );
    assert_eq!(
        end["broker_evidence"]["request_progress_status"],
        "complete"
    );
    assert!(end["broker_evidence"]["automatic_scale"].is_null());
    assert!(end["broker_evidence"]["cohort_adaptation"].is_null());
    let next = b.get(&["wait", &large]);
    assert!(next["started_us"].as_u64().unwrap() >= end["ended_us"].as_u64().unwrap());
    assert_eq!(next["state"], "succeeded");
    b.shutdown();
}

#[test]
fn managed_stage_worker() {
    let Ok(role) = std::env::var("AIR_MANAGED_STAGE_TEST_ROLE") else {
        return;
    };
    let dir = PathBuf::from(std::env::var_os("AIR_MANAGED_STAGE_TEST_DIR").unwrap());
    assert_eq!(std::env::var("AI_RUNTIME_GPU_LEASE_HELD").unwrap(), "1");
    assert_eq!(std::env::var("AI_RUNTIME_MANAGED_STAGE").unwrap(), "1");
    let mut gate = ai_runtime::StageGate::from_env().unwrap().unwrap();
    if role == "first" {
        let _guard = gate
            .try_enter()
            .unwrap()
            .expect("managed stage must not deadlock on its outer lease");
        fs::write(dir.join("held"), "").unwrap();
        let deadline = Instant::now() + Duration::from_secs(8);
        while !dir.join("release").exists() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
    } else {
        assert!(gate.try_enter().unwrap().is_none());
        fs::write(dir.join("blocked"), "").unwrap();
        let _guard = gate.enter().unwrap();
        fs::write(dir.join("acquired"), "").unwrap();
    }
}

#[test]
fn cooperative_workers_share_budget_and_inner_gate_without_bypassing_outer_lease() {
    let mut b = Broker::new(Some(json!({
        "admission":"memory_first","memory_budget_mib":256,
        "max_gpu_jobs":4,"cache_credit_pct":25,"reserve_free_mib":0,
        "profiles":{
            "stage":{"solo_ms":1000,"peak_mib":128,"max_cohort_jobs":4},
            "opaque":{"solo_ms":1000,"peak_mib":128,"max_cohort_jobs":4}
        }
    })));
    let exe = std::env::current_exe().unwrap();
    let dir = b.dir.to_str().unwrap();
    let run = |role: &str| {
        b.submit(&[
            "--resource",
            "cooperative",
            "--class",
            "stage",
            "--",
            "/usr/bin/env",
            &format!("AIR_MANAGED_STAGE_TEST_ROLE={role}"),
            &format!("AIR_MANAGED_STAGE_TEST_DIR={dir}"),
            exe.to_str().unwrap(),
            "--exact",
            "managed_stage_worker",
        ])
    };
    let wait_file = |name: &str| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !b.dir.join(name).exists() {
            assert!(Instant::now() < deadline, "missing {name}");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    let first = run("first");
    wait_file("held");
    assert_eq!(
        b.call(&["direct", "--try", "--", "/usr/bin/true"])
            .status
            .code(),
        Some(75)
    );
    let second = run("second");
    wait_file("blocked");
    assert!(!b.dir.join("acquired").exists());
    let third = b.submit(&[
        "--resource",
        "cooperative",
        "--class",
        "stage",
        "--",
        "/bin/sleep",
        "0.1",
    ]);
    let queued = b.get(&["job", &third]);
    assert_eq!(queued["state"], "queued");
    assert_eq!(queued["wait_reason"], "memory_budget");
    b.get(&["cancel", &third]);
    let opaque = b.submit(&["--class", "opaque", "--", "/usr/bin/true"]);
    assert_eq!(b.get(&["job", &opaque])["state"], "queued");
    assert_eq!(
        b.get(&["job", &opaque])["wait_reason"],
        "execution_mode_conflict"
    );
    let cpu = b.submit(&["--resource", "cpu", "--", "/usr/bin/true"]);
    assert_eq!(b.get(&["wait", &cpu])["state"], "succeeded");
    fs::write(b.dir.join("release"), "").unwrap();
    let a = b.get(&["wait", &first]);
    let z = b.get(&["wait", &second]);
    assert_eq!(a["state"], "succeeded");
    assert_eq!(z["state"], "succeeded");
    assert_eq!(z["broker_evidence"]["peak_gpu_children"], 2);
    assert_eq!(z["broker_evidence"]["declared_peak_mib"], 128);
    assert!(b.dir.join("acquired").exists());
    let normal = b.get(&["wait", &opaque]);
    assert_eq!(normal["state"], "succeeded");
    assert!(normal["started_us"].as_u64().unwrap() >= a["ended_us"].as_u64().unwrap());
    assert!(normal["started_us"].as_u64().unwrap() >= z["ended_us"].as_u64().unwrap());
    assert!(
        b.call(&["direct", "--try", "--", "/usr/bin/true"])
            .status
            .success()
    );
    b.shutdown();
}

#[test]
fn phase_worker() {
    let Some(dir) = std::env::var_os("AIR_PHASE_TEST_DIR").map(PathBuf::from) else {
        return;
    };
    let mut gate = ai_runtime::StageGate::from_env().unwrap().unwrap();
    let wait_file = |name: &str| {
        let deadline = Instant::now() + Duration::from_secs(8);
        while !dir.join(name).exists() {
            assert!(Instant::now() < deadline, "missing {name}");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    let mib = 1024 * 1024;
    // Physical observation and declared allocation both must fit.
    assert!(!gate.try_reserve_mib(128, 300 * mib).unwrap());
    fs::write(dir.join("phase-ready"), "").unwrap();
    wait_file("phase-shrink");
    assert!(gate.try_reserve_mib(256, 0).unwrap());
    fs::write(dir.join("phase-small"), "").unwrap();
    wait_file("phase-expand");
    assert!(!gate.try_reserve_mib(512, 0).unwrap());
    fs::write(dir.join("phase-denied"), "").unwrap();
    wait_file("phase-retry");
    assert!(gate.try_reserve_mib(512, 0).unwrap());
    fs::write(dir.join("phase-restored"), "").unwrap();
}

#[test]
fn phase_grants_release_only_observed_capacity_and_reject_unsafe_growth() {
    let mut b = Broker::new(Some(json!({
        "admission":"memory_first","memory_budget_mib":768,"max_gpu_jobs":2,
        "cache_credit_pct":25,"reserve_free_mib":0,
        "profiles":{"phase":{"solo_ms":1000,"peak_mib":512,"max_cohort_jobs":2}}
    })));
    let exe = std::env::current_exe().unwrap();
    let wait_file = |name: &str| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !b.dir.join(name).exists() {
            assert!(Instant::now() < deadline, "missing {name}");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    let id = b.submit(&[
        "--resource",
        "cooperative",
        "--class",
        "phase",
        "--",
        "/usr/bin/env",
        &format!("AIR_PHASE_TEST_DIR={}", b.dir.display()),
        exe.to_str().unwrap(),
        "--exact",
        "phase_worker",
    ]);
    wait_file("phase-ready");
    let row = b.get(&["job", &id]);
    assert_eq!(
        row["broker_evidence"]["phase_reservation"]["current_mib"],
        512
    );
    assert_eq!(
        row["broker_evidence"]["phase_reservation"]["last_denial"],
        "phase_footprint_exceeds_request"
    );
    let second = b.submit(&[
        "--resource",
        "cooperative",
        "--class",
        "phase",
        "--",
        "/bin/sh",
        "-c",
        "while [ ! -e \"$AI_RUNTIME_STATE_DIR/phase-other-done\" ]; do sleep .05; done",
    ]);
    assert_eq!(b.get(&["job", &second])["wait_reason"], "memory_budget");
    fs::write(b.dir.join("phase-shrink"), "").unwrap();
    wait_file("phase-small");
    b.until(&second, "running");
    fs::write(b.dir.join("phase-expand"), "").unwrap();
    wait_file("phase-denied");
    let e = b.get(&["job", &id])["broker_evidence"]["phase_reservation"].clone();
    assert_eq!(e["current_mib"], 256);
    assert_eq!(e["last_denial"], "memory_budget");
    assert_eq!(e["denials"], 2);
    fs::write(b.dir.join("phase-other-done"), "").unwrap();
    assert_eq!(b.get(&["wait", &second])["state"], "succeeded");
    fs::write(b.dir.join("phase-retry"), "").unwrap();
    wait_file("phase-restored");
    let row = b.get(&["wait", &id]);
    let e = &row["broker_evidence"]["phase_reservation"];
    assert_eq!(row["state"], "succeeded");
    assert_eq!(row["broker_evidence"]["declared_peak_mib"], 512);
    assert_eq!(e["current_mib"], 512);
    assert_eq!(e["minimum_mib"], 256);
    assert_eq!(e["changes"], 2);
    assert_eq!(e["overrun"], false);
    assert_eq!(row["broker_evidence"]["peak_gpu_children"], 2);
    b.shutdown();
}
