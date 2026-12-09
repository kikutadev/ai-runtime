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
    assert_eq!(
        report["groups"][0]["successful_sampled_work"]["observed_runs"],
        1
    );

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
fn history_separates_versions_time_windows_and_missing_start_samples() {
    let s = Scratch::new();
    assert!(
        s.cmd()
            .args([
                "direct",
                "--record",
                "compare",
                "--resource",
                "cpu",
                "--",
                "/usr/bin/true"
            ])
            .status()
            .unwrap()
            .success()
    );
    let dir = s.0.join("history");
    let record = s.records().pop().unwrap();
    assert!(record["at_start"].is_object());
    let mut old = record.clone();
    old.as_object_mut().unwrap().remove("at_start");
    old["runtime_version"] = "older".into();
    old["submitted_unix_ms"] = 1.into();
    fs::write(dir.join("old.json"), serde_json::to_vec(&old).unwrap()).unwrap();
    let mut sample = record.clone();
    sample["at_start"]["gpu_busy_pct"] = 90.into();
    sample["run_ms"] = 123.into();
    fs::write(dir.join("high.json"), serde_json::to_vec(&sample).unwrap()).unwrap();
    let report = s.history();
    let groups = report["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 2);
    let old_group = groups
        .iter()
        .find(|g| g["runtime_version"] == "older")
        .unwrap();
    assert_eq!(
        old_group["successful_run_by_start_gpu"]["unknown"]["count"],
        1
    );
    let new_group = groups
        .iter()
        .find(|g| g["runtime_version"] != "older")
        .unwrap();
    assert_eq!(new_group["successful_run_samples"], 2);
    assert!(
        new_group["successful_run_by_start_gpu"]["high_80_100"]["count"]
            .as_u64()
            .unwrap()
            >= 1
    );
    let filtered = s
        .cmd()
        .args(["history", "--since-hours", "1"])
        .output()
        .unwrap();
    assert!(filtered.status.success());
    let filtered: Value = serde_json::from_slice(&filtered.stdout).unwrap();
    assert_eq!(filtered["groups"].as_array().unwrap().len(), 1);
    assert_eq!(filtered["since_hours"], 1);
    assert_eq!(
        s.cmd()
            .args(["history", "--since-hours", "0"])
            .output()
            .unwrap()
            .status
            .code(),
        Some(2)
    );
}

#[test]
fn history_separates_build_revisions_with_same_version() {
    let s = Scratch::new();
    assert!(
        s.cmd()
            .args([
                "direct",
                "--record",
                "revision",
                "--resource",
                "cpu",
                "--",
                "/usr/bin/true"
            ])
            .status()
            .unwrap()
            .success()
    );
    let mut record = s.records().pop().unwrap();
    record["runtime_revision"] = "different-build".into();
    fs::write(
        s.0.join("history").join("revision.json"),
        serde_json::to_vec(&record).unwrap(),
    )
    .unwrap();
    assert_eq!(s.history()["groups"].as_array().unwrap().len(), 2);
}

#[test]
fn workload_evidence_preserves_missing_values_and_excludes_failures() {
    let s = Scratch::new();
    assert!(
        s.cmd()
            .args([
                "direct",
                "--record",
                "evidence",
                "--resource",
                "cpu",
                "--",
                "/usr/bin/true"
            ])
            .status()
            .unwrap()
            .success()
    );
    let dir = s.0.join("history");
    let path = fs::read_dir(&dir).unwrap().next().unwrap().unwrap().path();
    let mut row = s.records().pop().unwrap();
    row["queue_ms"] = 20.into();
    row["run_ms"] = 100.into();
    row["child_peak_rss_bytes"] = 1000.into();
    row["during_run"]["max_pressure_raw"] = 1.into();
    row["during_run"]["first_swap_bytes"] = 200.into();
    row["during_run"]["max_swap_bytes"] = 500.into();
    fs::write(path, serde_json::to_vec(&row).unwrap()).unwrap();
    let mut missing = row.clone();
    missing["child_peak_rss_bytes"] = Value::Null;
    missing["during_run"] = Value::Null;
    fs::write(
        dir.join("missing.json"),
        serde_json::to_vec(&missing).unwrap(),
    )
    .unwrap();
    let mut failed = row.clone();
    failed["state"] = "failed".into();
    failed["queue_ms"] = 50.into();
    failed["child_peak_rss_bytes"] = 9999.into();
    fs::write(
        dir.join("failed.json"),
        serde_json::to_vec(&failed).unwrap(),
    )
    .unwrap();
    let r = &s.history()["groups"][0];
    assert_eq!(r["total_queue_ms"], 90);
    assert_eq!(r["max_queue_ms"], 50);
    assert_eq!(r["successful_queue_plus_run"]["median_ms"], 120);
    assert_eq!(r["successful_peak_rss_bytes"]["count"], 1);
    assert_eq!(r["successful_peak_rss_bytes"]["max"], 1000);
    assert_eq!(r["successful_pressure_observed_runs"], 1);
    assert_eq!(r["successful_pressure_events"], 0);
    assert_eq!(r["successful_swap_observed_runs"], 1);
    assert_eq!(r["successful_max_swap_growth_bytes"], 300);
    assert_eq!(r["max_child_peak_rss_bytes"], 9999);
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
    let report = s.history();
    assert_eq!(
        report["groups"][0]["successful_tree_footprint"]["observed_runs"],
        1
    );
    assert!(
        report["groups"][0]["successful_tree_footprint"]["max_processes"]
            .as_u64()
            .unwrap()
            >= 4
    );
}

#[test]
fn reservation_evidence_distinguishes_missing_failure_and_changed_budget() {
    let s = Scratch::new();
    assert!(
        s.cmd()
            .args([
                "direct",
                "--record",
                "calibration",
                "--resource",
                "cpu",
                "--",
                "/usr/bin/true"
            ])
            .status()
            .unwrap()
            .success()
    );
    let dir = s.0.join("history");
    let mut row = s.records().pop().unwrap();
    row["resource"] = "gpu".into();
    row["source"] = "broker".into();
    row["broker_evidence"] = serde_json::json!({"class":"test","declared_peak_mib":1,"queue_reason_us":{},"gpu_children_at_start":1,"peak_gpu_children":1});
    row["tree_footprint"] = serde_json::json!({"peak_sampled_sum_bytes":524288,"largest_observed_lifetime_peak_bytes":2097152,"max_processes":2,"samples":2,"incomplete_samples":1,"total_sample_us":10,"max_sample_us":5});
    let path = fs::read_dir(&dir).unwrap().next().unwrap().unwrap().path();
    fs::write(path, serde_json::to_vec(&row).unwrap()).unwrap();
    let mut missing = row.clone();
    missing["tree_footprint"] = Value::Null;
    fs::write(
        dir.join("missing.json"),
        serde_json::to_vec(&missing).unwrap(),
    )
    .unwrap();
    let mut failed = row.clone();
    failed["state"] = "failed".into();
    fs::write(
        dir.join("failed.json"),
        serde_json::to_vec(&failed).unwrap(),
    )
    .unwrap();
    row["broker_evidence"]["declared_peak_mib"] = 4.into();
    fs::write(dir.join("changed.json"), serde_json::to_vec(&row).unwrap()).unwrap();
    let report = s.history();
    let reservations = &report["groups"][0]["broker_evidence"]["reservations"];
    let e = &reservations[0]["evidence"];
    assert_eq!(e["successful_runs"], 2);
    assert_eq!(e["successful_observed_runs"], 1);
    assert_eq!(e["successful_exceeded_runs"], 1);
    assert_eq!(e["unsuccessful_observed_runs"], 1);
    assert_eq!(e["unsuccessful_exceeded_runs"], 1);
    assert_eq!(e["incomplete_observed_runs"], 2);
    assert_eq!(e["max_observed_bytes"], 2097152);
    assert_eq!(reservations[1]["evidence"]["successful_exceeded_runs"], 0);
    assert_eq!(
        report["insights"]["reservation_exceeded_groups"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn queue_overlap_includes_earlier_foreground_and_excludes_unfinished() {
    let s = Scratch::new();
    assert!(
        s.cmd()
            .args([
                "direct",
                "--resource",
                "cpu",
                "--record",
                "fixture",
                "--",
                "/usr/bin/true"
            ])
            .status()
            .unwrap()
            .success()
    );
    let dir = s.0.join("history");
    let mut template = s.records().pop().unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let cutoff = now - 3_600_000;
    template["resource"] = "gpu".into();
    template["source"] = "foreground".into();
    template["label"] = "holder".into();
    template["submitted_unix_ms"] = (cutoff - 1000).into();
    template["started_unix_ms"] = (cutoff - 1000).into();
    template["finished_unix_ms"] = (cutoff + 1000).into();
    template["queue_ms"] = 0.into();
    template["run_ms"] = 2000.into();
    fs::write(
        dir.join("holder.json"),
        serde_json::to_vec(&template).unwrap(),
    )
    .unwrap();
    let mut waiter = template.clone();
    waiter["source"] = "broker".into();
    waiter["label"] = "waiter".into();
    waiter["submitted_unix_ms"] = (cutoff + 500).into();
    waiter["started_unix_ms"] = (cutoff + 1500).into();
    waiter["finished_unix_ms"] = (cutoff + 1600).into();
    waiter["queue_ms"] = 1000.into();
    waiter["run_ms"] = 100.into();
    fs::write(
        dir.join("waiter.json"),
        serde_json::to_vec(&waiter).unwrap(),
    )
    .unwrap();
    waiter["state"] = "running".into();
    waiter["source"] = "foreground".into();
    fs::write(
        dir.join("unfinished.json"),
        serde_json::to_vec(&waiter).unwrap(),
    )
    .unwrap();
    let out = s
        .cmd()
        .args(["history", "--since-hours", "1"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    let overlap = &report["insights"]["foreground_queue_overlap"];
    assert_eq!(overlap["wait_records"], 1);
    assert_eq!(overlap["foreground_run_records"], 1);
    assert_eq!(overlap["wait_interval_ms"], 1000);
    assert_eq!(overlap["single_foreground_overlap_ms"], 500);
    assert_eq!(overlap["no_recorded_foreground_overlap_ms"], 500);
    assert_eq!(overlap["top_foreground_runs"][0]["label"], "holder");
}

#[test]
fn calibration_requires_clean_repeated_solo_evidence_and_uses_larger_parallel_peak() {
    let s = Scratch::new();
    assert!(
        s.cmd()
            .args([
                "direct",
                "--resource",
                "cpu",
                "--record",
                "fixture",
                "--",
                "/usr/bin/true"
            ])
            .status()
            .unwrap()
            .success()
    );
    let dir = s.0.join("history");
    let mut row = s.records().pop().unwrap();
    row["label"] = "candidate".into();
    row["resource"] = "gpu".into();
    row["source"] = "broker".into();
    row["runtime_revision"] = "test-revision".into();
    row["run_ms"] = 100.into();
    row["at_start"]["gpu_allocated_bytes"] = Value::Null;
    row["during_run"]["max_gpu_allocated_bytes"] = Value::Null;
    row["at_start"]["memory_pressure_raw"] = 1.into();
    row["at_start"]["swap_used_bytes"] = 100.into();
    row["at_start"]["swapout_pages"] = 10.into();
    row["during_run"]["max_pressure_raw"] = 1.into();
    row["during_run"]["first_swap_bytes"] = 100.into();
    row["during_run"]["max_swap_bytes"] = 100.into();
    row["during_run"]["first_swapout_pages"] = 10.into();
    row["during_run"]["max_swapout_pages"] = 10.into();
    row["broker_evidence"] =
        serde_json::json!({"queue_reason_us":{},"gpu_children_at_start":1,"peak_gpu_children":1});
    row["tree_footprint"] = serde_json::json!({"peak_sampled_sum_bytes":100*1048576,"largest_observed_lifetime_peak_bytes":90*1048576,"max_processes":1,"samples":4,"incomplete_samples":0,"total_sample_us":10,"max_sample_us":5});
    let save = |name: &str, row: &Value| {
        fs::write(dir.join(name), serde_json::to_vec(row).unwrap()).unwrap()
    };
    save("one.json", &row);
    row["run_ms"] = 200.into();
    save("two.json", &row);
    let get = || s.history()["insights"]["profile_calibration"][0].clone();
    assert_eq!(get()["accepted_solo_runs"], 2);
    assert!(get()["trial_profile"].is_null());
    row["run_ms"] = 300.into();
    save("three.json", &row);
    let mut parallel = row.clone();
    parallel["broker_evidence"]["peak_gpu_children"] = 2.into();
    parallel["tree_footprint"]["peak_sampled_sum_bytes"] = (300 * 1048576).into();
    save("parallel.json", &parallel);
    let profile = get();
    assert_eq!(profile["accepted_solo_runs"], 3);
    assert_eq!(profile["parallel_runs"], 1);
    assert_eq!(
        profile["trial_profile"],
        serde_json::json!({"solo_ms":200,"peak_mib":640})
    );
    assert_eq!(profile["tree_only_trial_peak_mib"], 640);
    assert_eq!(profile["solo_host_gpu_growth_samples"], 0);
    assert!(profile["host_gpu_growth_trial_floor_mib"].is_null());
    // A solo observation of host GPU growth can exceed the whole process tree.
    // Do not sum these overlapping estimates or learn from a concurrent run.
    let mut observed = row.clone();
    observed["at_start"]["gpu_allocated_bytes"] = (1024_u64 * 1048576).into();
    observed["during_run"]["max_gpu_allocated_bytes"] = (2048_u64 * 1048576).into();
    save("three.json", &observed);
    parallel["at_start"]["gpu_allocated_bytes"] = (1024_u64 * 1048576).into();
    parallel["during_run"]["max_gpu_allocated_bytes"] = (8192_u64 * 1048576).into();
    save("parallel.json", &parallel);
    let profile = get();
    assert_eq!(profile["solo_host_gpu_growth_samples"], 1);
    assert_eq!(
        profile["max_solo_host_gpu_allocated_growth_bytes"],
        1073741824_u64
    );
    assert_eq!(profile["tree_only_trial_peak_mib"], 640);
    assert_eq!(profile["host_gpu_growth_trial_floor_mib"], 2048);
    assert_eq!(profile["trial_profile"]["peak_mib"], 2048);
    save("three.json", &row);
    let mut bad = row.clone();
    bad["during_run"]["max_swapout_pages"] = 11.into();
    save("bad.json", &bad);
    assert_eq!(get()["risk_runs"], 1);
    assert!(get()["trial_profile"].is_null());
    // A known pressure event still vetoes calibration if swap is missing.
    bad = row.clone();
    bad["during_run"]["max_pressure_raw"] = 2.into();
    bad["during_run"]["max_swap_bytes"] = Value::Null;
    save("bad.json", &bad);
    assert_eq!(get()["risk_runs"], 1);
    // Swapouts between the start snapshot and the first running sample count.
    bad = row.clone();
    bad["during_run"]["first_swapout_pages"] = 11.into();
    bad["during_run"]["max_swapout_pages"] = 11.into();
    save("bad.json", &bad);
    assert_eq!(get()["risk_runs"], 1);
    bad = row.clone();
    bad["tree_footprint"]["incomplete_samples"] = 1.into();
    save("bad.json", &bad);
    assert_eq!(get()["missing_runs"], 1);
    assert!(get()["trial_profile"].is_null());
    bad = row.clone();
    bad["state"] = "failed".into();
    save("bad.json", &bad);
    assert_eq!(get()["failed_started_runs"], 1);
    assert!(get()["trial_profile"].is_null());
    bad["runtime_revision"] = "other-revision".into();
    save("bad.json", &bad);
    let report = s.history();
    let rows = report["insights"]["profile_calibration"]
        .as_array()
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter()
            .find(|r| r["runtime_revision"] == "test-revision")
            .unwrap()["trial_profile"]
            .is_object()
    );
}

#[test]
fn interference_uses_isolated_pairs_and_matched_solo_baselines() {
    let s = Scratch::new();
    assert!(
        s.cmd()
            .args([
                "direct",
                "--resource",
                "cpu",
                "--record",
                "fixture",
                "--",
                "/usr/bin/true"
            ])
            .status()
            .unwrap()
            .success()
    );
    let dir = s.0.join("history");
    let mut row = s.records().pop().unwrap();
    row["resource"] = "gpu".into();
    row["source"] = "broker".into();
    row["runtime_revision"] = "test-revision".into();
    row["launcher_start_us"] = 1.into();
    row["at_start"]["gpu_busy_pct"] = 10.into();
    row["at_start"]["memory_pressure_raw"] = 1.into();
    row["at_start"]["swap_used_bytes"] = 100.into();
    row["at_start"]["swapout_pages"] = 10.into();
    row["during_run"]["max_pressure_raw"] = 1.into();
    row["during_run"]["first_swap_bytes"] = 100.into();
    row["during_run"]["max_swap_bytes"] = 100.into();
    row["during_run"]["first_swapout_pages"] = 10.into();
    row["during_run"]["max_swapout_pages"] = 10.into();
    let put = |name: &str,
               label: &str,
               start: u64,
               duration: u64,
               peak: u64,
               revision: &str,
               load: u64| {
        let mut r = row.clone();
        r["label"] = label.into();
        r["runtime_revision"] = revision.into();
        r["at_start"]["gpu_busy_pct"] = load.into();
        r["submitted_unix_ms"] = start.into();
        r["queue_ms"] = 0.into();
        r["started_unix_ms"] = start.into();
        r["finished_unix_ms"] = (start + duration).into();
        r["run_ms"] = duration.into();
        r["broker_evidence"] = serde_json::json!({"queue_reason_us":{},"gpu_children_at_start":1,"peak_gpu_children":peak});
        fs::write(dir.join(name), serde_json::to_vec(&r).unwrap()).unwrap();
    };
    for i in 0..3 {
        let start = 10000 + i * 10000;
        put(
            &format!("solo-a-{i}.json"),
            "a",
            start,
            1000,
            1,
            "test-revision",
            10,
        );
        put(
            &format!("solo-b-{i}.json"),
            "b",
            start + 2000,
            1000,
            1,
            "test-revision",
            10,
        );
        put(
            &format!("pair-a-{i}.json"),
            "a",
            start + 4000,
            1200,
            2,
            "test-revision",
            10,
        );
        put(
            &format!("pair-b-{i}.json"),
            "b",
            start + 4020,
            1200,
            2,
            "test-revision",
            90,
        );
    }
    // A different revision and load band must not inflate the baseline.
    put("other.json", "a", 50000, 10000, 1, "other-revision", 10);
    put("high.json", "b", 70000, 10000, 1, "test-revision", 90);
    // A chain with three participants is not an isolated pair.
    put("chain-a.json", "a", 100000, 1000, 2, "test-revision", 10);
    put("chain-b.json", "b", 100500, 1000, 2, "test-revision", 10);
    put("chain-c.json", "b", 101100, 1000, 2, "test-revision", 10);
    let report = s.history();
    let evidence = &report["insights"]["interference"];
    assert_eq!(evidence["other_cohorts"], 1);
    let pair = &evidence["pairs"][0];
    assert_eq!(pair["labels"], serde_json::json!(["a", "b"]));
    let mixed = &evidence["recent_mixed_cohorts"][0];
    assert_eq!(mixed["members"][0]["label"], "a");
    assert_eq!(mixed["members"][1]["label"], "b");
    assert_eq!(mixed["recent_cohorts"], 3);
    assert!(mixed["observed_speedup"].is_null());
    assert_eq!(pair["pair_runs"], 3);
    assert_eq!(pair["clean_pair_runs"], 3);
    assert_eq!(pair["clean_solo_runs"], serde_json::json!([3, 3]));
    assert_eq!(pair["median_wall_ms"], 1220);
    assert_eq!(pair["median_overlap_ms"], 1180);
    assert_eq!(pair["median_serial_ms"], 2000);
    assert!((pair["observed_speedup"].as_f64().unwrap() - 2000.0 / 1220.0).abs() < 1e-9);
    assert_eq!(pair["member_timing"].as_array().unwrap().len(), 2);
    for i in 0..2 {
        let member = &pair["member_timing"][i];
        assert_eq!(member["label"], pair["labels"][i]);
        assert_eq!(member["clean_parallel_runs"], 3);
        assert_eq!(member["median_solo_ms"], 1000);
        assert_eq!(member["median_parallel_ms"], 1200);
        assert_eq!(member["observed_slowdown"], 1.2);
    }

    // Same public label, different observed executable identity must not
    // supply a baseline for the original label or count as homogeneous.
    put("auto-old.json", "a", 110000, 8000, 1, "test-revision", 10);
    put("auto-new.json", "a", 118000, 500, 1, "test-revision", 10);
    for (name, key) in [("auto-old.json", "auto-old"), ("auto-new.json", "auto-new")] {
        let path = dir.join(name);
        let mut r: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        r["broker_evidence"]["automatic_key"] = key.into();
        fs::write(path, serde_json::to_vec(&r).unwrap()).unwrap();
    }
    let report = s.history();
    let pair = &report["insights"]["interference"]["pairs"][0];
    assert_eq!(pair["median_serial_ms"], 2000);
    assert_eq!(pair["workload_keys"], serde_json::json!([null, null]));
    let rows = report["insights"]["interference"]["homogeneous_cohorts"]
        .as_array()
        .unwrap();
    assert!(rows.iter().any(|r| r["label"] == "a"
        && r["workload_key"] == "auto-old"
        && r["median_wall_ms"] == 8000));
    assert!(rows.iter().any(|r| r["label"] == "a"
        && r["workload_key"] == "auto-new"
        && r["median_wall_ms"] == 500));
    fs::remove_file(dir.join("auto-old.json")).unwrap();
    fs::remove_file(dir.join("auto-new.json")).unwrap();

    // A staggered arrival is separate from the simultaneous baseline.
    put("stagger-a.json", "a", 120000, 1000, 2, "test-revision", 10);
    put("stagger-b.json", "b", 120500, 1000, 2, "test-revision", 10);
    let report = s.history();
    let pair = &report["insights"]["interference"]["pairs"][0];
    assert_eq!(pair["pair_runs"], 3);
    assert_eq!(pair["clean_pair_runs"], 3);
    assert!(pair["observed_speedup"].is_number());
    let staggered = &report["insights"]["interference"]["staggered_pairs"][0];
    assert_eq!(staggered["leader_label"], "a");
    assert_eq!(staggered["follower_label"], "b");
    assert_eq!(staggered["pair_runs"], 1);
    assert_eq!(staggered["clean_pair_runs"], 1);
    assert_eq!(staggered["later_arrival_runs"], 1);
    assert_eq!(staggered["median_arrival_after_leader_start_ms"], 500);
    assert_eq!(staggered["median_start_gap_ms"], 500);
    assert_eq!(staggered["median_overlap_ms"], 500);
    assert_eq!(staggered["median_follower_queue_ms"], 0);
    assert_eq!(staggered["median_follower_response_ms"], 1000);
    assert!(staggered["observed_leader_slowdown"].is_null());
    // A follower already queued before the leader started is not a late arrival.
    put("queued-a.json", "a", 130000, 1000, 2, "test-revision", 10);
    put("queued-b.json", "b", 130500, 1000, 2, "test-revision", 10);
    let path = dir.join("queued-b.json");
    let mut q: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    q["submitted_unix_ms"] = 129900.into();
    q["queue_ms"] = 600.into();
    fs::write(path, serde_json::to_vec(&q).unwrap()).unwrap();
    let report = s.history();
    let staggered = &report["insights"]["interference"]["staggered_pairs"][0];
    assert_eq!(staggered["pair_runs"], 2);
    assert_eq!(staggered["later_arrival_runs"], 1);
    assert_eq!(staggered["median_follower_queue_ms"], 300);
    assert_eq!(staggered["median_follower_response_ms"], 1300);
    put("third-a.json", "a", 140000, 1100, 2, "test-revision", 10);
    put("third-b.json", "b", 140500, 1000, 2, "test-revision", 10);
    let report = s.history();
    let staggered = &report["insights"]["interference"]["staggered_pairs"][0];
    assert_eq!(staggered["clean_pair_runs"], 3);
    assert_eq!(staggered["observed_leader_slowdown"], 1.0);
    // Inconsistent queue timing is excluded from response observations.
    let path = dir.join("third-b.json");
    let mut q: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    q["queue_ms"] = 5000.into();
    fs::write(path, serde_json::to_vec(&q).unwrap()).unwrap();
    let report = s.history();
    let staggered = &report["insights"]["interference"]["staggered_pairs"][0];
    assert_eq!(staggered["follower_response_observed_runs"], 2);
    // Repeated homogeneous cohorts are a distinct throughput view.
    for i in 0..3 {
        for n in [2u64, 3, 4] {
            let start = 200000 + i * 20000 + n * 3000;
            for j in 0..n {
                put(
                    &format!("cohort-{i}-{n}-{j}.json"),
                    "a",
                    start + j * 10,
                    1000 + n * 100,
                    n,
                    "test-revision",
                    10,
                );
            }
        }
    }
    // A rolling cohort with three records but at most two simultaneous jobs
    // must not be mistaken for an isolated triple.
    put("rolling-a.json", "a", 300000, 1000, 2, "test-revision", 10);
    put("rolling-b.json", "a", 300500, 1000, 2, "test-revision", 10);
    put("rolling-c.json", "a", 301100, 1000, 2, "test-revision", 10);
    let report = s.history();
    let rows = report["insights"]["interference"]["homogeneous_cohorts"]
        .as_array()
        .unwrap();
    let find = |n: u64| {
        rows.iter()
            .find(|r| {
                r["label"] == "a"
                    && r["runtime_revision"] == "test-revision"
                    && r["start_gpu_band"] == "low_0_20"
                    && r["concurrency"] == n
            })
            .unwrap()
    };
    assert_eq!(find(2)["clean_cohorts"], 3);
    let homogeneous_pair = report["insights"]["interference"]["pairs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            r["labels"] == serde_json::json!(["a", "a"]) && r["runtime_revision"] == "test-revision"
        })
        .unwrap();
    assert_eq!(
        homogeneous_pair["member_timing"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        homogeneous_pair["member_timing"][0]["clean_parallel_runs"],
        6
    );

    assert_eq!(find(3)["clean_cohorts"], 3);
    assert_eq!(find(4)["clean_cohorts"], 3);
    assert_eq!(find(4)["median_wall_ms"], 1430);
    assert_eq!(find(4)["best_smaller_concurrency"], 3);
    assert!(
        (find(4)["throughput_ratio_vs_best_smaller"]
            .as_f64()
            .unwrap()
            - (4.0 / 1430.0) / (3.0 / 1320.0))
            .abs()
            < 1e-9
    );
}
