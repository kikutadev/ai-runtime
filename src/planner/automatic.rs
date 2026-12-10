//! Discover workload profiles from real completions, not operator registration.
use super::{Policy, ProfileState, trial_reservation_mib};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    hash::{Hash, Hasher},
    os::unix::fs::MetadataExt,
    path::Path,
};

#[derive(Clone, Default, Deserialize, Serialize)]
pub(crate) struct AutoEvidence {
    pub label: String,
    pub clean_solos: u8,
    pub peak_bytes: u64,
    pub solo_ms: u64,
    #[serde(default)]
    pub bands: BTreeMap<u8, ScaleBand>,
    #[serde(skip)]
    pending: BTreeMap<(u8, usize), (usize, u64)>,
    #[serde(skip)]
    pub(super) requalification_peaks: Vec<u64>,
    #[serde(default)]
    pub(super) rate_model: u8,
}

// Bounded rolling observations of completed, independent homogeneous waves.
#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScaleBand {
    pub walls: BTreeMap<usize, Vec<u64>>,
    pub retry_at: Option<usize>,
    pub stable_waves: u8,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct ScaleEvent {
    pub reason: String,
    pub gpu_band: u8,
    #[serde(default)]
    pub sampled_read_band: Option<u8>,
    pub concurrency: usize,
    pub wall_ms: u64,
    #[serde(default)]
    pub rolling_service: bool,
    pub samples: usize,
    pub jobs_per_second: Option<f64>,
    pub reference_concurrency: Option<usize>,
    pub reference_jobs_per_second: Option<f64>,
    pub limit_before: usize,
    pub limit_after: usize,
    pub checkpoint_saved: Option<bool>,
    pub checkpoint_write_us: Option<u64>,
}

// Five GPU-load bands crossed with the four existing sampled-read bands.
pub(crate) fn scale_context(gpu_pct: Option<u64>, read_band: u8) -> Option<u8> {
    (read_band <= 3).then_some(read_band * 5 + (gpu_pct?.min(99) / 20) as u8)
}
impl AutoEvidence {
    pub(super) fn clear_pending(&mut self) {
        self.pending.clear();
    }
}
impl ScaleBand {
    fn add(&mut self, n: usize, wall: u64) {
        let rows = self.walls.entry(n).or_default();
        if rows.len() == 3 {
            rows.remove(0);
        }
        rows.push(wall);
    }
    fn rate(&self, n: usize) -> Option<f64> {
        let rows = self.walls.get(&n)?;
        if rows.len() < if n == 1 { 2 } else { 3 } || rows.len() > 3 {
            return None;
        }
        let mut scratch = [0; 3];
        let values = &mut scratch[..rows.len()];
        values.copy_from_slice(rows);
        Some(n as f64 * 1000.0 / crate::statistics::stable_median(values)? as f64)
    }
    pub(crate) fn valid(&self, max: usize) -> bool {
        self.walls.iter().all(|(n, rows)| {
            (1..=max).contains(n) && (1..=3).contains(&rows.len()) && rows.iter().all(|&w| w > 0)
        }) && self.retry_at.is_none_or(|n| (2..=max).contains(&n))
            && self.stable_waves <= 6
    }
}

// Versioned, local metadata identity. Never store argv or environment.
// The workload label is the caller's resource/configuration contract.
// Request data is not an implementation version. Explicit dependency files
// can additionally identify model/script changes without reading weights.
pub(crate) fn workload_key(
    label: &str,
    argv: &[String],
    cwd: &Path,
    env: Option<&BTreeMap<String, String>>,
) -> Option<String> {
    let exe = Path::new(argv.first()?);
    let resolve = |p: &Path| {
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            cwd.join(p)
        }
    };
    let exe = if exe.components().count() > 1 || exe.is_absolute() {
        resolve(exe)
    } else {
        let paths = env
            .and_then(|e| e.get("PATH").map(std::ffi::OsString::from))
            .or_else(|| std::env::var_os("PATH"))?;
        std::env::split_paths(&paths)
            .map(|p| resolve(&p).join(exe))
            .find(|p| p.is_file())?
    };
    let mut h = std::collections::hash_map::DefaultHasher::new();
    "auto-workload-v1".hash(&mut h);
    label.hash(&mut h);
    fn metadata(m: &std::fs::Metadata, h: &mut impl Hasher) {
        (
            m.dev(),
            m.ino(),
            m.size(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
            .hash(h);
    }
    let exe_metadata = std::fs::metadata(&exe).ok()?;
    if !exe_metadata.is_file() {
        return None;
    }
    metadata(&exe_metadata, &mut h);
    // An engine launcher can declare the complete set of versioned input
    // files, including scripts/weights hidden behind positional arguments.
    // This is a separate identity namespace. Missing/invalid inputs cannot
    // fall back to the heuristic or accidentally reuse another profile.
    if let Some(inputs) = env.and_then(|vars| vars.get("AI_RUNTIME_IDENTITY_FILES")) {
        if inputs.len() > 32768 {
            return None;
        }
        let mut files: Vec<String> = serde_json::from_str(inputs).ok()?;
        if files.is_empty() || files.len() > 128 {
            return None;
        }
        files.sort_unstable();
        files.dedup();
        "declared-files-v1".hash(&mut h);
        files.len().hash(&mut h);
        for file in files {
            if file.is_empty() || file.len() > 4096 {
                return None;
            }
            let m = std::fs::metadata(resolve(Path::new(&file))).ok()?;
            if !m.is_file() {
                return None;
            }
            metadata(&m, &mut h);
        }
        return Some(format!("auto-{:016x}", h.finish()));
    }
    // Keep the base identity used by existing labels without file arguments.
    // Do not infer immutable dependencies from opaque request argv.
    Some(format!("auto-{:016x}", h.finish()))
}

/// Memory evidence quality; timing still needs independent repeat samples.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DiscoveryQuality {
    Incomplete,
    Host,
    Attributed,
}

impl Policy {
    pub(crate) fn is_learned(&self, key: &str) -> bool {
        self.learning.automatic.contains_key(key) && self.profile(key).is_some()
    }
    pub(crate) fn learned_class(&self, key: &str) -> Option<String> {
        self.is_learned(key).then(|| key.to_owned())
    }
    pub(super) fn discover(
        &mut self,
        key: &str,
        label: &str,
        quality: DiscoveryQuality,
        peak: Option<u64>,
        duration: Option<u64>,
        context: Option<u8>,
    ) -> Option<&'static str> {
        if !self.config.adaptive_memory || self.profile(key).is_some() {
            return None;
        }
        if quality == DiscoveryQuality::Incomplete
            || peak.is_none_or(|v| v == 0)
            || duration.is_none_or(|v| v == 0)
        {
            return self
                .learning
                .automatic
                .remove(key)
                .map(|_| "observation_reset");
        }
        let peak = peak.unwrap();
        let duration = duration.unwrap();
        if !self.learning.automatic.contains_key(key) && self.learning.automatic.len() >= 1024 {
            return Some("learning_capacity");
        }
        if trial_reservation_mib(peak) > self.config.memory_budget_mib {
            self.learning.automatic.remove(key);
            return Some("unfunded");
        }
        let e = self.learning.automatic.entry(key.into()).or_default();
        e.rate_model = 2;
        e.label = label.into();
        e.peak_bytes = e.peak_bytes.max(peak);
        e.solo_ms = e.solo_ms.max(duration);
        if let Some(context) = context {
            e.bands.entry(context).or_default().add(1, duration);
        }
        e.clean_solos = e.clean_solos.saturating_add(1).min(2);
        let reservation = trial_reservation_mib(e.peak_bytes);
        if e.clean_solos < 2 && quality != DiscoveryQuality::Attributed {
            return Some("observing");
        }

        self.learning.profiles.insert(
            key.into(),
            ProfileState {
                solo_ms: Some(e.solo_ms as f64),
                peak_mib: reservation,
                max_cohort_jobs: Some(2.min(self.config.max_gpu_jobs)),
            },
        );
        Some(if e.clean_solos == 1 {
            "attributed_trial_ready"
        } else {
            "parallel_trial_ready"
        })
    }
}

impl Policy {
    /// Collect non-overlapping sets of n completed requests, with each
    /// request observing mean occupancy of at least 90% of peak n.
    /// Estimate steady-state throughput as n / mean service time, not
    /// a synchronized batch makespan. Never delay admission to measure it.
    pub(crate) fn observe_auto_service(
        &mut self,
        key: &str,
        n: usize,
        ms: u64,
        clean: bool,
        context: Option<u8>,
    ) -> Option<ScaleEvent> {
        if self.learning.drain_after_risk
            || self.learning.checkpoint_error
            || self.learning.recovery.contains_key(key)
            || n == 0
            || n > self.profile(key)?.max_cohort_jobs?
        {
            return None;
        }
        let context = context?;
        let e = self.learning.automatic.get_mut(key)?;
        let k = (context, n);
        if !clean || ms == 0 {
            e.pending.remove(&k);
            return None;
        }
        let row = e.pending.entry(k).or_default();
        row.0 += 1;
        row.1 = row.1.saturating_add(ms);
        if row.0 < n {
            return None;
        }
        let mean = row.1.div_ceil(row.0 as u64);
        e.pending.remove(&k);
        self.observe_auto_cohort(key, n, mean, true, Some(context))
    }
    /// Explore one additional slot at a time, using actual completed work.
    /// A slower larger wave retreats to the best observed smaller wave.
    pub(crate) fn observe_auto_cohort(
        &mut self,
        key: &str,
        n: usize,
        wall: u64,
        clean: bool,
        context: Option<u8>,
    ) -> Option<ScaleEvent> {
        if self.learning.drain_after_risk
            || self.learning.checkpoint_error
            || self.learning.recovery.contains_key(key)
        {
            return None;
        }
        let p = self.learning.profiles.get_mut(key)?;
        let e = self.learning.automatic.get_mut(key)?;
        let cap = p.max_cohort_jobs?;
        let context = context?;
        let gpu_band = context % 5;
        let sampled_read_band = Some(context / 5);
        if wall == 0 || n == 0 || n > cap {
            return None;
        }
        let b = e.bands.entry(context).or_default();
        if !clean {
            b.walls.remove(&n);
            b.stable_waves = 0;
            return Some(ScaleEvent {
                reason: "incomplete_cohort".into(),
                gpu_band,
                sampled_read_band,
                concurrency: n,
                wall_ms: wall,
                rolling_service: true,
                samples: 0,
                jobs_per_second: None,
                reference_concurrency: None,
                reference_jobs_per_second: None,
                limit_before: cap,
                limit_after: cap,
                checkpoint_saved: None,
                checkpoint_write_us: None,
            });
        }
        b.add(n, wall);
        let rate = b.rate(n);
        let best = (1..n)
            .filter_map(|k| b.rate(k).map(|r| (k, r)))
            .max_by(|a, b| a.1.total_cmp(&b.1));
        let mut next = cap;
        let mut reason = "collecting";
        let funded = |k: usize| {
            k <= self.config.max_gpu_jobs
                && p.peak_mib.saturating_mul(k as u64) <= self.config.memory_budget_mib
        };
        if n == cap
            && sampled_read_band != Some(3)
            && let Some(rate) = rate
        {
            if let Some((smaller, reference)) = best
                && rate < reference * 1.05
            {
                next = smaller;
                b.retry_at = Some(smaller + 1);
                b.stable_waves = 0;
                reason = "throughput_plateau";
            } else if n == 1 || best.is_some() {
                if !funded(n + 1) {
                    reason = "budget_or_slot_limit";
                } else if b.retry_at == Some(n + 1) {
                    b.stable_waves = b.stable_waves.saturating_add(1).min(6);
                    if b.stable_waves >= 6 {
                        b.retry_at = None;
                        b.stable_waves = 0;
                        b.walls.remove(&(n + 1));
                        next = n + 1;
                        reason = "retry_probe";
                    } else {
                        reason = "plateau_hold";
                    }
                } else {
                    b.walls.remove(&(n + 1));
                    next = n + 1;
                    reason = "expand_probe";
                }
            } else {
                // The reference is missing, not evidence of regression.
                // A bounded next-slot trial gives an adjacent comparison
                // without deliberately reducing utilization for calibration.
                if funded(n + 1) {
                    b.walls.remove(&(n + 1));
                    next = n + 1;
                    reason = "expand_without_reference";
                } else {
                    reason = "budget_or_slot_limit";
                }
            }
        }
        p.max_cohort_jobs = Some(next);
        Some(ScaleEvent {
            reason: reason.into(),
            gpu_band,
            sampled_read_band,
            concurrency: n,
            wall_ms: wall,
            rolling_service: true,
            samples: b.walls[&n].len(),
            jobs_per_second: rate,
            reference_concurrency: best.map(|v| v.0),
            reference_jobs_per_second: best.map(|v| v.1),
            limit_before: cap,
            limit_after: next,
            checkpoint_saved: None,
            checkpoint_write_us: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn policy() -> Policy {
        let mut p:Policy=serde_json::from_value(serde_json::json!({"admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":6,"memory_budget_mib":1024})).unwrap();
        for _ in 0..2 {
            p.discover(
                "auto-test",
                "test",
                DiscoveryQuality::Host,
                Some(32 * 1048576),
                Some(1000),
                Some(0),
            );
        }
        p
    }
    #[test]
    fn expands_and_retreats_and_retries() {
        let mut p = policy();
        for n in 2..=4 {
            for _ in 0..3 {
                p.observe_auto_cohort("auto-test", n, 1100, true, Some(0));
            }
            assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(n + 1));
        }
        for _ in 0..3 {
            p.observe_auto_cohort("auto-test", 5, 2200, true, Some(0));
        }
        assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(4));
        for _ in 0..5 {
            assert_eq!(
                p.observe_auto_cohort("auto-test", 4, 1100, true, Some(0))
                    .unwrap()
                    .reason,
                "plateau_hold"
            );
        }
        assert_eq!(
            p.observe_auto_cohort("auto-test", 4, 1100, true, Some(0))
                .unwrap()
                .reason,
            "retry_probe"
        );
        for _ in 0..3 {
            p.observe_auto_cohort("auto-test", 5, 1200, true, Some(0));
        }
        assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(6));
    }
    #[test]
    fn expanded_limit_and_observations_survive_checkpoint() {
        let root = std::env::temp_dir().join(format!("air-auto-scale-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(root.clone());
        let file = root.join("policy.json");
        std::fs::write(&file,r#"{"admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":6,"memory_budget_mib":1024}"#).unwrap();
        let mut p = Policy::load_for_broker(&file, &root).unwrap();
        for _ in 0..2 {
            p.discover(
                "auto-test",
                "test",
                DiscoveryQuality::Host,
                Some(32 * 1048576),
                Some(1000),
                Some(0),
            );
        }
        for n in 2..=3 {
            for _ in 0..3 {
                p.observe_auto_cohort("auto-test", n, 1100, true, Some(0));
            }
        }
        p.save_checkpoint().unwrap();
        // Moving from a fixed ceiling to a larger host-derived ceiling
        // keeps qualified limits, but enables current-headroom charging.
        std::fs::write(
            &file,
            r#"{"admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":6}"#,
        )
        .unwrap();
        let mut p = Policy::load_for_broker(&file, &root).unwrap();
        assert_eq!(
            p.config.memory_budget_mib,
            crate::telemetry::physical_memory_mib().unwrap() * 3 / 4
        );
        assert_eq!(p.config.live_reservation_credit_pct, 25);
        assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(4));
        assert_eq!(
            p.learning.automatic["auto-test"].bands[&0].walls[&3],
            vec![1100; 3]
        );
        for _ in 0..3 {
            p.observe_auto_cohort("auto-test", 4, 3000, true, Some(0));
        }
        assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(3));
        p.save_checkpoint().unwrap();
        let p = Policy::load_for_broker(&file, &root).unwrap();
        assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(3));
        assert_eq!(
            p.learning.automatic["auto-test"].bands[&0].retry_at,
            Some(4)
        );
    }

    #[test]
    fn request_files_do_not_fragment_workload_identity() {
        let root = std::env::temp_dir().join(format!("air-key-request-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(root.clone());
        let engine = root.join("engine");
        let input = root.join("request-a.json");
        let output = root.join("out.bin");
        std::fs::write(&engine, "engine v1").unwrap();
        std::fs::write(&input, "request A").unwrap();
        let mut args = vec![
            engine.to_string_lossy().into_owned(),
            input.to_string_lossy().into_owned(),
            output.to_string_lossy().into_owned(),
        ];
        let key = workload_key("stable-model-512", &args, &root, None).unwrap();
        std::fs::write(&output, "output").unwrap();
        let input2 = root.join("request-b.json");
        std::fs::write(&input2, "request B").unwrap();
        args[1] = input2.to_string_lossy().into_owned();
        assert_eq!(
            workload_key("stable-model-512", &args, &root, None).unwrap(),
            key
        );
        std::fs::write(&input2, "another request").unwrap();
        assert_eq!(
            workload_key("stable-model-512", &args, &root, None).unwrap(),
            key
        );
        assert_ne!(
            workload_key("stable-model-1024", &args, &root, None).unwrap(),
            key
        );
        std::fs::write(&engine, "engine version 2").unwrap();
        assert_ne!(
            workload_key("stable-model-512", &args, &root, None).unwrap(),
            key
        );
    }

    #[test]
    fn declared_inputs_ignore_positional_outputs_and_fail_closed() {
        let root = std::env::temp_dir().join(format!("air-declared-key-{}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(root.clone());
        std::fs::write(root.join("model"), "weights").unwrap();
        std::fs::write(root.join("script"), "engine").unwrap();
        let mut args = vec!["/usr/bin/true".into(), "result.bin".into()];
        let mut vars = BTreeMap::from([(
            "AI_RUNTIME_IDENTITY_FILES".into(),
            r#"["model","script"]"#.into(),
        )]);
        let key = workload_key("declared", &args, &root, Some(&vars)).unwrap();
        std::fs::write(root.join("result.bin"), "result").unwrap();
        args[1] = root.join("result.bin").to_string_lossy().into_owned();
        assert_eq!(
            workload_key("declared", &args, &root, Some(&vars)).unwrap(),
            key
        );
        vars.insert(
            "AI_RUNTIME_IDENTITY_FILES".into(),
            r#"["script","model","model"]"#.into(),
        );
        assert_eq!(
            workload_key("declared", &args, &root, Some(&vars)).unwrap(),
            key
        );
        std::fs::write(root.join("script"), "new engine").unwrap();
        assert_ne!(
            workload_key("declared", &args, &root, Some(&vars)).unwrap(),
            key
        );
        std::fs::remove_file(root.join("model")).unwrap();
        assert!(workload_key("declared", &args, &root, Some(&vars)).is_none());
        vars.insert("AI_RUNTIME_IDENTITY_FILES".into(), "invalid".into());
        assert!(workload_key("declared", &args, &root, Some(&vars)).is_none());
    }

    #[test]
    fn first_attributed_trial_keeps_memory_margin_and_repeated_timing_gate() {
        let mut p = policy();
        assert_eq!(
            p.discover(
                "auto-attributed",
                "attributed",
                DiscoveryQuality::Attributed,
                Some(200 * 1048576),
                Some(1000),
                Some(0)
            ),
            Some("attributed_trial_ready")
        );
        assert_eq!(p.profiles()["auto-attributed"].peak_mib, 512);
        assert_eq!(p.profiles()["auto-attributed"].max_cohort_jobs, Some(2));
        assert_eq!(p.learning.automatic["auto-attributed"].clean_solos, 1);
        assert!(
            p.learning.automatic["auto-attributed"].bands[&0]
                .rate(1)
                .is_none()
        );
        assert_eq!(
            p.discover(
                "auto-incomplete",
                "incomplete",
                DiscoveryQuality::Incomplete,
                Some(200 * 1048576),
                Some(1000),
                Some(0)
            ),
            None
        );
        assert!(p.profile("auto-incomplete").is_none());
    }

    #[test]
    fn unfunded_observation_does_not_poison_future_discovery() {
        let mut p = policy();
        assert_eq!(
            p.discover(
                "auto-new",
                "new",
                DiscoveryQuality::Host,
                Some(2 * 1024 * 1048576),
                Some(1000),
                Some(0)
            ),
            Some("unfunded")
        );
        assert!(!p.learning.automatic.contains_key("auto-new"));
        for reason in ["observing", "parallel_trial_ready"] {
            assert_eq!(
                p.discover(
                    "auto-new",
                    "new",
                    DiscoveryQuality::Host,
                    Some(32 * 1048576),
                    Some(1000),
                    Some(0)
                ),
                Some(reason)
            );
        }
        assert_eq!(p.profiles()["auto-new"].peak_mib, 128);
    }

    #[test]
    fn sampled_read_contexts_are_not_mixed() {
        let mut p = policy();
        for (c, wall) in [(10, 20000), (0, 1000), (0, 1100)] {
            p.observe_auto_cohort("auto-test", 2, wall, true, Some(c));
        }
        assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(2));
        let e = p
            .observe_auto_cohort("auto-test", 2, 1050, true, Some(0))
            .unwrap();
        assert_eq!(e.sampled_read_band, Some(0));
        assert_eq!(e.limit_after, 3);
        assert_eq!(
            p.learning.automatic["auto-test"].bands[&10].walls[&2],
            vec![20000]
        );
        let mut p = policy();
        for _ in 0..3 {
            p.observe_auto_cohort("auto-test", 2, 1000, true, Some(15));
        }
        assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(2));
    }

    #[test]
    fn missing_reference_allows_one_probe_but_unstable_data_does_not() {
        let mut p = policy();
        for _ in 0..3 {
            p.observe_auto_cohort("auto-test", 2, 1100, true, Some(3));
        }
        assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(3));
        let mut p = policy();
        for wall in [1000, 1000, 3000] {
            p.observe_auto_cohort("auto-test", 2, wall, true, Some(0));
        }
        assert_eq!(p.profiles()["auto-test"].max_cohort_jobs, Some(2));
        p.observe_auto_cohort("auto-test", 2, 1000, false, Some(0));
        assert!(
            !p.learning.automatic["auto-test"].bands[&0]
                .walls
                .contains_key(&2)
        );
    }
}
