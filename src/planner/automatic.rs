//! Discover workload profiles from real completions, not operator registration.
use super::{Policy, Profile, trial_reservation_mib};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    hash::{Hash, Hasher},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

#[derive(Clone, Default, Deserialize, Serialize)]
pub(crate) struct AutoEvidence {
    pub label: String,
    pub clean_solos: u8,
    pub peak_bytes: u64,
    pub solo_ms: u64,
}

// Versioned, local metadata identity. Never store argv or environment.
// Labels still identify model/settings; direct file arguments identify
// executable/script/weight changes without reading large model files.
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
    fn metadata(p: &Path, h: &mut impl Hasher) -> Option<()> {
        let m = std::fs::metadata(p).ok()?;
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
        Some(())
    }
    metadata(&exe, &mut h)?;
    // Ignore nonexistent paths (usually output targets). Limit filesystem
    // work and skip plain words/options. A label must distinguish settings.
    for a in argv.iter().skip(1).take(128) {
        let p = PathBuf::from(a);
        if a.len() <= 4096
            && !a.starts_with('-')
            && (p.is_absolute() || p.components().count() > 1)
            && let Ok(m) = std::fs::metadata(resolve(&p))
            && m.is_file()
        {
            metadata(&resolve(&p), &mut h)?;
        }
    }
    Some(format!("auto-{:016x}", h.finish()))
}

impl Policy {
    pub(crate) fn learned_class(&self, key: &str) -> Option<String> {
        (self.automatic.contains_key(key) && self.profiles.contains_key(key))
            .then(|| key.to_owned())
    }
    pub(crate) fn discover(
        &mut self,
        key: &str,
        label: &str,
        clean: bool,
        peak: Option<u64>,
        duration: Option<u64>,
    ) -> Option<&'static str> {
        if !self.adaptive_memory || self.profiles.contains_key(key) {
            return None;
        }
        if !clean || peak.is_none_or(|v| v == 0) || duration.is_none_or(|v| v == 0) {
            return self.automatic.remove(key).map(|_| "observation_reset");
        }
        let peak = peak.unwrap();
        let duration = duration.unwrap();
        if !self.automatic.contains_key(key) && self.automatic.len() >= 1024 {
            return Some("learning_capacity");
        }
        let e = self.automatic.entry(key.into()).or_default();
        e.label = label.into();
        e.peak_bytes = e.peak_bytes.max(peak);
        e.solo_ms = e.solo_ms.max(duration);
        e.clean_solos = e.clean_solos.saturating_add(1).min(2);
        let reservation = trial_reservation_mib(e.peak_bytes);
        if e.clean_solos < 2 {
            return Some("observing");
        }
        if reservation > self.memory_budget_mib {
            return Some("unfunded");
        }
        self.profiles.insert(
            key.into(),
            Profile {
                solo_ms: e.solo_ms as f64,
                peak_mib: reservation,
                max_cohort_jobs: Some(2.min(self.max_gpu_jobs)),
                cache_files: vec![],
                cache_timing: None,
                parallel_overrun_ms: None,
                tail_peak_mib: None,
            },
        );
        Some("parallel_trial_ready")
    }
}
