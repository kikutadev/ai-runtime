//! Completion-driven memory adaptation and its durable checkpoint.
//! Admission predicates remain in the parent planner.
use super::{Policy, Profile, invalid, load_json};
use serde::{Deserialize, Serialize};
use std::os::unix::fs::MetadataExt;
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
};

/// Same conservative trial reservation as the offline history calibration.
pub(crate) fn trial_reservation_mib(peak_bytes: u64) -> u64 {
    peak_bytes
        .saturating_mul(2)
        .div_ceil(1024 * 1024)
        .div_ceil(128)
        .saturating_mul(128)
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct MemoryAdaptation {
    pub reason: String,
    pub observed_peak_bytes: Option<u64>,
    pub clean_memory: Option<bool>,
    pub peak_mib_before: Option<u64>,
    pub peak_mib_after: Option<u64>,
    pub cohort_limit_before: Option<usize>,
    pub cohort_limit_after: Option<usize>,
    pub clean_solos: u8,
    pub reservation_unfunded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_saved: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_write_us: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Recovery {
    target: usize,
    clean_solos: u8,
    unfunded: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LearnedProfile {
    peak_mib: u64,
    cap: usize,
    recovery: Option<Recovery>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdaptiveCheckpoint {
    schema: u32,
    base: serde_json::Value,
    learned: BTreeMap<String, LearnedProfile>,
}

pub(super) struct Checkpoint {
    path: PathBuf,
    base: serde_json::Value,
}

impl Policy {
    /// The operator's policy is the authority. Only an exact normalized
    /// match may reuse a prior checkpoint. Called under the broker lock.
    pub(crate) fn load_for_broker(path: &Path, dir: &Path) -> io::Result<Self> {
        let mut p = Self::load(path)?;
        let path = dir.join("adaptive-memory.json");
        if !p.adaptive_memory {
            // An explicit opt-out resets adaptive state.
            match std::fs::remove_file(&path) {
                Ok(()) => (),
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e),
            }
            return Ok(p);
        }
        let base = serde_json::to_value(&p)?;
        let saved = match std::fs::symlink_metadata(&path) {
            Ok(m)
                if m.is_file()
                    && m.uid() == unsafe { libc::geteuid() }
                    && m.mode() & 0o077 == 0 =>
            {
                Some(load_json::<AdaptiveCheckpoint>(&path)?)
            }
            Ok(_) => {
                return Err(invalid(
                    "adaptive checkpoint must be a private regular file",
                ));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        if let Some(saved) = saved {
            if saved.schema != 1 {
                return Err(invalid("unknown adaptive checkpoint schema"));
            }
            if saved.base == base {
                for (name, learned) in saved.learned {
                    let profile = p
                        .profiles
                        .get_mut(&name)
                        .ok_or_else(|| invalid("unknown checkpoint class"))?;
                    let cap = profile
                        .max_cohort_jobs
                        .unwrap_or(p.max_gpu_jobs)
                        .min(p.max_gpu_jobs);
                    if learned.peak_mib < profile.peak_mib
                        || learned.peak_mib > p.memory_budget_mib
                        || !(1..=cap).contains(&learned.cap)
                        || learned.recovery.as_ref().is_some_and(|r| {
                            learned.cap != 1
                                || !(1..=cap.min(2)).contains(&r.target)
                                || r.clean_solos > 2
                        })
                    {
                        return Err(invalid("invalid adaptive checkpoint profile"));
                    }
                    profile.peak_mib = learned.peak_mib;
                    profile.max_cohort_jobs = Some(learned.cap);
                    if let Some(r) = learned.recovery {
                        p.recovery.insert(name, r);
                    }
                }
            }
        }
        p.checkpoint = Some(Checkpoint { path, base });
        // Establish the new baseline durably, including after a policy edit.
        p.save_checkpoint()?;
        Ok(p)
    }

    pub(crate) fn save_checkpoint(&mut self) -> io::Result<()> {
        let Some(c) = &self.checkpoint else {
            return Ok(());
        };
        let result = (|| {
            let mut learned = BTreeMap::new();
            for (name, p) in &self.profiles {
                let base: Profile = serde_json::from_value(c.base["profiles"][name].clone())?;
                let cap = p
                    .max_cohort_jobs
                    .unwrap_or(self.max_gpu_jobs)
                    .min(self.max_gpu_jobs);
                if p.peak_mib != base.peak_mib
                    || cap
                        != base
                            .max_cohort_jobs
                            .unwrap_or(self.max_gpu_jobs)
                            .min(self.max_gpu_jobs)
                    || self.recovery.contains_key(name)
                {
                    learned.insert(
                        name.clone(),
                        LearnedProfile {
                            peak_mib: p.peak_mib,
                            cap,
                            recovery: self.recovery.get(name).cloned(),
                        },
                    );
                }
            }
            let snapshot = AdaptiveCheckpoint {
                schema: 1,
                base: c.base.clone(),
                learned,
            };
            crate::history::persist_json(&c.path, &snapshot)
        })();
        self.checkpoint_error = result.is_err();
        result
    }

    /// Completion-driven feedback. Host-wide pressure is a conservative
    /// signal, not proof this class caused it. No new sampler or history scan.
    pub(crate) fn observe_memory(
        &mut self,
        class: Option<&str>,
        peak: Option<u64>,
        clean: Option<bool>,
        clean_solo: bool,
    ) -> Option<MemoryAdaptation> {
        if !self.adaptive_memory {
            return None;
        }
        let profile = class.and_then(|c| self.profiles.get_mut(c));
        let before_peak = profile.as_ref().map(|p| p.peak_mib);
        let before_cap = profile.as_ref().map(|p| {
            p.max_cohort_jobs
                .unwrap_or(self.max_gpu_jobs)
                .min(self.max_gpu_jobs)
        });
        let overrun = peak
            .zip(before_peak)
            .is_some_and(|(b, m)| b > m.saturating_mul(1024 * 1024));
        let risk = clean == Some(false);
        if overrun || risk {
            self.drain_after_risk = true;
        }
        let mut event = MemoryAdaptation {
            reason: if overrun {
                "reservation_exceeded"
            } else {
                "pressure_or_swap"
            }
            .into(),
            observed_peak_bytes: peak,
            clean_memory: clean,
            peak_mib_before: before_peak,
            peak_mib_after: before_peak,
            cohort_limit_before: before_cap,
            cohort_limit_after: before_cap,
            clean_solos: 0,
            reservation_unfunded: false,
            checkpoint_saved: None,
            checkpoint_write_us: None,
        };
        let (Some(class), Some(profile)) = (class, profile) else {
            return risk.then_some(event);
        };
        if overrun || risk {
            let recovery = self.recovery.entry(class.into()).or_insert(Recovery {
                target: before_cap.unwrap_or(1).min(2),
                clean_solos: 0,
                unfunded: false,
            });
            recovery.clean_solos = 0;
            profile.max_cohort_jobs = Some(1);
            if overrun {
                let target = trial_reservation_mib(peak.unwrap());
                if target <= self.memory_budget_mib {
                    profile.peak_mib = profile.peak_mib.max(target);
                } else {
                    recovery.unfunded = true;
                }
            }
            event.peak_mib_after = Some(profile.peak_mib);
            event.cohort_limit_after = Some(1);
            event.reservation_unfunded = recovery.unfunded;
            return Some(event);
        }
        let recovery = self.recovery.get_mut(class)?;
        if recovery.unfunded {
            return None;
        }
        if clean_solo && clean == Some(true) && peak.is_some_and(|b| b > 0) {
            let target = trial_reservation_mib(peak.unwrap());
            if target > profile.peak_mib {
                recovery.clean_solos = 0;
                if target <= self.memory_budget_mib {
                    profile.peak_mib = target;
                    event.peak_mib_after = Some(target);
                    event.reason = "requalification_reservation_increased".into();
                } else {
                    recovery.unfunded = true;
                    event.reservation_unfunded = true;
                    event.reason = "requalification_unfunded".into();
                }
                return Some(event);
            }
            recovery.clean_solos += 1;
            event.clean_solos = recovery.clean_solos;
            if recovery.clean_solos >= 3 {
                profile.max_cohort_jobs = Some(recovery.target);
                event.cohort_limit_after = Some(recovery.target);
                event.reason = "requalified".into();
                self.recovery.remove(class);
            } else {
                event.reason = "requalification_progress".into();
            }
            Some(event)
        } else if recovery.clean_solos > 0 {
            recovery.clean_solos = 0;
            event.reason = "requalification_reset".into();
            Some(event)
        } else {
            None
        }
    }
}
