//! Completion-driven memory adaptation and its durable checkpoint.
//! Admission predicates remain in the parent planner.
use super::{Policy, Profile, invalid, load_json};
use serde::{Deserialize, Serialize};
use std::os::unix::fs::MetadataExt;
use std::time::Instant;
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
    #[serde(default)]
    clean_cohorts: u8,
}

/// A single uninterrupted GPU cohort; no per-job collection or history scan.
/// Tracks occupancy at launch/exit events and isolated waves for explicit-profile recovery.
#[derive(Default)]
pub(crate) struct RecoveryCohort {
    class: Option<String>,
    first: Option<Instant>,
    last: Option<Instant>,
    count: usize,
    finished: usize,
    shortest_ms: u64,
    clean: bool,
    isolated: bool,
    homogeneous: bool,
    initial_gpu_pct: Option<u64>,
    last_change: Option<Instant>,
    occupied_us: u128,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct CohortAdaptation {
    pub reason: String,
    pub concurrency: usize,
    pub wall_ms: u64,
    pub reference_wall_ms: f64,
    pub next_reference_wall_ms: f64,
    pub clean: bool,
    pub fits_budget: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejection_reason: Option<String>,
    #[serde(skip)]
    pub checkpoint_required: bool,
    pub clean_cohorts: u8,
    pub next_limit: usize,
    pub checkpoint_saved: Option<bool>,
    pub checkpoint_write_us: Option<u64>,
}

impl RecoveryCohort {
    pub(crate) fn start(&mut self, class: Option<&str>, now: Instant) {
        if self.count == self.finished {
            *self = Self {
                class: class.map(str::to_owned),
                first: Some(now),
                last: Some(now),
                count: 1,
                finished: 0,
                shortest_ms: u64::MAX,
                clean: true,
                isolated: class.is_some(),
                homogeneous: class.is_some(),
                initial_gpu_pct: None,
                last_change: Some(now),
                occupied_us: 0,
            };
        } else {
            self.advance(now);
            self.count = self.count.saturating_add(1);
            self.last = Some(now);
            self.homogeneous &= self.class.as_deref() == class;
            self.isolated &=
                self.finished == 0 && self.count <= 8 && self.class.as_deref() == class;
        }
    }
    fn advance(&mut self, now: Instant) {
        if let Some(last) = self.last_change {
            self.occupied_us += now.saturating_duration_since(last).as_micros()
                * (self.count - self.finished) as u128;
        }
        self.last_change = Some(now);
    }
    pub(crate) fn stamp(&self) -> Option<(Instant, u128)> {
        self.last_change.map(|t| (t, self.occupied_us))
    }
    pub(crate) fn set_initial_gpu(&mut self, pct: Option<u64>) {
        if self.count == 1 {
            self.initial_gpu_pct = pct;
        }
    }
    pub(crate) fn service(
        &mut self,
        stamp: Option<(Instant, u128)>,
        peak: Option<usize>,
        now: Instant,
    ) -> Option<(usize, u64, Option<u64>)> {
        self.advance(now);
        if !self.homogeneous {
            return None;
        }
        let (started, occupied) = stamp?;
        let n = peak?;
        let elapsed = now.saturating_duration_since(started).as_micros();
        if n == 0 || elapsed == 0 {
            return None;
        }
        let exposure = self.occupied_us.saturating_sub(occupied);
        if exposure * 10 < elapsed * n as u128 * 9 {
            return None;
        }
        // Adjust for the small amount of time below n. n / equivalent
        // service time estimates mean occupancy / observed service time.
        let wall = elapsed
            .saturating_mul(elapsed)
            .saturating_mul(n as u128)
            .div_ceil(exposure.max(1))
            .div_ceil(1000);
        Some((n, wall.min(u64::MAX as u128) as u64, self.initial_gpu_pct))
    }

    pub(crate) fn finish(
        &mut self,
        policy: &mut Policy,
        clean: bool,
        peak_children: Option<usize>,
        run_ms: Option<u64>,
        now: Instant,
    ) -> Option<CohortAdaptation> {
        if self.finished >= self.count {
            return None;
        }
        self.advance(now);
        self.finished += 1;
        self.clean &= clean && peak_children == Some(self.count);
        self.shortest_ms = self.shortest_ms.min(run_ms.unwrap_or(0));
        if self.finished != self.count || !self.isolated {
            return None;
        }
        let gap = self.last?.duration_since(self.first?).as_millis() as u64;
        if gap > 100 || gap > self.shortest_ms / 10 {
            return None;
        }
        let wall = now.saturating_duration_since(self.first?).as_millis() as u64;
        let class = self.class.as_deref()?;
        if self.count >= 2 && !policy.learning.automatic.contains_key(class) {
            policy.observe_cohort(class, self.count, wall, self.clean)
        } else {
            None
        }
    }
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
struct AutomaticCheckpoint<E = super::AutoEvidence, P = Profile, R = Recovery> {
    evidence: E,
    profile: Option<P>,
    recovery: Option<R>,
}

#[derive(Serialize, Deserialize)]
#[serde(
    deny_unknown_fields,
    bound(deserialize = "B: Deserialize<'de>, A: Deserialize<'de>")
)]
struct AdaptiveCheckpoint<B = serde_json::Value, A = AutomaticCheckpoint> {
    schema: u32,
    base: B,
    learned: BTreeMap<String, LearnedProfile>,
    #[serde(default)]
    automatic: BTreeMap<String, A>,
}

pub(super) struct Checkpoint {
    path: PathBuf,
}

impl Policy {
    /// Preserve valid observations when only the total ceiling increases
    /// and/or fresh-headroom charging is enabled. Other policy edits
    /// establish a new baseline. Called under the broker lock.
    pub(crate) fn load_for_broker(path: &Path, dir: &Path) -> io::Result<Self> {
        let mut p = Self::load(path)?;
        let path = dir.join("adaptive-memory.json");
        if !p.config.adaptive_memory {
            // An explicit opt-out resets adaptive state.
            match std::fs::remove_file(&path) {
                Ok(()) => (),
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e),
            }
            return Ok(p);
        }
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
            let current = serde_json::to_value(&p.config)?;
            let mut prior = saved.base;
            // A larger ceiling does not invalidate previously observed peaks
            // or authorize an increase in any learned per-class limit.
            let ceiling_increased = prior["memory_budget_mib"]
                .as_u64()
                .is_some_and(|m| m > 0 && m <= p.config.memory_budget_mib);
            let fresh_gate_enabled = prior["live_reservation_credit_pct"].as_u64() == Some(0)
                && p.config.live_reservation_credit_pct > 0;
            if ceiling_increased {
                prior["memory_budget_mib"] = current["memory_budget_mib"].clone();
            }
            if fresh_gate_enabled {
                prior["live_reservation_credit_pct"] =
                    current["live_reservation_credit_pct"].clone();
            }
            if prior == current {
                if saved.automatic.len() > 1024 {
                    return Err(invalid("too many automatic profiles"));
                }
                for (key, mut auto) in saved.automatic {
                    if auto.evidence.rate_model < 2 {
                        auto.evidence.bands.clear();
                        auto.evidence.rate_model = 2;
                    }
                    if !key.starts_with("auto-")
                        || !crate::execution::valid_label(&key)
                        || !crate::execution::valid_label(&auto.evidence.label)
                        || !(1..=2).contains(&auto.evidence.clean_solos)
                        || auto.evidence.peak_bytes == 0
                        || auto.evidence.solo_ms == 0
                        || auto.evidence.rate_model != 2
                        || auto
                            .evidence
                            .bands
                            .iter()
                            .any(|(b, v)| *b > 19 || !v.valid(p.config.max_gpu_jobs))
                        || p.profile(&key).is_some()
                    {
                        return Err(invalid("invalid automatic checkpoint"));
                    }
                    if auto.profile.is_none()
                        && trial_reservation_mib(auto.evidence.peak_bytes)
                            > p.config.memory_budget_mib
                    {
                        // Prior discovery could retain an unfunded observation
                        // forever. Keep no unqualified reservation on upgrade.
                        continue;
                    }
                    if let Some(profile) = auto.profile {
                        if profile.peak_mib == 0
                            || profile.peak_mib > p.config.memory_budget_mib
                            || !super::positive(profile.solo_ms)
                            || !profile
                                .max_cohort_jobs
                                .is_some_and(|n| n >= 1 && n <= p.config.max_gpu_jobs)
                            || !profile.cache_files.is_empty()
                            || profile.cache_timing.is_some()
                        {
                            return Err(invalid("invalid automatic profile"));
                        }
                        p.learning.profiles.insert(
                            key.clone(),
                            super::ProfileState {
                                solo_ms: Some(profile.solo_ms),
                                peak_mib: profile.peak_mib,
                                max_cohort_jobs: profile.max_cohort_jobs,
                            },
                        );
                        if let Some(r) = auto.recovery {
                            if r.target > 2
                                || r.target == 0
                                || r.clean_solos > 2
                                || r.clean_cohorts != 0
                            {
                                return Err(invalid("invalid automatic recovery"));
                            }
                            p.learning.recovery.insert(key.clone(), r);
                        }
                    } else if auto.recovery.is_some() {
                        return Err(invalid("automatic recovery without profile"));
                    }
                    p.learning.automatic.insert(key, auto.evidence);
                }

                for (name, learned) in saved.learned {
                    let profile = p
                        .learning
                        .profile_mut(&p.config, &name)
                        .ok_or_else(|| invalid("unknown checkpoint class"))?;
                    let cap = profile
                        .max_cohort_jobs
                        .unwrap_or(p.config.max_gpu_jobs)
                        .min(p.config.max_gpu_jobs);
                    if learned.peak_mib < profile.peak_mib
                        || learned.peak_mib > p.config.memory_budget_mib
                        || !(1..=cap).contains(&learned.cap)
                        || learned.recovery.as_ref().is_some_and(|r| {
                            !(1..=cap).contains(&r.target)
                                || learned.cap > r.target
                                || r.clean_solos > 2
                                || r.clean_cohorts > 2
                                || (learned.cap > 1
                                    && (r.clean_solos != 0
                                        || r.unfunded
                                        || learned.cap >= r.target))
                                || (learned.cap == 1 && r.clean_cohorts != 0)
                        })
                    {
                        return Err(invalid("invalid adaptive checkpoint profile"));
                    }
                    profile.peak_mib = learned.peak_mib;
                    profile.max_cohort_jobs = Some(learned.cap);
                    if let Some(r) = learned.recovery {
                        p.learning.recovery.insert(name, r);
                    }
                }
            }
        }
        p.learning.checkpoint = Some(Checkpoint { path });
        // Establish the new baseline durably, including after a policy edit.
        p.save_checkpoint()?;
        Ok(p)
    }

    pub(crate) fn save_checkpoint(&mut self) -> io::Result<()> {
        let Some(c) = &self.learning.checkpoint else {
            return Ok(());
        };
        let result = (|| {
            let mut learned = BTreeMap::new();
            for (name, p) in &self.learning.profiles {
                if self.learning.automatic.contains_key(name) {
                    continue;
                }
                let base = self
                    .config
                    .profiles
                    .get(name)
                    .ok_or_else(|| invalid("unknown base profile"))?;
                let cap = p
                    .max_cohort_jobs
                    .unwrap_or(self.config.max_gpu_jobs)
                    .min(self.config.max_gpu_jobs);
                if p.peak_mib != base.peak_mib
                    || cap
                        != base
                            .max_cohort_jobs
                            .unwrap_or(self.config.max_gpu_jobs)
                            .min(self.config.max_gpu_jobs)
                    || self.learning.recovery.contains_key(name)
                {
                    learned.insert(
                        name.clone(),
                        LearnedProfile {
                            peak_mib: p.peak_mib,
                            cap,
                            recovery: self.learning.recovery.get(name).cloned(),
                        },
                    );
                }
            }
            let snapshot = AdaptiveCheckpoint {
                schema: 1,
                base: &self.config,
                learned,
                automatic: self
                    .learning
                    .automatic
                    .iter()
                    .map(|(key, e)| {
                        (
                            key.clone(),
                            AutomaticCheckpoint {
                                evidence: e,
                                profile: self.profile(key),
                                recovery: self.learning.recovery.get(key),
                            },
                        )
                    })
                    .collect(),
            };
            crate::storage::persist_json(&c.path, &snapshot, crate::storage::STATE_JSON_LIMIT)
        })();
        self.learning.checkpoint_error = result.is_err();
        result
    }

    fn homogeneous_wall(&self, class: &str, n: usize) -> Option<f64> {
        self.config
            .groups
            .iter()
            .find(|g| g.classes.len() == n && g.classes.iter().all(|c| c == class))
            .map(|g| g.wall_ms)
    }

    fn measured_recovery_target(&self, class: &str) -> usize {
        let Some(p) = self.profile(class) else {
            return 1;
        };
        let cap = p
            .max_cohort_jobs
            .unwrap_or(self.config.max_gpu_jobs)
            .min(self.config.max_gpu_jobs);
        let mut target = cap.min(2);
        for n in 3..=cap {
            let (Some(previous), Some(next)) = (
                self.homogeneous_wall(class, n - 1),
                self.homogeneous_wall(class, n),
            ) else {
                break;
            };
            if n as f64 / next < (n - 1) as f64 / previous * 1.05
                || next >= 0.95 * p.solo_ms * n as f64
                || self
                    .admission_policy()
                    .saturated_homogeneous_group(&vec![class; n])
            {
                break;
            }
            target = n;
        }
        target
    }

    fn observe_cohort(
        &mut self,
        class: &str,
        n: usize,
        wall: u64,
        clean: bool,
    ) -> Option<CohortAdaptation> {
        if self.learning.drain_after_risk || self.learning.checkpoint_error {
            return None;
        }
        let p = self.profile(class)?;
        if p.max_cohort_jobs != Some(n) {
            return None;
        }
        let current = self.homogeneous_wall(class, n)?;
        let next = self.homogeneous_wall(class, n + 1)?;
        let fits = p.peak_mib.saturating_mul((n + 1) as u64) <= self.config.memory_budget_mib;
        let r = self.learning.recovery.get_mut(class)?;
        if r.target <= n || r.unfunded {
            return None;
        }
        // A faster observed smaller cohort may invalidate the old scaling curve.
        let rejection_reason = if !clean {
            Some("memory_evidence")
        } else if !fits {
            Some("memory_budget")
        } else if wall == 0 {
            Some("missing_duration")
        } else if wall as f64 > current * 1.25 {
            Some("reference_regression")
        } else if (n + 1) as f64 / next < n as f64 / wall as f64 * 1.05 {
            Some("marginal_throughput")
        } else {
            None
        };
        let qualified = rejection_reason.is_none();
        let checkpoint_required = qualified || r.clean_cohorts > 0;
        let mut cap = n;
        let reason = if qualified {
            r.clean_cohorts += 1;
            if r.clean_cohorts >= 3 {
                cap = n + 1;
                "cohort_requalified"
            } else {
                "cohort_requalification_progress"
            }
        } else {
            r.clean_cohorts = 0;
            "cohort_requalification_rejected"
        };
        let count = r.clean_cohorts;
        let target = r.target;
        if cap > n {
            self.learning.profiles.get_mut(class)?.max_cohort_jobs = Some(cap);
            r.clean_cohorts = 0;
            if cap == target {
                self.learning.recovery.remove(class);
            }
        }
        Some(CohortAdaptation {
            reason: reason.into(),
            concurrency: n,
            wall_ms: wall,
            reference_wall_ms: current,
            next_reference_wall_ms: next,
            clean,
            fits_budget: fits,
            rejection_reason: rejection_reason.map(str::to_owned),
            checkpoint_required,
            clean_cohorts: count,
            next_limit: cap,
            checkpoint_saved: None,
            checkpoint_write_us: None,
        })
    }

    /// Requalify only after three complete, attributed solo observations.
    /// No live GPU peer is affected and the initial 2x margin is retained.
    pub(crate) fn requalify_attributed_reservation(
        &mut self,
        class: Option<&str>,
        peak: Option<u64>,
    ) -> Option<MemoryAdaptation> {
        let class = class?;
        let e = self.learning.automatic.get_mut(class)?;
        let p = self.learning.profiles.get_mut(class)?;
        let recovery = self.learning.recovery.get_mut(class);
        let unfunded = recovery.as_ref().is_some_and(|r| r.unfunded);
        let Some(peak) = peak
            .filter(|b| *b > 0 && trial_reservation_mib(*b) <= self.config.memory_budget_mib)
            .filter(|_| {
                !self.learning.drain_after_risk
                    && !self.learning.checkpoint_error
                    && (recovery.is_none() || unfunded)
            })
        else {
            e.requalification_peaks.clear();
            return None;
        };
        let cap = p.max_cohort_jobs.unwrap_or(1);
        if !unfunded && trial_reservation_mib(peak) >= p.peak_mib {
            e.requalification_peaks.clear();
            return None;
        }
        e.requalification_peaks.push(peak);
        if e.requalification_peaks.len() < 3 {
            return None;
        }
        let peak = e.requalification_peaks.drain(..).max()?;
        let previous = p.peak_mib;
        let target = trial_reservation_mib(peak);
        if unfunded {
            let r = recovery?;
            r.unfunded = false;
            r.clean_solos = 0;
        }
        p.peak_mib = target;
        Some(MemoryAdaptation {
            reason: if unfunded {
                "attributed_requalification"
            } else {
                "attributed_reservation_reduced"
            }
            .into(),
            observed_peak_bytes: Some(peak),
            clean_memory: Some(true),
            peak_mib_before: Some(previous),
            peak_mib_after: Some(target),
            cohort_limit_before: Some(cap),
            cohort_limit_after: Some(cap),
            clean_solos: 3,
            reservation_unfunded: false,
            checkpoint_saved: None,
            checkpoint_write_us: None,
        })
    }

    /// Completion-driven feedback. Host-wide pressure is a conservative
    /// signal, not proof this class caused it. No new sampler or history scan.
    pub(crate) fn observe_memory(
        &mut self,
        class: Option<&str>,
        peak: Option<u64>,
        clean: Option<bool>,
        clean_solo: bool,
        launch_peak_mib: Option<u64>,
    ) -> Option<MemoryAdaptation> {
        if !self.config.adaptive_memory {
            return None;
        }
        let profile = class.and_then(|c| self.profile(c));
        let before_peak = profile.as_ref().map(|p| p.peak_mib);
        let before_cap = profile.as_ref().map(|p| {
            p.max_cohort_jobs
                .unwrap_or(self.config.max_gpu_jobs)
                .min(self.config.max_gpu_jobs)
        });
        let overrun = peak
            .zip(before_peak.map(|m| m.min(launch_peak_mib.unwrap_or(m))))
            .is_some_and(|(b, m)| b > m.saturating_mul(1024 * 1024));
        let risk = clean == Some(false);
        let target = if overrun || risk {
            self.learning.drain_after_risk = true;
            class.map_or(1, |c| self.measured_recovery_target(c))
        } else {
            1
        };
        if (overrun || risk)
            && let Some(e) = class.and_then(|c| self.learning.automatic.get_mut(c))
        {
            e.bands.clear();
            e.clear_pending();
        }
        // Do not materialize an override on a normal completion.
        if let Some(c) =
            class.filter(|c| overrun || risk || self.learning.recovery.contains_key(*c))
        {
            self.learning.profile_mut(&self.config, c);
        }
        let profile = class.and_then(|c| self.learning.profiles.get_mut(c));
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
            let recovery = self
                .learning
                .recovery
                .entry(class.into())
                .or_insert(Recovery {
                    target,
                    clean_solos: 0,
                    unfunded: false,
                    clean_cohorts: 0,
                });
            recovery.clean_solos = 0;
            recovery.clean_cohorts = 0;
            profile.max_cohort_jobs = Some(1);
            if overrun {
                let target = trial_reservation_mib(peak.unwrap());
                if target <= self.config.memory_budget_mib {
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
        let recovery = self.learning.recovery.get_mut(class)?;
        if recovery.unfunded || before_cap.unwrap_or(1) > 1 {
            return None;
        }
        if clean_solo && clean == Some(true) && peak.is_some_and(|b| b > 0) {
            let target = trial_reservation_mib(peak.unwrap());
            if target > profile.peak_mib {
                recovery.clean_solos = 0;
                if target <= self.config.memory_budget_mib {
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
                let cap = recovery.target.min(2);
                profile.max_cohort_jobs = Some(cap);
                event.cohort_limit_after = Some(cap);
                event.reason = "requalified".into();
                recovery.clean_solos = 0;
                if cap == recovery.target {
                    self.learning.recovery.remove(class);
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> Policy {
        let mut p: Policy = serde_json::from_str(
            r#"{
            "admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":4,
            "memory_budget_mib":1024,
            "profiles":{"a":{"solo_ms":1000,"peak_mib":1,"max_cohort_jobs":4}},
            "groups":[{"classes":["a","a"],"wall_ms":1100},
                {"classes":["a","a","a"],"wall_ms":1200},
                {"classes":["a","a","a","a"],"wall_ms":1300}]
        }"#,
        )
        .unwrap();
        p.observe_memory(Some("a"), Some(32 * 1024 * 1024), Some(true), true, None)
            .unwrap();
        p.learning.drain_after_risk = false;
        for _ in 0..3 {
            p.observe_memory(Some("a"), Some(32 * 1024 * 1024), Some(true), true, None)
                .unwrap();
        }
        assert_eq!(p.profiles()["a"].max_cohort_jobs, Some(2));
        p
    }

    #[test]
    fn recovery_requires_repeated_clean_profitable_full_cohorts() {
        let mut p = policy();
        assert!(p.observe_cohort("a", 1, 1000, true).is_none());
        assert_eq!(
            p.observe_cohort("a", 2, 1100, true).unwrap().clean_cohorts,
            1
        );
        assert_eq!(
            p.observe_cohort("a", 2, 1100, false).unwrap().clean_cohorts,
            0
        );
        let rejected = p.observe_cohort("a", 2, 1500, true).unwrap();
        assert_eq!(rejected.reason, "cohort_requalification_rejected");
        assert_eq!(
            rejected.rejection_reason.as_deref(),
            Some("reference_regression")
        );
        assert!(!rejected.checkpoint_required);
        assert_eq!(
            p.observe_cohort("a", 2, 700, true).unwrap().reason,
            "cohort_requalification_rejected"
        );
        for n in 2..=3 {
            for i in 1..=3 {
                let e = p
                    .observe_cohort("a", n, 1000 + 100 * (n as u64 - 1), true)
                    .unwrap();
                assert_eq!(e.clean_cohorts, i);
                assert_eq!(e.next_limit, if i == 3 { n + 1 } else { n });
            }
        }
        assert_eq!(p.profiles()["a"].max_cohort_jobs, Some(4));
        assert!(p.learning.recovery.is_empty());
    }

    #[test]
    fn mixed_and_rolling_cohorts_do_not_qualify() {
        let mut p = policy();
        let mut c = RecoveryCohort::default();
        let now = Instant::now();
        c.start(Some("a"), now);
        c.start(Some("b"), now);
        assert!(
            c.finish(&mut p, true, Some(2), Some(1000), Instant::now())
                .is_none()
        );
        assert!(
            c.finish(&mut p, true, Some(2), Some(1000), Instant::now())
                .is_none()
        );
        c.start(Some("a"), now);
        c.start(Some("a"), now);
        assert!(
            c.finish(&mut p, true, Some(2), Some(1000), Instant::now())
                .is_none()
        );
        c.start(Some("a"), now);
        assert!(
            c.finish(&mut p, true, Some(2), Some(1000), Instant::now())
                .is_none()
        );
        assert!(
            c.finish(&mut p, true, Some(2), Some(1000), Instant::now())
                .is_none()
        );
        assert_eq!(p.learning.recovery["a"].clean_cohorts, 0);
    }
    #[test]
    fn rolling_exposure_excludes_mixed_and_underfilled_jobs() {
        let mut c = RecoveryCohort::default();
        let t = Instant::now();
        c.start(Some("a"), t);
        c.set_initial_gpu(Some(10));
        let first = c.stamp();
        c.start(Some("a"), t + std::time::Duration::from_millis(10));
        let second = c.stamp();
        let done = t + std::time::Duration::from_millis(1010);
        assert!(c.service(first, Some(2), done).is_some());
        assert_eq!(c.service(second, Some(2), done), Some((2, 1000, Some(10))));
        c.start(Some("b"), done);
        assert!(
            c.service(first, Some(3), done + std::time::Duration::from_secs(1))
                .is_none()
        );
    }

    #[test]
    fn attributed_requalification_requires_three_clean_solos() {
        let mut p:Policy=serde_json::from_value(serde_json::json!({"admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":4,"memory_budget_mib":2048})).unwrap();
        for _ in 0..2 {
            p.discover(
                "auto-a",
                "a",
                crate::planner::automatic::DiscoveryQuality::Host,
                Some(512 * 1048576),
                Some(1000),
                Some(0),
            );
        }
        for _ in 0..2 {
            assert!(
                p.requalify_attributed_reservation(Some("auto-a"), Some(200 * 1048576))
                    .is_none()
            );
        }
        assert!(
            p.requalify_attributed_reservation(Some("auto-a"), None)
                .is_none()
        );
        assert_eq!(p.profiles()["auto-a"].peak_mib, 1024);
        for b in [200, 220] {
            assert!(
                p.requalify_attributed_reservation(Some("auto-a"), Some(b * 1048576))
                    .is_none()
            );
        }
        let event = p
            .requalify_attributed_reservation(Some("auto-a"), Some(210 * 1048576))
            .unwrap();
        assert_eq!(event.reason, "attributed_reservation_reduced");
        assert_eq!(p.profiles()["auto-a"].peak_mib, 512);
        assert_eq!(p.profiles()["auto-a"].max_cohort_jobs, Some(2));
        p.observe_memory(
            Some("auto-a"),
            Some(2048 * 1048576),
            Some(false),
            false,
            Some(512),
        );
        p.learning.drain_after_risk = false;
        assert!(p.learning.recovery["auto-a"].unfunded);
        for _ in 0..2 {
            assert!(
                p.requalify_attributed_reservation(Some("auto-a"), Some(220 * 1048576))
                    .is_none()
            );
        }
        let event = p
            .requalify_attributed_reservation(Some("auto-a"), Some(220 * 1048576))
            .unwrap();
        assert_eq!(event.reason, "attributed_requalification");
        assert!(!p.learning.recovery["auto-a"].unfunded);
        assert_eq!(p.profiles()["auto-a"].max_cohort_jobs, Some(1));
    }

    #[test]
    fn launch_reservation_excess_is_not_hidden_by_a_siblings_correction() {
        let mut p:Policy=serde_json::from_value(serde_json::json!({
            "admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":4,
            "memory_budget_mib":1024,"profiles":{"a":{"solo_ms":1000,"peak_mib":512,"max_cohort_jobs":4}},"groups":[]
        })).unwrap();
        let event = p
            .observe_memory(
                Some("a"),
                Some(96 * 1024 * 1024),
                Some(true),
                false,
                Some(64),
            )
            .unwrap();
        assert_eq!(event.reason, "reservation_exceeded");
        assert_eq!(event.peak_mib_after, Some(512));
        assert_eq!(event.cohort_limit_after, Some(1));
    }
}
