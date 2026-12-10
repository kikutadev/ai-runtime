//! Broker admission, measured group qualification and adaptive learning.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;

mod adaptive;
mod automatic;
#[cfg(target_os = "macos")]
mod completion;
use adaptive::{Checkpoint, Recovery};
pub(crate) use adaptive::{
    CohortAdaptation, MemoryAdaptation, RecoveryCohort, trial_reservation_mib,
};
use automatic::AutoEvidence;
pub(crate) use automatic::{ScaleEvent, scale_context, workload_key};
#[cfg(target_os = "macos")]
pub(crate) use completion::CompletionObservation;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub solo_ms: f64,
    pub peak_mib: u64,
    #[serde(default)]
    pub max_cohort_jobs: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cache_files: Vec<std::path::PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_timing: Option<CacheTiming>,
}
// Mutable fields only. A discovered profile also needs its own solo baseline.
struct ProfileState {
    solo_ms: Option<f64>,
    peak_mib: u64,
    max_cohort_jobs: Option<usize>,
}
#[derive(Serialize)]
pub(crate) struct ProfileView<'a> {
    pub solo_ms: f64,
    pub peak_mib: u64,
    pub max_cohort_jobs: Option<usize>,
    #[serde(skip_serializing_if = "<[std::path::PathBuf]>::is_empty")]
    pub cache_files: &'a [std::path::PathBuf],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_timing: Option<&'a CacheTiming>,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CacheTiming {
    pub cold_solo_ms: f64,
    pub warm_min_pct: u8,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Group {
    pub classes: Vec<String>,
    pub wall_ms: f64,
}
fn invalid(s: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, s)
}
fn positive(n: f64) -> bool {
    n.is_finite() && n > 0.0 && n <= 1e12
}
fn key(classes: impl Iterator<Item = String>) -> Vec<String> {
    let mut key: Vec<_> = classes.collect();
    key.sort_unstable();
    key
}
fn load_json<T: serde::de::DeserializeOwned>(path: &Path) -> io::Result<T> {
    crate::storage::read_json(std::fs::File::open(path)?, crate::storage::STATE_JSON_LIMIT)
}

#[derive(Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QueueOrder {
    #[default]
    Fifo,
    Shortest,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Admission {
    #[default]
    Measured,
    MemoryFirst,
}
fn default_gpu_jobs() -> usize {
    3
}
fn default_reserve_mib() -> u64 {
    1024
}

/// Host-wide observations, not per-process allocation accounting.
#[derive(Clone, Copy)]
pub struct MemoryHeadroom {
    pub free_mib: u64,
    pub cache_proxy_mib: u64,
    pub swap_bytes: u64,
    pub swapouts: u64,
}

/// One admission observation, shared by the head, backfill and diagnostics.
#[derive(Clone, Copy, Default)]
pub(crate) struct ReservationSnapshot {
    pub initial: Option<MemoryHeadroom>,
    pub current: Option<MemoryHeadroom>,
    pub allocated_credit_mib: u64,
    /// Explicitly granted live phase reservations, in cohort order.
    pub phase_peaks: [Option<u64>; 8],
}

/// The reservation gap at a rejected admission, in the policy's units.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct MemoryShortfall {
    pub required_mib: u64,
    pub available_mib: u64,
    pub cohort_jobs: usize,
}
impl MemoryShortfall {
    pub fn deficit_mib(self) -> u64 {
        self.required_mib.saturating_sub(self.available_mib)
    }
}

pub struct AdmissionBlock {
    pub reason: &'static str,
    pub shortfall: Option<MemoryShortfall>,
}
impl From<&'static str> for AdmissionBlock {
    fn from(reason: &'static str) -> Self {
        Self {
            reason,
            shortfall: None,
        }
    }
}
impl AdmissionBlock {
    fn memory(
        reason: &'static str,
        required_mib: u64,
        available_mib: u64,
        cohort_jobs: usize,
    ) -> Self {
        Self {
            reason,
            shortfall: Some(MemoryShortfall {
                required_mib,
                available_mib,
                cohort_jobs,
            }),
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PolicyConfig {
    #[serde(default)]
    pub admission: Admission,
    #[serde(default = "default_gpu_jobs")]
    pub max_gpu_jobs: usize,
    #[serde(default = "default_reserve_mib")]
    pub reserve_free_mib: u64,
    #[serde(default)]
    pub cache_credit_pct: u8,
    #[serde(default)]
    pub live_reservation_credit_pct: u8,
    #[serde(default)]
    pub queue_order: QueueOrder,
    #[serde(default)]
    pub backfill_max_jobs: u8,
    #[serde(default)]
    pub adaptive_memory: bool,
    #[serde(default)]
    pub memory_budget_mib: u64,
    #[serde(default)]
    pub profiles: BTreeMap<String, Profile>,
    #[serde(default)]
    pub groups: Vec<Group>,
}

/// Runtime learning and persistence status is not part of policy JSON.
#[derive(Default)]
pub(crate) struct LearningState {
    // Only changed configured profiles and discovered profiles are owned here.
    profiles: BTreeMap<String, ProfileState>,
    recovery: BTreeMap<String, Recovery>,
    pub(crate) automatic: BTreeMap<String, AutoEvidence>,
    checkpoint: Option<Checkpoint>,
    pub(crate) checkpoint_error: bool,
    pub(crate) drain_after_risk: bool,
}

#[derive(Deserialize)]
#[serde(from = "PolicyConfig")]
pub struct Policy {
    pub(crate) config: PolicyConfig,
    pub(crate) learning: LearningState,
}

impl From<PolicyConfig> for Policy {
    fn from(config: PolicyConfig) -> Self {
        Self {
            config,
            learning: LearningState::default(),
        }
    }
}

/// Borrowed, read-only admission inputs. No learning or persistence state.
#[derive(Clone, Copy)]
pub(crate) struct AdmissionPolicy<'a> {
    pub settings: &'a PolicyConfig,
    overrides: &'a BTreeMap<String, ProfileState>,
}

impl Policy {
    pub(crate) fn profile(&self, class: &str) -> Option<ProfileView<'_>> {
        self.admission_policy().profile(class)
    }
    // Only the explicit policy query materializes the merged view.
    pub(crate) fn profiles(&self) -> BTreeMap<&str, ProfileView<'_>> {
        self.config
            .profiles
            .keys()
            .chain(self.learning.profiles.keys())
            .filter_map(|name| self.profile(name).map(|profile| (name.as_str(), profile)))
            .collect()
    }
    pub(crate) fn admission_policy(&self) -> AdmissionPolicy<'_> {
        AdmissionPolicy {
            settings: &self.config,
            overrides: &self.learning.profiles,
        }
    }
    pub fn load(path: &Path) -> io::Result<Self> {
        let mut policy: Self = load_json(path)?;
        // A missing or zero ceiling in memory-first mode follows host size.
        // Live headroom and outstanding reservations remain separate gates.
        if policy.config.memory_budget_mib == 0 && policy.config.admission == Admission::MemoryFirst
        {
            #[cfg(target_os = "macos")]
            {
                let physical = crate::telemetry::physical_memory_mib()
                    .ok_or_else(|| invalid("physical memory telemetry missing"))?;
                policy.config.memory_budget_mib = physical.saturating_mul(3) / 4;
                // Charge unconsumed reservations against fresh headroom.
                // Only observed, discounted allocation can be credited.
                if policy.config.live_reservation_credit_pct == 0 {
                    policy.config.live_reservation_credit_pct = 25;
                }
            }
        }
        if policy.config.memory_budget_mib == 0
            || (policy.config.profiles.is_empty() && !policy.config.adaptive_memory)
        {
            return Err(invalid(
                "policy requires positive budget and profiles or adaptive_memory",
            ));
        }
        let max = if policy.config.admission == Admission::MemoryFirst {
            8
        } else {
            3
        };
        if !(1..=max).contains(&policy.config.max_gpu_jobs) {
            return Err(invalid("invalid max_gpu_jobs for admission mode"));
        }
        if policy.config.cache_credit_pct > 50 {
            return Err(invalid("cache_credit_pct must be 0..50"));
        }
        if policy.config.live_reservation_credit_pct > 50
            || (policy.config.live_reservation_credit_pct > 0
                && policy.config.admission != Admission::MemoryFirst)
        {
            return Err(invalid(
                "live_reservation_credit_pct requires memory_first and 0..50",
            ));
        }
        if policy.config.backfill_max_jobs > 8
            || (policy.config.backfill_max_jobs > 0
                && policy.config.admission != Admission::MemoryFirst)
        {
            return Err(invalid("backfill_max_jobs requires memory_first and 0..8"));
        }
        if policy.config.adaptive_memory && policy.config.admission != Admission::MemoryFirst {
            return Err(invalid("adaptive_memory requires memory_first"));
        }
        for (name, p) in &policy.config.profiles {
            if name.is_empty()
                || name.len() > 128
                || !positive(p.solo_ms)
                || p.peak_mib == 0
                || p.peak_mib > policy.config.memory_budget_mib
                || p.max_cohort_jobs.is_some_and(|n| !(1..=8).contains(&n))
                || p.cache_files.len() > 8
                || p.cache_files.iter().any(|f| !f.is_absolute())
                || p.cache_files.iter().collect::<BTreeSet<_>>().len() != p.cache_files.len()
                || p.cache_timing.as_ref().is_some_and(|t| {
                    p.cache_files.is_empty()
                        || !positive(t.cold_solo_ms)
                        || t.cold_solo_ms < p.solo_ms
                        || !(1..=100).contains(&t.warm_min_pct)
                })
            {
                return Err(invalid("invalid policy profile"));
            }
        }
        let mut seen = BTreeSet::new();
        for g in &policy.config.groups {
            if !(2..=max).contains(&g.classes.len())
                || !positive(g.wall_ms)
                || g.classes
                    .iter()
                    .any(|c| !policy.config.profiles.contains_key(c))
                || !seen.insert(key(g.classes.iter().cloned()))
            {
                return Err(invalid("invalid or duplicate group measurement"));
            }
        }
        Ok(policy)
    }
}

impl LearningState {
    fn profile_mut(&mut self, config: &PolicyConfig, class: &str) -> Option<&mut ProfileState> {
        if !config.adaptive_memory {
            return None;
        }
        if !self.profiles.contains_key(class) {
            let base = config.profiles.get(class)?;
            self.profiles.insert(
                class.to_owned(),
                ProfileState {
                    solo_ms: None,
                    peak_mib: base.peak_mib,
                    max_cohort_jobs: base.max_cohort_jobs,
                },
            );
        }
        self.profiles.get_mut(class)
    }
}
impl<'a> AdmissionPolicy<'a> {
    pub(crate) fn profile(&self, class: &str) -> Option<ProfileView<'a>> {
        let state = self.overrides.get(class);
        if let Some(base) = self.settings.profiles.get(class) {
            return Some(ProfileView {
                solo_ms: base.solo_ms,
                peak_mib: state.map_or(base.peak_mib, |s| s.peak_mib),
                max_cohort_jobs: state.map_or(base.max_cohort_jobs, |s| s.max_cohort_jobs),
                cache_files: &base.cache_files,
                cache_timing: base.cache_timing.as_ref(),
            });
        }
        let s = state?;
        Some(ProfileView {
            solo_ms: s.solo_ms?,
            peak_mib: s.peak_mib,
            max_cohort_jobs: s.max_cohort_jobs,
            cache_files: &[],
            cache_timing: None,
        })
    }
    pub fn queue_estimate_ms(&self, class: Option<&str>) -> f64 {
        if self.settings.queue_order == QueueOrder::Shortest {
            class
                .and_then(|c| self.profile(c))
                .map_or(f64::INFINITY, |p| p.solo_ms)
        } else {
            f64::INFINITY
        }
    }
    /// Discount a fresh observed footprint, capped by the job reservation.
    pub fn allocation_credit_mib(&self, class: &str, observed_mib: u64) -> u64 {
        self.profile(class).map_or(0, |p| {
            observed_mib
                .min(p.peak_mib)
                .saturating_mul(u64::from(self.settings.live_reservation_credit_pct))
                / 100
        })
    }
    /// Additional GPU admission; classes end with the waiting candidate.
    pub fn admission_block(
        &self,
        classes: &[&str],
        memory: ReservationSnapshot,
    ) -> Option<AdmissionBlock> {
        let ReservationSnapshot {
            initial,
            current,
            allocated_credit_mib,
            phase_peaks,
        } = memory;
        if classes.is_empty() || classes.len() > self.settings.max_gpu_jobs {
            return Some("slot_limit".into());
        }
        let mut total = 0u64;
        let mut candidate_peak = 0;
        for (index, class) in classes.iter().enumerate() {
            let Some(profile) = self.profile(class) else {
                return Some("unknown_class".into());
            };
            if profile.max_cohort_jobs.is_some_and(|n| classes.len() > n) {
                return Some("profile_cohort_limit".into());
            }
            candidate_peak = phase_peaks[index].unwrap_or(profile.peak_mib);
            let Some(next) = total.checked_add(candidate_peak) else {
                return Some("memory_budget".into());
            };
            total = next;
        }
        if total > self.settings.memory_budget_mib {
            return Some(AdmissionBlock::memory(
                "memory_budget",
                total,
                self.settings.memory_budget_mib,
                classes.len(),
            ));
        }
        if let Some(block) = self.measured_block(classes) {
            return Some(block);
        }
        if self.settings.admission == Admission::Measured {
            return None;
        }
        if self.saturated_homogeneous_group(classes) {
            return Some("measured_throughput_saturation".into());
        }
        let (Some(initial), Some(current)) = (initial, current) else {
            return Some("memory_telemetry_missing".into());
        };
        // A job may not have allocated its peak yet. Reserve the sum of
        // concurrent peaks against the pre-launch observation, rather than
        // repeatedly treating the same unallocated pages as free.
        // If more memory has since become free, allow expansion only when
        // the current observation can cover the entire concurrent group.
        // The smaller of inactive/file-backed totals is only a proxy, not
        // their intersection. Discount it; never count compressed memory.
        let headroom = |m: MemoryHeadroom| {
            m.free_mib.saturating_add(
                m.cache_proxy_mib
                    .saturating_mul(u64::from(self.settings.cache_credit_pct))
                    / 100,
            )
        };
        let current_free = headroom(current);
        let cohort_free = headroom(initial).max(current_free);
        let Some(total_with_reserve) = total.checked_add(self.settings.reserve_free_mib) else {
            return Some("memory_budget".into());
        };
        let Some(candidate_with_reserve) =
            candidate_peak.checked_add(self.settings.reserve_free_mib)
        else {
            return Some("memory_budget".into());
        };
        if current.swap_bytes > initial.swap_bytes || current.swapouts > initial.swapouts {
            Some("swap_growth".into())
        } else if self.settings.live_reservation_credit_pct > 0 {
            // Do not reuse stale initial free pages. Even with a discount,
            // charge all unconsumed reservations against current headroom.
            let cap = (total - candidate_peak)
                .saturating_mul(u64::from(self.settings.live_reservation_credit_pct))
                / 100;
            let outstanding = total_with_reserve.saturating_sub(allocated_credit_mib.min(cap));
            (outstanding > current_free).then_some(AdmissionBlock::memory(
                "outstanding_reservation",
                outstanding,
                current_free,
                classes.len(),
            ))
        } else if total_with_reserve > cohort_free {
            Some(AdmissionBlock::memory(
                "cohort_headroom",
                total_with_reserve,
                cohort_free,
                classes.len(),
            ))
        } else if candidate_with_reserve > current_free {
            Some(AdmissionBlock::memory(
                "live_headroom",
                candidate_with_reserve,
                current_free,
                classes.len(),
            ))
        } else {
            None
        }
    }

    #[cfg(test)]
    fn block_reason(
        &self,
        classes: &[&str],
        initial: Option<MemoryHeadroom>,
        current: Option<MemoryHeadroom>,
        credit: u64,
    ) -> Option<&'static str> {
        self.admission_block(
            classes,
            ReservationSnapshot {
                initial,
                current,
                allocated_credit_mib: credit,
                ..Default::default()
            },
        )
        .map(|b| b.reason)
    }
    /// One measured-evidence pass for both policies. A group is a multiset,
    /// not just a set; repeated instances consume distinct slots.
    fn measured_block(&self, classes: &[&str]) -> Option<AdmissionBlock> {
        let measured_only = self.settings.admission == Admission::Measured;
        if classes.len() == 1 && measured_only {
            return None;
        }
        let candidate = classes.last()?;
        for g in &self.settings.groups {
            if g.classes.len() > classes.len()
                || (measured_only && g.classes.len() != classes.len())
                || (!measured_only && !g.classes.iter().any(|c| c == candidate))
                || !g.classes.iter().all(|c| {
                    g.classes.iter().filter(|x| *x == c).count()
                        <= classes.iter().filter(|x| **x == c.as_str()).count()
                })
            {
                continue;
            }
            let ms = |c: &str| self.profile(c).expect("validated group profile").solo_ms;
            let serial = if measured_only {
                classes.iter().map(|c| ms(c)).sum::<f64>()
            } else {
                g.classes.iter().map(|c| ms(c)).sum::<f64>()
            };
            let longest = classes.iter().map(|c| ms(c)).fold(0.0_f64, f64::max);
            if measured_only {
                if g.wall_ms < 0.95 * serial && g.wall_ms >= 0.5 * longest {
                    return None;
                }
            } else if g.wall_ms >= 0.95 * serial {
                return Some("measured_interference".into());
            }
        }
        measured_only.then_some("measured_policy".into())
    }

    /// Repeated identical workloads have comparable work per job. Avoid
    /// a measured extra slot that fails to improve throughput by 5% over
    /// the best smaller measured cohort (or the solo baseline).
    /// Do not apply this rate comparison to heterogeneous jobs.
    fn saturated_homogeneous_group(&self, classes: &[&str]) -> bool {
        let Some(&candidate) = classes.last() else {
            return false;
        };
        let count = classes.iter().filter(|&&c| c == candidate).count();
        if count < 2 {
            return false;
        }
        let Some(profile) = self.profile(candidate) else {
            return false;
        };
        let mut best_rate = 1.0 / profile.solo_ms;
        let mut measured_rate = None;
        for g in &self.settings.groups {
            if g.classes.len() > count || !g.classes.iter().all(|c| c == candidate) {
                continue;
            }
            let rate = g.classes.len() as f64 / g.wall_ms;
            if g.classes.len() == count {
                measured_rate = Some(rate);
            } else {
                best_rate = best_rate.max(rate);
            }
        }
        measured_rate.is_some_and(|rate| rate < best_rate * 1.05)
    }
    #[cfg(test)]
    fn allows(
        &self,
        classes: &[&str],
        initial: Option<MemoryHeadroom>,
        current: Option<MemoryHeadroom>,
    ) -> bool {
        self.block_reason(classes, initial, current, 0).is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn configured_profiles_are_copied_only_on_adaptation() {
        let mut p: Policy = serde_json::from_value(serde_json::json!({
            "admission":"memory_first", "adaptive_memory":true,
            "memory_budget_mib":1024, "profiles":{
                "a":{"solo_ms":100,"peak_mib":128},
                "b":{"solo_ms":100,"peak_mib":128}
            }
        }))
        .unwrap();
        assert!(p.learning.profiles.is_empty());
        assert!(
            p.observe_memory(Some("a"), Some(64 * 1048576), Some(true), true, None)
                .is_none()
        );
        assert!(p.learning.profiles.is_empty());
        assert!(
            p.observe_memory(Some("a"), Some(129 * 1048576), Some(true), true, None)
                .is_some()
        );
        assert_eq!(p.learning.profiles.len(), 1);
        assert_eq!(p.config.profiles["a"].peak_mib, 128);
        assert_eq!(p.profile("a").unwrap().peak_mib, 384);
        assert!(p.learning.profiles["a"].solo_ms.is_none());
        assert!(!p.learning.profiles.contains_key("b"));
        assert_eq!(p.profiles().len(), 2);
    }

    #[test]
    fn measured_multisets_distinguish_repeated_classes() {
        let mut p: Policy = serde_json::from_value(serde_json::json!({
            "memory_budget_mib":1024,"max_gpu_jobs":3,
            "profiles":{"a":{"solo_ms":100,"peak_mib":100},"b":{"solo_ms":100,"peak_mib":100}},
            "groups":[{"classes":["b","a","a"],"wall_ms":150}]
        }))
        .unwrap();
        for classes in [["a", "a", "b"], ["b", "a", "a"], ["a", "b", "a"]] {
            assert!(p.admission_policy().allows(&classes, None, None));
        }
        assert!(!p.admission_policy().allows(&["b", "b", "a"], None, None));
        p.config.admission = Admission::MemoryFirst;
        p.config.groups[0].wall_ms = 300.0;
        let memory = Some(MemoryHeadroom {
            free_mib: 4096,
            cache_proxy_mib: 0,
            swap_bytes: 0,
            swapouts: 0,
        });
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "b"], memory, memory, 0),
            Some("measured_interference")
        );
        assert!(
            p.admission_policy()
                .allows(&["b", "b", "a"], memory, memory)
        );
    }

    #[test]
    fn memory_first_admission_checks_budget_and_live_headroom() {
        let mut p: Policy = serde_json::from_str(
            r#"{
            "admission":"memory_first", "max_gpu_jobs":4, "reserve_free_mib":50,
            "memory_budget_mib":400,
            "profiles":{"a":{"solo_ms":100,"peak_mib":100}},
            "groups":[]
        }"#,
        )
        .unwrap();
        let sample = |free_mib, swap_bytes| {
            Some(MemoryHeadroom {
                free_mib,
                cache_proxy_mib: 0,
                swap_bytes,
                swapouts: 0,
            })
        };
        assert!(p.admission_policy().allows(
            &["a", "a", "a", "a"],
            sample(450, 10),
            sample(150, 10)
        ));
        assert!(!p.admission_policy().allows(
            &["a", "a", "a", "a", "a"],
            sample(1000, 10),
            sample(1000, 10)
        ));
        assert!(
            !p.admission_policy()
                .allows(&["a", "a"], sample(450, 10), sample(149, 10))
        );
        assert!(
            !p.admission_policy()
                .allows(&["a", "a"], None, sample(1000, 10))
        );
        assert!(
            !p.admission_policy()
                .allows(&["a", "a"], sample(450, 10), None)
        );
        assert!(!p.admission_policy().allows(
            &["a", "unknown"],
            sample(1000, 10),
            sample(1000, 10)
        ));
        // Three jobs still see the same free pages before allocating. Only
        // two can fit in the observed pre-launch headroom.
        assert!(
            p.admission_policy()
                .allows(&["a", "a"], sample(250, 10), sample(250, 10))
        );
        assert!(
            !p.admission_policy()
                .allows(&["a", "a", "a"], sample(250, 10), sample(250, 10))
        );
        // Recovered external memory may expand the group.
        assert!(
            p.admission_policy()
                .allows(&["a", "a", "a"], sample(250, 10), sample(350, 10))
        );
        // A pre-existing swap allocation is fine, growth blocks additions.
        assert!(
            !p.admission_policy()
                .allows(&["a", "a"], sample(450, 10), sample(450, 11))
        );
        p.config.memory_budget_mib = 399;
        assert!(!p.admission_policy().allows(
            &["a", "a", "a", "a"],
            sample(1000, 10),
            sample(1000, 10)
        ));
        p.config.admission = Admission::Measured;
        assert!(!p.admission_policy().allows(&["a", "a"], None, None));
    }

    #[test]
    fn cache_credit_is_discounted_and_swapout_growth_blocks_additions() {
        let mut p: Policy = serde_json::from_str(
            r#"{
            "admission":"memory_first", "max_gpu_jobs":4, "reserve_free_mib":50,
            "memory_budget_mib":400,
            "profiles":{"a":{"solo_ms":100,"peak_mib":100}}, "groups":[]
        }"#,
        )
        .unwrap();
        let sample = MemoryHeadroom {
            free_mib: 150,
            cache_proxy_mib: 800,
            swap_bytes: 10,
            swapouts: 100,
        };
        assert!(
            !p.admission_policy()
                .allows(&["a", "a", "a"], Some(sample), Some(sample))
        );
        p.config.cache_credit_pct = 25;
        assert!(
            p.admission_policy()
                .allows(&["a", "a", "a"], Some(sample), Some(sample))
        );
        assert!(
            !p.admission_policy()
                .allows(&["a", "a", "a", "a"], Some(sample), Some(sample))
        );
        let swapped = MemoryHeadroom {
            swapouts: 101,
            ..sample
        };
        assert!(
            !p.admission_policy()
                .allows(&["a", "a"], Some(sample), Some(swapped))
        );
        let depleted = MemoryHeadroom {
            free_mib: 20,
            cache_proxy_mib: 100,
            ..sample
        };
        assert!(
            !p.admission_policy()
                .allows(&["a", "a"], Some(sample), Some(depleted))
        );
    }

    #[test]
    fn larger_host_ceiling_still_requires_fresh_headroom() {
        let mut p: Policy = serde_json::from_str(
            r#"{"admission":"memory_first","max_gpu_jobs":6,
            "memory_budget_mib":6912,"reserve_free_mib":1024,
            "profiles":{"a":{"solo_ms":1000,"peak_mib":4096}}}"#,
        )
        .unwrap();
        let headroom = |free_mib| {
            Some(MemoryHeadroom {
                free_mib,
                cache_proxy_mib: 0,
                swap_bytes: 10,
                swapouts: 10,
            })
        };
        let check = |p: &Policy, initial, current, credit| {
            p.admission_policy().block_reason(
                &["a", "a"],
                headroom(initial),
                headroom(current),
                credit,
            )
        };
        assert_eq!(check(&p, 10000, 10000, 0), Some("memory_budget"));
        p.config.memory_budget_mib = 24576;
        p.config.live_reservation_credit_pct = 25;
        assert_eq!(check(&p, 10000, 10000, 0), None);
        assert_eq!(check(&p, 10000, 4000, 0), Some("outstanding_reservation"));
        assert_eq!(check(&p, 10000, 8192, 0), Some("outstanding_reservation"));
        assert_eq!(check(&p, 10000, 8192, 1024), None);
        assert_eq!(
            check(&p, 10000, 8191, 1024),
            Some("outstanding_reservation")
        );
    }

    #[test]
    fn outstanding_reservations_use_fresh_headroom_and_discounted_allocations() {
        let mut p: Policy = serde_json::from_str(
            r#"{
            "admission":"memory_first","max_gpu_jobs":4,"reserve_free_mib":100,
            "memory_budget_mib":4000,
            "profiles":{"a":{"solo_ms":1000,"peak_mib":1000}},
            "groups":[]
        }"#,
        )
        .unwrap();
        let m = |free_mib| {
            Some(MemoryHeadroom {
                free_mib,
                cache_proxy_mib: 0,
                swap_bytes: 10,
                swapouts: 10,
            })
        };
        // Old admission can reuse obsolete starting free memory even if
        // neither running job has allocated its promised peak.
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a"], m(4000), m(1100), 0),
            None
        );
        p.config.live_reservation_credit_pct = 50;
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a"], m(4000), m(1100), 0),
            Some("outstanding_reservation")
        );
        assert_eq!(p.admission_policy().allocation_credit_mib("a", 800), 400);
        assert_eq!(p.admission_policy().allocation_credit_mib("a", 2000), 500);
        assert_eq!(
            p.admission_policy().allocation_credit_mib("unknown", 2000),
            0
        );
        // Fresh allocations make room for a third job even when neither
        // the initial nor the current headroom covers the entire peak sum.
        p.config.live_reservation_credit_pct = 0;
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a"], m(2500), m(2300), 0),
            Some("cohort_headroom")
        );
        p.config.live_reservation_credit_pct = 50;
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a"], m(2500), m(2300), 800),
            None
        );
        // No credit for a missing/stale observation; cap even invalid input.
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a"], m(2500), m(2300), 0),
            Some("outstanding_reservation")
        );
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a"], m(4000), m(2099), u64::MAX),
            Some("outstanding_reservation")
        );
        let swapped = Some(MemoryHeadroom {
            swapouts: 11,
            ..m(4000).unwrap()
        });
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a"], m(4000), swapped, 1000),
            Some("swap_growth")
        );
        let blocked = p
            .admission_policy()
            .admission_block(
                &["a", "a", "a"],
                ReservationSnapshot {
                    initial: m(4000),
                    current: m(1100),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(blocked.reason, "outstanding_reservation");
        let gap = blocked.shortfall.unwrap();
        assert_eq!(
            (
                gap.required_mib,
                gap.available_mib,
                gap.cohort_jobs,
                gap.deficit_mib()
            ),
            (3100, 1100, 3, 2000)
        );
        p.config.memory_budget_mib = 2999;
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a"], m(4000), m(4000), 1000),
            Some("memory_budget")
        );
    }
    #[test]
    fn memory_first_vetoes_measured_bad_subgroups_but_explores_unknown() {
        let p: Policy = serde_json::from_str(r#"{
          "admission":"memory_first","max_gpu_jobs":4,"reserve_free_mib":0,
          "memory_budget_mib":400,
          "profiles":{"a":{"solo_ms":100,"peak_mib":100},"b":{"solo_ms":100,"peak_mib":100},"c":{"solo_ms":100,"peak_mib":100}},
          "groups":[{"classes":["a","b"],"wall_ms":220},{"classes":["b","b"],"wall_ms":195},{"classes":["a","a"],"wall_ms":120}]
        }"#).unwrap();
        let m = Some(MemoryHeadroom {
            free_mib: 1000,
            cache_proxy_mib: 0,
            swap_bytes: 0,
            swapouts: 0,
        });
        assert_eq!(
            p.admission_policy().block_reason(&["a", "b"], m, m, 0),
            Some("measured_interference")
        );
        assert_eq!(
            p.admission_policy().block_reason(&["c", "a", "b"], m, m, 0),
            Some("measured_interference")
        );
        assert_eq!(
            p.admission_policy().block_reason(&["b", "b"], m, m, 0),
            Some("measured_interference")
        );
        assert_eq!(
            p.admission_policy().block_reason(&["a", "a"], m, m, 0),
            None
        );
        assert_eq!(
            p.admission_policy().block_reason(&["b", "c"], m, m, 0),
            None
        );
        assert_eq!(
            p.admission_policy().block_reason(&["a", "b", "c"], m, m, 0),
            None
        );
    }
    #[test]
    fn adaptive_memory_requalifies_only_after_clean_solo_evidence() {
        let mut p:Policy=serde_json::from_str(r#"{
            "admission":"memory_first","adaptive_memory":true,"max_gpu_jobs":6,
            "memory_budget_mib":2048,"profiles":{"a":{"solo_ms":1000,"peak_mib":128,"max_cohort_jobs":6},
            "b":{"solo_ms":1000,"peak_mib":512,"max_cohort_jobs":2}},"groups":[]
        }"#).unwrap();
        let mib = 1024 * 1024;
        let event = p
            .observe_memory(Some("a"), Some(200 * mib), Some(true), true, None)
            .unwrap();
        assert_eq!(event.reason, "reservation_exceeded");
        assert_eq!(event.peak_mib_after, Some(512));
        assert_eq!(p.profiles()["a"].max_cohort_jobs, Some(1));
        assert!(p.learning.drain_after_risk);
        assert_eq!(p.profiles()["b"].max_cohort_jobs, Some(2));
        for _ in 0..2 {
            assert_eq!(
                p.observe_memory(Some("a"), Some(220 * mib), Some(true), true, None)
                    .unwrap()
                    .reason,
                "requalification_progress"
            );
        }
        assert_eq!(
            p.observe_memory(Some("a"), Some(220 * mib), None, true, None)
                .unwrap()
                .reason,
            "requalification_reset"
        );
        for n in 1..=3 {
            let e = p
                .observe_memory(Some("a"), Some(220 * mib), Some(true), true, None)
                .unwrap();
            assert_eq!(e.clean_solos, n);
        }
        assert_eq!(p.profiles()["a"].max_cohort_jobs, Some(2));
        assert_eq!(p.profiles()["a"].peak_mib, 512);
        let e = p
            .observe_memory(Some("a"), Some(1200 * mib), Some(false), false, None)
            .unwrap();
        assert!(e.reservation_unfunded);
        assert_eq!(p.profiles()["a"].max_cohort_jobs, Some(1));
        for _ in 0..4 {
            assert!(
                p.observe_memory(Some("a"), Some(220 * mib), Some(true), true, None)
                    .is_none()
            );
        }
        assert_eq!(p.profiles()["a"].max_cohort_jobs, Some(1));
        assert_eq!(p.profiles()["a"].peak_mib, 512);
        let e = p
            .observe_memory(None, None, Some(false), false, None)
            .unwrap();
        assert_eq!(e.reason, "pressure_or_swap");
        assert!(e.cohort_limit_after.is_none());
        assert_eq!(p.profiles().len(), 2);
        let e = p
            .observe_memory(Some("b"), Some(10 * mib), Some(false), false, None)
            .unwrap();
        assert_eq!(e.reason, "pressure_or_swap");
        assert_eq!(p.profiles()["b"].max_cohort_jobs, Some(1));
        assert_eq!(p.profiles()["b"].peak_mib, 512);
    }

    #[test]
    fn cohort_caps_and_marginal_throughput_prevent_unhelpful_expansion() {
        let mut p: Policy = serde_json::from_str(
            r#"{
            "admission":"memory_first","max_gpu_jobs":4,"reserve_free_mib":0,
            "memory_budget_mib":400,
            "profiles":{"a":{"solo_ms":100,"peak_mib":100,"max_cohort_jobs":4},
                        "b":{"solo_ms":200,"peak_mib":100,"max_cohort_jobs":2}},
            "groups":[{"classes":["a","a"],"wall_ms":120},
                      {"classes":["a","a","a"],"wall_ms":180},
                      {"classes":["a","a","a","a"],"wall_ms":200}]
        }"#,
        )
        .unwrap();
        let m = Some(MemoryHeadroom {
            free_mib: 1000,
            cache_proxy_mib: 0,
            swap_bytes: 0,
            swapouts: 0,
        });
        assert_eq!(
            p.admission_policy().block_reason(&["a", "a"], m, m, 0),
            None
        );
        assert_eq!(
            p.admission_policy().block_reason(&["a", "a", "a"], m, m, 0),
            Some("measured_throughput_saturation")
        );
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a", "a"], m, m, 0),
            None
        );
        assert_eq!(
            p.admission_policy().block_reason(&["a", "a", "b"], m, m, 0),
            Some("profile_cohort_limit")
        );
        assert_eq!(
            p.admission_policy().block_reason(&["b", "a", "a"], m, m, 0),
            Some("profile_cohort_limit")
        );
        assert_eq!(
            p.admission_policy().block_reason(&["a", "b"], m, m, 0),
            None
        );
        p.config.groups.retain(|g| g.classes.len() != 3);
        assert_eq!(
            p.admission_policy().block_reason(&["a", "a", "a"], m, m, 0),
            None
        );
        p.config.groups[1].wall_ms = 250.0;
        assert_eq!(
            p.admission_policy()
                .block_reason(&["a", "a", "a", "a"], m, m, 0),
            Some("measured_throughput_saturation")
        );
    }
}
