//! Offline scheduler. Only measured, profitable groups are eligible.
//! Exact minimum makespan for nonoverlapping waves of at most three jobs.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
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

const MAX_JOBS: usize = 20;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub memory_budget_mib: u64,
    pub profiles: BTreeMap<String, Profile>,
    pub groups: Vec<Group>,
    pub jobs: Vec<Job>,
}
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallel_overrun_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_peak_mib: Option<u64>,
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
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub id: String,
    pub class: String,
    pub argv: Vec<String>,
}
#[derive(Serialize)]
pub struct Plan {
    pub predicted_ms: f64,
    pub serial_ms: f64,
    pub waves: Vec<Vec<String>>,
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
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(4 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(invalid("profile file too large"));
    }
    serde_json::from_slice(&bytes).map_err(|e| invalid(&e.to_string()))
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
    pub released_mib: u64,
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
    pub memory_budget_mib: u64,
    #[serde(default)]
    pub profiles: BTreeMap<String, Profile>,
    #[serde(default)]
    pub groups: Vec<Group>,
}

/// Runtime learning and persistence status is not part of policy JSON.
#[derive(Default)]
pub(crate) struct LearningState {
    // Allocated only for adaptive policies; the configured profiles never change.
    profiles: Option<BTreeMap<String, Profile>>,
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
        let profiles = config.adaptive_memory.then(|| config.profiles.clone());
        Self {
            config,
            learning: LearningState {
                profiles,
                ..Default::default()
            },
        }
    }
}

/// Borrowed, read-only admission inputs. No learning or persistence state.
#[derive(Clone, Copy)]
pub(crate) struct AdmissionPolicy<'a> {
    pub settings: &'a PolicyConfig,
    pub profiles: &'a BTreeMap<String, Profile>,
}

impl Policy {
    pub(crate) fn profiles(&self) -> &BTreeMap<String, Profile> {
        self.learning
            .profiles
            .as_ref()
            .unwrap_or(&self.config.profiles)
    }
    pub(crate) fn admission_policy(&self) -> AdmissionPolicy<'_> {
        AdmissionPolicy {
            settings: &self.config,
            profiles: self.profiles(),
        }
    }
    pub fn load(path: &Path) -> io::Result<Self> {
        let policy: Self = load_json(path)?;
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
                || p.tail_peak_mib.is_some_and(|m| {
                    m == 0 || m >= p.peak_mib || policy.config.admission != Admission::MemoryFirst
                })
                || p.cache_files.len() > 8
                || p.cache_files.iter().any(|f| !f.is_absolute())
                || p.cache_files.iter().collect::<BTreeSet<_>>().len() != p.cache_files.len()
                || p.parallel_overrun_ms.is_some_and(|ms| {
                    !positive(ms as f64)
                        || (ms as f64) < p.solo_ms
                        || p.cache_timing
                            .as_ref()
                            .is_some_and(|t| (ms as f64) < t.cold_solo_ms)
                })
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

impl AdmissionPolicy<'_> {
    pub fn queue_estimate_ms(&self, class: Option<&str>) -> f64 {
        if self.settings.queue_order == QueueOrder::Shortest {
            class
                .and_then(|c| self.profiles.get(c))
                .map_or(f64::INFINITY, |p| p.solo_ms)
        } else {
            f64::INFINITY
        }
    }
    /// Discount a fresh observed footprint, capped by the job reservation.
    pub fn allocation_credit_mib(&self, class: &str, observed_mib: u64) -> u64 {
        self.profiles.get(class).map_or(0, |p| {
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
            released_mib,
        } = memory;
        if classes.is_empty() || classes.len() > self.settings.max_gpu_jobs {
            return Some("slot_limit".into());
        }
        let mut total = 0u64;
        let mut candidate_peak = 0;
        for class in classes {
            let Some(profile) = self.profiles.get(*class) else {
                return Some("unknown_class".into());
            };
            if profile.max_cohort_jobs.is_some_and(|n| classes.len() > n) {
                return Some("profile_cohort_limit".into());
            }
            candidate_peak = profile.peak_mib;
            let Some(next) = total.checked_add(candidate_peak) else {
                return Some("memory_budget".into());
            };
            total = next;
        }
        // Only running jobs may release a reservation; candidate remains full.
        if released_mib > total.saturating_sub(candidate_peak)
            || (released_mib > 0 && self.settings.admission != Admission::MemoryFirst)
        {
            return Some("invalid_reservation_release".into());
        }
        total -= released_mib;
        if total > self.settings.memory_budget_mib {
            return Some(AdmissionBlock::memory(
                "memory_budget",
                total,
                self.settings.memory_budget_mib,
                classes.len(),
            ));
        }
        if self.settings.admission == Admission::Measured {
            return (!eligible_classes(
                self.profiles,
                &self.settings.groups,
                self.settings.memory_budget_mib,
                classes,
            ))
            .then_some("measured_policy".into());
        }
        // Do not repeat a measured unprofitable combination merely because
        // its memory fits. Unknown combinations remain eligible experiments.
        let candidate = classes.last().unwrap();
        if self.settings.groups.iter().any(|group| {
            group.classes.iter().any(|c| c == candidate)
                && group.classes.iter().all(|c| {
                    group.classes.iter().filter(|x| *x == c).count()
                        <= classes.iter().filter(|x| **x == c.as_str()).count()
                })
                && group.wall_ms
                    >= 0.95
                        * group
                            .classes
                            .iter()
                            .map(|c| self.profiles[c].solo_ms)
                            .sum::<f64>()
        }) {
            return Some("measured_interference".into());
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
        } else if self.settings.live_reservation_credit_pct > 0 || released_mib > 0 {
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
                released_mib: 0,
            },
        )
        .map(|b| b.reason)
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
        let Some(profile) = self.profiles.get(candidate) else {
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
/// Shared measured-group eligibility for the offline DP, rolling and broker.
/// The measurement lookup differs, not the budget or profitability rules.
fn measured_group_time(
    profiles: &BTreeMap<String, Profile>,
    budget: u64,
    classes: &[&str],
    measurement: impl FnOnce(&[&str]) -> Option<f64>,
) -> Option<f64> {
    if !(1..=3).contains(&classes.len()) {
        return None;
    }
    let mut memory = 0u64;
    let mut serial = 0.0;
    let mut longest = 0.0f64;
    for class in classes {
        let profile = profiles.get(*class)?;
        memory = memory.checked_add(profile.peak_mib)?;
        serial += profile.solo_ms;
        longest = longest.max(profile.solo_ms);
    }
    if memory > budget {
        return None;
    }
    if classes.len() == 1 {
        return Some(serial);
    }
    let mut sorted = classes.to_vec();
    sorted.sort_unstable();
    measurement(&sorted).filter(|&wall| wall < 0.95 * serial && wall >= 0.5 * longest)
}

fn eligible_classes(
    profiles: &BTreeMap<String, Profile>,
    groups: &[Group],
    budget: u64,
    classes: &[&str],
) -> bool {
    measured_group_time(profiles, budget, classes, |sorted| {
        groups.iter().find_map(|g| {
            let mut names: Vec<_> = g.classes.iter().map(String::as_str).collect();
            names.sort_unstable();
            (names == sorted).then_some(g.wall_ms)
        })
    })
    .is_some()
}

impl Manifest {
    pub fn load(path: &Path) -> io::Result<Self> {
        load_json(path)
    }
    pub fn schedule(&self) -> io::Result<Plan> {
        let n = self.jobs.len();
        if n == 0 || n > MAX_JOBS || self.memory_budget_mib == 0 {
            return Err(invalid("require 1..20 jobs and positive memory budget"));
        }
        let mut ids = BTreeSet::new();
        let mut solo = Vec::new();
        for job in &self.jobs {
            if job.id.is_empty()
                || !ids.insert(&job.id)
                || job.argv.first().is_none_or(|a| a.is_empty())
                || job.argv.iter().any(|a| a.contains('\0'))
            {
                return Err(invalid("invalid job id or argv"));
            }
            let p = self
                .profiles
                .get(&job.class)
                .ok_or_else(|| invalid("unknown job profile"))?;
            if !positive(p.solo_ms) || p.peak_mib == 0 || p.peak_mib > self.memory_budget_mib {
                return Err(invalid("invalid profile or job exceeds memory budget"));
            }
            solo.push(p.solo_ms);
        }
        let mut groups = BTreeMap::new();
        for p in &self.groups {
            if !(2..=3).contains(&p.classes.len())
                || !positive(p.wall_ms)
                || p.classes.iter().any(|c| !self.profiles.contains_key(c))
                || groups
                    .insert(
                        {
                            let mut names: Vec<_> = p.classes.iter().map(String::as_str).collect();
                            names.sort_unstable();
                            names
                        },
                        p.wall_ms,
                    )
                    .is_some()
            {
                return Err(invalid("invalid or duplicate group measurement"));
            }
        }
        let mut candidates = vec![Vec::new(); n];
        for (i, list) in candidates.iter_mut().enumerate() {
            list.push((1usize << i, solo[i]));
            for j in i + 1..n {
                for indices in std::iter::once(vec![i, j]).chain((j + 1..n).map(|k| vec![i, j, k]))
                {
                    let classes: Vec<_> = indices
                        .iter()
                        .map(|&k| self.jobs[k].class.as_str())
                        .collect();
                    if let Some(v) = measured_group_time(
                        &self.profiles,
                        self.memory_budget_mib,
                        &classes,
                        |names| groups.get(names).copied(),
                    ) {
                        let bits = indices.iter().fold(0usize, |m, &k| m | 1 << k);
                        list.push((bits, v));
                    }
                }
            }
        }
        // For each subset remove one measured group containing its first job.
        // Only reachable masks are visited. 20 jobs bounds memory and latency.
        let size = 1usize << n;
        let mut memo = vec![f64::NAN; size];
        let mut choice = vec![0u32; size];
        memo[0] = 0.0;
        fn solve(
            mask: usize,
            candidates: &[Vec<(usize, f64)>],
            memo: &mut [f64],
            choice: &mut [u32],
        ) -> f64 {
            if !memo[mask].is_nan() {
                return memo[mask];
            }
            let i = mask.trailing_zeros() as usize;
            let mut best = f64::INFINITY;
            for &(group, time) in &candidates[i] {
                if mask & group != group {
                    continue;
                }
                let v = time + solve(mask ^ group, candidates, memo, choice);
                if v < best {
                    best = v;
                    choice[mask] = group as u32;
                }
            }
            memo[mask] = best;
            best
        }
        let mut mask = size - 1;
        let predicted_ms = solve(mask, &candidates, &mut memo, &mut choice);
        let mut waves = Vec::new();
        while mask != 0 {
            let group = choice[mask] as usize;
            let wave = (0..n)
                .filter(|&i| group & (1 << i) != 0)
                .map(|i| self.jobs[i].id.clone())
                .collect();
            mask ^= group;
            waves.push(wave);
        }
        Ok(Plan {
            predicted_ms,
            serial_ms: solo.iter().sum(),
            waves,
        })
    }
    // Called only after schedule() has validated the manifest.
    pub fn rolling_order(&self, plan: &Plan) -> Vec<usize> {
        plan.waves
            .iter()
            .flatten()
            .map(|id| self.jobs.iter().position(|j| &j.id == id).unwrap())
            .collect()
    }

    pub fn admit(
        &self,
        order: &[usize],
        pending: &[usize],
        active: &[usize],
        pressure_normal: bool,
    ) -> Vec<usize> {
        let mut selected = Vec::new();
        let mut group = active.to_vec();
        for &i in order {
            if !pending.contains(&i) || group.len() >= 3 {
                continue;
            }
            if !group.is_empty() && !pressure_normal {
                break;
            }
            group.push(i);
            if self.eligible(&group) {
                selected.push(i);
            } else {
                group.pop();
            }
        }
        selected
    }

    fn eligible(&self, group: &[usize]) -> bool {
        let classes: Vec<_> = group.iter().map(|&i| self.jobs[i].class.as_str()).collect();
        eligible_classes(
            &self.profiles,
            &self.groups,
            self.memory_budget_mib,
            &classes,
        )
    }

    pub fn commands(&self, wave: &[String]) -> Vec<Vec<OsString>> {
        wave.iter()
            .map(|id| {
                self.jobs
                    .iter()
                    .find(|j| &j.id == id)
                    .unwrap()
                    .argv
                    .iter()
                    .map(OsString::from)
                    .collect()
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> Manifest {
        serde_json::from_str(r#"{
          "memory_budget_mib": 200,
          "profiles":{"a":{"solo_ms":100,"peak_mib":100},"b":{"solo_ms":100,"peak_mib":100},"c":{"solo_ms":100,"peak_mib":100},"d":{"solo_ms":100,"peak_mib":100}},
          "groups":[{"classes":["a","b"],"wall_ms":100},{"classes":["a","c"],"wall_ms":120},{"classes":["b","d"],"wall_ms":120}],
          "jobs":[{"id":"a","class":"a","argv":["true"]},{"id":"b","class":"b","argv":["true"]},{"id":"c","class":"c","argv":["true"]},{"id":"d","class":"d","argv":["true"]}]
        }"#).unwrap()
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
    #[test]
    fn exact_matching_beats_greedy() {
        let p = fixture().schedule().unwrap();
        assert_eq!(p.predicted_ms, 240.0);
        assert_eq!(p.waves, vec![vec!["a", "c"], vec!["b", "d"]]);
    }
    #[test]
    fn no_pair_when_memory_or_measurements_disallow() {
        let mut f = fixture();
        f.memory_budget_mib = 199;
        assert_eq!(f.schedule().unwrap().waves.len(), 4);
        f.memory_budget_mib = 200;
        f.groups.clear();
        assert_eq!(f.schedule().unwrap().predicted_ms, 400.0);
        f.memory_budget_mib = 99;
        assert!(f.schedule().is_err());
    }
    #[test]
    fn rejects_duplicate_and_unprofitable_pairs() {
        let mut f = fixture();
        f.groups[0].wall_ms = 199.0;
        f.groups.truncate(1);
        assert_eq!(f.schedule().unwrap().waves.len(), 4);
        f.groups.push(Group {
            classes: vec!["b".into(), "a".into()],
            wall_ms: 150.0,
        });
        assert!(f.schedule().is_err());
    }
    #[test]
    fn triple_is_selected_only_when_measured_and_budget_allows() {
        let mut f = fixture();
        f.memory_budget_mib = 300;
        f.groups.push(Group {
            classes: vec!["a".into(), "b".into(), "c".into()],
            wall_ms: 110.0,
        });
        let plan = f.schedule().unwrap();
        assert_eq!(plan.predicted_ms, 210.0);
        assert_eq!(plan.waves, vec![vec!["a", "b", "c"], vec!["d"]]);
        f.memory_budget_mib = 299;
        assert_eq!(f.schedule().unwrap().predicted_ms, 240.0);
    }
    #[test]
    fn rolling_admission_checks_live_group_and_memory_pressure() {
        let mut f = fixture();
        let order = vec![0, 2, 1, 3];
        assert_eq!(f.admit(&order, &[1, 2, 3], &[0], true), vec![2]);
        assert!(f.admit(&order, &[1, 2, 3], &[0], false).is_empty());
        assert_eq!(f.admit(&order, &[1, 2, 3], &[], false), vec![2]);
        assert!(f.admit(&order, &[1, 3], &[0, 2], true).is_empty());
        f.memory_budget_mib = 199;
        assert!(f.admit(&order, &[1, 2, 3], &[0], true).is_empty());
    }
    #[test]
    fn tail_release_needs_current_headroom_and_preserves_caps() {
        let policy: Policy = serde_json::from_value(serde_json::json!({
            "admission":"memory_first","max_gpu_jobs":3,"memory_budget_mib":640,
            "reserve_free_mib":0,"profiles":{"a":{"solo_ms":1000,"peak_mib":512,"tail_peak_mib":64},
            "b":{"solo_ms":1000,"peak_mib":256}},"groups":[]
        }))
        .unwrap();
        let m = |free_mib| {
            Some(MemoryHeadroom {
                free_mib,
                cache_proxy_mib: 0,
                swap_bytes: 0,
                swapouts: 0,
            })
        };
        let block = |current, release| {
            policy
                .admission_policy()
                .admission_block(
                    &["a", "b"],
                    ReservationSnapshot {
                        initial: m(4096),
                        current: m(current),
                        released_mib: release,
                        ..Default::default()
                    },
                )
                .map(|b| b.reason)
        };
        assert_eq!(block(4096, 0), Some("memory_budget"));
        assert_eq!(block(300, 448), Some("outstanding_reservation"));
        assert_eq!(block(320, 448), None);
        assert_eq!(block(4096, 513), Some("invalid_reservation_release"));
    }
}
