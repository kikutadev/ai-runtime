//! Completion-driven control. Consumes observed facts, not history writers.
use super::{Policy, RecoveryCohort, automatic::DiscoveryQuality, scale_context};
use crate::history::BrokerEvidence;
use std::time::Instant;

pub(crate) struct CompletionObservation<'a> {
    pub label: &'a str,
    pub cooperative: bool,
    pub run_ms: Option<u64>,
    pub start_gpu_pct: Option<u64>,
    pub io_band: u8,
    pub complete: bool,
    pub clean: Option<bool>,
    pub clean_solo: bool,
    pub measured: Option<u64>,
    pub basis: &'static str,
    pub adaptive_peak: Option<u64>,
    pub solo_gpu_growth: Option<u64>,
}

impl Policy {
    pub(crate) fn observe_completion(
        &mut self,
        cohort: &mut RecoveryCohort,
        observation: CompletionObservation<'_>,
        evidence: &mut BrokerEvidence,
        now: Instant,
    ) -> bool {
        let CompletionObservation {
            io_band,
            complete,
            clean,
            clean_solo,
            measured,
            basis,
            adaptive_peak,
            solo_gpu_growth,
            ..
        } = observation;
        evidence.solo_host_gpu_growth_bytes = solo_gpu_growth;
        if evidence.resident_session.is_some() || observation.cooperative {
            // Resident idle and cooperative stage waiting are not ordinary
            // service times. Retain memory-risk feedback but do not learn
            // ordinary throughput or qualify recovery from these lifetimes.
            let phase_overrun = evidence
                .phase_reservation
                .as_ref()
                .is_some_and(|p| p.overrun);
            evidence.memory_adaptation = self.observe_memory(
                evidence.class.as_deref(),
                adaptive_peak,
                if phase_overrun { Some(false) } else { clean },
                false,
                evidence.declared_peak_mib,
            );
            if phase_overrun && let Some(event) = &mut evidence.memory_adaptation {
                event.reason = "phase_reservation_exceeded".into();
                event.clean_memory = clean;
            }
            let _ = cohort.finish(self, false, evidence.peak_gpu_children, None, now);
            return evidence.memory_adaptation.is_some() || self.learning.checkpoint_error;
        }
        if evidence.automatic_key.is_some() {
            evidence.reservation_observation_basis = Some(basis.into());
        }
        if evidence.class.is_none()
            && let Some(key) = evidence.automatic_key.as_deref()
        {
            evidence.automatic_learning = self
                .discover(
                    key,
                    observation.label,
                    if !clean_solo || clean != Some(true) {
                        DiscoveryQuality::Incomplete
                    } else if basis == "engine_and_tree"
                        && evidence
                            .engine_allocation
                            .as_ref()
                            .is_some_and(|a| a.allocation_samples >= 3)
                    {
                        DiscoveryQuality::Attributed
                    } else {
                        DiscoveryQuality::Host
                    },
                    measured,
                    observation.run_ms,
                    scale_context(observation.start_gpu_pct, io_band),
                )
                .map(str::to_owned);
        }
        evidence.memory_adaptation = self.observe_memory(
            evidence.class.as_deref(),
            adaptive_peak,
            clean,
            clean_solo,
            evidence.declared_peak_mib,
        );
        let shrink = self.requalify_attributed_reservation(
            evidence.class.as_deref(),
            (clean_solo
                && clean == Some(true)
                && basis == "engine_and_tree"
                && evidence.memory_adaptation.is_none())
            .then_some(measured)
            .flatten(),
        );
        if evidence.memory_adaptation.is_none() {
            evidence.memory_adaptation = shrink;
        }
        let qualified = complete
            && clean == Some(true)
            && adaptive_peak
                .zip(evidence.declared_peak_mib)
                .is_some_and(|(b, m)| b > 0 && b <= m.saturating_mul(1024 * 1024));
        if let Some((n, wall, gpu_pct)) =
            cohort.service(evidence.occupancy_stamp, evidence.peak_gpu_children, now)
            && let Some(key) = evidence.class.as_deref()
            && self.learning.automatic.contains_key(key)
        {
            evidence.automatic_scale =
                self.observe_auto_service(key, n, wall, qualified, scale_context(gpu_pct, io_band));
        }
        evidence.cohort_adaptation = cohort.finish(
            self,
            qualified,
            evidence.peak_gpu_children,
            observation.run_ms,
            now,
        );
        evidence.automatic_scale.is_some()
            || evidence.automatic_learning.is_some()
            || evidence.memory_adaptation.is_some()
            || evidence
                .cohort_adaptation
                .as_ref()
                .is_some_and(|e| e.checkpoint_required)
            || self.learning.checkpoint_error
    }

    /// Persistence follows the completed control transition. Failure still
    /// disables additional admission until a successful checkpoint.
    pub(crate) fn checkpoint_completion(&mut self, evidence: &mut BrokerEvidence) {
        let started = Instant::now();
        let saved = self.save_checkpoint();
        if let Some(event) = &mut evidence.automatic_scale {
            event.checkpoint_saved = Some(saved.is_ok());
            event.checkpoint_write_us = Some(started.elapsed().as_micros() as u64);
        }
        if let Some(event) = &mut evidence.memory_adaptation {
            event.checkpoint_saved = Some(saved.is_ok());
            event.checkpoint_write_us = Some(started.elapsed().as_micros() as u64);
        }
        if let Some(event) = &mut evidence.cohort_adaptation {
            event.checkpoint_saved = Some(saved.is_ok());
            event.checkpoint_write_us = Some(started.elapsed().as_micros() as u64);
        }
        if let Err(e) = saved {
            eprintln!(
                "ai-runtime: adaptive checkpoint write failed; additional GPU admission disabled: {e}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn completion_updates_effective_profiles_without_mutating_operator_policy() {
        let mut p: Policy = serde_json::from_str(
            r#"{
            "admission":"memory_first", "adaptive_memory":true,
            "memory_budget_mib":2048,"max_gpu_jobs":2,
            "profiles":{"a":{"solo_ms":1000,"peak_mib":128}}
        }"#,
        )
        .unwrap();
        let base = serde_json::to_value(&p.config).unwrap();
        let now = Instant::now();
        let mut cohort = RecoveryCohort::default();
        cohort.start(Some("a"), now);
        let mut evidence = BrokerEvidence {
            class: Some("a".into()),
            declared_peak_mib: Some(128),
            peak_gpu_children: Some(1),
            occupancy_stamp: cohort.stamp(),
            ..Default::default()
        };
        let observation = CompletionObservation {
            cooperative: false,
            label: "a",
            run_ms: Some(1000),
            start_gpu_pct: Some(0),
            io_band: 0,
            complete: true,
            clean: Some(true),
            clean_solo: true,
            measured: Some(200 * 1024 * 1024),
            basis: "engine_and_tree",
            adaptive_peak: Some(200 * 1024 * 1024),
            solo_gpu_growth: None,
        };
        assert!(p.observe_completion(
            &mut cohort,
            observation,
            &mut evidence,
            now + std::time::Duration::from_secs(1)
        ));
        assert_eq!(p.profiles()["a"].peak_mib, 512);
        assert_eq!(p.profiles()["a"].max_cohort_jobs, Some(1));
        assert_eq!(serde_json::to_value(&p.config).unwrap(), base);
        let event = evidence.memory_adaptation.unwrap();
        assert_eq!(event.reason, "reservation_exceeded");
        assert_eq!(event.checkpoint_saved, None);
    }
}
