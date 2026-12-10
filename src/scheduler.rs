//! The only scheduling policy: compare measured memory demand with capacity.
use crate::{execution::valid_label, history, storage, telemetry};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs::File, io, path::Path};

const MIB: u64 = 1024 * 1024;
const SYSTEM_MARGIN_MIB: u64 = 1024;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default)]
    memory_budget_mib: Option<u64>,
    #[serde(default)]
    models: BTreeMap<String, u64>,
}

#[derive(Serialize)]
pub(crate) struct MemoryTable {
    pub memory_budget_mib: u64,
    pub models: BTreeMap<String, u64>,
}
impl MemoryTable {
    pub fn load(root: &Path, path: Option<&Path>) -> io::Result<Self> {
        let physical = telemetry::physical_memory_mib()
            .ok_or_else(|| io::Error::other("physical memory unavailable"))?;
        let cfg = match path {
            Some(path) => {
                storage::read_json::<Config>(File::open(path)?, storage::STATE_JSON_LIMIT)?
            }
            None => Config::default(),
        };
        let budget = cfg
            .memory_budget_mib
            .unwrap_or(physical.saturating_sub(SYSTEM_MARGIN_MIB));
        if budget == 0
            || budget > physical
            || cfg
                .models
                .iter()
                .any(|(label, &mib)| !valid_label(label) || mib == 0 || mib > physical)
        {
            return Err(io::Error::other("invalid memory budget or model memory"));
        }
        let mut models = history::measured_catalog(root)?;
        // Both existing measurements and declared benchmark figures are
        // evidence; never discard a larger observed peak for this label.
        for (label, mib) in cfg.models {
            let value = models.entry(label).or_default();
            *value = (*value).max(mib);
        }
        Ok(Self {
            memory_budget_mib: budget,
            models,
        })
    }
    pub fn observed(&mut self, label: &str, mib: u64) {
        let value = self.models.entry(label.to_owned()).or_default();
        *value = (*value).max(mib);
    }
    pub fn need(&self, label: &str) -> Option<u64> {
        if label == "unclassified" {
            return None;
        }
        self.models.get(label).copied()
    }
    pub fn capacity(&self, s: telemetry::Snapshot, managed_mib: u64) -> Option<u64> {
        if s.memory_pressure_raw != Some(1) || s.swapout_pages.is_none() {
            return None;
        }
        // One capacity calculation, accounting for memory already in use by
        // managed jobs exactly once. Inactive/file-backed overlap is a proxy,
        // not a guaranteed count of reclaimable pages.
        let available = s
            .memory_free_bytes?
            .saturating_add(s.memory_inactive_bytes?.min(s.memory_file_backed_bytes?))
            / MIB;
        Some(
            self.memory_budget_mib.min(
                available
                    .saturating_add(managed_mib)
                    .saturating_sub(SYSTEM_MARGIN_MIB),
            ),
        )
    }
}

/// Unknown jobs run alone. Known jobs use the same addition for every model.
pub(crate) fn fits(active: &[Option<u64>], candidate: Option<u64>, capacity: u64) -> bool {
    match candidate {
        None => active.is_empty() && capacity > 0,
        Some(need) => active
            .iter()
            .try_fold(need, |sum, n| sum.checked_add((*n)?))
            .is_some_and(|sum| sum <= capacity),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn capacity_accounts_for_running_memory_once_and_external_load() {
        let table = MemoryTable {
            memory_budget_mib: 20000,
            models: BTreeMap::new(),
        };
        let mut s = telemetry::Snapshot {
            memory_pressure_raw: Some(1),
            swapout_pages: Some(0),
            memory_free_bytes: Some(5000 * MIB),
            memory_inactive_bytes: Some(4000 * MIB),
            memory_file_backed_bytes: Some(3000 * MIB),
            ..Default::default()
        };
        assert_eq!(table.capacity(s, 2000), Some(8976));
        assert_eq!(table.capacity(s, 0), Some(6976));
        s.memory_pressure_raw = Some(2);
        assert_eq!(table.capacity(s, 2000), None);
        s.memory_pressure_raw = Some(1);
        s.memory_file_backed_bytes = None;
        assert_eq!(table.capacity(s, 2000), None);
    }

    #[test]
    fn fit_is_simple_and_model_agnostic() {
        assert!(fits(&[Some(8), Some(5)], Some(2), 20));
        assert!(!fits(&[Some(8), Some(5), Some(2)], Some(8), 20));
        assert!(fits(&[Some(5), Some(2)], Some(8), 20));
        assert!(fits(&[], None, 20));
        assert!(!fits(&[Some(1)], None, 20));
        assert!(!fits(&[None], Some(1), 20));
        assert!(!fits(&[Some(u64::MAX)], Some(1), u64::MAX));
    }
}
