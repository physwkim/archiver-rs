//! Named flags (Java's `namedFlagsSet/Get/All` BPL).
//!
//! Operators flip these at runtime via the management API to gate
//! features like "skip LTS reads while NFS is wedged" without restarting
//! the appliance. Currently consumed by:
//! - `storage::tiered::TieredStorage` reads — `SKIP_<TIER>_FOR_RETRIEVAL`
//! - `etl::executor::EtlExecutor` writes — `SKIP_<DEST>_FOR_ETL`
//!
//! Java wires these through `ConfigService.getNamedFlag(...)`. The HTTP
//! handler writes [`NamedFlags::process`], which every store reads unless
//! it is given another set.

use std::sync::{Arc, OnceLock};

use dashmap::DashMap;

/// One set of named flags.
#[derive(Debug, Default)]
pub struct NamedFlags(DashMap<String, bool>);

impl NamedFlags {
    /// The process's set.
    pub fn process() -> Arc<Self> {
        static PROCESS: OnceLock<Arc<NamedFlags>> = OnceLock::new();
        PROCESS.get_or_init(Arc::default).clone()
    }

    /// Set a named flag. Returns the previous value, or `false` if unset.
    pub fn set(&self, name: &str, value: bool) -> bool {
        self.0.insert(name.to_string(), value).unwrap_or(false)
    }

    /// Get a named flag. Returns `false` if the flag is unset.
    pub fn get(&self, name: &str) -> bool {
        self.0.get(name).map(|e| *e.value()).unwrap_or(false)
    }

    /// Snapshot of all flags as `(name, value)` pairs, sorted by name.
    pub fn all(&self) -> Vec<(String, bool)> {
        let mut pairs: Vec<(String, bool)> = self
            .0
            .iter()
            .map(|e| (e.key().clone(), *e.value()))
            .collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        pairs
    }

    /// Is `SKIP_<tier>_FOR_RETRIEVAL` set? `tier` is uppercased.
    pub fn skip_tier_for_retrieval(&self, tier: &str) -> bool {
        self.get(&format!("SKIP_{}_FOR_RETRIEVAL", tier.to_uppercase()))
    }

    /// Is `SKIP_<tier>_FOR_ETL` set?
    pub fn skip_tier_for_etl(&self, tier: &str) -> bool {
        self.get(&format!("SKIP_{}_FOR_ETL", tier.to_uppercase()))
    }
}

/// [`NamedFlags::set`] on the process's set.
pub fn set(name: &str, value: bool) -> bool {
    NamedFlags::process().set(name, value)
}

/// [`NamedFlags::get`] on the process's set.
pub fn get(name: &str) -> bool {
    NamedFlags::process().get(name)
}

/// [`NamedFlags::all`] on the process's set.
pub fn all() -> Vec<(String, bool)> {
    NamedFlags::process().all()
}

/// [`NamedFlags::skip_tier_for_retrieval`] on the process's set.
pub fn skip_tier_for_retrieval(tier: &str) -> bool {
    NamedFlags::process().skip_tier_for_retrieval(tier)
}

/// [`NamedFlags::skip_tier_for_etl`] on the process's set.
pub fn skip_tier_for_etl(tier: &str) -> bool {
    NamedFlags::process().skip_tier_for_etl(tier)
}
