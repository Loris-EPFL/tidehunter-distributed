//! Progress counters of the distributed relocation. A registry exports them
//! only after [`RelocationCounters::register`]; the native [`Metrics`] has no
//! series for them.
//!
//! [`Metrics`]: crate::metrics::Metrics

use prometheus::{IntCounter, Registry};

#[derive(Clone)]
pub(crate) struct RelocationCounters {
    /// Index entries that a relocation stripe in log order found below its
    /// target and had no copy for. Their stream keeps its start.
    pub(crate) unmet_survivors: IntCounter,
    /// Relocation stripes copied in key order because they had more survivors
    /// than the list for log order holds.
    pub(crate) key_order_stripes: IntCounter,
    /// Sealed WAL files the owners accepted to delete once relocation moved
    /// their live records.
    pub(crate) wal_retired_files: IntCounter,
}

impl RelocationCounters {
    #[expect(clippy::expect_used, reason = "the three names are static and valid")]
    pub(crate) fn new() -> Self {
        let counter =
            |name: &str| IntCounter::new(name, name).expect("a static counter name is valid");
        Self {
            unmet_survivors: counter("relocation_unmet_survivors"),
            key_order_stripes: counter("relocation_key_order_stripes"),
            wal_retired_files: counter("wal_retired_files"),
        }
    }

    pub(crate) fn register(&self, registry: &Registry) -> prometheus::Result<()> {
        for counter in [
            &self.unmet_survivors,
            &self.key_order_stripes,
            &self.wal_retired_files,
        ] {
            registry.register(Box::new(counter.clone()))?;
        }
        Ok(())
    }
}
