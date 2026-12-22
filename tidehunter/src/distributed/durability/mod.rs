//! Durability of the distributed engine: one contract, the contract of native
//! Tidehunter. [`frontier`] holds the only frontier tracker and the only
//! syncer; [`native`] holds the acknowledgement condition, the failure rules
//! and the explicit flush.
//!
//! No wire or disk format depends on this module. [`ReceiptDurability`] is an
//! in-memory label with one value.

pub mod frontier;
pub mod native;

#[cfg(test)]
mod tests;

use frontier::{FrontierConfig, SyncPolicy};

/// What a receipt says about the acknowledged batch. In-memory label only.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ReceiptDurability {
    /// In the owner page cache, with every earlier batch. Survives an owner process crash.
    Appended,
}

impl ReceiptDurability {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        "appended"
    }
}

fn reject_removed_durability_tier<'de, D>(deserializer: D) -> Result<(), D::Error>
where
    D: serde::Deserializer<'de>,
{
    let _ = <serde::de::IgnoredAny as serde::Deserialize>::deserialize(deserializer)?;
    Err(serde::de::Error::custom(
        "durability.tier was removed from the main line; the only durability is native. Remove the key. Synchronous durability is on feat/nvmeof-extras.",
    ))
}

/// Wire-compatible input for a removed durability tier key.
#[derive(serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct DurabilityConfigInput {
    max_unsynced_age_ms: Option<u64>,
    max_pending_completions: usize,
    #[serde(deserialize_with = "reject_removed_durability_tier")]
    tier: (),
}

impl Default for DurabilityConfigInput {
    fn default() -> Self {
        Self {
            max_unsynced_age_ms: None,
            max_pending_completions: FrontierConfig::DEFAULT_MAX_PENDING,
            tier: (),
        }
    }
}

impl<'de> serde::Deserialize<'de> for DurabilityConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let input = DurabilityConfigInput::deserialize(deserializer)?;
        Ok(Self {
            max_unsynced_age_ms: input.max_unsynced_age_ms,
            max_pending_completions: input.max_pending_completions,
        })
    }
}

/// Engine configuration of the durability layer. Every field has the native default.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct DurabilityConfig {
    /// Opt-in: also sync once the oldest unsynced byte is this old (milliseconds). `None`
    /// (default) is native Tidehunter: sync only when a WAL fragment is finalized, or on
    /// demand (flush, Synchronous acknowledgement, checkpoint capture).
    pub max_unsynced_age_ms: Option<u64>,
    /// Capacity of each owner's out-of-order completion buffer.
    pub max_pending_completions: usize,
}

impl Default for DurabilityConfig {
    fn default() -> Self {
        Self {
            max_unsynced_age_ms: None,
            max_pending_completions: FrontierConfig::DEFAULT_MAX_PENDING,
        }
    }
}

impl DurabilityConfig {
    /// Frontier parameters for one owner WAL whose durable end is `start` and whose
    /// fragment size is `fragment_bytes` (the owner storage configuration).
    #[must_use]
    pub fn frontier_config(&self, start: u64, fragment_bytes: u64) -> FrontierConfig {
        FrontierConfig {
            start,
            max_pending: self.max_pending_completions,
            policy: SyncPolicy {
                fragment_bytes,
                max_unsynced_age_ms: self.max_unsynced_age_ms,
            },
        }
    }
}

/// Coordinator configuration of the durable cut. Native recovery keeps an
/// exact prefix of the coordinator's version order, as a single native WAL
/// does after a power loss: recovery extends the persisted cut over the
/// unbroken run of surviving versions and stops at the first missing one.
/// The defaults nudge at 1000 ms, or once one owner fragment per owner was
/// appended above the cut (see [`DurableCutConfig::lag_bytes`]).
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct DurableCutConfig {
    /// Nudge lagging owners to sync once the oldest published batch above the
    /// cut is this old (milliseconds). A quarter of it (at most 5 s) is the
    /// long-poll wait of each owner.
    pub lag_ms: u64,
    /// Nudge lagging owners once this many bytes, summed over all owners, were
    /// appended above the cut. `None` (the default) is `owners * fragment_bytes`:
    /// one owner WAL fragment per owner, the unsynced span after which native
    /// Tidehunter syncs a WAL (paper §3.1). The owner syncer already syncs at
    /// each fragment crossing, so the byte trigger only adds syncs for an owner
    /// that holds the cut back.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lag_bytes: Option<u64>,
}

impl Default for DurableCutConfig {
    fn default() -> Self {
        Self {
            lag_ms: 1000,
            lag_bytes: None,
        }
    }
}

impl DurableCutConfig {
    #[must_use]
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// The byte trigger for `owners` owners whose WALs use `fragment_bytes`.
    #[must_use]
    pub fn lag_bytes_for(&self, owners: usize, fragment_bytes: u64) -> u64 {
        self.lag_bytes.unwrap_or_else(|| {
            u64::try_from(owners)
                .unwrap_or(u64::MAX)
                .saturating_mul(fragment_bytes)
        })
    }

    /// Both lag thresholds must be positive; the age bound must fit a poll.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.lag_ms == 0 || self.lag_ms > 3_600_000 || self.lag_bytes == Some(0) {
            return Err("durable_cut lag_ms must be in 1..=3600000 and lag_bytes positive");
        }
        Ok(())
    }
}
