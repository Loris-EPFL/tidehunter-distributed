//! Coordinator configuration, statistics and error types shared by the remote
//! database and its Sui adapter.

use crate::distributed::codec::BatchLimits;
use crate::distributed::group::GroupLimits;
use crate::distributed::types::BatchVersion;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::io;

/// Static placement and bounded resident authority windows.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalInventoryConfig {
    pub database: [u8; 16],
    pub partitions: Vec<u32>,
    pub batch_limits: BatchLimits,
    pub group_limits: GroupLimits,
    pub fragment_bytes: u64,
    pub wal_file_bytes: u64,
    /// Per-log resident receipt/descriptor window, never a lifetime batch ceiling.
    pub max_batches_per_partition: usize,
    /// Includes cold-authority cache and metadata pinned through read completion.
    pub max_reference_metadata_bytes: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LocalDbStats {
    pub admitted_batches: u64,
    pub published_batches: u64,
    pub validation_ns: u64,
    pub dispatch_ns: u64,
    /// Caller wait, not a device-service or fsync measurement.
    pub storage_wait_ns: u64,
    pub publication_ns: u64,
    pub read_resolve_ns: u64,
    /// True only when the cumulative resolution timer was enabled for this sample.
    pub read_resolve_ns_available: bool,
    pub value_read_ns: u64,
}

#[derive(Debug)]
pub struct LocalDbError {
    message: String,
    kind: io::ErrorKind,
    pub uncertain_version: Option<BatchVersion>,
    /// Set only by [`LocalDbError::copies_not_durable`]: a typed marker, so a
    /// caller never classifies the deferral by its kind or message prefix.
    copies_not_durable: bool,
    /// Set only by [`LocalDbError::mark_exact_era_manifest`]: a typed marker, so a
    /// caller never classifies the refused manifest by its message prefix.
    exact_era_manifest: bool,
    /// Set only by [`LocalDbError::durable_cut_failed`]: the owner stopped or
    /// poisoned, so the cut can never cover the wait. Distinct from a timeout,
    /// which is a retryable deferral.
    cut_failed: bool,
    /// Set only by [`LocalDbError::defer_relocation`]: a relocation filter
    /// read failed on a deadline or a refused request.
    defers_relocation: bool,
    /// The owner nodes a read deadline was waiting for; empty otherwise.
    late_owners: Vec<usize>,
}

impl LocalDbError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self::with_kind(io::ErrorKind::Other, message)
    }

    pub(crate) fn with_kind(kind: io::ErrorKind, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind,
            uncertain_version: None,
            copies_not_durable: false,
            exact_era_manifest: false,
            cut_failed: false,
            defers_relocation: false,
            late_owners: Vec::new(),
        }
    }

    /// Mark a relocation filter read that failed without a device or checksum
    /// error: the pass is deferred, the database keeps serving.
    pub(crate) fn defer_relocation(mut self) -> Self {
        self.defers_relocation = true;
        self
    }

    /// True after [`Self::defer_relocation`].
    pub(crate) fn defers_relocation(&self) -> bool {
        self.defers_relocation
    }

    /// Name the owners a read deadline was waiting for.
    pub(crate) fn with_late_owners(mut self, owners: impl IntoIterator<Item = usize>) -> Self {
        self.late_owners.extend(owners);
        self
    }

    /// The owners of [`Self::with_late_owners`].
    pub(crate) fn late_owners(&self) -> &[usize] {
        &self.late_owners
    }
    pub(crate) fn kind(&self) -> io::ErrorKind {
        self.kind
    }
    pub(crate) fn message(&self) -> &str {
        &self.message
    }
    pub(crate) fn component(error: impl fmt::Display) -> Self {
        Self::new(error.to_string())
    }

    /// A value read failed twice: the member's file was retired between the
    /// index lookup and the fetch, and the one re-resolve did not find a live
    /// address either. Both causes stay in the message; the kind is fixed so a
    /// caller can tell this apart from corruption without matching prose.
    pub(crate) fn evicted_during_read(
        version: BatchVersion,
        first: impl fmt::Display,
        second: impl fmt::Display,
    ) -> Self {
        // `Other`, not `NotFound`: `NotFound` is the value path's "retry this
        // once" marker, and a typed eviction is terminal.
        Self::with_kind(
            io::ErrorKind::Other,
            format!("value evicted during read: {version:?}: {first}; re-resolve: {second}"),
        )
    }

    /// True for [`Self::evicted_during_read`].
    pub(crate) fn is_evicted_during_read(&self) -> bool {
        self.message.starts_with("value evicted during read:")
    }

    /// A relocation pass copied survivors but the durable cut did not cover the
    /// copies in time, so the pass applied nothing. Not a failure of the
    /// database: the copies stay unreferenced and the next pass retries.
    pub(crate) fn copies_not_durable(next: u64, cause: impl fmt::Display) -> Self {
        Self {
            copies_not_durable: true,
            ..Self::with_kind(
                io::ErrorKind::TimedOut,
                format!("relocation copies not durable through sequence {next}: {cause}"),
            )
        }
    }

    /// True for [`Self::copies_not_durable`].
    pub(crate) fn is_copies_not_durable(&self) -> bool {
        self.copies_not_durable
    }

    /// The durable cut cannot cover the wait because an owner reported a
    /// terminal failure (its writer is poisoned or its control workers
    /// stopped). This is fail-stop, not the retryable timeout deferral.
    pub(crate) fn durable_cut_failed(cause: impl fmt::Display) -> Self {
        Self {
            cut_failed: true,
            ..Self::with_kind(io::ErrorKind::Other, format!("durable cut failed: {cause}"))
        }
    }

    /// True for [`Self::durable_cut_failed`].
    pub(crate) fn is_durable_cut_failed(&self) -> bool {
        self.cut_failed
    }

    pub(crate) fn unknown(version: BatchVersion, error: impl fmt::Display) -> Self {
        Self {
            message: format!("outcome requires recovery for {version:?}: {error}"),
            kind: io::ErrorKind::Other,
            uncertain_version: Some(version),
            copies_not_durable: false,
            exact_era_manifest: false,
            cut_failed: false,
            defers_relocation: false,
            late_owners: Vec::new(),
        }
    }

    /// Mark a legacy-mode refusal as the Exact-index era (`archive/multi-design`).
    /// The caller builds the message, so the refusal sentence keeps one source
    /// (`legacy_mode_error`).
    pub(crate) fn mark_exact_era_manifest(self) -> Self {
        Self {
            exact_era_manifest: true,
            ..self
        }
    }

    /// True for [`Self::mark_exact_era_manifest`].
    pub(crate) fn is_exact_era_manifest(&self) -> bool {
        self.exact_era_manifest
    }
}

impl fmt::Display for LocalDbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for LocalDbError {}

impl From<io::Error> for LocalDbError {
    fn from(error: io::Error) -> Self {
        Self::with_kind(error.kind(), error.to_string())
    }
}
