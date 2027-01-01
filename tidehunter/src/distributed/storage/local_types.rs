//! Coordinator configuration, statistics and error types shared by the remote
//! database and its adapter.

use crate::distributed::codec::BatchLimits;
use crate::distributed::group::GroupLimits;
use crate::distributed::types::BatchVersion;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::io;
use std::path::Path;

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
    /// Batches of one WAL frame, never a lifetime batch ceiling.
    pub max_batches_per_partition: usize,
    /// Limit of one frame's batches and record descriptors.
    pub max_reference_metadata_bytes: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LocalDbStats {
    pub admitted_batches: u64,
    pub published_batches: u64,
}

/// Writes an open would drop: the batches `first..=last` of generation `epoch`.
/// The batch `last` had been reported as successful before the database
/// stopped, and recovery ends below `first`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LostWrites {
    pub epoch: u64,
    pub first: u64,
    pub last: u64,
}

#[derive(Debug)]
pub struct LocalDbError {
    message: String,
    kind: io::ErrorKind,
    pub uncertain_version: Option<BatchVersion>,
    /// Set only by [`LocalDbError::mark_exact_era_manifest`]: a typed marker, so a
    /// caller never classifies the refused manifest by its message prefix.
    exact_era_manifest: bool,
    /// Set only by [`LocalDbError::durable_cut_failed`]: the owner stopped or
    /// poisoned, so the cut can never cover the wait. Distinct from a timeout,
    /// which is a retryable deferral.
    cut_failed: bool,
    /// Set only by [`LocalDbError::evicted_during_read`].
    evicted: bool,
    /// Set only by [`LocalDbError::defer_relocation`]: a relocation filter
    /// read failed on a deadline or a refused request.
    defers_relocation: bool,
    /// The owner nodes a read deadline was waiting for; empty otherwise.
    late_owners: Vec<usize>,
    /// Set only by [`LocalDbError::refuse_lost_writes`].
    lost_writes: Option<LostWrites>,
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
            exact_era_manifest: false,
            cut_failed: false,
            evicted: false,
            defers_relocation: false,
            late_owners: Vec::new(),
            lost_writes: None,
        }
    }

    /// An open that would drop `lost`, which its configuration does not accept.
    pub(crate) fn refuse_lost_writes(lost: LostWrites) -> Self {
        let LostWrites { epoch, first, last } = lost;
        Self {
            lost_writes: Some(lost),
            ..Self::with_kind(
                io::ErrorKind::InvalidData,
                format!(
                    "open refused: recovery would drop {} batches, versions {first} to {last} of \
                     generation {epoch}, which may include writes reported as successful before \
                     the database stopped. Nothing was dropped. To open without them, set \
                     accept_lost_writes: {{epoch: {epoch}, first: {first}, last: {last}}}",
                    last - first + 1
                ),
            )
        }
    }

    /// The refusal of [`Self::refuse_lost_writes`], repeated from the `record`
    /// an earlier open left, before it fences any server.
    pub(crate) fn refuse_recorded_lost_writes(lost: LostWrites, record: &Path) -> Self {
        let LostWrites { epoch, first, last } = lost;
        Self {
            lost_writes: Some(lost),
            ..Self::with_kind(
                io::ErrorKind::InvalidData,
                format!(
                    "open refused before it fences any server: an earlier open found that \
                     recovery would drop {} batches, versions {first} to {last} of generation \
                     {epoch}. To check again, after repairing the server or with a new program, \
                     delete {}: the next open looks at the servers and is refused again if the \
                     writes are still missing. Only to give the writes up, set \
                     accept_lost_writes: {{epoch: {epoch}, first: {first}, last: {last}}}: the \
                     open then drops them if they are still missing",
                    last - first + 1,
                    record.display()
                ),
            )
        }
    }

    /// The writes this open refused to drop.
    pub fn lost_writes(&self) -> Option<LostWrites> {
        self.lost_writes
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

    /// Adds what the caller must know beside the cause.
    pub(crate) fn note(mut self, note: &str) -> Self {
        self.message = format!("{}; {note}", self.message);
        self
    }

    /// A value read failed for good: the member's file was retired between the
    /// index lookup and the fetch, and no further lookup found a live address. Both causes stay in the message; the kind is fixed so a
    /// caller can tell this apart from corruption without matching prose.
    pub(crate) fn evicted_during_read(
        version: BatchVersion,
        first: impl fmt::Display,
        second: impl fmt::Display,
    ) -> Self {
        // `Other`, not `NotFound`: `NotFound` is the value path's "retry this
        // once" marker, and a typed eviction is terminal.
        Self {
            evicted: true,
            ..Self::new(format!(
                "value evicted during read: {version:?}: {first}; re-resolve: {second}"
            ))
        }
    }

    /// True for [`Self::evicted_during_read`].
    pub(crate) fn is_evicted_during_read(&self) -> bool {
        self.evicted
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
            uncertain_version: Some(version),
            ..Self::new(format!(
                "outcome requires recovery for {version:?}: {error}"
            ))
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
