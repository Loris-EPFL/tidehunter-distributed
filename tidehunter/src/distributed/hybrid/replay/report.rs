//! What a replay reports: its errors and what it read, skipped and indexed.

use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::TcpError;
use crate::distributed::types::BatchVersion;

/// Why a stream could not be read. The replay driver wraps these in
/// `ReplayError::Source`. A torn or absent tail is not an error: the owner
/// reports it as the end of the stream.
#[derive(Debug)]
pub(crate) enum ReplaySourceError {
    Transport(TcpError),
    /// A stream named by the control region has no connection.
    UnknownPartition(u32),
    /// A live generation with no stored front, so its suffix would be dropped
    /// silently. Fail closed.
    MissingFront {
        partition: u32,
        generation: u64,
    },
    /// The control region names one stream twice.
    DuplicateFront {
        partition: u32,
        generation: u64,
    },
    /// A replay stream has no location ID in the frozen table. Fail closed.
    MissingLocation {
        partition: u32,
        generation: u64,
    },
    /// A peer-provided frame described a position the encoding rejects. The
    /// typed cause is kept so a bad address is distinguishable from bad bytes.
    Position(LocalDbError),
    /// The owner returned a page that violates the recovery invariants: too
    /// many batches, no cursor progress, a foreign generation, a version that
    /// does not advance, or a batch whose descriptors do not match its members.
    InvalidPage(&'static str),
}

impl std::fmt::Display for ReplaySourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(error) => write!(f, "owner replay page: {error}"),
            Self::UnknownPartition(partition) => {
                write!(f, "replay stream for unknown partition {partition}")
            }
            Self::MissingFront {
                partition,
                generation,
            } => write!(
                f,
                "live generation {generation} on partition {partition} has no stored replay front"
            ),
            Self::DuplicateFront {
                partition,
                generation,
            } => write!(
                f,
                "control region names stream ({partition}, {generation}) twice"
            ),
            Self::MissingLocation {
                partition,
                generation,
            } => write!(
                f,
                "stream ({partition}, {generation}) has no location ID in the location table"
            ),
            Self::Position(error) => write!(f, "invalid replay position: {error}"),
            Self::InvalidPage(reason) => write!(f, "invalid owner replay page: {reason}"),
        }
    }
}

impl std::error::Error for ReplaySourceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(error) => Some(error),
            Self::Position(error) => Some(error),
            Self::UnknownPartition(_)
            | Self::MissingFront { .. }
            | Self::DuplicateFront { .. }
            | Self::MissingLocation { .. }
            | Self::InvalidPage(_) => None,
        }
    }
}

/// What one replay pass produced. `applied` is the highest batch the index
/// consumed whole; the caller serves at that cut.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ReplayOutcome {
    pub(crate) applied: Option<BatchVersion>,
    /// Batches merged from owner pages.
    pub(crate) merged: u64,
    /// Merged batches the acknowledgement filter rejected; they stay in their
    /// owner WALs, unindexed.
    pub(crate) discarded: u64,
    /// Acknowledged batches below the region cut that the merge read again: a
    /// stream front only a lower-bound estimate (the start of a merged run at the
    /// extent-queue cap, an older-generation row carried forward, or a front
    /// off the frame grid floored to a fragment), a retained generation with no
    /// stored row (replayed from offset 0). The stored blobs already hold them,
    /// so the index never receives them (see the module comment).
    pub(crate) below_cut_skipped: u64,
    /// Stored fronts whose generation the manifest no longer retains: a
    /// trim-pending or already-trimmed generation, dead by construction.
    pub(crate) skipped_dead: u64,
    /// Encoded bytes of the batches the index received.
    pub(crate) tail_bytes: u64,
    /// Sum of the member-frame `address.len` over indexed point batches and
    /// skipped relocated copies at or above the stored published floor; range
    /// clears add nothing, as they add nothing to the live counter.
    pub(crate) tail_value_bytes: u64,
    /// Relocated-copy batches skipped: durable owner batches that consumed an
    /// allocator version but were never published, so replaying their members
    /// would let a stale copy override a newer user write of the same key.
    pub(crate) relocated_skipped: u64,
}

/// What the caller records about one recovery replay. Native's replay-tail
/// evidence (`RecoveryStats`) is re-sourced from here, so no hot-path counter is
/// added.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ReplayReport {
    /// Batches the index received.
    pub(crate) tail_batches: u64,
    /// Sum of the encoded lengths of the indexed batches: the
    /// canonical batch payload bytes, not owner WAL bytes (which include
    /// framing, padding and retired extents).
    pub(crate) tail_bytes: u64,
    /// Sum of the member-frame `address.len` over indexed point batches and
    /// relocated copies at or above the stored published floor; range clears
    /// add nothing, as they add nothing to the live counter.
    pub(crate) tail_value_bytes: u64,
    /// Time spent inside the replay driver.
    pub(crate) tail_replay_ns: u64,
    /// Batches the recovery filter refused; still in their owner WALs.
    pub(crate) discarded: u64,
    /// Dead-generation fronts skipped.
    pub(crate) skipped_dead: u64,
    /// Relocated copies skipped (never indexed; they consumed an allocator
    /// version and are not part of the tail).
    pub(crate) relocated_skipped: u64,
    /// Batches below the region cut that were read again and not indexed; not
    /// part of the tail.
    pub(crate) below_cut_skipped: u64,
    /// Records and tombstones the replay driver processed.
    pub(crate) tail_entries: u64,
    /// Replay-buffer entry budget at the last spill, or at replay start.
    pub(crate) replay_buffer_budget: usize,
    /// Number of replay-buffer spills.
    pub(crate) spills: u64,
    /// Total wall time spent in replay-buffer spills.
    pub(crate) spill_total_ns: u64,
    /// Longest single replay-buffer spill.
    pub(crate) spill_max_ns: u64,
}
