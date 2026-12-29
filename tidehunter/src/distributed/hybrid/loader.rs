//! Cut fronts, allocation tracking and the hybrid [`Loader`] implementation.
//!
//! Convention (A13): cuts are exclusive (`below(cut)` is `version < cut`),
//! starts are inclusive and ends are exclusive.
//!
//! Native Tidehunter derives its index frontier from local `WalGuard`s: every
//! position below `WalTracker::last_processed` is in the index. A remote
//! append never touches the coordinator's value WAL, so the hybrid tracks the
//! same fact with independent cut fronts (plan invariant I2):
//!
//! * [`AppliedFront`] — the contiguous index-applied cut, advanced only after
//!   every member of the batch below it has been inserted into `LargeTable`.
//! * [`PublishedFront`] — the publication watermark (`current`).
//!
//! The flush target is `min(applied, lowest held latch)`, as native flushes
//! whatever the index applied. Owner durability gates only the control-region
//! store (see `snapshot::rebuild_control_region`).
//!
//! The fronts are lock-free for readers: each is a seqlock over the 16 B cut
//! pair (two `AtomicU64`s plus a sequence marker and a writer flag). `Loader::last_processed` runs at
//! least once per index insert, so a mutex there would serialize the put path;
//! writers take a short spin lock and are per-batch, not per-put. The memory
//! ordering is the classic seqlock contract: the writer publishes an odd
//! sequence before touching the fields and an even one with `Release` after;
//! readers load the sequence with `Acquire` before and after the fields and
//! retry on a mismatch, so they never observe a torn `(epoch, sequence)`.

use super::position::VersionPosition;
use crate::context::{KsContext, ReadType, WalEntryKind};
use crate::crc::CrcFrame;
use crate::db::{TaggedIndexEntry, WalEntry};
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::index::index_format::IndexFormat;
use crate::index::index_table::IndexTable;
use crate::index_blob_cache::IndexBlobCache;
use crate::key_shape::KeyShape;
use crate::key_shape::{KeySpace, KeySpaceDesc};
use crate::large_table::Loader;
use crate::lookup::RandomRead;
use crate::wal::position::{IndexCut, IndexPosition, WalPosition};
use crate::wal::tracker::SharedLastProcessed;
use crate::wal::{PreparedWalWrite, Wal, WalError, WalRandomRead, WalWriter};
use std::io;
use std::sync::Arc;

mod allocation;
mod cut;
pub(crate) use allocation::{AllocationView, allocation_capacity};
pub(crate) use cut::{CutFront, CutLatch, CutSources, next_stored_target};
use cut::compose_last_processed;

/// Fixed prefix tag on every hybrid index blob: magic, blob format version,
/// position row length and reserved bytes. The tag sits after the WAL entry
/// prefix and before the index-format body. [`Loader::load`] refuses a missing
/// or wrong tag. A lookup does not read it: the control region version refuses
/// every database that can name a blob of an older format.
pub(crate) const BLOB_TAG_LEN: usize = 12;

const BLOB_TAG_MAGIC: [u8; 4] = *b"THIX";

const BLOB_FORMAT_VERSION: u32 = 6;

fn blob_tag(position_len: usize) -> [u8; BLOB_TAG_LEN] {
    let mut tag = [0u8; BLOB_TAG_LEN];
    tag[0..4].copy_from_slice(&BLOB_TAG_MAGIC);
    tag[4..8].copy_from_slice(&BLOB_FORMAT_VERSION.to_le_bytes());
    let encoded_len = u16::try_from(position_len).unwrap_or(u16::MAX);
    tag[8..10].copy_from_slice(&encoded_len.to_le_bytes());
    tag
}

pub(crate) fn validate_blob_tag(tag: &[u8], position_len: usize) -> Result<(), LocalDbError> {
    if tag.len() != BLOB_TAG_LEN {
        return Err(LocalDbError::with_kind(
            io::ErrorKind::InvalidData,
            format!(
                "index blob tag is {} bytes; expected {BLOB_TAG_LEN}",
                tag.len()
            ),
        ));
    }
    if tag[0..4] != BLOB_TAG_MAGIC {
        return Err(LocalDbError::with_kind(
            io::ErrorKind::InvalidData,
            "index blob has no format tag (missing magic); refusing an untagged blob",
        ));
    }
    let format = u32::from_le_bytes([tag[4], tag[5], tag[6], tag[7]]);
    if format != BLOB_FORMAT_VERSION {
        return Err(LocalDbError::with_kind(
            io::ErrorKind::InvalidData,
            format!("index blob format tag is {format}; this build requires {BLOB_FORMAT_VERSION}"),
        ));
    }
    let encoded_len = usize::from(u16::from_le_bytes([tag[8], tag[9]]));
    if encoded_len != position_len {
        return Err(LocalDbError::with_kind(
            io::ErrorKind::InvalidData,
            format!(
                "index blob position length is {encoded_len}; this build requires {position_len}"
            ),
        ));
    }
    if tag[10] != 0 || tag[11] != 0 {
        return Err(LocalDbError::with_kind(
            io::ErrorKind::InvalidData,
            "index blob tag reserved bytes are nonzero",
        ));
    }
    Ok(())
}

fn strip_blob_tag(blob: minibytes::Bytes) -> Result<minibytes::Bytes, LocalDbError> {
    if blob.len() < BLOB_TAG_LEN {
        return Err(LocalDbError::with_kind(
            io::ErrorKind::InvalidData,
            format!(
                "index blob is {} bytes, shorter than the {BLOB_TAG_LEN}-byte format tag",
                blob.len()
            ),
        ));
    }
    validate_blob_tag(
        &blob[..BLOB_TAG_LEN],
        <VersionPosition as IndexPosition>::LENGTH,
    )?;
    Ok(blob.slice(BLOB_TAG_LEN..))
}

/// `WalError` implements `Debug` only; render it with the failing operation.
fn index_wal_error(operation: &str, error: WalError) -> LocalDbError {
    LocalDbError::new(format!("index WAL {operation}: {error:?}"))
}

/// The hybrid's key space contexts.
///
/// Native `Db` keeps one per keyspace and lets `LargeTable` own them; the
/// hybrid builds its own before the table exists (its loader needs them) and
/// shares them with the table and the flusher host.
pub(crate) struct KsContextVec {
    contexts: Vec<KsContext>,
}

impl KsContextVec {
    pub(crate) fn new(
        key_shape: &KeyShape,
        config: Arc<crate::config::Config>,
        metrics: Arc<crate::metrics::Metrics>,
        last_processed: SharedLastProcessed,
    ) -> Self {
        let contexts = key_shape
            .iter_ks()
            .map(|ks_desc| {
                KsContext::new(
                    config.clone(),
                    ks_desc.clone(),
                    metrics.clone(),
                    last_processed.clone(),
                )
            })
            .collect();
        Self { contexts }
    }

    pub(crate) fn ks_context(&self, ks: crate::key_shape::KeySpace) -> &KsContext {
        &self.contexts[ks.as_usize()]
    }
}

/// The hybrid [`Loader`]: the coordinator's local index WAL plus the cut fronts.
pub(crate) struct HybridLoader {
    index_wal: Arc<Wal>,
    index_writer: Arc<WalWriter>,
    contexts: Arc<KsContextVec>,
    cuts: CutSources,
    /// Native [`IndexBlobCache`] over the coordinator's index WAL, present when
    /// `HybridIndexConfig::index_blob_cache_bytes` is set.
    index_blob_cache: Option<Arc<IndexBlobCache>>,
}

impl HybridLoader {
    pub(crate) fn new(
        index_wal: Arc<Wal>,
        index_writer: Arc<WalWriter>,
        contexts: Arc<KsContextVec>,
        cuts: CutSources,
        index_blob_cache: Option<Arc<IndexBlobCache>>,
    ) -> Self {
        Self {
            index_wal,
            index_writer,
            contexts,
            cuts,
            index_blob_cache,
        }
    }

    /// Drops from the index blob cache the blobs a completed flush or
    /// relocation removed from a cell's levels. Positions are never reused
    /// within a loader, so a blob that no level references is dead; without
    /// this a superseded L1 would occupy the budget until the CLOCK sweep got
    /// to it. Native `Db::retire_index_blobs`.
    pub(crate) fn retire_index_blobs(&self, dropped: &[WalPosition]) {
        let Some(cache) = &self.index_blob_cache else {
            return;
        };
        for position in dropped {
            cache.remove(*position);
        }
    }

    pub(crate) fn index_wal(&self) -> &Arc<Wal> {
        &self.index_wal
    }

    pub(crate) fn index_writer(&self) -> &Arc<WalWriter> {
        &self.index_writer
    }

    /// The reader over the index blob body at `position`, after the WAL entry
    /// prefix and the format tag. It reads no byte.
    fn body_reader(
        &self,
        position: WalPosition,
        whole_frame: bool,
    ) -> Result<WalRandomRead, LocalDbError> {
        let offset = WalEntry::INDEX_PREFIX_SIZE + BLOB_TAG_LEN;
        if position.frame_len() < CrcFrame::CRC_HEADER_LENGTH + offset {
            return Err(LocalDbError::with_kind(
                io::ErrorKind::InvalidData,
                format!(
                    "index blob at index WAL offset {} is a {}-byte frame, shorter than the \
                     {BLOB_TAG_LEN}-byte format tag",
                    position.offset(),
                    position.frame_len()
                ),
            ));
        }
        if whole_frame {
            self.index_wal.whole_frame_reader_at(position, offset)
        } else {
            self.index_wal.random_reader_at(position, offset)
        }
        .map_err(|error| index_wal_error("random reader", error))
    }
}

impl Loader for HybridLoader {
    type Position = VersionPosition;
    type Error = LocalDbError;

    /// The value-byte position at a cut (I2b): the hybrid cadence compares byte
    /// distances, not version distances, so the native `cut.byte_position()`
    /// (always 0 for a version) must never be used here. A cut clamped by a
    /// held latch is stamped with the counter captured at the latch pin, not
    /// the live counter: a snapshot pass can run for minutes while its pinned
    /// head stays fixed, and stamping the live counter would mark every cell it
    /// flushed as fresh for another `snapshot_unload_threshold` even though its
    /// flush cut never advanced.
    fn flushed_at_bytes(&self, cut: BatchVersion) -> u64 {
        if let Some((held, bytes)) = self.cuts.lowest_held_with_bytes()
            && held == cut
        {
            return bytes;
        }
        self.cuts.bytes()
    }

    /// The insertion bound read on a cell's `Empty` -> dirty edge: the contiguous
    /// index-applied prefix (`applied`), not `last_processed`, which a `NONE`
    /// latch can pull to `NONE`. One seqlocked cut read, under the row lock and
    /// before the insert; the publisher advances `applied` under the lock that
    /// serialises all inserts of a pass, so it cannot pass an in-flight lower
    /// write between this read and the insert.
    fn insert_anchor_bound(&self) -> BatchVersion {
        self.cuts.applied()
    }

    fn load(
        &self,
        ks: &KeySpaceDesc,
        position: WalPosition,
    ) -> Result<IndexTable<VersionPosition>, LocalDbError> {
        // A resident blob is adopted from the cache: the cached bytes are
        // exactly the `WalEntry::Index` payload (see `index_reader`), so a
        // promote or relocation of a hot cell spares the re-read of its L1.
        // `load` never admits, and `peek` is non-blocking because `load` runs
        // under the row lock. Native `Db::load`.
        if let Some(cache) = &self.index_blob_cache
            && let Some(blob) = cache.peek(position)
        {
            let context = self.contexts.ks_context(ks.id());
            context.inc_read(WalEntryKind::Index, ReadType::Cached);
            context.inc_read_bytes(WalEntryKind::Index, ReadType::Cached, blob.len() as u64);
            return Ok(ks.index_format().deserialize_index(ks, blob));
        }
        let (read_type, frame) = self
            .index_wal
            .read(position)
            .map_err(|error| index_wal_error("read", error))?;
        let frame = frame.ok_or_else(|| {
            LocalDbError::new(format!(
                "index blob at index WAL offset {} was reclaimed",
                position.offset()
            ))
        })?;
        // The frame still carries the `[WAL_ENTRY_INDEX][keyspace]` prefix:
        // decode it exactly as native `Db::read_entry` does, so the index
        // deserializer sees only the blob (`index_reader` skips the same prefix).
        let frame_len = frame.len() as u64;
        match WalEntry::from_bytes(frame) {
            WalEntry::Index(id, blob) if id == ks.id() => {
                // Same per-keyspace read counters native `Db::report_read` bumps
                // for an index entry, so hybrid index loads are not invisible.
                let context = self.contexts.ks_context(id);
                context.inc_read(WalEntryKind::Index, read_type);
                context.inc_read_bytes(WalEntryKind::Index, read_type, frame_len);
                let body = strip_blob_tag(blob)?;
                Ok(ks.index_format().deserialize_index(ks, body))
            }
            _ => Err(LocalDbError::new(format!(
                "index WAL offset {} does not hold an index entry of keyspace {}",
                position.offset(),
                ks.name()
            ))),
        }
    }

    fn index_reader(&self, position: WalPosition) -> Result<WalRandomRead, LocalDbError> {
        let Some(cache) = &self.index_blob_cache else {
            return self.body_reader(position, false);
        };
        // Called under the row lock by every disk-walking read path, so the
        // probe is non-blocking: a resident blob is served as `Cached`, and a
        // syscall-path blob within the admission bounds becomes a `CachedFill`
        // that fills (or joins the fill) on its first read, after the caller
        // released the lock. Native `Db::index_reader`.
        if let Some(blob) = cache.peek(position) {
            return Ok(WalRandomRead::Cached(blob));
        }
        Ok(match self.body_reader(position, false)? {
            WalRandomRead::File(file) if cache.admit(file.len()) => {
                WalRandomRead::CachedFill(cache.lazy_reader(position, file))
            }
            reader => reader,
        })
    }

    /// Opens the index blob at `position` for a scan that reads it whole, once:
    /// a resident blob comes from the cache, a cold one is read as one whole
    /// frame and is never admitted. Native `Db::index_scan_reader`.
    fn index_scan_reader(&self, position: WalPosition) -> Result<WalRandomRead, LocalDbError> {
        if let Some(cache) = &self.index_blob_cache
            && let Some(blob) = cache.peek(position)
        {
            return Ok(WalRandomRead::Cached(blob));
        }
        self.body_reader(position, true)
    }

    fn flush_supported(&self) -> bool {
        true
    }

    fn flush(
        &self,
        ks: KeySpace,
        data: &IndexTable<VersionPosition>,
    ) -> Result<WalPosition, LocalDbError> {
        let context = self.contexts.ks_context(ks);
        let name = context.name();
        context.metrics.flush_count.with_label_values(&[name]).inc();
        context
            .metrics
            .flushed_keys
            .with_label_values(&[name])
            .inc_by(data.len() as u64);
        let index = context
            .ks_config
            .index_format()
            .serialize_index(data, &context.ks_config);
        let tag = blob_tag(<VersionPosition as IndexPosition>::LENGTH);
        context
            .metrics
            .flushed_bytes
            .with_label_values(&[name])
            .inc_by((tag.len() + index.len()) as u64);
        let write = PreparedWalWrite::new(&TaggedIndexEntry {
            keyspace: ks,
            tag: &tag,
            index: &index,
        });
        context.inc_wal_written(WalEntryKind::Index, write.len() as u64);
        let guard = self
            .index_writer
            .write(&write)
            .map_err(|error| index_wal_error("write", error))?;
        Ok(*guard.wal_position())
    }

    /// The index-applied prefix, not `last_processed`: the latched cut can sit
    /// below what the stored region already names, and a snapshot must not
    /// lower its `replay_from` below that.
    fn snapshot_replay_bound(&self) -> BatchVersion {
        self.cuts.applied()
    }

    fn last_processed(&self) -> BatchVersion {
        compose_last_processed(self.cuts.applied(), self.cuts.lowest_held())
    }

    fn last_processed_with_bytes(&self) -> (BatchVersion, u64) {
        self.cuts.last_processed_with_bytes()
    }

    fn current(&self) -> BatchVersion {
        self.cuts.published()
    }

    /// Native `min_wal_position`: entries whose position is below it name a
    /// reclaimed WAL byte and are dropped by the flusher's L1 clean-up
    /// (`retain_above_position`). The hybrid never drops an index entry by
    /// version: a value's owner file is retired only after relocation re-pointed
    /// every live entry, so nothing in the index is below any floor and this is
    /// `NONE`, for which `below` is false for every position. Any other value
    /// would make the flusher delete live entries (e.g. every earlier-epoch
    /// entry for a floor at the serving epoch's first version).
    fn min_position(&self) -> BatchVersion {
        <BatchVersion as IndexCut>::NONE
    }

    fn current_position(&self) -> VersionPosition {
        VersionPosition::tombstone(self.current())
    }
}

#[cfg(test)]
mod tests;
