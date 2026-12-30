//! The value position and the frontier the index is generic over.
//!
//! Native Tidehunter uses [`WalPosition`], an offset in the value WAL, and
//! [`IndexWalPosition`], that position with its entry kind. The distributed
//! coordinator uses a position that names a record on another node.
//! Monomorphization gives native code no added branch and no added byte.
//!
//! The module is private: its traits bound public types of the crate, and no
//! code outside the crate can name or implement them.

use crate::index::index_format::{Direction, IndexIterCache};
use crate::index::index_table::flat::{decode_entry, encode_kind_in_len};
use crate::index::index_table::{IndexEntryKind, IndexTable, IndexWalPosition};
use crate::key_shape::KeySpaceDesc;
use crate::lookup::RandomRead;
use crate::metrics::Metrics;
use crate::wal::position::{LastProcessed, WalPosition};
use bytes::{Buf, BufMut};
use minibytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use std::cmp::Ordering;
use std::fmt::Debug;
use std::hash::Hash;

/// An exclusive index frontier: every position strictly below it is in the
/// index.
pub trait IndexCut:
    Copy + Ord + Debug + Serialize + DeserializeOwned + Send + Sync + 'static
{
    /// The frontier before any write.
    const NONE: Self;

    /// Distance to a later frontier, for metrics.
    fn saturating_lag(self, later: Self) -> u64;

    /// The byte position the byte cadence thresholds compare with. A cut with
    /// no byte meaning returns 0 and its position keeps a separate counter.
    fn byte_position(self) -> u64;
}

impl IndexCut for LastProcessed {
    const NONE: Self = LastProcessed::new(0);

    fn saturating_lag(self, later: Self) -> u64 {
        later.as_u64().saturating_sub(self.as_u64())
    }

    #[inline]
    fn byte_position(self) -> u64 {
        self.as_u64()
    }
}

/// Per-cell state that only a position with a separate byte cadence needs.
pub trait EntryExtra<C: IndexCut>: Default + Send + Sync {
    /// The highest version a relocation re-pointed or dropped in the cell that
    /// no blob holds yet, or [`IndexCut::NONE`].
    fn unflushed_repoint(&self) -> C;
    fn set_unflushed_repoint(&mut self, through: C);
    fn flushed_at(&self) -> u64;
    fn set_flushed_at(&mut self, bytes: u64);
    fn pending_flushed_at(&self) -> Option<u64>;
    fn set_pending_flushed_at(&mut self, bytes: Option<u64>);
}

/// Zero-sized extra of a position whose cut is its own byte position.
#[derive(Default)]
pub struct NativeEntryExtra;

impl<C: IndexCut> EntryExtra<C> for NativeEntryExtra {
    #[inline]
    fn unflushed_repoint(&self) -> C {
        C::NONE
    }
    #[inline]
    fn set_unflushed_repoint(&mut self, _through: C) {}
    #[inline]
    fn flushed_at(&self) -> u64 {
        0
    }
    #[inline]
    fn set_flushed_at(&mut self, _bytes: u64) {}
    #[inline]
    fn pending_flushed_at(&self) -> Option<u64> {
        None
    }
    #[inline]
    fn set_pending_flushed_at(&mut self, _bytes: Option<u64>) {}
}

/// Extra of a position whose cut has no byte meaning.
#[cfg(feature = "experimental-distributed")]
pub struct CadenceEntryExtra<C: IndexCut> {
    flushed_at: u64,
    pending_flushed_at: Option<u64>,
    unflushed_repoint: C,
}

#[cfg(feature = "experimental-distributed")]
impl<C: IndexCut> Default for CadenceEntryExtra<C> {
    fn default() -> Self {
        Self {
            flushed_at: 0,
            pending_flushed_at: None,
            unflushed_repoint: C::NONE,
        }
    }
}

#[cfg(feature = "experimental-distributed")]
impl<C: IndexCut> EntryExtra<C> for CadenceEntryExtra<C> {
    #[inline]
    fn unflushed_repoint(&self) -> C {
        self.unflushed_repoint
    }
    #[inline]
    fn set_unflushed_repoint(&mut self, through: C) {
        self.unflushed_repoint = through;
    }
    #[inline]
    fn flushed_at(&self) -> u64 {
        self.flushed_at
    }
    #[inline]
    fn set_flushed_at(&mut self, bytes: u64) {
        self.flushed_at = bytes;
    }
    #[inline]
    fn pending_flushed_at(&self) -> Option<u64> {
        self.pending_flushed_at
    }
    #[inline]
    fn set_pending_flushed_at(&mut self, bytes: Option<u64>) {
        self.pending_flushed_at = bytes;
    }
}

/// [`crate::index::index_format::IndexFormat`] for any position type; that
/// trait is its native instance.
pub trait PositionIndexFormat {
    fn serialize_index_for<P: IndexPosition>(
        &self,
        table: &IndexTable<P>,
        ks: &KeySpaceDesc,
    ) -> Bytes;
    fn deserialize_index_for<P: IndexPosition>(&self, ks: &KeySpaceDesc, b: Bytes)
    -> IndexTable<P>;
    fn lookup_unloaded_for<P: IndexPosition>(
        &self,
        ks: &KeySpaceDesc,
        reader: &impl RandomRead,
        key: &[u8],
        metrics: &Metrics,
    ) -> Option<P>;
    #[allow(clippy::too_many_arguments)]
    fn next_entry_unloaded_for<P: IndexPosition>(
        &self,
        ks: &KeySpaceDesc,
        reader: &impl RandomRead,
        prev: Option<&[u8]>,
        direction: Direction,
        metrics: &Metrics,
        position: WalPosition,
        cache: &mut Option<IndexIterCache>,
    ) -> Option<(Bytes, P)>;
}

/// A position stored in the cell index.
pub trait IndexPosition: Copy + Ord + Hash + Debug + Send + Sync + 'static {
    type Cut: IndexCut;
    /// How the WAL reports its tail and its floor: a byte offset natively.
    type Offset: Copy + Ord + Debug + Send + Sync + 'static;
    /// The position with its entry kind, as the index stores it.
    type Tagged: TaggedPosition<Position = Self>;
    type Extra: EntryExtra<Self::Cut>;
    /// The cut a queued flush must filter with. Native uses `()`: its frontier
    /// never falls, so a flush reads the live one.
    type RequestCut: Copy + Default + Send + Sync;

    /// True when the cut has no byte meaning and `Extra` keeps the byte cadence.
    const SEPARATE_CADENCE: bool = false;
    /// Whether a write drops the key's versions that a newer version below the
    /// loader's frontier supersedes.
    const DROP_SUPERSEDED: bool = false;
    /// Whether a fixed-key flat search compares key bytes only.
    const KEY_ONLY_FLAT_SEARCH: bool = false;
    /// Bytes of one position in a flat or blob row.
    const LENGTH: usize;
    /// The position of a tombstone.
    const INVALID: Self;
    /// An offset that no record reaches.
    const OFFSET_END: Self::Offset;

    fn request_cut(cut: Self::Cut) -> Self::RequestCut;
    fn requested_cut(cut: Self::RequestCut) -> Option<Self::Cut>;
    fn cut_offset(cut: Self::Cut) -> Self::Offset;
    fn offset_cut(offset: Self::Offset) -> Self::Cut;
    /// A valid position at the WAL tail, the placeholder of a tombstone.
    fn tail(offset: Self::Offset) -> Self;

    fn is_valid(self) -> bool;
    #[inline]
    fn valid(self) -> Option<Self> {
        self.is_valid().then_some(self)
    }
    /// Exclusive cut at this position.
    fn frontier(self) -> Self::Cut;
    /// True if this position is processed relative to `cut`.
    fn below(self, cut: Self::Cut) -> bool;
    /// Strict order of two positions in write order.
    fn precedes(self, other: Self) -> bool;
    /// Whether raw magnitude does not order this position against a main-WAL
    /// one.
    #[inline]
    fn is_flagged(self) -> bool {
        false
    }
    /// Whether the record survives the WAL floor `floor`.
    #[inline]
    fn at_or_above(self, floor: Self::Offset) -> bool {
        !self.below(Self::offset_cut(floor))
    }
    /// The frontier a cell stores when a flush below `new` completes.
    #[inline]
    fn committed_cut(old: Self::Cut, new: Self::Cut) -> Self::Cut {
        let _ = old;
        new
    }
    /// The frontier of an empty cell at its first write `first`: at or below
    /// every write still to come. `tracked` is the value WAL tracker's frontier
    /// and `bound` the loader's.
    #[inline]
    fn anchor_cut(
        first: Self,
        tracked: LastProcessed,
        bound: impl FnOnce() -> Self::Cut,
    ) -> Self::Cut {
        let _ = tracked;
        first.frontier().min(bound())
    }

    fn tag(self, kind: IndexEntryKind) -> Self::Tagged;
    /// Appends the `LENGTH` bytes of a flat (in-memory) row, kind included.
    fn write_flat<B: BufMut>(&self, kind: u8, buf: &mut B);
    /// Decodes the flat row at `buf[at..at + LENGTH]`.
    fn read_flat_tagged_at(buf: &[u8], at: usize) -> Self::Tagged;
    /// Appends the `LENGTH` bytes of an on-disk index blob row.
    fn write_blob<B: BufMut>(&self, buf: &mut B);
    fn read_blob<B: Buf>(buf: &mut B) -> Self;
    /// Reads exactly one blob row.
    #[inline]
    fn read_blob_exact(row: &[u8]) -> Self {
        let mut row = row;
        let position = Self::read_blob(&mut row);
        assert!(row.is_empty(), "blob row longer than P::LENGTH");
        position
    }
    /// Whether one fixed-size blob row is a tombstone.
    #[inline]
    fn fixed_size_row_is_tombstone(row: &[u8]) -> bool {
        !Self::read_blob_exact(row).is_valid()
    }
}

/// A position with its entry kind. The method names are those of
/// [`IndexWalPosition`], so the index code reads the same for every position.
pub trait TaggedPosition: Copy + Ord + Hash + Debug + Send + Sync + 'static {
    type Position: IndexPosition<Tagged = Self>;

    /// The position of the write itself, valid for a tombstone too.
    fn into_update_position(self) -> Self::Position;
    fn kind(self) -> IndexEntryKind;

    /// The tagged entry of a position read from an index blob.
    fn from_disk(position: Self::Position) -> Self {
        if position.is_valid() {
            position.tag(IndexEntryKind::Clean)
        } else {
            position.tag(IndexEntryKind::Removed)
        }
    }
    #[inline]
    fn with_kind(self, kind: IndexEntryKind) -> Self {
        self.into_update_position().tag(kind)
    }
    #[inline]
    fn is_clean(&self) -> bool {
        matches!((*self).kind(), IndexEntryKind::Clean)
    }
    #[inline]
    fn is_removed(&self) -> bool {
        matches!((*self).kind(), IndexEntryKind::Removed)
    }
    #[inline]
    fn as_clean_modified(self) -> Self {
        match self.kind() {
            IndexEntryKind::Clean | IndexEntryKind::Modified => {
                self.with_kind(IndexEntryKind::Clean)
            }
            IndexEntryKind::Removed => {
                panic!("Can't call as_clean_modified on IndexEntryKind::Removed")
            }
        }
    }
    /// A tombstone at this entry's position.
    #[inline]
    fn into_removed(self) -> Self {
        self.with_kind(IndexEntryKind::Removed)
    }
    /// The position a reader fetches: a tombstone has no value.
    #[inline]
    fn into_wal_position(self) -> Self::Position {
        match self.kind() {
            IndexEntryKind::Removed => Self::Position::INVALID,
            IndexEntryKind::Clean | IndexEntryKind::Modified => self.into_update_position(),
        }
    }
    /// Logical recency of two entries of one key.
    #[inline]
    fn newer_than(&self, other: &Self) -> bool {
        other
            .into_update_position()
            .precedes(self.into_update_position())
    }
    /// Re-points the entry to `position` and keeps its kind.
    fn replace_position(&mut self, position: Self::Position);
    /// True if the write is processed relative to `cut`.
    #[inline]
    fn below(&self, cut: <Self::Position as IndexPosition>::Cut) -> bool {
        self.into_update_position().below(cut)
    }
    /// Order of the overlay search of a key's entries.
    #[inline]
    fn search_cmp(&self, other: &Self) -> Ordering {
        self.into_update_position()
            .cmp(&other.into_update_position())
    }
    /// Same position, stored address and kind. `==` is the ordering equality,
    /// which a position with a separate address does not extend to the address.
    #[inline]
    fn same_physical(&self, other: &Self) -> bool {
        self == other
    }
    /// Whether the entry's position is the on-disk tombstone sentinel.
    #[inline]
    fn is_sentinel(&self) -> bool {
        self.into_update_position()
            == Self::from_disk(Self::Position::INVALID).into_update_position()
    }
    /// Relocation compare-and-set. `old` is the position a side-WAL copy was
    /// made from; `None` identifies a main-WAL copy by the frontier.
    #[inline]
    fn holds_original(
        &self,
        old: Option<Self::Position>,
        frontier: <Self::Position as IndexPosition>::Offset,
    ) -> bool {
        match old {
            Some(old) => self.into_update_position() == old,
            None => self.below(Self::Position::offset_cut(frontier)),
        }
    }
}

impl IndexPosition for WalPosition {
    type Cut = LastProcessed;
    type Offset = u64;
    type Tagged = IndexWalPosition;
    type Extra = NativeEntryExtra;
    type RequestCut = ();

    const LENGTH: usize = WalPosition::LENGTH;
    const INVALID: Self = WalPosition::INVALID;
    const OFFSET_END: u64 = u64::MAX;

    #[inline]
    fn request_cut(_cut: LastProcessed) {}

    #[inline]
    fn requested_cut(_cut: ()) -> Option<LastProcessed> {
        None
    }

    #[inline]
    fn cut_offset(cut: LastProcessed) -> u64 {
        cut.as_u64()
    }

    #[inline]
    fn offset_cut(offset: u64) -> LastProcessed {
        LastProcessed::new(offset)
    }

    #[inline]
    fn tail(offset: u64) -> Self {
        WalPosition::new(offset.max(1), 1)
    }

    #[inline]
    fn is_valid(self) -> bool {
        self != Self::INVALID
    }

    #[inline]
    fn frontier(self) -> LastProcessed {
        LastProcessed::new(self.offset())
    }

    #[inline]
    fn below(self, cut: LastProcessed) -> bool {
        cut.is_processed(&self)
    }

    #[inline]
    fn precedes(self, other: Self) -> bool {
        self.offset() < other.offset()
    }

    #[inline]
    fn is_flagged(self) -> bool {
        WalPosition::offset_is_flagged(self.offset())
    }

    #[inline]
    fn at_or_above(self, floor: u64) -> bool {
        self.offset() >= floor
    }

    #[inline]
    fn anchor_cut(
        first: Self,
        tracked: LastProcessed,
        _bound: impl FnOnce() -> LastProcessed,
    ) -> LastProcessed {
        first.frontier().min(tracked)
    }

    #[inline]
    fn tag(self, kind: IndexEntryKind) -> IndexWalPosition {
        match kind {
            IndexEntryKind::Clean => IndexWalPosition::new_clean(self),
            IndexEntryKind::Modified => IndexWalPosition::new_modified(self),
            IndexEntryKind::Removed => IndexWalPosition::new_removed(self),
        }
    }

    #[inline]
    fn write_flat<B: BufMut>(&self, kind: u8, buf: &mut B) {
        buf.put_u64(self.offset());
        buf.put_u32(encode_kind_in_len(
            self.frame_len_u32(),
            IndexEntryKind::from_u8(kind),
        ));
    }

    #[inline]
    fn read_flat_tagged_at(buf: &[u8], at: usize) -> IndexWalPosition {
        let offset = u64::from_be_bytes(buf[at..at + 8].try_into().unwrap());
        let encoded = u32::from_be_bytes(buf[at + 8..at + 12].try_into().unwrap());
        decode_entry(offset, encoded)
    }

    #[inline]
    fn write_blob<B: BufMut>(&self, buf: &mut B) {
        self.write_to_buf(buf);
    }

    #[inline]
    fn read_blob<B: Buf>(buf: &mut B) -> Self {
        WalPosition::read_from_buf(buf)
    }

    #[inline]
    fn read_blob_exact(row: &[u8]) -> Self {
        WalPosition::from_slice(row)
    }

    #[inline]
    fn fixed_size_row_is_tombstone(row: &[u8]) -> bool {
        u64::from_be_bytes(row[..8].try_into().unwrap()) == Self::INVALID.offset()
    }
}

/// Every method that reads fields of [`IndexWalPosition`] directly, as the
/// native index did before it was generic.
impl TaggedPosition for IndexWalPosition {
    type Position = WalPosition;

    #[inline]
    fn into_update_position(self) -> WalPosition {
        IndexWalPosition::into_update_position(self)
    }

    #[inline]
    fn kind(self) -> IndexEntryKind {
        self.kind
    }

    #[inline]
    fn from_disk(position: WalPosition) -> Self {
        IndexWalPosition::from_disk(position)
    }

    #[inline]
    fn with_kind(self, kind: IndexEntryKind) -> Self {
        IndexWalPosition { kind, ..self }
    }

    #[inline]
    fn is_clean(&self) -> bool {
        IndexWalPosition::is_clean(self)
    }

    #[inline]
    fn is_removed(&self) -> bool {
        IndexWalPosition::is_removed(self)
    }

    #[inline]
    fn as_clean_modified(self) -> Self {
        IndexWalPosition::as_clean_modified(self)
    }

    #[inline]
    fn into_removed(self) -> Self {
        IndexWalPosition::into_removed(self)
    }

    #[inline]
    fn into_wal_position(self) -> WalPosition {
        IndexWalPosition::into_wal_position(self)
    }

    #[inline]
    fn replace_position(&mut self, position: WalPosition) {
        self.replace_wal_position(position);
    }

    #[inline]
    fn newer_than(&self, other: &Self) -> bool {
        IndexWalPosition::newer_than(self, other)
    }

    #[inline]
    fn below(&self, cut: LastProcessed) -> bool {
        cut.is_processed(self)
    }

    #[inline]
    fn search_cmp(&self, other: &Self) -> Ordering {
        self.offset.cmp(&other.offset)
    }

    #[inline]
    fn is_sentinel(&self) -> bool {
        self.offset == WalPosition::INVALID.offset()
    }

    #[inline]
    fn holds_original(&self, old: Option<WalPosition>, frontier: u64) -> bool {
        match old {
            Some(old) => self.offset == old.offset(),
            None => self.offset < frontier,
        }
    }
}
