//! WAL positions and the position and frontier traits the index stack is
//! generic over.
//!
//! [`IndexCut`], [`IndexPosition`] and [`IndexEntryKind`] are `pub` and
//! `#[doc(hidden)]`, not `pub(crate)`: they bound the parameters of types that
//! are publicly reachable (`IndexTable<P>` through `pub mod index` and the
//! `test_utils` re-exports, `SnapshotEntryData<C>` and `LargeTable<P>` through
//! `pub mod large_table`), and a `pub(crate)` bound on a public type is a
//! `private_bounds` error under `-D warnings`. They are not supported API.

use crate::metrics::MetricHistogram;
use bytes::{Buf, BufMut, BytesMut};
use parking_lot::{Mutex, MutexGuard};
use rayon::iter::ParallelIterator;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::ops::{Deref, DerefMut};

pub trait HasOffset {
    fn offset(&self) -> u64;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
pub struct WalPosition {
    pub(super) offset: u64,
    pub(super) len: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
pub struct WalFileId(pub(super) u64);

impl WalFileId {
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn from_u64(id: u64) -> Self {
        Self(id)
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn as_u64(self) -> u64 {
        self.0
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(id: u64) -> Self {
        Self(id)
    }

    /// The number in the file's name.
    pub(crate) fn number(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct MapId(pub(super) u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct LastProcessed(pub(super) u64);

impl WalPosition {
    pub const MAX: WalPosition = WalPosition {
        offset: u64::MAX,
        len: u32::MAX,
    };
    pub const INVALID: WalPosition = Self::MAX;
    pub const LENGTH: usize = 12;
    #[cfg(test)]
    pub const TEST: WalPosition = WalPosition::new(3311, 12);

    // Creates new wal position.
    // This should only be called from wal.rs or from conversion IndexWalPosition<->WalPosition
    pub(crate) const fn new(offset: u64, len: u32) -> Self {
        Self { offset, len }
    }

    pub fn write_to_buf(&self, buf: &mut impl BufMut) {
        buf.put_u64(self.offset);
        buf.put_u32(self.len);
    }

    pub fn to_vec(&self) -> Vec<u8> {
        let mut buf = BytesMut::with_capacity(Self::LENGTH);
        self.write_to_buf(&mut buf);
        buf.into()
    }

    pub fn read_from_buf(buf: &mut impl Buf) -> Self {
        Self::new(buf.get_u64(), buf.get_u32())
    }

    pub fn from_slice(mut slice: &[u8]) -> Self {
        let r = Self::read_from_buf(&mut slice);
        assert_eq!(0, slice.len());
        r
    }

    /// Returns unaligned length of the wal frame.
    /// The length includes frame header but does not account for alignment
    pub fn frame_len(&self) -> usize {
        self.len as usize
    }

    /// Same as frame_len but returns u32
    pub fn frame_len_u32(&self) -> u32 {
        self.len
    }

    /// Returns length of the payload at given wal position, without crc frame header and alignment.
    /// This is the length of the buffer that was passed when WalWriter::write was
    /// called that created this wal position.
    pub fn payload_len(&self) -> usize {
        self.frame_len()
            .checked_sub(crate::crc::CrcFrame::CRC_HEADER_LENGTH)
            .expect("Frame length must be greater or equal to crc header length")
    }

    pub fn valid(self) -> Option<Self> {
        if self == Self::INVALID {
            None
        } else {
            Some(self)
        }
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn is_valid(self) -> bool {
        self != Self::INVALID
    }

    #[allow(dead_code)]
    pub fn test_value(v: u64) -> Self {
        Self::new(v, 0)
    }

    /// Bit reserved at the top of `offset` as the generation flag.
    /// 0 means generation 0 (the normal WAL); 1 means non-G0.
    const GEN_FLAG_BIT: u8 = 63;

    /// Whether an encoded offset has the generation flag bit set — i.e. the
    /// position lives in a non-G0 side WAL, or is the INVALID sentinel
    /// (`u64::MAX`, used on disk for tombstones). Flagged offsets are not
    /// comparable to main-WAL offsets by raw magnitude; see
    /// `IndexWalPosition::newer_than` for the cross-generation recency rule.
    #[inline]
    pub(crate) fn offset_is_flagged(offset: u64) -> bool {
        offset >> Self::GEN_FLAG_BIT != 0
    }

    /// Logical recency of two same-key offsets across WAL generations: an
    /// unflagged (G0) offset postdates any coexisting flagged one — data only
    /// flows down into deeper generations — and within one class raw offset
    /// order is write order. See `IndexWalPosition::newer_than` for the full
    /// rationale.
    #[inline]
    pub(crate) fn offset_newer_than(a: u64, b: u64) -> bool {
        match (Self::offset_is_flagged(a), Self::offset_is_flagged(b)) {
            (false, true) => true,
            (true, false) => false,
            _ => a > b,
        }
    }

    /// Encode a generation-tagged offset.
    ///
    /// `generation == 0` returns `raw_offset` unchanged. For `generation >= 1`
    /// the high bit is set and the next `generation_bits` bits encode
    /// `generation - 1`. `raw_offset` must fit in the remaining bits.
    ///
    /// `generation_bits` is the value returned by `Config::generation_bits()`;
    /// it can be 0 when there is exactly one non-G0 generation.
    pub fn encode_offset(generation: u8, raw_offset: u64, generation_bits: u8) -> u64 {
        if generation == 0 {
            assert_eq!(
                raw_offset >> Self::GEN_FLAG_BIT,
                0,
                "G0 offset {raw_offset} overflows the encoded range"
            );
            return raw_offset;
        }
        let payload_bits = Self::GEN_FLAG_BIT - generation_bits;
        assert_eq!(
            raw_offset >> payload_bits,
            0,
            "non-G0 offset {raw_offset} overflows {payload_bits} payload bits"
        );
        let gen_idx = (generation - 1) as u64;
        if generation_bits > 0 {
            let max_gen = (1u64 << generation_bits) - 1;
            assert!(
                gen_idx <= max_gen,
                "generation {generation} does not fit in {generation_bits} bits"
            );
        } else {
            assert_eq!(
                gen_idx, 0,
                "generation {generation} requires generation_bits > 0"
            );
        }
        (1u64 << Self::GEN_FLAG_BIT) | (gen_idx << payload_bits) | raw_offset
    }

    /// Inverse of `encode_offset`: returns `(generation, raw_offset)`.
    ///
    /// Must not be called on `INVALID`.
    pub fn decode_offset(offset: u64, generation_bits: u8) -> (u8, u64) {
        if offset >> Self::GEN_FLAG_BIT == 0 {
            return (0, offset);
        }
        let payload_bits = Self::GEN_FLAG_BIT - generation_bits;
        let payload_mask = if payload_bits == 64 {
            u64::MAX
        } else {
            (1u64 << payload_bits) - 1
        };
        let gen_idx = if generation_bits == 0 {
            0
        } else {
            (offset >> payload_bits) & ((1u64 << generation_bits) - 1)
        };
        let raw = offset & payload_mask;
        ((gen_idx + 1) as u8, raw)
    }

    /// Build a `WalPosition` from a generation tag, in-generation offset and length.
    pub fn for_generation(generation: u8, raw_offset: u64, len: u32, generation_bits: u8) -> Self {
        Self::new(
            Self::encode_offset(generation, raw_offset, generation_bits),
            len,
        )
    }

    /// Returns the generation tag encoded in this position. `0` is the default
    /// (G0) WAL. Panics if called on `INVALID`.
    pub fn generation(&self, generation_bits: u8) -> u8 {
        assert!(self.is_valid(), "called generation() on INVALID");
        Self::decode_offset(self.offset, generation_bits).0
    }

    /// Returns the in-generation offset (i.e. the offset inside the per-gen WAL).
    /// Panics if called on `INVALID`.
    pub fn raw_offset(&self, generation_bits: u8) -> u64 {
        assert!(self.is_valid(), "called raw_offset() on INVALID");
        Self::decode_offset(self.offset, generation_bits).1
    }
}

impl HasOffset for WalPosition {
    fn offset(&self) -> u64 {
        self.offset
    }
}

impl MapId {
    pub(super) fn new(id: u64) -> Self {
        Self(id)
    }

    pub(super) fn as_u64(self) -> u64 {
        self.0
    }

    pub(super) fn prev_map(self) -> Option<Self> {
        self.0.checked_sub(1).map(MapId)
    }

    pub(super) fn next_map(self) -> Self {
        MapId(self.0 + 1)
    }
}

impl LastProcessed {
    pub(crate) fn new(value: u64) -> Self {
        Self(value)
    }

    #[cfg(test)]
    pub(crate) fn none() -> Self {
        Self(0)
    }

    #[doc(hidden)] // Used by tools/tideconsole for control region inspection
    pub fn as_u64(self) -> u64 {
        self.0
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)] // Used by benches/index_iter_benchmarks to drive as-of lookups
    pub fn from_u64_for_test(value: u64) -> Self {
        Self(value)
    }

    /// Returns whether the position is processed(included in the index).
    ///
    /// Panics if the caller passes an INVALID or non-G0 position. The
    /// `last_processed` watermark lives in the main WAL's address space, so
    /// the comparison is only meaningful when the high gen-flag bit is
    /// clear, and the INVALID sentinel (`u64::MAX`) has no place here. By
    /// the `IndexTable` invariants only entries in `data` reach this
    /// predicate, and `data` holds only genuine main-WAL-offset writes.
    pub(crate) fn is_processed<T: HasOffset>(self, pos: &T) -> bool {
        let off = pos.offset();
        assert_ne!(off, u64::MAX, "is_processed called on INVALID position");
        assert_eq!(
            off >> 63,
            0,
            "is_processed called on non-G0 position (offset 0x{off:x})"
        );
        // Offset is processed if it is below (but not equal) to last_processed position
        // last_processed points to a next allocated position
        off < self.0
    }

    #[cfg(test)]
    pub(crate) fn new_test(value: u64) -> Self {
        Self(value)
    }
}

/// How replay drops entries below a cell's stored frontier.
#[doc(hidden)]
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum ReplayCoveredFilter {
    /// Native: only key spaces with promoted records and cells with levels.
    PromotedWithLevels,
    /// A version-carrying position: cells with levels.
    NonEmpty,
}

/// Kind of an index entry. Persisted in the native flat/blob row as two bits
/// of the length word (`to_u8`); the hybrid row packs it the same way into its
/// operation-index word.
#[derive(Copy, Clone, Eq, PartialEq, Debug, PartialOrd, Ord, Hash)]
#[doc(hidden)]
pub enum IndexEntryKind {
    Clean,
    Modified,
    Removed,
}

impl IndexEntryKind {
    pub(crate) fn to_u8(self) -> u8 {
        match self {
            IndexEntryKind::Clean => 0,
            IndexEntryKind::Modified => 1,
            IndexEntryKind::Removed => 2,
        }
    }

    pub(crate) fn from_u8(b: u8) -> Self {
        match b {
            1 => IndexEntryKind::Modified,
            2 => IndexEntryKind::Removed,
            _ => IndexEntryKind::Clean,
        }
    }
}

/// An exclusive index frontier: every position strictly below it is processed
/// (present in the index). Natively it is a value-WAL byte offset; a multi-owner
/// index uses a batch version.
#[doc(hidden)]
pub trait IndexCut:
    Copy + Eq + Ord + std::fmt::Debug + Serialize + DeserializeOwned + Send + Sync + 'static
{
    /// The frontier before any write (`LastProcessed(0)`).
    const NONE: Self;
    /// Control-region payload version this instantiation writes and accepts.
    /// A reader refuses any other version instead of reinterpreting the payload.
    const CONTROL_REGION_VERSION: u32;

    /// Distance used by metrics that compare two frontiers.
    fn saturating_lag(self, later: Self) -> u64;

    /// Byte position this frontier maps to for the native byte-cadence
    /// thresholds (`snapshot_written_bytes`, `snapshot_unload_threshold`).
    /// A version-based instantiation keeps its byte counter separately and may
    /// return 0 here.
    fn byte_position(self) -> u64;

    /// Inverse of [`Self::byte_position`] for the legacy control-region
    /// layouts (V1/V2), which store the frontier as a bare `u64` byte offset.
    /// `None` when this instantiation's frontier is not a byte offset: such a
    /// build refuses a legacy file with `CONTROL_REGION_VERSION_MISMATCH`
    /// instead of reinterpreting it.
    fn from_byte_position(bytes: u64) -> Option<Self> {
        let _ = bytes;
        None
    }
}

/// A position stored in the cell index. Native instantiates it with
/// [`WalPosition`] (12 B); the distributed hybrid uses a version-carrying
/// position.
///
/// `Tagged` is the kind-bearing form the index actually stores (native:
/// `IndexWalPosition`, 16 B). Keeping it an associated type rather than a
/// `{pos, kind}` wrapper preserves the native in-memory layout, which the
/// codegen and bench gates pin.
/// The row-mutex implementation a position type's tables use. Native
/// `WalPosition` uses the plain upstream `ShardedMutex`; a version-carrying
/// position uses the evidence-instrumented equivalent.
#[doc(hidden)]
pub trait RowMutex<V: Send>: Sized {
    type Guard<'a>: Deref<Target = V> + DerefMut
    where
        Self: 'a,
        V: 'a;

    fn from_parallel_iterator(v: impl ParallelIterator<Item = V>) -> Self
    where
        V: Send;

    fn lock<'a>(&'a self, n: usize, metric: &MetricHistogram) -> Self::Guard<'a>;

    fn mutexes(&self) -> &[Mutex<V>];
}

impl<V: Send> RowMutex<V> for crate::primitives::sharded_mutex::ShardedMutex<V> {
    type Guard<'a>
        = MutexGuard<'a, V>
    where
        Self: 'a,
        V: 'a;

    fn from_parallel_iterator(v: impl ParallelIterator<Item = V>) -> Self
    where
        V: Send,
    {
        crate::primitives::sharded_mutex::ShardedMutex::from_parallel_iterator(v)
    }

    fn lock<'a>(&'a self, n: usize, metric: &MetricHistogram) -> Self::Guard<'a> {
        crate::primitives::sharded_mutex::ShardedMutex::lock(self, n, metric)
    }

    fn mutexes(&self) -> &[Mutex<V>] {
        crate::primitives::sharded_mutex::ShardedMutex::mutexes(self)
    }
}

#[cfg(feature = "experimental-distributed")]
impl<V: Send> RowMutex<V> for crate::lock_metrics::EvidenceShardedMutex<V> {
    type Guard<'a>
        = crate::lock_metrics::EvidenceShardGuard<'a, V>
    where
        Self: 'a,
        V: 'a;

    fn from_parallel_iterator(v: impl ParallelIterator<Item = V>) -> Self
    where
        V: Send,
    {
        crate::lock_metrics::EvidenceShardedMutex::from_parallel_iterator(v)
    }

    fn lock<'a>(&'a self, n: usize, metric: &MetricHistogram) -> Self::Guard<'a> {
        crate::lock_metrics::EvidenceShardedMutex::lock(self, n, metric)
    }

    fn mutexes(&self) -> &[Mutex<V>] {
        crate::lock_metrics::EvidenceShardedMutex::mutexes(self)
    }
}

#[doc(hidden)]
/// Per-cell state that only a position with a separate byte cadence needs.
/// Native positions use [`NativeEntryExtra`], a zero-sized type; the compiler
/// removes its storage and methods from the native entry layout.
pub trait EntryExtra<C: IndexCut>: Default + Clone + Send + Sync {
    /// The highest version a relocation re-pointed or dropped in the cell that
    /// no blob holds yet, or [`IndexCut::NONE`].
    #[cfg_attr(
        not(feature = "experimental-distributed"),
        allow(dead_code, reason = "only distributed relocation marks cells")
    )]
    fn unflushed_repoint(&self) -> C;
    fn set_unflushed_repoint(&mut self, through: C);
    fn flushed_at(&self) -> u64;
    fn set_flushed_at(&mut self, bytes: u64);
    fn pending_flushed_at(&self) -> Option<u64>;
    fn set_pending_flushed_at(&mut self, bytes: Option<u64>);
    fn value_cache_bytes(&self) -> usize;
    fn set_value_cache_bytes(&mut self, bytes: usize);
}

/// Zero-sized entry extra for a position whose cut carries its byte cadence.
#[derive(Clone, Copy, Debug, Default)]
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
    #[inline]
    fn value_cache_bytes(&self) -> usize {
        0
    }
    #[inline]
    fn set_value_cache_bytes(&mut self, _bytes: usize) {}
}

/// Entry extra that stores the value-byte cadence and cache byte count
/// separately from a cut that has no byte meaning, and the unflushed
/// relocation re-point.
#[cfg(any(test, feature = "experimental-distributed"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CadenceEntryExtra<C: IndexCut = LastProcessed> {
    flushed_at: u64,
    pending_flushed_at: Option<u64>,
    value_cache_bytes: usize,
    unflushed_repoint: C,
}

#[cfg(any(test, feature = "experimental-distributed"))]
impl<C: IndexCut> Default for CadenceEntryExtra<C> {
    fn default() -> Self {
        Self {
            flushed_at: 0,
            pending_flushed_at: None,
            value_cache_bytes: 0,
            unflushed_repoint: C::NONE,
        }
    }
}

#[cfg(any(test, feature = "experimental-distributed"))]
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
    #[inline]
    fn value_cache_bytes(&self) -> usize {
        self.value_cache_bytes
    }
    #[inline]
    fn set_value_cache_bytes(&mut self, bytes: usize) {
        self.value_cache_bytes = bytes;
    }
}

pub trait IndexPosition:
    Copy + Eq + Ord + std::hash::Hash + std::fmt::Debug + Send + Sync + 'static
{
    type Cut: IndexCut;
    type Tagged: Copy + Eq + Ord + std::hash::Hash + std::fmt::Debug + Send + Sync + 'static;
    type Rows<V: Send>: RowMutex<V> + Send + Sync;
    /// Per-cell state beyond the upstream entry fields.
    type Extra: EntryExtra<Self::Cut>;
    /// The request-time cut a flush command carries. Native uses `()`, so the
    /// command keeps upstream's fields and reads the live frontier at execution.
    type RequestCut: Copy + Send + Sync;

    /// True only when the cut has no byte meaning and the entry carries its
    /// value-byte cadence in `Extra`. False for native so every const branch
    /// below is removed by monomorphization.
    const SEPARATE_CADENCE: bool = false;

    /// Whether a write drops the key's versions that a newer version below the
    /// loader's `last_processed` supersedes
    /// ([`crate::index::index_table::IndexTable::insert_settled`]). Native keeps
    /// every version until a flush or a flat promotion, as measured; its write
    /// paths already pass the frontier, so this constant is the one place to
    /// switch it on there, after a review of native's flush and relocation
    /// reads for it.
    const DROP_SUPERSEDED: bool = false;

    fn request_cut(cut: Self::Cut) -> Self::RequestCut;

    #[inline]
    fn unpack_request_cut(cut: Self::RequestCut) -> Self::Cut {
        let _ = cut;
        Self::Cut::NONE
    }

    /// Cut stored for a first write to an empty cell, bounded by the tracker
    /// frontier. Native overrides this with upstream's `min(write, bound)`.
    #[inline]
    fn native_mark_cut(write: Self::Cut, bound: LastProcessed) -> Self::Cut {
        let _ = bound;
        write
    }

    /// Bytes this position contributes to one flat/blob row.
    const LENGTH: usize;
    /// Sentinel for "no value" (a tombstone's position on disk).
    const INVALID: Self;

    fn is_valid(self) -> bool;
    /// Exclusive cut at this position.
    fn frontier(self) -> Self::Cut;
    /// True if this position is processed relative to `cut`.
    fn below(self, cut: Self::Cut) -> bool;
    /// Strict order of two positions in write order. Native compares the WAL
    /// offset alone (unchanged from the pre-generic asserts).
    fn precedes(self, other: Self) -> bool;

    /// Logical recency: true if `self` is newer than `other` for the same key.
    /// Native: a main-WAL (G0) offset postdates a generation-flagged one, and
    /// within one class raw offset order is write order.
    #[inline]
    fn newer_than(self, other: Self) -> bool {
        other.precedes(self)
    }

    /// Whether this position is generation-flagged, so raw magnitude does not
    /// order it against a main-WAL (G0) offset. Native tests the top bit.
    #[inline]
    fn is_flagged(self) -> bool {
        false
    }

    /// Whether a flush must filter with the frontier captured at request time
    /// (`FlushKind::Flush::cut`) because the loader frontier can fall while
    /// the flush is queued. Native's frontier only grows, so it reads the
    /// live frontier at execution exactly as upstream does.
    const REQUEST_CUT: bool = false;

    /// Whether fixed-key flat binary search compares key bytes only instead
    /// of decoding the position at every probe. Native `WalPosition` runs
    /// upstream's per-probe `flat_entry_at` loop; a version-carrying position
    /// keeps the key-only search.
    const KEY_ONLY_FLAT_SEARCH: bool = false;

    /// Which replayed entries below a cell's stored frontier the replay
    /// filter drops. Native takes upstream's guard; a version-carrying
    /// position filters non-empty cells.
    const REPLAY_COVERED_FILTER: ReplayCoveredFilter = ReplayCoveredFilter::PromotedWithLevels;

    /// True if this position is at or above `cut` for retention. Native
    /// compares the raw offset so flagged entries pass through; a version
    /// position negates `below`.
    #[inline]
    fn at_or_above_cut(self, cut: Self::Cut) -> bool {
        !self.below(cut)
    }

    /// Relocation compare-and-set predicate on a tagged entry. `old` is the
    /// exact original position of a side-WAL copy; `None` identifies a
    /// main-WAL copy by the relocation frontier `cut`.
    #[inline]
    fn relocation_holds(tagged: Self::Tagged, old: Option<Self>, cut: Self::Cut) -> bool {
        match old {
            Some(old) => Self::tagged_position(tagged) == old,
            None => Self::tagged_position(tagged).below(cut),
        }
    }

    /// A tombstone at this entry's stored position, keeping its offset and
    /// length (upstream `IndexWalPosition::into_removed`).
    #[inline]
    fn tagged_into_removed(tagged: Self::Tagged) -> Self::Tagged {
        Self::with_kind(tagged, IndexEntryKind::Removed)
    }

    fn tag(self, kind: IndexEntryKind) -> Self::Tagged;
    fn untag(tagged: Self::Tagged) -> (Self, IndexEntryKind);

    /// Descending recency order used to deduplicate replay entries of one key.
    /// Native compares the WAL offset only, matching upstream; the generic
    /// default compares the position value.
    #[inline]
    fn replay_order_newest_first(a: Self::Tagged, b: Self::Tagged) -> std::cmp::Ordering {
        Self::tagged_position(b).cmp(&Self::tagged_position(a))
    }

    /// Build the tagged entry for a position read from an index blob: the
    /// invalid sentinel is the on-disk tombstone marker, everything else is a
    /// clean entry.
    fn from_disk_position(position: Self) -> Self::Tagged {
        if position.is_valid() {
            Self::tag(position, IndexEntryKind::Clean)
        } else {
            Self::tag(position, IndexEntryKind::Removed)
        }
    }

    /// Write this position's flat row (`LENGTH` bytes), kind included.
    /// In-memory flat buffer only: an on-disk tombstone row is not a flat row.
    fn write_flat<B: BufMut>(&self, kind: u8, buf: &mut B);
    /// Read this position's flat row (`LENGTH` bytes).
    fn read_flat<B: Buf>(buf: &mut B) -> (Self, u8);
    /// Decode the flat row at `buf[at..at + LENGTH]` straight into its tagged
    /// entry. Native overrides this with the pre-generic field-by-field decode
    /// (same slice expressions, so the hot index lookups keep their bounds
    /// checks); the default goes through [`Self::read_flat`] and [`Self::tag`].
    #[inline]
    fn read_flat_tagged_at(buf: &[u8], at: usize) -> Self::Tagged {
        let mut row = &buf[at..at + Self::LENGTH];
        let (position, kind) = Self::read_flat(&mut row);
        debug_assert!(row.is_empty(), "flat row shorter than P::LENGTH");
        Self::tag(position, IndexEntryKind::from_u8(kind))
    }

    /// Write this position's on-disk index-blob row (`LENGTH` bytes).
    /// Distinct from [`Self::write_flat`]: native tombstone rows are written
    /// verbatim (`len = u32::MAX`), not normalised to the flat encoding.
    fn write_blob<B: BufMut>(&self, buf: &mut B);
    /// Read this position's on-disk index-blob row (`LENGTH` bytes).
    fn read_blob<B: Buf>(buf: &mut B) -> Self;
    /// Read exactly one blob row from `row` (`row.len() == LENGTH`). Native
    /// overrides this with `WalPosition::from_slice`, the pre-generic call.
    #[inline]
    fn read_blob_exact(row: &[u8]) -> Self {
        let mut row = row;
        let position = Self::read_blob(&mut row);
        assert!(row.is_empty(), "blob row longer than P::LENGTH");
        position
    }

    /// Whether one fixed-size on-disk index-blob row is a tombstone.
    /// Native checks only the offset sentinel, as upstream does; a
    /// version-carrying position decodes its full sentinel.
    #[inline]
    fn fixed_size_row_is_tombstone(row: &[u8]) -> bool {
        !Self::read_blob_exact(row).is_valid()
    }

    /// Compare two tagged entries in the sorted overlay search order.
    /// Native compares the WAL offset alone, as upstream does.
    #[inline]
    fn tagged_search_cmp(a: Self::Tagged, b: Self::Tagged) -> std::cmp::Ordering {
        Self::tagged_position(a).cmp(&Self::tagged_position(b))
    }

    #[inline]
    fn kind(tagged: Self::Tagged) -> IndexEntryKind {
        Self::untag(tagged).1
    }

    #[inline]
    fn tagged_position(tagged: Self::Tagged) -> Self {
        Self::untag(tagged).0
    }

    #[inline]
    fn with_kind(tagged: Self::Tagged, kind: IndexEntryKind) -> Self::Tagged {
        Self::tag(Self::tagged_position(tagged), kind)
    }

    #[inline]
    fn tagged_is_removed(tagged: Self::Tagged) -> bool {
        matches!(Self::kind(tagged), IndexEntryKind::Removed)
    }

    #[inline]
    fn tagged_is_clean(tagged: Self::Tagged) -> bool {
        matches!(Self::kind(tagged), IndexEntryKind::Clean)
    }

    /// The value position a reader fetches for this entry: a tombstone has no
    /// value, so it collapses to [`Self::INVALID`].
    #[inline]
    fn tagged_into_position(tagged: Self::Tagged) -> Self {
        match Self::kind(tagged) {
            IndexEntryKind::Removed => Self::INVALID,
            IndexEntryKind::Clean | IndexEntryKind::Modified => Self::tagged_position(tagged),
        }
    }

    /// The position of the write itself, valid for tombstones too.
    #[inline]
    fn tagged_update_position(tagged: Self::Tagged) -> Self {
        Self::tagged_position(tagged)
    }

    #[inline]
    fn tagged_as_clean_modified(tagged: Self::Tagged) -> Self::Tagged {
        match Self::kind(tagged) {
            IndexEntryKind::Clean | IndexEntryKind::Modified => {
                Self::with_kind(tagged, IndexEntryKind::Clean)
            }
            IndexEntryKind::Removed => {
                panic!("Can't call as_clean_modified on IndexEntryKind::Removed")
            }
        }
    }

    /// True when `a` and `b` are the same physical index entry: same ordering
    /// position *and* same stored address and kind. `==` on the tagged type is
    /// the ordering equality (a version-carrying position orders by version
    /// alone), so it cannot tell a relocation re-point from "unchanged".
    /// Native: the derived `==` already compares every stored field.
    #[inline]
    fn tagged_same_physical(a: Self::Tagged, b: Self::Tagged) -> bool {
        a == b
    }

    /// True when the tagged entry's position is the on-disk tombstone sentinel.
    ///
    /// A tombstone a flush wrote at its own position carries a genuine offset
    /// and is not a sentinel; a disk-derived tombstone decodes to the sentinel
    /// with a rewritten length word, so comparing against [`Self::INVALID`]
    /// field-wise would not recognise it.
    #[inline]
    fn tagged_is_sentinel(tagged: Self::Tagged) -> bool {
        Self::tagged_position(tagged)
            == Self::tagged_position(Self::from_disk_position(Self::INVALID))
    }

    /// The frontier a cell stores when a flush it requested commits at `new`
    /// while the cell currently stores `old` (see `commit_flushed_cut`).
    ///
    /// Native: `new`, a plain store, exactly as before the position type was
    /// generic. That includes an `Empty` cell anchored at its first write `P`
    /// by `mark_dirty` and then committed by a flush requested at
    /// `new <= P` (an older write was still in flight): the cell stores the
    /// more conservative `new`.
    ///
    /// A version-carrying position whose loader frontier can fall (a latch
    /// pins it below an earlier commit) overrides this with `max(old, new)`,
    /// so a transient low commit never drags a cell's frontier, and with it
    /// the snapshot's `replay_from`, back below what is already stored.
    #[inline]
    fn committed_cut(old: Self::Cut, new: Self::Cut) -> Self::Cut {
        let _ = old;
        new
    }

    /// The frontier an `Empty` cell is anchored at by its first write `first`
    /// (`mark_dirty`). `bound` yields the loader's insertion bound
    /// (`Loader::insert_anchor_bound`): a cut below which every write is already
    /// in the index.
    ///
    /// Keeps the invariant I(cell): `cell.last_processed` is at or below the
    /// version of every overlay entry the cell's blobs do not cover.
    ///
    /// Every instantiation takes that minimum. Native passes the tracker's
    /// externally observed frontier, so a cell a batch anchored above a lower
    /// op of the same batch is pulled back down (a batch drops its guards at
    /// commit, before its ops are applied). A version-carrying engine passes
    /// its contiguous index-applied cut for the same reason: a lower version
    /// can follow a higher one into the same cell in durable-arrival order.
    /// `bound` must be read before the insert, under the row lock; both bounds
    /// are monotone, so a later read could exceed an in-flight lower write.
    #[inline]
    fn anchor_cut(first: Self, bound: impl FnOnce() -> Self::Cut) -> Self::Cut {
        let frontier = first.frontier();
        std::cmp::min(frontier, bound())
    }
}

impl IndexCut for LastProcessed {
    const NONE: Self = LastProcessed(0);
    const CONTROL_REGION_VERSION: u32 = 3;

    fn saturating_lag(self, later: Self) -> u64 {
        later.0.saturating_sub(self.0)
    }

    fn byte_position(self) -> u64 {
        self.0
    }

    fn from_byte_position(bytes: u64) -> Option<Self> {
        Some(LastProcessed(bytes))
    }
}

impl IndexPosition for WalPosition {
    type Cut = LastProcessed;
    type Tagged = super::super::index::index_table::TaggedWalPosition;
    type Rows<V: Send> = crate::primitives::sharded_mutex::ShardedMutex<V>;
    type Extra = NativeEntryExtra;
    type RequestCut = ();

    #[inline]
    fn request_cut(_cut: Self::Cut) -> Self::RequestCut {}

    #[inline]
    fn native_mark_cut(write: LastProcessed, bound: LastProcessed) -> Self::Cut {
        std::cmp::min(write, bound)
    }

    const LENGTH: usize = WalPosition::LENGTH;
    const INVALID: Self = WalPosition::INVALID;

    #[inline]
    fn is_valid(self) -> bool {
        self != Self::INVALID
    }

    #[inline]
    fn frontier(self) -> Self::Cut {
        LastProcessed::new(self.offset)
    }

    #[inline]
    fn below(self, cut: Self::Cut) -> bool {
        // Native "processed" and "below the frontier" are the same
        // offset-only comparison.
        cut.is_processed(&self)
    }

    #[inline]
    fn precedes(self, other: Self) -> bool {
        self.offset < other.offset
    }

    #[inline]
    fn newer_than(self, other: Self) -> bool {
        WalPosition::offset_newer_than(self.offset, other.offset)
    }

    #[inline]
    fn is_flagged(self) -> bool {
        WalPosition::offset_is_flagged(self.offset)
    }

    #[inline]
    fn at_or_above_cut(self, cut: Self::Cut) -> bool {
        self.offset >= cut.as_u64()
    }

    #[inline]
    fn relocation_holds(tagged: Self::Tagged, old: Option<Self>, cut: Self::Cut) -> bool {
        match old {
            Some(old) => tagged.offset() == old.offset(),
            None => tagged.offset() < cut.as_u64(),
        }
    }

    #[inline]
    fn tagged_into_removed(tagged: Self::Tagged) -> Self::Tagged {
        tagged.into_removed()
    }

    #[inline]
    fn tag(self, kind: IndexEntryKind) -> Self::Tagged {
        super::super::index::index_table::TaggedWalPosition::from_parts(self.offset, self.len, kind)
    }

    /// Native normalization: the on-disk tombstone sentinel is
    /// `WalPosition::INVALID` with `len = u32::MAX`, which must be stored as
    /// `len = 0` so the flat `[MAX][0x8000_0000]` row stays decodable and
    /// byte-identical to the pre-generic format.
    #[inline]
    fn from_disk_position(position: Self) -> Self::Tagged {
        super::super::index::index_table::TaggedWalPosition::from_disk(position)
    }

    #[inline]
    fn untag(tagged: Self::Tagged) -> (Self, IndexEntryKind) {
        // The raw position of the write, valid for tombstones too: using the
        // reader-facing position would collapse a Removed entry to INVALID and
        // break ordering comparisons against it.
        (tagged.into_update_position(), tagged.kind())
    }

    #[inline]
    fn replay_order_newest_first(a: Self::Tagged, b: Self::Tagged) -> std::cmp::Ordering {
        b.offset().cmp(&a.offset())
    }

    // The accessors below are the pre-generic inherent methods, forwarded
    // verbatim: the trait defaults route through `untag` and re-derive the
    // same fields, which is equivalent but was measured to change register
    // allocation in the hot index lookups.
    #[inline]
    fn kind(tagged: Self::Tagged) -> IndexEntryKind {
        tagged.kind()
    }

    #[inline]
    fn with_kind(tagged: Self::Tagged, kind: IndexEntryKind) -> Self::Tagged {
        tagged.with_kind(kind)
    }

    #[inline]
    fn tagged_position(tagged: Self::Tagged) -> Self {
        tagged.into_update_position()
    }

    #[inline]
    fn tagged_is_removed(tagged: Self::Tagged) -> bool {
        tagged.is_removed()
    }

    #[inline]
    fn tagged_is_clean(tagged: Self::Tagged) -> bool {
        tagged.is_clean()
    }

    #[inline]
    fn tagged_into_position(tagged: Self::Tagged) -> Self {
        tagged.into_wal_position()
    }

    #[inline]
    fn tagged_update_position(tagged: Self::Tagged) -> Self {
        tagged.into_update_position()
    }

    #[inline]
    fn tagged_as_clean_modified(tagged: Self::Tagged) -> Self::Tagged {
        tagged.as_clean_modified()
    }

    #[inline]
    fn write_flat<B: BufMut>(&self, kind: u8, buf: &mut B) {
        // The kind shares the length word, so a flat (in-memory) row requires
        // len < 2^30. The only rows that exceed it are on-disk tombstone
        // sentinels (`len = u32::MAX`), which are written verbatim and decoded
        // by offset, exactly as before.
        // Release-mode assert, as in the pre-generic flat codec: an oversized
        // length would silently corrupt the kind bits.
        assert!(self.len < (1 << 30), "flat row length must fit in 30 bits");
        buf.put_u64(self.offset);
        buf.put_u32(self.len | ((kind as u32) << 30));
    }

    #[inline]
    fn read_flat<B: Buf>(buf: &mut B) -> (Self, u8) {
        let offset = buf.get_u64();
        let encoded = buf.get_u32();
        (
            WalPosition::new(offset, encoded & 0x3FFF_FFFF),
            (encoded >> 30) as u8,
        )
    }

    /// The pre-generic flat row decode: the same two big-endian reads over the
    /// same slice expressions, and the arithmetic of the former
    /// `decode_kind_from_len`. Measured against base (objdump), this keeps the
    /// hot index lookups' operations and bounds checks unchanged.
    #[inline]
    fn read_flat_tagged_at(buf: &[u8], at: usize) -> Self::Tagged {
        let offset = u64::from_be_bytes(buf[at..at + 8].try_into().unwrap());
        let encoded = u32::from_be_bytes(buf[at + 8..at + 12].try_into().unwrap());
        if offset == WalPosition::INVALID.offset() {
            // No record lives at the tombstone sentinel offset, so an entry
            // there decodes as a tombstone whatever kind and length it
            // carries (upstream `flat::decode_entry`).
            return super::super::index::index_table::TaggedWalPosition::from_parts(
                offset,
                0,
                IndexEntryKind::Removed,
            );
        }
        super::super::index::index_table::TaggedWalPosition::from_parts(
            offset,
            encoded & 0x3FFF_FFFF,
            IndexEntryKind::from_u8((encoded >> 30) as u8),
        )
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
        let offset = u64::from_be_bytes(row[..8].try_into().unwrap());
        offset == Self::INVALID.offset()
    }

    #[inline]
    fn tagged_search_cmp(a: Self::Tagged, b: Self::Tagged) -> std::cmp::Ordering {
        a.offset().cmp(&b.offset())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;

    #[test]
    fn test_position() {
        let mut buf = BytesMut::new();
        WalPosition::TEST.write_to_buf(&mut buf);
        let bytes: bytes::Bytes = buf.into();
        let mut buf = bytes.as_ref();
        let position = WalPosition::read_from_buf(&mut buf);
        assert_eq!(position, WalPosition::TEST);
    }

    #[test]
    fn test_generation_encoding_g0_passthrough() {
        // G0 must be a no-op for any generation_bits.
        for gen_bits in 0..=4u8 {
            let enc = WalPosition::encode_offset(0, 12345, gen_bits);
            assert_eq!(enc, 12345);
            assert_eq!(WalPosition::decode_offset(enc, gen_bits), (0, 12345));
        }
    }

    #[test]
    fn test_generation_encoding_single_non_g0() {
        // Two generations total -> only G1 exists in non-G0 space, no bits needed.
        let gen_bits = 0;
        let enc = WalPosition::encode_offset(1, 999, gen_bits);
        assert_eq!(WalPosition::decode_offset(enc, gen_bits), (1, 999));
        // Top bit must be set.
        assert_ne!(enc >> 63, 0);
    }

    #[test]
    fn test_generation_encoding_multiple_non_g0() {
        // 4 generations: G1..G3 need 2 bits.
        let gen_bits = 2;
        for g in 1u8..=3 {
            for raw in [0u64, 1, 1024, (1u64 << 50) - 1] {
                let enc = WalPosition::encode_offset(g, raw, gen_bits);
                let (decoded_gen, decoded_raw) = WalPosition::decode_offset(enc, gen_bits);
                assert_eq!((decoded_gen, decoded_raw), (g, raw));
            }
        }
    }

    #[test]
    fn test_generation_round_trip_via_wal_position() {
        let gen_bits = 1;
        let p = WalPosition::for_generation(2, 42, 16, gen_bits);
        assert_eq!(p.generation(gen_bits), 2);
        assert_eq!(p.raw_offset(gen_bits), 42);
        assert_eq!(p.frame_len(), 16);
    }

    #[test]
    fn test_offset_newer_than() {
        let flagged = |x: u64| (1u64 << 63) | x;
        // Same class: raw offset order, strict.
        assert!(WalPosition::offset_newer_than(2, 1));
        assert!(!WalPosition::offset_newer_than(1, 2));
        assert!(!WalPosition::offset_newer_than(1, 1));
        assert!(WalPosition::offset_newer_than(flagged(2), flagged(1)));
        // Cross class: a G0 offset postdates any flagged one regardless of
        // magnitude.
        assert!(WalPosition::offset_newer_than(1, flagged(50)));
        assert!(!WalPosition::offset_newer_than(flagged(50), 1));
        // The INVALID sentinel (u64::MAX) is flagged: a live G0 write
        // postdates a disk tombstone.
        assert!(WalPosition::offset_newer_than(1, u64::MAX));
        assert!(!WalPosition::offset_newer_than(u64::MAX, 1));
    }
}
