//! Version-carrying index positions for the hybrid coordinator index.
//!
//! Native Tidehunter indexes a single local WAL offset
//! ([`crate::wal::position::WalPosition`]). The hybrid coordinator indexes
//! values that live in several independent owner WALs, so an index entry must
//! carry the write's logical version and the physical location of the value
//! member. [`VersionPosition`] is that entry; [`BatchVersion`] is its cut.
//!
//! Ordering is over the logical identity `(batch, operation_index)` only
//! (plan invariant I1/I4b): the physical address is payload, so a relocation
//! that re-points an entry, or an owner compaction that repacks members into
//! different frames, cannot change which write wins. Two positions that differ
//! only in their address or payload CRC compare equal and hash equal; the
//! compare-and-set that installs a relocation therefore keeps the first
//! winner.
//!
//! The encoded (flat-row) layout is exactly [`VersionPosition::LENGTH`] = 28
//! bytes:
//!
//! ```text
//! [packed: location_id:19 | offset:45 : u64]                 8 B
//! [len:30 | kind:2 : u32]                                    4 B
//! [epoch: u32]                                               4 B
//! [sequence: u40]                                            5 B
//! [operation_index:20 (4 spare bits) : 3 bytes]              3 B
//! [payload_crc: u32]                                         4 B
//! ```
//!
//! The location ID names an owner stream in the frozen V5 location table; the
//! offset is the member frame's byte offset in that stream. The three field
//! caps (epoch u32, sequence u40, operation u20) are enforced fail-closed at
//! every producer and rejected on decode. The in-memory position is 32 B
//! (sequence stays u64 in memory); the tagged form is 40 B.

use super::location::{LocationTable, MAX_LOCATION_ID, MAX_OFFSET};
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::{
    BatchVersion, MutationVersion, OwnerPosition, PhysicalValueAddress, RecordDescriptor,
};
use crate::wal::position::{IndexCut, IndexEntryKind, IndexPosition};
use bytes::{Buf, BufMut};
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

/// Bits reserved for the entry kind in the length word.
const KIND_SHIFT: u32 = 30;
/// Mask of the length in the length word.
const LEN_MASK: u32 = (1 << KIND_SHIFT) - 1;
/// Largest valid encoded length (30 bits).
const MAX_LEN: u32 = LEN_MASK;
/// Largest valid epoch (u32).
const MAX_EPOCH: u64 = u32::MAX as u64;
/// Largest valid sequence (40 bits).
const MAX_SEQUENCE: u64 = (1u64 << 40) - 1;
/// Largest valid operation index (20 bits; the top 4 bits of the 3-byte field
/// are spare and must be zero).
const MAX_OPERATION_INDEX: u32 = (1u32 << 20) - 1;

// CRCs are stored next to the identity but are not part of it.

/// A value position in the hybrid index: logical version plus member address.
///
/// `payload_crc` is the CRC-32 of the member payload after its native 8-byte
/// frame header. It is carried in the index so a replayed or relocated entry
/// can be checked against the member it names without re-deriving the batch.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct VersionPosition {
    /// `location_id:19 | offset:45`.
    packed: u64,
    /// Member frame length in bytes (30 bits in the encoded row).
    len: u32,
    /// Logical batch epoch (fencing generation), capped at u32.
    epoch: u32,
    /// Logical batch sequence, capped at 40 bits.
    sequence: u64,
    /// The member's logical index inside its batch; orders repeated keys.
    operation_index: u32,
    /// CRC-32 of the member payload (after the native frame header).
    ///
    /// `0` marks a non-member cutoff (`batch_start`) or the flusher's
    /// placeholder (`tombstone`); a stored member's CRC is always compared,
    /// never used as a marker, so a member whose real CRC is 0 is still valid.
    payload_crc: u32,
}

impl VersionPosition {
    /// Packs `(location_id, offset)` into one u64. Fails closed on either cap.
    #[inline]
    fn pack(location_id: u32, offset: u64) -> Result<u64, LocalDbError> {
        if location_id > MAX_LOCATION_ID {
            return Err(LocalDbError::new(format!(
                "location id {location_id} exceeds the 19-bit position cap"
            )));
        }
        if offset > MAX_OFFSET {
            return Err(LocalDbError::new(format!(
                "member offset {offset} exceeds the 45-bit position cap"
            )));
        }
        Ok((u64::from(location_id) << 45) | offset)
    }

    /// The owner stream location ID.
    #[inline]
    pub fn location_id(&self) -> u32 {
        (self.packed >> 45) as u32
    }

    /// The member frame's byte offset in its owner stream.
    #[inline]
    pub fn offset(&self) -> u64 {
        self.packed & MAX_OFFSET
    }

    /// The member frame length.
    #[cfg(test)]
    pub(crate) fn len(&self) -> u32 {
        self.len
    }

    /// The logical batch epoch (fencing generation).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn epoch(&self) -> u32 {
        self.epoch
    }

    /// The logical batch sequence.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// The member's logical index inside its batch.
    #[inline]
    pub fn operation_index(&self) -> u32 {
        self.operation_index
    }

    /// CRC-32 of the member payload.
    #[inline]
    pub fn payload_crc(&self) -> u32 {
        self.payload_crc
    }

    /// The logical batch version.
    #[inline]
    pub const fn batch(&self) -> BatchVersion {
        BatchVersion {
            epoch: self.epoch as u64,
            sequence: self.sequence,
        }
    }

    /// Resolves the location ID to its owner lane and full owner address with
    /// one array load of the frozen location table.
    #[inline]
    pub fn resolve(
        &self,
        locations: &LocationTable,
    ) -> Result<(usize, PhysicalValueAddress), LocalDbError> {
        let entry = locations.resolve(self.location_id()).ok_or_else(|| {
            LocalDbError::new(format!(
                "position names location {} outside the {} entry table",
                self.location_id(),
                locations.len()
            ))
        })?;
        Ok((
            entry.owner_slot as usize,
            PhysicalValueAddress {
                partition: entry.partition,
                segment_generation: entry.generation,
                offset: self.offset(),
                len: self.len,
            },
        ))
    }

    /// Resolves the location ID to the full owner address. One array load.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn resolve_address(
        &self,
        locations: &LocationTable,
    ) -> Result<PhysicalValueAddress, LocalDbError> {
        self.resolve(locations).map(|(_, address)| address)
    }

    /// Builds a position from already-validated parts, enforcing every cap.
    pub fn from_parts(
        batch: BatchVersion,
        location_id: u32,
        offset: u64,
        len: u32,
        operation_index: u32,
        payload_crc: u32,
    ) -> Result<Self, LocalDbError> {
        if batch.epoch > MAX_EPOCH {
            return Err(LocalDbError::new(format!(
                "batch epoch {} exceeds the u32 position cap",
                batch.epoch
            )));
        }
        if batch.sequence > MAX_SEQUENCE {
            return Err(LocalDbError::new(format!(
                "batch sequence {} exceeds the 40-bit position cap",
                batch.sequence
            )));
        }
        if operation_index > MAX_OPERATION_INDEX {
            return Err(LocalDbError::new(format!(
                "operation index {operation_index} exceeds the 20-bit position cap"
            )));
        }
        if len > MAX_LEN {
            return Err(LocalDbError::new(format!(
                "member length {len} exceeds the 30-bit position cap"
            )));
        }
        let packed = Self::pack(location_id, offset)?;
        Ok(Self {
            packed,
            len,
            epoch: batch.epoch as u32,
            sequence: batch.sequence,
            operation_index,
            payload_crc,
        })
    }

    /// The only constructor from a published batch member.
    ///
    /// `batch_address` locates the complete batch frame; `descriptor` locates
    /// the member inside the batch payload (offsets exclude the outer native
    /// CRC header). The resulting address points at the member frame itself,
    /// so a read fetches exactly the member bytes and the native CRC check
    /// covers the member, not the whole batch.
    pub(crate) fn member(
        batch: BatchVersion,
        location_id: u32,
        batch_address: PhysicalValueAddress,
        operation_index: u32,
        descriptor: RecordDescriptor,
        payload_crc: u32,
    ) -> Result<Self, LocalDbError> {
        let address =
            OwnerPosition::member_address(batch_address, descriptor).ok_or_else(|| {
                LocalDbError::new(format!(
                    "batch address {} plus member offset {} overflows u64",
                    batch_address.offset, descriptor.offset
                ))
            })?;
        Self::from_parts(
            batch,
            location_id,
            address.offset,
            address.len,
            operation_index,
            payload_crc,
        )
    }

    /// Fallible member constructor for the replay path.
    ///
    /// The batch address and member offset of a replayed frame are peer data,
    /// not validated publication input; an overflow is a bad frame, not a
    /// corruption to report later. The result is byte-identical to
    /// [`Self::member`] for every valid address.
    pub(crate) fn member_checked(
        batch: BatchVersion,
        location_id: u32,
        batch_address: PhysicalValueAddress,
        operation_index: u32,
        descriptor: RecordDescriptor,
        payload_crc: u32,
    ) -> Result<Self, LocalDbError> {
        Self::member(
            batch,
            location_id,
            batch_address,
            operation_index,
            descriptor,
            payload_crc,
        )
    }

    /// Translates an owner-side full-address position to a coordinator
    /// position using the frozen location table.
    pub(crate) fn from_owner(
        owner: OwnerPosition,
        locations: &LocationTable,
    ) -> Result<Self, LocalDbError> {
        let location_id = locations
            .location_id(owner.address.partition, owner.address.segment_generation)
            .ok_or_else(|| {
                LocalDbError::new(format!(
                    "owner position names stream ({}, {}) not in the location table",
                    owner.address.partition, owner.address.segment_generation
                ))
            })?;
        Self::from_parts(
            owner.batch,
            location_id,
            owner.address.offset,
            owner.address.len,
            owner.operation_index,
            owner.payload_crc,
        )
    }

    /// Re-points `expected` at a relocated copy whose location ID the caller
    /// already resolved once for the stream, keeping its logical version,
    /// operation index and payload CRC.
    #[inline]
    pub fn repointed_to(
        &self,
        location_id: u32,
        offset: u64,
        len: u32,
    ) -> Result<Self, LocalDbError> {
        // The logical fields are already validated by this position's
        // construction; only the relocated copy's location, offset and length
        // need the fail-closed checks.
        if len > MAX_LEN {
            return Err(LocalDbError::new(format!(
                "member length {len} exceeds the 30-bit position cap"
            )));
        }
        let packed = Self::pack(location_id, offset)?;
        Ok(Self {
            packed,
            len,
            ..*self
        })
    }

    /// Cutoff anchor for a batch (`BatchStart`/`DropCells` replay bounds).
    ///
    /// It sorts at member 0 of the batch and names the batch frame, so it is
    /// logically equal to a real member 0 but physically different
    /// ([`Self::same_physical`] is false). It is a cutoff, never a buffered or
    /// stored member: the publication and replay paths debug-assert that it is
    /// not buffered. `DropCells` builds its own real [`Self::member`] position.
    pub(crate) fn batch_start(
        batch: BatchVersion,
        location_id: u32,
        batch_address: PhysicalValueAddress,
    ) -> Result<Self, LocalDbError> {
        Self::from_parts(
            batch,
            location_id,
            batch_address.offset,
            batch_address.len,
            0,
            0,
        )
    }

    /// Physical identity: the same write at the same address with the same
    /// payload. Every compare-and-set uses this, never `==`, because logical
    /// equality deliberately ignores the address (I4b). Address, length and
    /// CRC suffice: location IDs and member offsets are never reused, so a
    /// newer write always has a different address.
    #[inline]
    pub(crate) fn same_physical(&self, other: &Self) -> bool {
        self.packed == other.packed
            && self.len == other.len
            && self.payload_crc == other.payload_crc
    }

    /// Test-only: replaces the payload CRC to simulate a corrupted member.
    #[cfg(test)]
    #[allow(dead_code, reason = "lane-only test hook until lane removal")]
    pub(crate) fn with_payload_crc(self, payload_crc: u32) -> Self {
        Self {
            payload_crc,
            ..self
        }
    }

    /// The same logical write re-pointed at a relocated member copy.
    #[cfg(test)]
    pub(crate) fn moved_to(
        self,
        location_id: u32,
        offset: u64,
        len: u32,
    ) -> Result<Self, LocalDbError> {
        let packed = Self::pack(location_id, offset)?;
        Ok(Self {
            packed,
            len,
            ..self
        })
    }

    /// Placeholder position at an exclusive cut.
    ///
    /// The native flusher uses the current WAL position as a valid
    /// non-inserted position for sharded-promote tombstones. The hybrid uses
    /// the published cut with the codec's maximum operation index and a
    /// one-byte address: it sorts after every real member of that batch, so it
    /// never ties member 0, and it is a **placeholder, never a cutoff**. It is
    /// not below the cut itself.
    pub(crate) fn tombstone(cut: BatchVersion) -> Self {
        assert!(
            cut.epoch <= MAX_EPOCH,
            "published cut epoch {} exceeds the u32 position cap",
            cut.epoch
        );
        assert!(
            cut.sequence <= MAX_SEQUENCE,
            "published cut sequence {} exceeds the 40-bit position cap",
            cut.sequence
        );
        Self {
            packed: 0,
            len: 1,
            epoch: cut.epoch as u32,
            sequence: cut.sequence,
            operation_index: MAX_OPERATION_INDEX,
            payload_crc: 0,
        }
    }

    /// The write's logical identity (batch plus operation index), the version
    /// a read checks against the decoded batch header.
    #[inline]
    pub(crate) const fn identity(self) -> MutationVersion {
        MutationVersion {
            batch: self.batch(),
            operation_index: self.operation_index,
        }
    }

    /// False only for the invalid sentinel (batch `NONE`). Inherent so callers
    /// need not import the `IndexPosition` trait; the trait method delegates.
    #[inline]
    pub(crate) fn is_valid(self) -> bool {
        self.epoch != 0 || self.sequence != 0
    }

    /// Logical identity: the order key and the equality/hash basis.
    #[inline]
    const fn key(self) -> (BatchVersion, u32) {
        (self.batch(), self.operation_index)
    }
}

impl PartialEq for VersionPosition {
    /// Logical identity only; physical identity is [`VersionPosition::same_physical`].
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for VersionPosition {}

impl PartialOrd for VersionPosition {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for VersionPosition {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}

impl Hash for VersionPosition {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

/// A value position plus the index entry kind, the flat-row unit.
///
/// The address and payload CRC are payload; ordering and equality use
/// `(batch, operation_index, kind)` so the tagged value agrees with
/// [`VersionPosition`] and only distinguishes the entry state.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct TaggedVersionPosition {
    position: VersionPosition,
    kind: IndexEntryKind,
}

impl TaggedVersionPosition {
    #[inline]
    pub(crate) const fn new(position: VersionPosition, kind: IndexEntryKind) -> Self {
        Self { position, kind }
    }

    #[inline]
    pub(crate) const fn position(self) -> VersionPosition {
        self.position
    }

    #[inline]
    pub(crate) const fn kind(self) -> IndexEntryKind {
        self.kind
    }

    #[inline]
    const fn key(self) -> (BatchVersion, u32, IndexEntryKind) {
        (
            self.position.batch(),
            self.position.operation_index,
            self.kind,
        )
    }
}

impl PartialEq for TaggedVersionPosition {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for TaggedVersionPosition {}

impl PartialOrd for TaggedVersionPosition {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TaggedVersionPosition {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key().cmp(&other.key())
    }
}

impl Hash for TaggedVersionPosition {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

impl IndexPosition for VersionPosition {
    type Cut = BatchVersion;
    type Tagged = TaggedVersionPosition;
    type Rows<V: Send> = crate::lock_metrics::EvidenceShardedMutex<V>;
    type Extra = crate::wal::position::CadenceEntryExtra;
    type RequestCut = BatchVersion;

    #[inline]
    fn request_cut(cut: Self::Cut) -> Self::RequestCut {
        cut
    }

    #[inline]
    fn unpack_request_cut(cut: Self::RequestCut) -> Self::Cut {
        cut
    }
    const SEPARATE_CADENCE: bool = true;

    const LENGTH: usize = 28;
    /// The hybrid loader frontier can fall (a held latch caps it below an
    /// earlier commit), so a queued flush filters with its request-time cut.
    const REQUEST_CUT: bool = true;
    /// The hybrid index keeps the key-only fixed flat search.
    const KEY_ONLY_FLAT_SEARCH: bool = true;
    const REPLAY_COVERED_FILTER: crate::wal::position::ReplayCoveredFilter =
        crate::wal::position::ReplayCoveredFilter::NonEmpty;

    const INVALID: Self = Self {
        packed: u64::MAX,
        len: u32::MAX,
        epoch: 0,
        sequence: 0,
        operation_index: 0,
        payload_crc: 0,
    };

    fn is_valid(self) -> bool {
        VersionPosition::is_valid(self)
    }

    fn frontier(self) -> Self::Cut {
        self.batch()
    }

    fn below(self, cut: Self::Cut) -> bool {
        // The invalid sentinel is never below a real cut (native's
        // `WalPosition::INVALID` has offset u64::MAX for the same reason), and
        // `below(NONE)` is false for every position.
        self.is_valid() && cut != <BatchVersion as IndexCut>::NONE && self.batch() < cut
    }

    fn precedes(self, other: Self) -> bool {
        // Strict logical write order. Address-only differences (a relocation
        // re-point) are not a new write.
        self.key() < other.key()
    }

    #[inline]
    fn write_flat<B: BufMut>(&self, kind: u8, buf: &mut B) {
        assert!(kind < 4, "entry kind {kind} does not fit in two bits");
        buf.put_u64(self.packed);
        if self.len == u32::MAX {
            // Flat tombstone sentinel: normalise the length to 0 and keep the
            // kind bits, as native does (`from_disk` normalises len to 0).
            // The on-disk blob sentinel stays verbatim `u32::MAX` in
            // `write_blob`; the flat row must not collide with it.
            buf.put_u32(u32::from(kind) << KIND_SHIFT);
        } else {
            assert!(
                self.len <= MAX_LEN,
                "flat row length {} does not fit in 30 bits",
                self.len,
            );
            assert!(
                self.operation_index <= MAX_OPERATION_INDEX,
                "operation_index {} does not fit in 20 bits",
                self.operation_index,
            );
            assert!(
                self.sequence <= MAX_SEQUENCE,
                "sequence {} does not fit in 40 bits",
                self.sequence,
            );
            buf.put_u32((u32::from(kind) << KIND_SHIFT) | self.len);
        }
        buf.put_u32(self.epoch);
        // The 5-byte sequence and 3-byte operation index are contiguous; one
        // fixed little-endian u64 write is the same bytes without the
        // byte-wise `put_uint_le` loop.
        buf.put_u64_le(self.sequence | (u64::from(self.operation_index) << 40));
        buf.put_u32(self.payload_crc);
    }

    #[inline]
    fn read_flat<B: Buf>(buf: &mut B) -> (Self, u8) {
        let packed = buf.get_u64();
        let encoded = buf.get_u32();
        let epoch = buf.get_u32();
        let combined = buf.get_u64_le();
        let payload_crc = buf.get_u32();
        let len = encoded & LEN_MASK;
        let kind = (encoded >> KIND_SHIFT) as u8;
        // The file CRC covers integrity; the hot decoder stays branch-free
        // and masks the 40-bit sequence and 20-bit operation index out of the
        // shared 8-byte word. The blob decoder keeps the spare-bit check.
        (
            Self {
                packed,
                len,
                epoch,
                sequence: combined & MAX_SEQUENCE,
                operation_index: (combined >> 40) as u32,
                payload_crc,
            },
            kind,
        )
    }

    /// Direct decode of the fixed flat row into its tagged entry, avoiding the
    /// intermediate `Buf` slice and `tag` call of the default.
    #[inline]
    fn read_flat_tagged_at(buf: &[u8], at: usize) -> Self::Tagged {
        let mut row = &buf[at..at + Self::LENGTH];
        let packed = row.get_u64();
        let encoded = row.get_u32();
        let epoch = row.get_u32();
        let combined = row.get_u64_le();
        let payload_crc = row.get_u32();
        TaggedVersionPosition::new(
            Self {
                packed,
                len: encoded & LEN_MASK,
                epoch,
                sequence: combined & MAX_SEQUENCE,
                operation_index: (combined >> 40) as u32,
                payload_crc,
            },
            IndexEntryKind::from_u8((encoded >> KIND_SHIFT) as u8),
        )
    }

    #[inline]
    fn tag(self, kind: IndexEntryKind) -> Self::Tagged {
        TaggedVersionPosition::new(self, kind)
    }

    #[inline]
    fn untag(tagged: Self::Tagged) -> (Self, IndexEntryKind) {
        (tagged.position(), tagged.kind())
    }

    /// Direct tagged-to-position extraction: one read of the `Tagged` fields,
    /// not the default's two `untag` copies of the 40-byte tagged value.
    #[inline]
    fn tagged_into_position(tagged: Self::Tagged) -> Self {
        match tagged.kind() {
            IndexEntryKind::Removed => Self::INVALID,
            IndexEntryKind::Clean | IndexEntryKind::Modified => tagged.position(),
        }
    }

    /// Physical identity of two index entries: the same write at the same
    /// address with the same payload checksum and the same kind, compared
    /// exactly as relocation does ([`VersionPosition::same_physical`]). The
    /// tagged `==` is logical (identity and kind only) and ignores the
    /// address, so a relocation re-point that changes only the address would
    /// otherwise look unchanged and never be applied.
    #[inline]
    fn tagged_same_physical(a: Self::Tagged, b: Self::Tagged) -> bool {
        a.kind() == b.kind() && a.position().same_physical(&b.position())
    }

    /// A flush commit never moves a cell's frontier back. The hybrid loader's
    /// `last_processed` can fall (a latch such as the `NONE` latch of a pinned
    /// checkpoint pins it below an earlier commit), and a cell's frontier feeds
    /// the snapshot's `replay_from`; a transient low commit must not drag it
    /// below what the cell has already stored. Native positions keep the plain
    /// store.
    #[inline]
    fn committed_cut(old: BatchVersion, new: BatchVersion) -> BatchVersion {
        old.max(new)
    }

    /// An `Empty` cell is anchored at its first write's batch, bounded by the
    /// loader's `applied` cut. Owner workers publish in durable-arrival order,
    /// so a lower version can reach the same cell after a higher one; every
    /// version below `applied` is already in the index, so any write still to
    /// arrive is at or above it and the anchor never sits above one.
    /// Native positions keep `first.frontier()` and never call `bound`.
    #[inline]
    fn anchor_cut(first: Self, bound: impl FnOnce() -> BatchVersion) -> BatchVersion {
        first.batch().min(bound())
    }

    /// On-disk row: byte-identical to a clean flat row (kind 0). The index table
    /// decoder hands a tombstone-free blob straight to its flat buffer
    /// (`IndexTable::deserialize_fixed_size`), so the two layouts must agree
    /// byte for byte.
    /// A tombstone is the invalid sentinel, written verbatim (including
    /// `len = u32::MAX`), exactly as native writes its own sentinel; its row is
    /// still a kind-0 flat row, and the decoder routes it through the slow path.
    #[inline]
    fn write_blob<B: BufMut>(&self, buf: &mut B) {
        if self.len == u32::MAX {
            // On-disk tombstone sentinel: verbatim `u32::MAX` (kind 0), as
            // native writes its tombstone row.
            buf.put_u64(self.packed);
            buf.put_u32(u32::MAX);
            buf.put_u32(self.epoch);
            buf.put_u64_le(self.sequence | (u64::from(self.operation_index) << 40));
            buf.put_u32(self.payload_crc);
        } else {
            self.write_flat(0, buf);
        }
    }

    #[inline]
    fn read_blob<B: Buf>(buf: &mut B) -> Self {
        let packed = buf.get_u64();
        let encoded = buf.get_u32();
        let epoch = buf.get_u32();
        let combined = buf.get_u64_le();
        let payload_crc = buf.get_u32();
        let operation_index = (combined >> 40) as u32;
        assert!(
            operation_index <= MAX_OPERATION_INDEX,
            "operation_index {operation_index} has nonzero spare bits in the 20-bit field",
        );
        let len = if encoded == u32::MAX {
            u32::MAX
        } else {
            debug_assert_eq!(
                encoded >> KIND_SHIFT,
                0,
                "an on-disk row carries no entry kind"
            );
            encoded & LEN_MASK
        };
        Self {
            packed,
            len,
            epoch,
            sequence: combined & MAX_SEQUENCE,
            operation_index,
            payload_crc,
        }
    }
}

const _: () = assert!(std::mem::size_of::<VersionPosition>() == 32);
const _: () = assert!(std::mem::size_of::<TaggedVersionPosition>() == 40);
const _: () =
    assert!(std::mem::size_of::<VersionPosition>() >= <VersionPosition as IndexPosition>::LENGTH);

/// Encoded width of one [`VersionPosition`] in a flat index row. Exposed for
/// callers outside the engine that size coordinator index storage (the replay
/// benchmark's disk reservation); derived from the codec, never repeated.
pub const HYBRID_POSITION_ENCODED_LEN: usize = <VersionPosition as IndexPosition>::LENGTH;

impl IndexCut for BatchVersion {
    /// `(0, 0)` is reserved: fencing generations start at 1, so no real
    /// position carries it. A cut of `NONE` means "nothing is processed".
    const NONE: Self = Self {
        epoch: 0,
        sequence: 0,
    };

    /// Hybrid control-region format V7: adds `stored_head` (native
    /// `LastProcessed` keeps 3).
    const CONTROL_REGION_VERSION: u32 = 7;

    fn saturating_lag(self, _later: Self) -> u64 {
        // Metrics only. Sequences restart per fencing generation, so a
        // cross-epoch difference is not a batch count and a same-epoch one is
        // not a byte distance; report no lag rather than a misleading number.
        0
    }

    fn byte_position(self) -> u64 {
        // Version cuts carry no byte position. The byte cadence is a separate
        // scalar (`cell_bytes` in control-region V4 and the publication byte
        // counter), never a property of a cut.
        0
    }
}

#[cfg(test)]
mod tests;
