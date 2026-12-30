//! Version-carrying index positions for the hybrid coordinator index.
//!
//! Native Tidehunter indexes a single local WAL offset
//! ([`crate::wal::position::WalPosition`]). The hybrid coordinator indexes
//! values that live in several independent owner WALs, so an index entry must
//! carry the write's logical version and the physical location of the value
//! member. [`VersionPosition`] is that entry; [`BatchVersion`] is its cut.
//!
//! Ordering is over the logical identity `(batch, operation_index)` only: the
//! physical address is payload, so a relocation
//! that re-points an entry, or an owner compaction that repacks members into
//! different frames, cannot change which write wins. Two positions that differ
//! only in their address compare equal and hash equal; the compare-and-set
//! that installs a relocation therefore keeps the first winner.
//!
//! The encoded (flat-row) layout is exactly [`VersionPosition::LENGTH`] = 24
//! bytes, with no spare bit:
//!
//! ```text
//! [location_id:19 | offset bits 0..45                 : u64 BE]     8 B
//! [kind:2 | length code:25 | operation_index bits 15..20 : u32 BE]  4 B
//! [offset bits 45..59 : 14 | epoch:18                 : u32 BE]     4 B
//! [operation_index bits 0..15 | sequence:49           : u64 LE]     8 B
//! ```
//!
//! The length code is exact below [`LARGE_LEN`] (16 MiB): the flag bit 24 is
//! clear and the low 24 bits are the length. From there on the flag is set and
//! the low bits count 64-byte units, rounded up, so such a position holds a
//! bound of its record's length ([`VersionPosition::max_len`]); the record
//! header names the exact one.
//!
//! A position carries no checksum: a read checks the record CRC in the frame,
//! the record length against the position and the key, as native. That relies
//! on an address naming one record: location IDs and offsets are never reused.
//!
//! The location ID names an owner stream in the frozen location table; the
//! offset is the member frame's byte offset in that stream. Every field cap is
//! enforced fail-closed where a position is made. Offsets and sequences start
//! again with each open, so their caps bound one open: the write path refuses
//! new batches before a byte of them is durable
//! ([`SEQUENCE_LIMIT`], the stream room of each owner). Epochs and location IDs
//! bound the life of the database and an open refuses them before it serves.
//! The in-memory position is 32 B; the tagged form is 40 B.

use super::location::{LocationTable, MAX_LOCATION_ID, MAX_OFFSET, OFFSET_BITS};
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::{
    BatchVersion, MutationVersion, OwnerPosition, PhysicalValueAddress, RecordDescriptor,
};
use crate::index::index_table::IndexEntryKind;
use crate::index::position::{CadenceEntryExtra, IndexCut, IndexPosition, TaggedPosition};
use crate::wal::position::LastProcessed;
use bytes::{Buf, BufMut};
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

/// Bits reserved for the entry kind in the length word.
const KIND_SHIFT: u32 = 30;
/// Records of at least this many bytes have their length stored in units of
/// `1 << LARGE_LEN_SHIFT` bytes, rounded up.
pub(crate) const LARGE_LEN: u32 = 1 << LARGE_FLAG_BIT;
const LARGE_FLAG_BIT: u32 = 24;
const LARGE_LEN_SHIFT: u32 = 6;
/// Bytes a position's length can be above its record's.
pub(crate) const LEN_SLACK: u32 = (1 << LARGE_LEN_SHIFT) - 1;
/// Mask of the length code, the flag included.
const LEN_CODE_MASK: u32 = (1 << (LARGE_FLAG_BIT + 1)) - 1;
/// Largest length a position holds; above every record of a frame.
const MAX_LEN: u32 = (LARGE_LEN - 1) << LARGE_LEN_SHIFT;
const _: () = assert!(MAX_LEN as usize >= crate::distributed::MAX_FRAME_BYTES);
/// Bits of the epoch in its word; the upper offset bits are above it.
const EPOCH_BITS: u32 = 18;
/// Largest valid epoch: 262,143 opens in the life of a database.
pub(crate) const MAX_EPOCH: u64 = (1u64 << EPOCH_BITS) - 1;
/// Bits of the sequence in an index row.
const SEQUENCE_BITS: u32 = 49;
/// Largest valid sequence (49 bits).
pub(crate) const MAX_SEQUENCE: u64 = (1u64 << SEQUENCE_BITS) - 1;
/// Sequences one open may draw before it admits no new batch. The room above it
/// takes every batch admitted before that, which the pending bounds keep far
/// below it.
pub(crate) const SEQUENCE_LIMIT: u64 = MAX_SEQUENCE + 1 - (1 << 32);
/// Bits of the operation index.
const OPERATION_BITS: u32 = 20;
/// Largest valid operation index (20 bits).
const MAX_OPERATION_INDEX: u32 = (1u32 << OPERATION_BITS) - 1;
/// Bits of the operation index in the version word, above the sequence.
const OPERATION_LOW_BITS: u32 = u64::BITS - SEQUENCE_BITS;
/// Bits of the operation index in the length word, below the length code.
const OPERATION_HIGH_BITS: u32 = OPERATION_BITS - OPERATION_LOW_BITS;
/// Bits of the offset in the first word of a row.
const OFFSET_LOW_BITS: u32 = 45;
const OFFSET_LOW_MASK: u64 = (1u64 << OFFSET_LOW_BITS) - 1;
// Kind, length code and upper operation bits fill a word, as do the upper
// offset bits and the epoch.
const _: () = assert!(OPERATION_HIGH_BITS + LARGE_FLAG_BIT + 1 == KIND_SHIFT);
const _: () = assert!(OFFSET_BITS - OFFSET_LOW_BITS + EPOCH_BITS == u32::BITS);
const _: () = assert!(MAX_LOCATION_ID as u64 == u64::MAX >> OFFSET_LOW_BITS);

/// The length a position holds for a record of `len` bytes, at most
/// [`MAX_LEN`].
#[inline]
const fn held_len(len: u32) -> u32 {
    if len < LARGE_LEN {
        len
    } else {
        (len + LEN_SLACK) & !LEN_SLACK
    }
}

/// The length code of a held length.
#[inline]
const fn len_code(len: u32) -> u32 {
    let large = (len >= LARGE_LEN) as u32;
    (len >> (large * LARGE_LEN_SHIFT)) | (large << LARGE_FLAG_BIT)
}

/// The held length of a length code, without a branch.
#[inline]
const fn len_of_code(code: u32) -> u32 {
    (code & (LARGE_LEN - 1)) << ((code >> LARGE_FLAG_BIT) * LARGE_LEN_SHIFT)
}

/// A value position in the hybrid index: logical version plus member address.
///
#[derive(Clone, Copy, Debug)]
pub(crate) struct VersionPosition {
    /// The member frame's byte offset in its owner stream.
    offset: u64,
    /// Logical batch sequence.
    sequence: u64,
    /// The owner stream.
    location_id: u32,
    /// [`held_len`] of the member frame's length.
    len: u32,
    /// Logical batch epoch (fencing generation).
    epoch: u32,
    /// The member's logical index inside its batch; orders repeated keys.
    operation_index: u32,
}

impl VersionPosition {
    /// Fails closed on either cap of an address.
    #[inline]
    fn check_address(location_id: u32, offset: u64) -> Result<(), LocalDbError> {
        if location_id > MAX_LOCATION_ID {
            return Err(LocalDbError::new(format!(
                "location id {location_id} exceeds the 19-bit position cap"
            )));
        }
        if offset > MAX_OFFSET {
            return Err(LocalDbError::new(format!(
                "member offset {offset} exceeds the 59-bit position cap"
            )));
        }
        Ok(())
    }

    /// Fails closed on the cap of a length.
    #[inline]
    fn check_len(len: u32) -> Result<(), LocalDbError> {
        if len > MAX_LEN {
            return Err(LocalDbError::new(format!(
                "member length {len} exceeds the {MAX_LEN}-byte position cap"
            )));
        }
        Ok(())
    }

    /// The owner stream location ID.
    #[inline]
    pub(crate) fn location_id(&self) -> u32 {
        self.location_id
    }

    /// The location ID of an address ([`Self::address`]).
    #[inline]
    pub(crate) fn location_of(address: u128) -> u32 {
        (address >> OFFSET_BITS) as u32
    }

    /// The address as one number, below `2^78`: numbers order by stream, then
    /// by offset.
    #[inline]
    pub(crate) fn address(&self) -> u128 {
        (u128::from(self.location_id) << OFFSET_BITS) | u128::from(self.offset)
    }

    /// This version at another address, one that [`Self::address`] returned,
    /// with the [`Self::max_len`] of the record there.
    #[inline]
    pub(crate) fn with_address(self, address: u128, len: u32) -> Self {
        Self {
            location_id: Self::location_of(address),
            offset: address as u64 & MAX_OFFSET,
            len,
            ..self
        }
    }

    /// The member frame's byte offset in its owner stream.
    #[inline]
    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    /// The member frame's length, if the position holds it exactly: always
    /// below [`LARGE_LEN`].
    #[inline]
    pub(crate) fn exact_len(&self) -> Option<u32> {
        (self.len < LARGE_LEN).then_some(self.len)
    }

    /// At least the member frame's length and at most [`LEN_SLACK`] bytes
    /// more; the exact length below [`LARGE_LEN`].
    #[inline]
    pub(crate) fn max_len(&self) -> u32 {
        self.len
    }

    /// Whether a member frame of `len` bytes is one this position's length
    /// names.
    #[inline]
    pub(crate) fn names_len(&self, len: usize) -> bool {
        u32::try_from(len).is_ok_and(|len| len <= MAX_LEN && held_len(len) == self.len)
    }

    /// The member's logical index inside its batch.
    #[inline]
    pub(crate) fn operation_index(&self) -> u32 {
        self.operation_index
    }

    /// The logical batch version.
    #[inline]
    pub(crate) const fn batch(&self) -> BatchVersion {
        BatchVersion {
            epoch: self.epoch as u64,
            sequence: self.sequence,
        }
    }

    /// Resolves the location ID to its owner lane and full owner address with
    /// one array load of the frozen location table.
    #[inline]
    pub(crate) fn resolve(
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

    /// Builds a position from already-validated parts, enforcing every cap.
    pub(crate) fn from_parts(
        batch: BatchVersion,
        location_id: u32,
        offset: u64,
        len: u32,
        operation_index: u32,
    ) -> Result<Self, LocalDbError> {
        if batch.epoch > MAX_EPOCH {
            return Err(LocalDbError::new(format!(
                "batch epoch {} exceeds the 18-bit position cap",
                batch.epoch
            )));
        }
        if batch.sequence > MAX_SEQUENCE {
            return Err(LocalDbError::new(format!(
                "batch sequence {} exceeds the 49-bit position cap",
                batch.sequence
            )));
        }
        if operation_index > MAX_OPERATION_INDEX {
            return Err(LocalDbError::new(format!(
                "operation index {operation_index} exceeds the 20-bit position cap"
            )));
        }
        Self::check_len(len)?;
        Self::check_address(location_id, offset)?;
        Ok(Self {
            offset,
            location_id,
            len: held_len(len),
            epoch: batch.epoch as u32,
            sequence: batch.sequence,
            operation_index,
        })
    }

    /// The only constructor from a batch member, published or replayed; the
    /// address of a replayed frame is peer data, so every cap is checked.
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
        )
    }

    /// Re-points `expected` at a relocated copy whose location ID the caller
    /// already resolved once for the stream, keeping its logical version,
    /// and operation index.
    #[inline]
    pub(crate) fn repointed_to(
        &self,
        location_id: u32,
        offset: u64,
        len: u32,
    ) -> Result<Self, LocalDbError> {
        // The logical fields are already validated by this position's
        // construction; only the relocated copy's location, offset and length
        // need the fail-closed checks.
        Self::check_len(len)?;
        Self::check_address(location_id, offset)?;
        Ok(Self {
            location_id,
            offset,
            len: held_len(len),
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
    pub(super) fn batch_start(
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
        )
    }

    /// Physical identity: the same address. Every compare-and-set uses this,
    /// never `==`, because logical equality deliberately ignores the address.
    /// Location IDs and member offsets are never reused, so a newer
    /// write always has a different address.
    #[inline]
    pub(crate) fn same_physical(&self, other: &Self) -> bool {
        self.offset == other.offset
            && self.location_id == other.location_id
            && self.len == other.len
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
            "published cut epoch {} exceeds the 18-bit position cap",
            cut.epoch
        );
        assert!(
            cut.sequence <= MAX_SEQUENCE,
            "published cut sequence {} exceeds the 49-bit position cap",
            cut.sequence
        );
        Self {
            offset: 0,
            location_id: 0,
            len: 1,
            epoch: cut.epoch as u32,
            sequence: cut.sequence,
            operation_index: MAX_OPERATION_INDEX,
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

    /// The first word of a row.
    #[inline]
    const fn address_word(&self) -> u64 {
        ((self.location_id as u64) << OFFSET_LOW_BITS) | (self.offset & OFFSET_LOW_MASK)
    }

    /// The length word of a row with entry `kind` and length code `code`.
    #[inline]
    const fn length_word(&self, kind: u8, code: u32) -> u32 {
        ((kind as u32) << KIND_SHIFT)
            | (code << OPERATION_HIGH_BITS)
            | (self.operation_index >> OPERATION_LOW_BITS)
    }

    /// The word with the upper offset bits and the epoch.
    #[inline]
    const fn epoch_word(&self) -> u32 {
        (((self.offset >> OFFSET_LOW_BITS) as u32) << EPOCH_BITS) | self.epoch
    }

    /// The word with the lower operation bits and the sequence.
    #[inline]
    const fn sequence_word(&self) -> u64 {
        // The shift drops the upper operation bits, which the length word has.
        ((self.operation_index as u64) << SEQUENCE_BITS) | self.sequence
    }

    /// The position of the words of a row, without its kind.
    #[inline]
    const fn decode(address: u64, length: u32, epoch: u32, sequence: u64) -> Self {
        Self {
            offset: (address & OFFSET_LOW_MASK)
                | (((epoch >> EPOCH_BITS) as u64) << OFFSET_LOW_BITS),
            sequence: sequence & MAX_SEQUENCE,
            location_id: (address >> OFFSET_LOW_BITS) as u32,
            len: len_of_code((length >> OPERATION_HIGH_BITS) & LEN_CODE_MASK),
            epoch: epoch & (MAX_EPOCH as u32),
            operation_index: ((length & ((1 << OPERATION_HIGH_BITS) - 1)) << OPERATION_LOW_BITS)
                | (sequence >> SEQUENCE_BITS) as u32,
        }
    }

    /// The position and kind of the flat row at the head of `buf`. The file CRC
    /// covers integrity; the hot decoder stays branch-free.
    #[inline]
    fn read_flat<B: Buf>(buf: &mut B) -> (Self, u8) {
        let address = buf.get_u64();
        let length = buf.get_u32();
        let epoch = buf.get_u32();
        let sequence = buf.get_u64_le();
        (
            Self::decode(address, length, epoch, sequence),
            (length >> KIND_SHIFT) as u8,
        )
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
/// The address is payload; ordering and equality use
/// `(batch, operation_index, kind)` so the tagged value agrees with
/// [`VersionPosition`] and only distinguishes the entry state.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TaggedVersionPosition {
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
    /// The hybrid has no byte floor or tail: both are versions.
    type Offset = BatchVersion;
    type Tagged = TaggedVersionPosition;
    type Extra = CadenceEntryExtra<BatchVersion>;
    /// The hybrid loader frontier can fall (a held latch caps it below an
    /// earlier commit), so a queued flush filters with its request-time cut.
    type RequestCut = BatchVersion;

    const SEPARATE_CADENCE: bool = true;
    const DROP_SUPERSEDED: bool = true;
    const LENGTH: usize = 24;
    /// The hybrid index keeps the key-only fixed flat search.
    const KEY_ONLY_FLAT_SEARCH: bool = true;

    /// Its row has all bits of the address word set.
    const INVALID: Self = Self {
        offset: OFFSET_LOW_MASK,
        location_id: MAX_LOCATION_ID,
        len: u32::MAX,
        epoch: 0,
        sequence: 0,
        operation_index: 0,
    };
    const OFFSET_END: BatchVersion = BatchVersion {
        epoch: u64::MAX,
        sequence: u64::MAX,
    };

    #[inline]
    fn request_cut(cut: BatchVersion) -> BatchVersion {
        cut
    }

    #[inline]
    fn requested_cut(cut: BatchVersion) -> Option<BatchVersion> {
        Some(cut)
    }

    #[inline]
    fn cut_offset(cut: BatchVersion) -> BatchVersion {
        cut
    }

    #[inline]
    fn offset_cut(offset: BatchVersion) -> BatchVersion {
        offset
    }

    #[inline]
    fn tail(offset: BatchVersion) -> Self {
        Self::tombstone(offset)
    }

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
        buf.put_u64(self.address_word());
        if self.len == u32::MAX {
            // Flat tombstone sentinel: normalise the length to 0 and keep the
            // kind bits, as native does (`from_disk` normalises len to 0).
            // The on-disk blob sentinel stays verbatim `u32::MAX` in
            // `write_blob`; the flat row must not collide with it.
            buf.put_u32(self.length_word(kind, 0));
        } else {
            assert!(
                self.len <= MAX_LEN,
                "flat row length {} does not fit",
                self.len,
            );
            assert!(
                self.operation_index <= MAX_OPERATION_INDEX,
                "operation_index {} does not fit in 20 bits",
                self.operation_index,
            );
            assert!(
                self.sequence <= MAX_SEQUENCE,
                "sequence {} does not fit in 49 bits",
                self.sequence,
            );
            buf.put_u32(self.length_word(kind, len_code(self.len)));
        }
        buf.put_u32(self.epoch_word());
        buf.put_u64_le(self.sequence_word());
    }

    /// Direct decode of the fixed flat row into its tagged entry.
    #[inline]
    fn read_flat_tagged_at(buf: &[u8], at: usize) -> Self::Tagged {
        let mut row = &buf[at..at + Self::LENGTH];
        let (position, kind) = Self::read_flat(&mut row);
        TaggedVersionPosition::new(position, IndexEntryKind::from_u8(kind))
    }

    #[inline]
    fn tag(self, kind: IndexEntryKind) -> Self::Tagged {
        TaggedVersionPosition::new(self, kind)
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
    /// The value WAL tracker's frontier is native's bound and has no meaning
    /// here.
    #[inline]
    fn anchor_cut(
        first: Self,
        _tracked: LastProcessed,
        bound: impl FnOnce() -> BatchVersion,
    ) -> BatchVersion {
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
            buf.put_u64(self.address_word());
            buf.put_u32(u32::MAX);
            buf.put_u32(self.epoch_word());
            buf.put_u64_le(self.sequence_word());
        } else {
            self.write_flat(0, buf);
        }
    }

    #[inline]
    fn read_blob<B: Buf>(buf: &mut B) -> Self {
        let address = buf.get_u64();
        let length = buf.get_u32();
        let epoch = buf.get_u32();
        let sequence = buf.get_u64_le();
        if length == u32::MAX {
            return Self::INVALID;
        }
        debug_assert_eq!(
            length >> KIND_SHIFT,
            0,
            "an on-disk row carries no entry kind"
        );
        Self::decode(address, length, epoch, sequence)
    }
}

const _: () = assert!(std::mem::size_of::<VersionPosition>() == 32);
const _: () = assert!(std::mem::size_of::<TaggedVersionPosition>() == 40);
const _: () =
    assert!(std::mem::size_of::<VersionPosition>() >= <VersionPosition as IndexPosition>::LENGTH);

impl TaggedPosition for TaggedVersionPosition {
    type Position = VersionPosition;

    #[inline]
    fn into_update_position(self) -> VersionPosition {
        self.position
    }

    #[inline]
    fn kind(self) -> IndexEntryKind {
        self.kind
    }

    #[inline]
    fn replace_position(&mut self, position: VersionPosition) {
        self.position = position;
    }

    /// Physical identity of two index entries: the same write at the same
    /// address with the same payload checksum and the same kind, compared
    /// exactly as relocation does ([`VersionPosition::same_physical`]). The
    /// tagged `==` is logical (identity and kind only) and ignores the
    /// address, so a relocation re-point that changes only the address would
    /// otherwise look unchanged and never be applied.
    #[inline]
    fn same_physical(&self, other: &Self) -> bool {
        self.kind == other.kind && self.position.same_physical(&other.position)
    }
}

impl IndexCut for BatchVersion {
    /// `(0, 0)` is reserved: fencing generations start at 1, so no real
    /// position carries it. A cut of `NONE` means "nothing is processed".
    const NONE: Self = Self {
        epoch: 0,
        sequence: 0,
    };

    fn saturating_lag(self, _later: Self) -> u64 {
        // Metrics only. Sequences restart per fencing generation, so a
        // cross-epoch difference is not a batch count and a same-epoch one is
        // not a byte distance; report no lag rather than a misleading number.
        0
    }

    fn byte_position(self) -> u64 {
        // Version cuts carry no byte position. The byte cadence is a separate
        // scalar (`cell_bytes` in the control region and the publication byte
        // counter), never a property of a cut.
        0
    }
}

#[cfg(test)]
mod tests;
