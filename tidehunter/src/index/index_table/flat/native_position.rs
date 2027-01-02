//! The native instances of the position traits: [`WalPosition`] and its tagged
//! form. A child of `flat`, so that it reads the private fields and functions
//! of the native index as it is.

use super::{IndexEntryKind, IndexWalPosition, decode_entry, encode_kind_in_len};
use crate::index::position::{IndexPosition, NativeEntryExtra, TaggedPosition};
use crate::wal::position::{LastProcessed, WalPosition};
use bytes::{Buf, BufMut};
use std::cmp::Ordering;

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
