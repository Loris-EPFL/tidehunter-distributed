//! Test-only second instantiation of [`IndexPosition`].
//!
//! The native index stack is generic over the position type, and the only
//! shipped instantiation is [`WalPosition`]. A test that must tell "generic"
//! from "accidentally native" needs a position whose cut has *no byte
//! meaning*, as a version-carrying engine's cut has none. [`TestPosition`]
//! reuses the native row layout (so the codec, flat buffers and blobs are the
//! real ones) but frontiers it with [`TestCut`], whose `byte_position` is 0.
//! Any code that still derives a byte cadence from the cut therefore stores 0
//! for it, which the cadence tests assert against.

use crate::index::index_table::{IndexEntryKind, IndexTable};
use crate::index::position::{CadenceEntryExtra, IndexCut, IndexPosition, TaggedPosition};
use crate::key_shape::{KeySpace, KeySpaceDesc};
use crate::large_table::Loader;
use crate::wal::WalRandomRead;
use crate::wal::position::{LastProcessed, WalPosition};
use bytes::{Buf, BufMut};
use minibytes::Bytes;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::marker::PhantomData;

#[derive(
    Copy, Clone, Default, Eq, PartialEq, Ord, PartialOrd, Debug, Hash, Serialize, Deserialize,
)]
pub(crate) struct TestCut(pub(crate) u64);

impl IndexCut for TestCut {
    const NONE: Self = Self(0);

    fn saturating_lag(self, later: Self) -> u64 {
        later.0.saturating_sub(self.0)
    }

    /// No byte meaning: a cadence derived from here is 0.
    fn byte_position(self) -> u64 {
        0
    }
}

/// A native-layout position that carries a [`TestCut`] frontier.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Debug, Hash)]
pub(crate) struct TestPosition(pub(crate) WalPosition);

/// The kind-bearing form of [`TestPosition`].
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Debug, Hash)]
pub(crate) struct TestTagged {
    position: TestPosition,
    kind: IndexEntryKind,
}

impl TaggedPosition for TestTagged {
    type Position = TestPosition;

    fn into_update_position(self) -> TestPosition {
        self.position
    }

    fn kind(self) -> IndexEntryKind {
        self.kind
    }

    fn replace_position(&mut self, position: TestPosition) {
        self.position = position;
    }
}

impl IndexPosition for TestPosition {
    type Cut = TestCut;
    type Offset = u64;
    type Tagged = TestTagged;
    type Extra = CadenceEntryExtra<TestCut>;
    type RequestCut = ();

    const SEPARATE_CADENCE: bool = true;
    const LENGTH: usize = WalPosition::LENGTH;
    const INVALID: Self = Self(WalPosition::INVALID);
    const OFFSET_END: u64 = u64::MAX;

    fn request_cut(_cut: TestCut) {}

    fn requested_cut(_cut: ()) -> Option<TestCut> {
        None
    }

    fn cut_offset(cut: TestCut) -> u64 {
        cut.0
    }

    fn offset_cut(offset: u64) -> TestCut {
        TestCut(offset)
    }

    fn tail(offset: u64) -> Self {
        Self(WalPosition::new(offset.max(1), 1))
    }

    fn is_valid(self) -> bool {
        self.0.is_valid()
    }

    fn frontier(self) -> TestCut {
        TestCut(self.0.offset())
    }

    fn below(self, cut: TestCut) -> bool {
        self.0.offset() < cut.0
    }

    fn precedes(self, other: Self) -> bool {
        self.0.offset() < other.0.offset()
    }

    fn tag(self, kind: IndexEntryKind) -> TestTagged {
        TestTagged {
            position: self,
            kind,
        }
    }

    fn write_flat<B: BufMut>(&self, kind: u8, buf: &mut B) {
        self.0.write_flat(kind, buf);
    }

    fn read_flat_tagged_at(buf: &[u8], at: usize) -> TestTagged {
        let native = WalPosition::read_flat_tagged_at(buf, at);
        Self(native.into_update_position()).tag(native.kind())
    }

    fn write_blob<B: BufMut>(&self, buf: &mut B) {
        self.0.write_blob(buf);
    }

    fn read_blob<B: Buf>(buf: &mut B) -> Self {
        Self(WalPosition::read_blob(buf))
    }
}

/// A [`Loader`] for the replay and cadence tests: no disk, no flushing. Its
/// `flushed_at_bytes` is the supplied mapping, so a test chooses a cadence
/// that is distinguishable from the cut's own byte position. Its
/// `last_processed_wal_position` (the insertion bound an `Empty` cell anchors
/// its first write on) defaults to [`IndexCut::NONE`].
pub(crate) struct CadenceLoader<P: IndexPosition> {
    cadence: fn(P::Cut) -> u64,
    last_processed: P::Cut,
    flush_supported: bool,
    position: PhantomData<fn() -> P>,
}

impl<P: IndexPosition> CadenceLoader<P> {
    pub(crate) fn new(cadence: fn(P::Cut) -> u64) -> Self {
        Self {
            cadence,
            last_processed: P::Cut::NONE,
            flush_supported: false,
            position: PhantomData,
        }
    }

    /// Lets a spill-path replay test pass the driver's flush-supported gate.
    pub(crate) fn with_flush_supported(mut self, supported: bool) -> Self {
        self.flush_supported = supported;
        self
    }

    /// Sets the loader's frontier, hence the insertion bound that caps an
    /// `Empty` cell's first anchor.
    pub(crate) fn with_last_processed(mut self, cut: P::Cut) -> Self {
        self.last_processed = cut;
        self
    }
}

impl<P: IndexPosition> Loader<P> for CadenceLoader<P> {
    type Error = Infallible;

    fn load(
        &self,
        _ks: &KeySpaceDesc,
        _position: WalPosition,
    ) -> Result<IndexTable<P>, Infallible> {
        Ok(IndexTable::default())
    }

    fn index_reader(&self, _position: WalPosition) -> Result<WalRandomRead, Infallible> {
        Ok(WalRandomRead::Mapped(Bytes::new()))
    }

    fn flush_supported(&self) -> bool {
        self.flush_supported
    }

    fn flush(&self, _ks: KeySpace, _data: &IndexTable<P>) -> Result<WalPosition, Infallible> {
        assert!(self.flush_supported, "the cadence loader never flushes");
        Ok(WalPosition::test_value(1))
    }

    fn last_processed_wal_position(&self) -> P::Cut {
        self.last_processed
    }

    fn current_wal_position(&self) -> P::Offset {
        P::cut_offset(P::Cut::NONE)
    }

    fn min_wal_position(&self) -> P::Offset {
        P::cut_offset(P::Cut::NONE)
    }

    fn flushed_at_bytes(&self, cut: P::Cut) -> u64 {
        (self.cadence)(cut)
    }
}

/// A position that orders by `ordinal` alone, as a version-carrying position
/// orders by version, while also carrying a stored `address`. Two values with
/// the same ordinal and different addresses are `==` yet physically distinct:
/// exactly the shape of a relocation re-point.
#[derive(Copy, Clone, Debug)]
pub(crate) struct LogicalPosition {
    pub(crate) ordinal: u64,
    pub(crate) address: u32,
}

impl LogicalPosition {
    pub(crate) fn new(ordinal: u64, address: u32) -> Self {
        Self { ordinal, address }
    }
}

impl PartialEq for LogicalPosition {
    fn eq(&self, other: &Self) -> bool {
        self.ordinal == other.ordinal
    }
}
impl Eq for LogicalPosition {}
impl PartialOrd for LogicalPosition {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for LogicalPosition {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.ordinal.cmp(&other.ordinal)
    }
}
impl std::hash::Hash for LogicalPosition {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.ordinal.hash(state);
    }
}

/// The kind-bearing form of [`LogicalPosition`]; orders and compares by
/// ordinal only.
#[derive(Copy, Clone, Debug)]
pub(crate) struct LogicalTagged {
    pub(crate) position: LogicalPosition,
    pub(crate) kind: IndexEntryKind,
}

impl PartialEq for LogicalTagged {
    fn eq(&self, other: &Self) -> bool {
        self.position == other.position
    }
}
impl Eq for LogicalTagged {}
impl PartialOrd for LogicalTagged {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for LogicalTagged {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.position.cmp(&other.position)
    }
}
impl std::hash::Hash for LogicalTagged {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.position.hash(state);
    }
}

impl TaggedPosition for LogicalTagged {
    type Position = LogicalPosition;

    fn into_update_position(self) -> LogicalPosition {
        self.position
    }

    fn kind(self) -> IndexEntryKind {
        self.kind
    }

    fn replace_position(&mut self, position: LogicalPosition) {
        self.position = position;
    }

    fn same_physical(&self, other: &Self) -> bool {
        self.position.ordinal == other.position.ordinal
            && self.position.address == other.position.address
            && self.kind == other.kind
    }
}

impl IndexPosition for LogicalPosition {
    type Cut = TestCut;
    type Offset = u64;
    type Tagged = LogicalTagged;
    type Extra = CadenceEntryExtra<TestCut>;
    type RequestCut = TestCut;

    const SEPARATE_CADENCE: bool = true;
    const DROP_SUPERSEDED: bool = true;
    // [ordinal: u64][address | kind << 30: u32], the native flat row size.
    const LENGTH: usize = 12;
    const INVALID: Self = Self {
        ordinal: u64::MAX,
        address: u32::MAX,
    };
    const OFFSET_END: u64 = u64::MAX;

    fn request_cut(cut: TestCut) -> TestCut {
        cut
    }

    fn requested_cut(cut: TestCut) -> Option<TestCut> {
        Some(cut)
    }

    fn cut_offset(cut: TestCut) -> u64 {
        cut.0
    }

    fn offset_cut(offset: u64) -> TestCut {
        TestCut(offset)
    }

    fn tail(offset: u64) -> Self {
        Self::new(offset, 0)
    }

    fn is_valid(self) -> bool {
        self.ordinal != u64::MAX
    }

    fn frontier(self) -> TestCut {
        TestCut(self.ordinal)
    }

    fn below(self, cut: TestCut) -> bool {
        self.ordinal < cut.0
    }

    fn precedes(self, other: Self) -> bool {
        self.ordinal < other.ordinal
    }

    fn tag(self, kind: IndexEntryKind) -> LogicalTagged {
        LogicalTagged {
            position: self,
            kind,
        }
    }

    fn write_flat<B: BufMut>(&self, kind: u8, buf: &mut B) {
        buf.put_u64(self.ordinal);
        buf.put_u32(self.address | (u32::from(kind) << 30));
    }

    fn read_flat_tagged_at(buf: &[u8], at: usize) -> LogicalTagged {
        let mut row = &buf[at..at + Self::LENGTH];
        let ordinal = row.get_u64();
        let word = row.get_u32();
        Self::new(ordinal, word & 0x3FFF_FFFF).tag(IndexEntryKind::from_u8((word >> 30) as u8))
    }

    fn write_blob<B: BufMut>(&self, buf: &mut B) {
        buf.put_u64(self.ordinal);
        buf.put_u32(self.address);
    }

    fn read_blob<B: Buf>(buf: &mut B) -> Self {
        let ordinal = buf.get_u64();
        Self::new(ordinal, buf.get_u32())
    }

    /// The hybrid policy: a commit never moves a cell's frontier back.
    fn committed_cut(old: TestCut, new: TestCut) -> TestCut {
        old.max(new)
    }

    /// The hybrid policy: the anchor never sits above the loader's insertion
    /// bound, because a lower version can still arrive in the same cell.
    fn anchor_cut(
        first: LogicalPosition,
        _tracked: LastProcessed,
        bound: impl FnOnce() -> TestCut,
    ) -> TestCut {
        first.frontier().min(bound())
    }
}
