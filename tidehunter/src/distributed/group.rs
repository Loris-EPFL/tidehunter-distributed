//! The whole application batches of one log frame (`super::frame`).
//!
//! Only an accepted frame whose batches all decode makes any of them
//! authority-eligible. A record read alone NEVER authorizes recovery. The
//! caller must authenticate and fence all members before emitting a frame.
//!
//! Storage must fail closed on uncertain I/O and discover recovery frames only
//! at registered fragment boundaries. A frame occupies one fragment; splitting a
//! native-sized batch across frames is deliberately unsupported, not silently
//! substituted for atomicity. Native `Db`'s accepted batch API remains unchanged.
//!
//! Tidehunter §§3.1/3.3 and `wal_replay.rs` supply the complete atomic replay rule.
//! TiKV Raft Engine's caller grouping motivates barrier amortization only:
//! https://github.com/tikv/raft-engine/blob/master/src/write_barrier.rs
//!
//! Frames lie back to back at their exact 8-aligned length; the 4 KiB page is
//! only the unit a writer writes ([`packed`]).

use super::codec::{BatchLimits, CodecError, CompleteBatch};
use super::frame::{self, BatchSource, FrameError, Stream};
use crate::key_shape::KeyShape;
use minibytes::Bytes;
use smallvec::SmallVec;
use std::borrow::Borrow;
use std::fmt;
use std::sync::Arc;

pub(crate) mod packed;
#[cfg(test)]
mod tests;

pub(crate) const FRAME_HEADER_LEN: usize = frame::FRAME_HEADER_LEN;
/// The unit of a write to the log's namespace.
pub const LIVE_BLOCK_SIZE: usize = 4096;
const FRAME_MAX_EXCLUSIVE: usize = 1 << 30;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct GroupLimits {
    pub max_batches: u32,
    /// Frame bytes after its header: every batch and its 0..7 padding bytes.
    pub max_encoded_bytes: usize,
}

impl GroupLimits {
    /// Only the format's own bounds, for a reader of the log.
    pub(crate) const UNBOUNDED: Self = Self {
        max_batches: 65_536,
        max_encoded_bytes: FRAME_MAX_EXCLUSIVE - FRAME_HEADER_LEN - 1,
    };

    pub fn validate(self) -> Result<(), GroupError> {
        if self.max_batches == 0
            || self.max_batches > 65_536
            || self.max_encoded_bytes < 16
            || self.max_encoded_bytes >= FRAME_MAX_EXCLUSIVE - FRAME_HEADER_LEN
        {
            return Err(GroupError::InvalidLimits);
        }
        Ok(())
    }
}

/// The batches of a decoded or to-be-appended frame.
#[derive(Clone, Debug)]
pub struct CompleteGroup {
    batches: Vec<CompleteBatch>,
    /// Offset of each batch from the start of the frame.
    batch_offsets: Vec<u32>,
    len: usize,
}

/// The batches of one frame or owner group, inline for a lone put.
pub(crate) type FrameBatches = SmallVec<[Arc<CompleteBatch>; 1]>;

/// The inputs a frame takes. Production passes [`FrameBatches`] through.
pub(crate) trait IntoFrameBatches {
    fn into_frame_batches(self) -> FrameBatches;
}

impl IntoFrameBatches for FrameBatches {
    fn into_frame_batches(self) -> FrameBatches {
        self
    }
}

impl IntoFrameBatches for Vec<Arc<CompleteBatch>> {
    fn into_frame_batches(self) -> FrameBatches {
        FrameBatches::from_vec(self)
    }
}

#[cfg(test)]
impl IntoFrameBatches for Vec<CompleteBatch> {
    fn into_frame_batches(self) -> FrameBatches {
        self.into_iter().map(Arc::new).collect()
    }
}

/// The record bytes, headers and order key of each batch, as the frame writer
/// takes them.
fn sources<B: Borrow<CompleteBatch>>(batches: &[B]) -> SmallVec<[BatchSource<'_>; 1]> {
    batches
        .iter()
        .map(|batch| {
            let batch = batch.borrow();
            BatchSource {
                sequence: batch.version().sequence,
                kind: batch.kind(),
                records: &batch.encoded()[frame::BATCH_HEADER_LEN..],
                headers: batch.headers(),
            }
        })
        .collect()
}

/// Offset of each batch from the start of the frame.
fn offsets<B: Borrow<CompleteBatch>>(batches: &[B]) -> impl Iterator<Item = u32> + '_ {
    batches.iter().scan(FRAME_HEADER_LEN, |offset, batch| {
        let current = *offset as u32;
        // Construction checked all lengths and their sum.
        *offset += live_member_block_len(batch.borrow());
        Some(current)
    })
}

/// Bytes one batch occupies in a frame: its encoding and the zero padding to
/// the next 8-byte boundary.
pub(crate) fn live_member_block_len(batch: &CompleteBatch) -> usize {
    batch.encoded().len().next_multiple_of(8)
}

/// Validated batches of one frame, not yet encoded.
#[derive(Clone)]
pub(crate) struct LiveFrame {
    /// Shared with the slot that publishes them.
    batches: FrameBatches,
    len: usize,
}

impl LiveFrame {
    /// The members are not validated again: every `CompleteBatch` constructor
    /// checks its mutations against a schema and limits, and the batches of a
    /// frame are built under its log's.
    pub(crate) fn new(
        batches: impl IntoFrameBatches,
        limits: GroupLimits,
    ) -> Result<Self, GroupError> {
        let batches = batches.into_frame_batches();
        let len = frame_len_of(&batches, limits)?;
        Ok(Self { batches, len })
    }

    /// Bytes of the frame of `batches`, header included.
    #[cfg(test)]
    pub(crate) fn frame_len_for_batches<B: Borrow<CompleteBatch>>(
        batches: &[B],
    ) -> Result<usize, GroupError> {
        Ok(FRAME_HEADER_LEN + CompleteGroup::encoded_len_for_batches(batches)?)
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn batches(&self) -> &[Arc<CompleteBatch>] {
        &self.batches
    }

    pub(crate) fn into_batches(self) -> FrameBatches {
        self.batches
    }

    /// Offset of each batch from the start of the frame.
    pub(crate) fn batch_offsets(&self) -> impl Iterator<Item = u32> + '_ {
        offsets(&self.batches)
    }

    /// The frame CRC this frame carries at `offset` of `stream`, from the
    /// headers in memory.
    pub(crate) fn crc(&self, stream: &Stream, offset: u64) -> u32 {
        // At most `FRAME_MAX_EXCLUSIVE`, so it fits.
        let body = (self.len - FRAME_HEADER_LEN) as u32;
        frame::frame_crc(stream, offset, body, &sources(&self.batches))
    }

    /// Fully initializes `frame`, the bytes at `offset` of `stream`.
    pub(crate) fn encode_into(
        &self,
        stream: &Stream,
        offset: u64,
        frame: &mut [u8],
    ) -> Result<(), GroupError> {
        if frame.len() != self.len {
            return Err(GroupError::InvalidFormat);
        }
        frame::encode(stream, offset, &sources(&self.batches), frame)?;
        Ok(())
    }

    /// Fill `out` with bytes `from..from + out.len()` of the frame at `offset`
    /// of `stream`.
    pub(crate) fn encode_range_into(
        &self,
        stream: &Stream,
        offset: u64,
        from: usize,
        out: &mut [u8],
    ) -> Result<(), GroupError> {
        frame::encode_range(stream, offset, &sources(&self.batches), from, out)?;
        Ok(())
    }

    /// Finish a frame whose batches are already in place at
    /// [`Self::batch_offsets`]: the headers, the padding and the CRC. A copy
    /// lane copies one batch away from the ordering thread; this is the only
    /// part of [`Self::encode_into`] that must still run there.
    pub(crate) fn seal_prefilled(
        &self,
        stream: &Stream,
        offset: u64,
        frame: &mut [u8],
    ) -> Result<(), GroupError> {
        if frame.len() != self.len {
            return Err(GroupError::InvalidFormat);
        }
        frame::seal(stream, offset, &sources(&self.batches), frame)?;
        Ok(())
    }

    /// Encode this frame at `at` inside a larger page buffer whose first byte is
    /// at log offset `base`. Bytes outside the frame are untouched.
    #[cfg(test)]
    pub(crate) fn encode_into_at(
        &self,
        stream: &Stream,
        base: u64,
        page: &mut [u8],
        at: usize,
    ) -> Result<(), GroupError> {
        let end = at.checked_add(self.len).ok_or(GroupError::TooLarge)?;
        let frame = page.get_mut(at..end).ok_or(GroupError::InvalidFormat)?;
        self.encode_into(stream, base + at as u64, frame)
    }
}

/// Check the batches of one frame against the schema and limits and return the
/// frame length.
fn check_batches<B: Borrow<CompleteBatch>>(
    shape: &KeyShape,
    batches: &[B],
    batch_limits: BatchLimits,
    limits: GroupLimits,
) -> Result<usize, GroupError> {
    batch_limits.validate()?;
    let len = frame_len_of(batches, limits)?;
    for batch in batches {
        batch.borrow().validate_for(shape, batch_limits)?;
    }
    Ok(len)
}

/// The frame length of `batches`, if they fit `limits` and are in log order.
fn frame_len_of<B: Borrow<CompleteBatch>>(
    batches: &[B],
    limits: GroupLimits,
) -> Result<usize, GroupError> {
    limits.validate()?;
    check_count(batches.len(), limits)?;
    let body = CompleteGroup::encoded_len_for_batches(batches)?;
    if body > limits.max_encoded_bytes {
        return Err(GroupError::TooLarge);
    }
    let mut previous: Option<&CompleteBatch> = None;
    for batch in batches {
        let batch = batch.borrow();
        if previous.is_some_and(|previous| {
            previous.id().database != batch.id().database
                || previous.version().epoch != batch.version().epoch
                || previous.version().sequence >= batch.version().sequence
        }) {
            return Err(GroupError::Order);
        }
        previous = Some(batch);
    }
    Ok(FRAME_HEADER_LEN + body)
}

impl CompleteGroup {
    /// Recheck the storage schema/limits for an immutable validated group.
    /// External bytes must pass `decode` before reaching this private fast path.
    pub(crate) fn validate_for(
        &self,
        shape: &KeyShape,
        batch_limits: BatchLimits,
        limits: GroupLimits,
    ) -> Result<(), GroupError> {
        check_batches(shape, &self.batches, batch_limits, limits).map(drop)
    }

    /// Validates every batch against the storage schema before producing an
    /// emit-ready group. A batch constructed against another schema is rejected.
    pub fn new(
        shape: &KeyShape,
        batches: Vec<CompleteBatch>,
        batch_limits: BatchLimits,
        limits: GroupLimits,
    ) -> Result<Self, GroupError> {
        let len = check_batches(shape, &batches, batch_limits, limits)?;
        Ok(Self {
            batch_offsets: offsets(&batches).collect(),
            batches,
            len,
        })
    }

    /// Accept the frame that is exactly `frame`, at `offset` of `stream`, and
    /// decode its batches as zero-copy slices of it.
    pub(crate) fn decode(
        shape: &KeyShape,
        stream: &Stream,
        offset: u64,
        frame: Bytes,
        batch_limits: BatchLimits,
        limits: GroupLimits,
    ) -> Result<Self, GroupError> {
        limits.validate()?;
        let accepted = frame::accept(&frame, stream, offset)?;
        let len = accepted.encoded_len();
        if len != frame.len() {
            return Err(GroupError::TrailingBytes);
        }
        if len - FRAME_HEADER_LEN > limits.max_encoded_bytes {
            return Err(GroupError::TooLarge);
        }
        let mut batches = Vec::new();
        let mut batch_offsets = Vec::new();
        for batch in accepted.batches() {
            check_count(batches.len() + 1, limits)?;
            batch_offsets.push(batch.offset as u32);
            batches.push(CompleteBatch::from_accepted(
                shape,
                stream,
                frame.slice(batch.offset..batch.offset + batch.encoded_len()),
                batch_limits,
            )?);
        }
        Ok(Self {
            batches,
            batch_offsets,
            len,
        })
    }

    /// Frame bytes after the header for `batches`.
    pub fn encoded_len_for_batches<B: Borrow<CompleteBatch>>(
        batches: &[B],
    ) -> Result<usize, GroupError> {
        if batches.is_empty() {
            return Err(GroupError::InvalidBatchCount);
        }
        let mut size = 0usize;
        for batch in batches.iter().map(Borrow::borrow) {
            size = size
                .checked_add(Self::encoded_member_len(batch.encoded().len())?)
                .ok_or(GroupError::TooLarge)?;
        }
        if size >= FRAME_MAX_EXCLUSIVE - FRAME_HEADER_LEN {
            return Err(GroupError::TooLarge);
        }
        Ok(size)
    }

    /// Bytes contributed by one batch. Useful for bounded queue/group admission
    /// without first allocating a group or cloning all pending batches.
    pub fn encoded_member_len(batch_len: usize) -> Result<usize, GroupError> {
        batch_len
            .checked_next_multiple_of(8)
            .ok_or(GroupError::TooLarge)
    }

    pub fn batches(&self) -> &[CompleteBatch] {
        &self.batches
    }

    /// Offset of each batch from the start of the frame.
    pub fn batch_offsets(&self) -> &[u32] {
        &self.batch_offsets
    }

    /// Bytes of the frame, header included.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Write the frame of this group for `offset` of `stream` into `out`, which
    /// is [`Self::len`] bytes.
    pub(crate) fn encode_into(
        &self,
        stream: &Stream,
        offset: u64,
        out: &mut [u8],
    ) -> Result<(), GroupError> {
        frame::encode(stream, offset, &sources(&self.batches), out)?;
        Ok(())
    }
}

fn check_count(count: usize, limits: GroupLimits) -> Result<(), GroupError> {
    if count == 0 || count > limits.max_batches as usize {
        return Err(GroupError::InvalidBatchCount);
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GroupError {
    InvalidLimits,
    InvalidBatchCount,
    TooLarge,
    InvalidFormat,
    TrailingBytes,
    /// Batches of one frame must share the database and epoch and have
    /// increasing sequences.
    Order,
    Frame(FrameError),
    Batch(CodecError),
}

impl From<CodecError> for GroupError {
    fn from(error: CodecError) -> Self {
        Self::Batch(error)
    }
}

impl From<FrameError> for GroupError {
    fn from(error: FrameError) -> Self {
        Self::Frame(error)
    }
}

impl fmt::Display for GroupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid complete persistence group: {self:?}")
    }
}

impl std::error::Error for GroupError {}
