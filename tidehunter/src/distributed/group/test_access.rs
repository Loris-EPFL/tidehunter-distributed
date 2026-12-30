//! Constructors and encoders that only tests use.

use super::*;
use crate::distributed::codec::BatchLimits;
use crate::key_shape::KeyShape;

/// The batch lists tests build their frames from.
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

impl IntoFrameBatches for Vec<CompleteBatch> {
    fn into_frame_batches(self) -> FrameBatches {
        self.into_iter().map(Arc::new).collect()
    }
}

impl LiveFrame {
    /// [`Self::new`] over any batch list.
    pub(crate) fn of(
        batches: impl IntoFrameBatches,
        limits: GroupLimits,
    ) -> Result<Self, GroupError> {
        Self::new(batches.into_frame_batches(), limits)
    }

    /// Bytes of the frame of `batches`, header included.
    pub(crate) fn frame_len_for_batches<B: Borrow<CompleteBatch>>(
        batches: &[B],
    ) -> Result<usize, GroupError> {
        Ok(FRAME_HEADER_LEN + CompleteGroup::encoded_len_for_batches(batches)?)
    }

    /// Encode this frame at `at` inside a larger page buffer whose first byte is
    /// at log offset `base`. Bytes outside the frame are untouched.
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

impl CompleteGroup {
    /// Validates every batch against the storage schema before producing an
    /// emit-ready group. A batch constructed against another schema is rejected.
    pub(crate) fn new(
        shape: &KeyShape,
        batches: Vec<CompleteBatch>,
        batch_limits: BatchLimits,
        limits: GroupLimits,
    ) -> Result<Self, GroupError> {
        check_batches(shape, &batches, batch_limits, limits)?;
        Ok(Self {
            batch_offsets: offsets(&batches).collect(),
            batches,
        })
    }
}

/// Check the batches of one frame against the schema and limits.
fn check_batches<B: Borrow<CompleteBatch>>(
    shape: &KeyShape,
    batches: &[B],
    batch_limits: BatchLimits,
    limits: GroupLimits,
) -> Result<(), GroupError> {
    batch_limits.validate()?;
    frame_len_of(batches, limits)?;
    for batch in batches {
        batch.borrow().validate_for(shape, batch_limits)?;
    }
    Ok(())
}
