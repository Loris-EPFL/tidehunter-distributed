//! The group constructor that only tests use.

use super::*;
use crate::distributed::codec::BatchLimits;
use crate::key_shape::KeyShape;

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
