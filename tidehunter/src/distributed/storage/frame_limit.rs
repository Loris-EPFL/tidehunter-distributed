//! The limit of one frame's batches and record descriptors. A coordinator
//! splits its windows by the same formula, so the values stay until
//! `max_reference_metadata_bytes` leaves the configuration: a looser owner or
//! coordinator would let one side build a frame the other refuses.
use super::StorageError;
use crate::distributed::types::RecordDescriptor;

const MAX_FRAME_BATCHES: usize = 1024;
const ROOT_CHARGE: usize = 29_032;
const BATCH_CHARGE: usize = 176;
const BASE_CHARGED_ENTRIES: usize = 64;
const MAX_CHARGED_ENTRIES: usize = 8192;
const BYTES_PER_CHARGED_ENTRY: usize = 64;
const HEADROOM_DIVISOR: usize = 16;

/// Refuse a frame of `batches` batches holding `descriptors` records. It
/// allocates nothing and reads no state.
pub(crate) fn check_frame_capacity(
    max_batches: usize,
    max_metadata_bytes: usize,
    batches: usize,
    descriptors: usize,
) -> Result<(), StorageError> {
    if max_batches == 0 || max_batches > 1_000_000 || max_metadata_bytes < ROOT_CHARGE {
        return Err(StorageError::Invalid("invalid reference metadata budget"));
    }
    let bytes = batches
        .checked_mul(BATCH_CHARGE)
        .and_then(|n| {
            descriptors
                .checked_mul(size_of::<RecordDescriptor>())
                .and_then(|d| n.checked_add(d))
        })
        .and_then(|n| n.checked_add(ROOT_CHARGE))
        .ok_or(StorageError::Capacity)?;
    let headroom = (max_metadata_bytes - ROOT_CHARGE) / HEADROOM_DIVISOR;
    let fixed = (headroom / BYTES_PER_CHARGED_ENTRY)
        .min(MAX_CHARGED_ENTRIES - BASE_CHARGED_ENTRIES)
        * BYTES_PER_CHARGED_ENTRY;
    if batches > max_batches.min(MAX_FRAME_BATCHES)
        || bytes
            .checked_add(fixed)
            .is_none_or(|bytes| bytes > max_metadata_bytes)
    {
        return Err(StorageError::Capacity);
    }
    Ok(())
}
