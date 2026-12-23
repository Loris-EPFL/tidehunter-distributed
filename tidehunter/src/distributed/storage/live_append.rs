//! Test writer of a live log: what the coordinator and the owner's adoption do
//! for one frame.
use super::*;
use crate::distributed::nvmeof::live_storage::{LiveGroupDescriptor, LiveWriteExtent};
use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;

/// Leased-route position for a frame of `span` bytes: the open extent when the
/// frame fits, otherwise the next extent after closing the open one behind a
/// skip marker (or exactly at its end).
pub(crate) fn live_fixture_extent(
    log: &PartitionLog,
    authority: RequestAuthority,
    span: u64,
) -> Result<(LiveWriteExtent, u64), StorageError> {
    let open = log
        .state
        .lock()
        .open_live_extent
        .as_ref()
        .map(|open| (open.extent.clone(), open.adoption.adopted_end));
    match open {
        Some((extent, end)) if end + span <= extent.end => Ok((extent, end)),
        Some((extent, end)) => {
            if end < extent.end {
                let marker = tail_marker_offset(end, extent.end);
                write_live_fixture(&extent, marker, CrcFrame::skip_marker().as_ref());
            }
            log.adopt_live_extent(authority, extent.token, end, true)?;
            let next = log.lease_live_extent(authority)?.0;
            let start = next.start;
            Ok((next, start))
        }
        None => {
            let next = log.lease_live_extent(authority)?.0;
            let start = next.start;
            Ok((next, start))
        }
    }
}

pub(crate) fn write_live_fixture(extent: &LiveWriteExtent, offset: u64, bytes: &[u8]) {
    OpenOptions::new()
        .write(true)
        .open(&extent.segment.path)
        .unwrap()
        .write_all_at(bytes, offset % extent.segment.bytes)
        .unwrap();
}

/// Where the coordinator writes the tail marker of an extent whose frames end
/// at `end < extent_end`: at the next page boundary, or right after the frames
/// when they end in the extent's last page.
pub(crate) fn tail_marker_offset(end: u64, extent_end: u64) -> u64 {
    let page = crate::distributed::group::packed::page_ceil(end);
    if page < extent_end { page } else { end }
}

/// Write `batches` as one frame on the leased route and adopt it, closing the
/// extent when the frame fills it. Returns the adopted receipts.
pub(crate) fn append_frame(
    log: &PartitionLog,
    authority: RequestAuthority,
    batches: Vec<CompleteBatch>,
) -> Result<Vec<AppendedBatch>, StorageError> {
    let config = log.config();
    let count = batches.len();
    let shape = log.shape.load();
    let group = CompleteGroup::new(
        shape.as_ref(),
        batches,
        config.batch_limits,
        config.group_limits,
    )?;
    let span = group.len() as u64;
    let (extent, offset) = live_fixture_extent(log, authority, span)?;
    let (_, frame) = LiveGroupDescriptor::from_group(&group, &log_stream(config), offset)?;
    write_live_fixture(&extent, offset, &frame);
    let through = offset + span;
    log.adopt_live_extent(authority, extent.token, through, through == extent.end)?;
    log.receipt_page(log.receipt_count() - count, count)
}
