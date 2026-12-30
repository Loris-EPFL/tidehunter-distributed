//! Cut-front, latch and allocation-watermark contract.

use super::allocation::UNSET_OFFSET;
use super::cut::{
    AppliedFront, CutCell, CutLatches, PublishedFront, ValueBytes, compose_last_processed,
};
use super::{AllocationView, CutFront, CutSources, allocation_capacity, next_stored_target};
use crate::distributed::hybrid::region::StreamFront;
use crate::distributed::types::BatchVersion;
use crate::index::position::IndexCut;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

mod access;

fn v(epoch: u64, sequence: u64) -> BatchVersion {
    BatchVersion { epoch, sequence }
}

fn view(generation: u64) -> AllocationView {
    let view = AllocationView::new(1);
    view.publish_generation(0, generation);
    view
}
