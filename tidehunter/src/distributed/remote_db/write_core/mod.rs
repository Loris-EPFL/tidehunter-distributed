//! Bounded caller allocation, per-owner handoff and publication state.
//!
//! When parallel publication is disabled, publication is one pass at a time:
//! the publication actor owns the normal path and an owner worker may run the
//! same pass inline (`publisher_actor`). Both take one publication lock, so
//! `PublisherState` has one writer at a time. When it is enabled, harvesters
//! publish their own frames and the actor is an off-path tracker. Callers
//! observe the published watermark through `PublishedFloor` and park on it;
//! cold paths send control requests.
//!
//! Lock order: the fresh-range gate, then key shards in ascending index, then
//! owner order; release all of them before taking slot data. Admission is never
//! held with any of these locks or across encoding, owner I/O or index flush.
//! The publication actor takes a range-gate snapshot and releases it before it
//! touches any index, owner or slot lock, so the gate can never close a cycle
//! with the caller's allocate transaction. The publication lock is below the
//! owner worker's `Client` mutex on the inline path (that worker takes the
//! publication lock last) and no holder of the publication lock takes a
//! `Client`, owner-queue or flight lock.

pub(super) mod allocation;
pub(crate) mod completion;
mod control;
pub(super) mod core;
mod dependencies;
mod drop_cells;
mod floor;
pub(super) mod inflight;
pub(super) mod operation_hash;
#[cfg(test)]
mod outcome_deadline_tests;
pub(super) mod owner_queue;
pub(super) mod owner_sender;
pub(in crate::distributed::remote_db) mod publisher_actor;
#[cfg(test)]
mod put_stage_tests;
mod range;
pub(super) mod receipts;
#[cfg(test)]
mod resume_tests;
#[cfg(test)]
mod scenario_tests;
mod sequencer;
#[cfg(test)]
pub(super) mod test_completion;
pub(super) mod transport_budget;
mod worker;
pub(super) mod worker_group;
pub(super) mod write;

use super::DependencyKey;
use crate::key_shape::KeySpace;

type Dependency = (KeySpace, DependencyKey);

fn shard_count(parallelism: usize) -> usize {
    parallelism
        .saturating_mul(8)
        .clamp(64, 4096)
        .next_power_of_two()
}
