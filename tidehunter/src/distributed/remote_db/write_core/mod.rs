//! Bounded caller allocation, per-owner handoff and publication state.
//!
//! Harvesters publish their own frames. One tracker thread (`publisher_actor`)
//! owns `PublisherState` and advances the global state. Callers observe the
//! published watermark through `PublishedFloor` and park on it; cold paths
//! send control requests.
//!
//! Lock order: the fresh-range gate, then owner order, which covers only the
//! draw of an owner and a global sequence; slot data is taken after both.
//! Admission is never held with any of these locks or across encoding, owner
//! I/O or index flush.
//! The publication actor takes a range-gate snapshot and releases it before it
//! touches any index, owner or slot lock, so the gate can never close a cycle
//! with the caller's allocate transaction. The tracker takes no `Client`,
//! owner-queue or flight lock.

pub(super) mod allocation;
pub(crate) mod completion;
mod confirmed_mark;
mod control;
pub(super) mod core;
mod drop_cells;
mod floor;
pub(crate) mod hooks;
#[cfg(test)]
mod outcome_deadline_tests;
pub(super) mod owner_queue;
pub(super) mod owner_sender;
pub(in crate::distributed::remote_db) mod publisher_actor;
mod range;
#[cfg(test)]
mod resume_tests;
#[cfg(test)]
mod scenario_tests;
mod sequencer;
mod stop_writes;
pub(super) mod stream_room;
#[cfg(test)]
pub(super) mod test_completion;
pub(super) mod transport_budget;
mod worker;
pub(super) mod worker_group;
pub(super) mod write;
#[cfg(feature = "test-utils")]
pub(crate) mod write_hold;
