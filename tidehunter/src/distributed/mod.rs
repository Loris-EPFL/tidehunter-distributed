//! The distributed engine: a value WAL sharded over storage nodes, which keeps
//! the guarantees of the single-node [`crate::db::Db`].
//!
//! It is opt-in (feature `experimental-distributed`) and does not replace
//! [`crate::db::Db`]. Physical addresses are separate from logical mutation
//! versions. No wire or disk format stability is promised yet.

#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::undocumented_unsafe_blocks,
    clippy::multiple_unsafe_ops_per_block,
    clippy::mutex_atomic,
    clippy::await_holding_lock,
    clippy::await_holding_refcell_ref,
    clippy::arc_with_non_send_sync,
    unsafe_op_in_unsafe_fn
)]

/// Largest frame of the log, header included: the one length bound of its
/// writer and of every reader. It is above what any extent holds and below the
/// native codec bound.
pub(crate) const MAX_FRAME_BYTES: usize = (1 << 30) - 4096;

pub mod codec;
pub mod db;
pub(crate) mod durability;
pub(crate) mod frame;
pub mod group;
pub(crate) mod hybrid;
pub(crate) mod native_publication;
pub mod nvmeof;
pub mod pm_qos;
pub mod remote_db;
pub(crate) mod shape_compat;
pub(crate) mod shard_lock;
pub(crate) mod sharded_counter;
pub mod storage;
pub(crate) mod sys;
pub mod tcp;
pub mod types;

#[cfg(test)]
#[path = "group_model_tests.rs"]
mod group_model;
#[cfg(test)]
#[path = "model_tests.rs"]
mod model;
#[cfg(test)]
pub(crate) mod test_bounds;
