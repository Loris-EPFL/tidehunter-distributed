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

pub mod codec;
pub(crate) mod frame;
pub mod group;
#[cfg(test)]
#[path = "group_model_tests.rs"]
mod group_model;
pub(crate) mod shape_compat;
pub(crate) mod sys;
pub mod types;
