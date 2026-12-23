//! Experimental building blocks for a physically sharded, authoritative Value WAL.
//!
//! This module is opt-in and does not replace [`crate::db::Db`]. Physical addresses
//! are deliberately separate from logical mutation versions. See
//! `docs/distributed/ARCHITECTURE.md` for the leased NVMe-oF design: the
//! recovery and publication contract and the supported subset. No wire format
//! or disk-format stability is promised yet.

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
pub mod durability;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "writers and readers move to this format in the next change"
    )
)]
pub(crate) mod frame;
pub mod group;
pub(crate) mod hybrid;
pub use hybrid::position::HYBRID_POSITION_ENCODED_LEN;
pub mod native_publication;
pub mod nvmeof;
pub mod owner_events;
pub mod pm_qos;
pub mod r1_events;
pub mod reference_directory;
pub mod remote_db;
pub mod sequence;
pub(crate) mod shape_compat;
pub mod shard_lock;
pub mod storage;
pub mod sui;
pub(crate) mod sys;
pub mod tcp;
pub mod types;
pub mod write_timeline;

#[cfg(test)]
#[path = "group_model_tests.rs"]
mod group_model;
#[cfg(test)]
#[path = "model_tests.rs"]
mod model;
#[cfg(test)]
pub(crate) mod test_bounds;
