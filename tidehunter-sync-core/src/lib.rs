//! Lock-free synchronisation cores shared by the distributed paths.
//!
//! This crate exists so the lock-free write- and read-path state machines can
//! be executed by the `shuttle` and `loom` checkers without building the
//! service, its I/O and its metrics into the model. The production build and
//! every ordinary unit test select the standard library synchronisation types;
//! only the `shuttle` or `loom` feature swaps them (see the private `sync`
//! module) and compiles the models. `tidehunter` depends on this crate without
//! either feature, so no model dependency ever reaches a release binary.
//!
//! Models live next to the code they model and run with
//! `cargo test -p tidehunter-sync-core --features shuttle` (or `loom`). See
//! the crate README for the crate justification, the modelled invariants and
//! the next models.

// Loom's atomics hold their state outside the value, so clippy takes a method
// that changes one for a pure getter. The std builds keep the lint.
#![cfg_attr(
    feature = "loom",
    allow(
        clippy::must_use_candidate,
        reason = "false positive on methods that mutate a Loom atomic"
    )
)]

mod cache_line;
mod sync;

pub use cache_line::CacheLine;

pub mod admission;
pub mod floor;
pub mod ledger;
pub mod owed;
pub mod pending;
pub mod range_flag;
pub mod read;
pub mod slots;
pub mod wake;
