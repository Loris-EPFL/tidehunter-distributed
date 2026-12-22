//! Lock-free synchronisation cores shared by the distributed paths.
//!
//! This crate exists so the lock-free write- and read-path state machines can
//! be executed by the `shuttle` scheduler without building the service, its
//! I/O and its metrics into the model. The production build and every ordinary
//! unit test select the standard library synchronisation types; only the
//! `shuttle` feature swaps them (see the private `sync` module) and compiles
//! the models. `tidehunter` depends on this crate without that feature, so no
//! model dependency ever reaches a release binary.
//!
//! Models live next to the code they model and run with
//! `cargo test -p tidehunter-sync-core --features shuttle`. See the crate
//! README for the crate justification, the modelled invariants and the next
//! models.

mod sync;

pub mod floor;
pub mod pending;
pub mod range_flag;
pub mod read;
pub mod slots;
