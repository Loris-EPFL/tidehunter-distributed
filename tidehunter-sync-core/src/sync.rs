//! The one place the synchronisation types are selected.
//!
//! Production and ordinary tests build this crate without the `shuttle`
//! feature and see the standard library types. The model tests build it with
//! `--features shuttle` and see shuttle's instrumented replacements, so the
//! models execute the same source with the scheduler in control.

#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

/// Used by the pending-queue shuttle model only.
#[cfg(all(feature = "shuttle", test))]
pub(crate) use shuttle::sync::mpsc::sync_channel;
