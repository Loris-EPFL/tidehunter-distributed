//! The one place the synchronisation types are selected.
//!
//! Production and ordinary tests build this crate without a model feature and
//! see the standard library types. The model tests build it with
//! `--features shuttle` or `--features loom` and see the instrumented
//! replacements, so the models execute the same source with the checker in
//! control. Shuttle explores schedules but runs every atomic as `SeqCst`;
//! Loom explores the orderings, with the limits the crate README states.

#[cfg(all(feature = "shuttle", feature = "loom"))]
compile_error!("the `shuttle` and `loom` features select different types; enable only one");
#[cfg(all(feature = "loom", not(debug_assertions)))]
compile_error!("the `loom` feature is for model tests only and never for a release build");

#[cfg(feature = "loom")]
pub(crate) use loom::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
#[cfg(all(feature = "shuttle", not(feature = "loom")))]
pub(crate) use shuttle::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
#[cfg(not(any(feature = "shuttle", feature = "loom")))]
pub(crate) use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

#[cfg(feature = "loom")]
pub(crate) use loom::sync::{Arc, Condvar, Mutex, MutexGuard};
#[cfg(all(feature = "shuttle", not(feature = "loom")))]
pub(crate) use shuttle::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
/// Loom's locks return the standard library's poison error.
#[cfg(feature = "loom")]
pub(crate) use std::sync::PoisonError;
#[cfg(not(any(feature = "shuttle", feature = "loom")))]
pub(crate) use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

/// Used by the pending-queue shuttle model only.
#[cfg(all(feature = "shuttle", test))]
pub(crate) use shuttle::sync::mpsc::sync_channel;
