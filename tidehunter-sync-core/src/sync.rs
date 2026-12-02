//! The one place the synchronisation types are selected.
//!
//! Production and ordinary tests build this crate without the `shuttle`
//! feature and see the standard library types. The model tests build it with
//! `--features shuttle` and see shuttle's instrumented replacements, so the
//! models execute the same source with the scheduler in control.
//!
//! The channel error types are not selected: shuttle re-exports the standard
//! library's `RecvTimeoutError` and `TrySendError`, so a caller matches the
//! same variants in both builds.

#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::mpsc::{Receiver, SyncSender, sync_channel};
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::sync::mpsc::{Receiver, SyncSender, sync_channel};

#[cfg(feature = "shuttle")]
pub(crate) use shuttle::thread::JoinHandle;
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::thread::JoinHandle;

pub(crate) use std::sync::mpsc::TrySendError;

/// Spawn a named thread with the selected runtime.
///
/// `std::thread::Builder` names the OS thread; shuttle's builder records the
/// name for its scheduler trace. Both return an `io::Result`.
pub(crate) fn spawn_named(
    name: &str,
    task: impl FnOnce() + Send + 'static,
) -> std::io::Result<JoinHandle<()>> {
    #[cfg(feature = "shuttle")]
    {
        shuttle::thread::Builder::new()
            .name(name.to_owned())
            .spawn(task)
    }
    #[cfg(not(feature = "shuttle"))]
    {
        std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(task)
    }
}
