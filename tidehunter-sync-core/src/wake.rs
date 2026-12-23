//! A worker's wait whose channel sends are not what wakes it.
//!
//! Producers publish (a channel send, a queue entry, or dropping the sender)
//! and then `unpark` the worker. The worker waits with [`check_park_check`].

/// Returns what `check` finds, parking once only when it finds nothing. The
/// check right before the park keeps a message whose wake token an earlier park
/// consumed from being stranded. `None` after a wake or a timeout that brought
/// nothing: the caller's loop checks again.
pub fn check_park_check<T>(mut check: impl FnMut() -> Option<T>, park: impl FnOnce()) -> Option<T> {
    check().or_else(|| {
        park();
        check()
    })
}

#[cfg(all(test, feature = "shuttle"))]
mod model_tests;
