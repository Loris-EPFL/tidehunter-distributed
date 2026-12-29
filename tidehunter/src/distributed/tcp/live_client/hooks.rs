//! Events of the write path that a test observes or changes. Without
//! `cfg(test)` the state has no size and every method is empty or returns the
//! value that leaves the path unchanged.

#[cfg(not(test))]
#[path = "hooks/disabled.rs"]
mod imp;
#[cfg(test)]
#[path = "hooks/enabled.rs"]
mod imp;

pub(super) use imp::{QueueHooks, WriterHooks};
