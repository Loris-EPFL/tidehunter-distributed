//! Points of the inventory's durable steps where a test parks a thread or fails
//! the step. Production builds compile each of them to nothing.

#[cfg(not(test))]
#[path = "hooks/disabled.rs"]
mod imp;
#[cfg(test)]
#[path = "tests/hooks.rs"]
mod imp;

pub(in crate::distributed::tcp) use imp::*;
