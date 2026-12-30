//! Points of the inventory's durable steps where a test parks a thread or fails
//! the step. Production builds compile each of them to nothing.

#[path = "hooks/disabled.rs"]
mod imp;

pub(in crate::distributed::tcp) use imp::*;
