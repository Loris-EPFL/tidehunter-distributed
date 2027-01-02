//! The points where tests observe or steer the sessions and the client.
//! Production builds compile each of them to nothing.

#[path = "hooks/disabled.rs"]
mod imp;

pub(in crate::distributed::tcp) use imp::*;
