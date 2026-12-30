//! The points where tests observe or script the readiness waits. Production
//! builds compile each of them to nothing.

#[path = "hooks/disabled.rs"]
mod imp;

pub(in crate::distributed::tcp) use imp::*;
