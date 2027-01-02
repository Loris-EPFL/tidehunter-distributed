//! The points where tests observe or script the readiness waits. Production
//! builds compile each of them to nothing.

#[cfg(not(test))]
#[path = "hooks/disabled.rs"]
mod imp;
#[cfg(test)]
#[path = "tests/hooks.rs"]
mod imp;

pub(in crate::distributed::tcp) use imp::*;
