//! The points where tests observe or steer the control owner. Production
//! builds compile each of them to nothing; no hook takes a lock or orders
//! memory there.

#[cfg(not(test))]
#[path = "hooks/disabled.rs"]
mod imp;
#[cfg(test)]
#[path = "tests/hooks.rs"]
mod imp;

pub(in crate::distributed::tcp) use imp::*;
