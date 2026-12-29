//! Points of the lease cell that a test counts or interposes on. Production
//! builds compile them to nothing.

#[cfg(not(test))]
#[path = "hooks/disabled.rs"]
mod imp;
#[cfg(test)]
#[path = "tests/hooks.rs"]
mod imp;

pub(super) use imp::*;
