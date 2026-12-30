//! The points where tests fail the accept loop. Production builds call the
//! operating system directly.

#[cfg(not(test))]
#[path = "hooks/disabled.rs"]
mod imp;
#[cfg(test)]
#[path = "tests/hooks.rs"]
mod imp;

pub(super) use imp::*;
