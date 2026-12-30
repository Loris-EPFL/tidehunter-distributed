//! The points where tests fail the accept loop. Production builds call the
//! operating system directly.

#[path = "hooks/disabled.rs"]
mod imp;

pub(super) use imp::*;
