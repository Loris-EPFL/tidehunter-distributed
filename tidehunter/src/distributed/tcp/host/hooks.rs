//! What tests substitute in the host: a failure at a persisted lifecycle step
//! and the ordinary-file live target. Production builds compile both to
//! nothing.

#[cfg(not(any(test, feature = "test-utils")))]
#[path = "hooks/disabled.rs"]
mod imp;
#[cfg(any(test, feature = "test-utils"))]
#[path = "tests/hooks.rs"]
mod imp;

pub(super) use imp::*;
