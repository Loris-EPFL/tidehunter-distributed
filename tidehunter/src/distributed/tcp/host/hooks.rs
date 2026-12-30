//! What tests substitute in the host: a failure at a persisted lifecycle step
//! and the ordinary-file live target. Production builds compile both to
//! nothing.

#[path = "hooks/disabled.rs"]
mod imp;

pub(super) use imp::*;
