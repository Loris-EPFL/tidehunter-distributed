//! The persisted lifecycle boundaries, where a test can abandon an operation.
//! Nothing happens at them outside tests.

#[cfg(not(test))]
pub(super) fn step(_step: super::AuthorityStep) -> std::io::Result<()> {
    Ok(())
}

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
#[cfg(test)]
pub(super) use enabled::{set_step_hook, step};
