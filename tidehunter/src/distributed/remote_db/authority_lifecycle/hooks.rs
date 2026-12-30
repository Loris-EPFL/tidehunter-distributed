//! The persisted lifecycle boundaries, where a test can abandon an operation.
//! Nothing happens at them outside tests.

pub(super) fn step(_step: super::AuthorityStep) -> std::io::Result<()> {
    Ok(())
}
