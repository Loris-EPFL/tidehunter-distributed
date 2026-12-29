//! What a test observes and injects per owner poller. Empty outside tests.

#[cfg(not(test))]
#[derive(Default)]
pub(super) struct PollHooks;

#[cfg(not(test))]
impl PollHooks {
    /// `wait_through` asks the owner to sync.
    pub(super) fn nudged(&self) {}
    /// The poller enters its idle park.
    pub(super) fn parking(&self) {}
    /// The poller left its idle park.
    pub(super) fn parked(&self) {}
    /// The outcome of one progress poll, as the poller sees it.
    pub(super) fn polled<T>(&self, outcome: T) -> T {
        outcome
    }
}

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
#[cfg(test)]
pub(super) use enabled::PollHooks;
#[cfg(test)]
pub(in crate::distributed::remote_db) use enabled::truncation_count_for_test;
