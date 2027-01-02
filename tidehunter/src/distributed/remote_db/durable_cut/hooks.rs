//! What a test observes and injects per owner poller. Empty outside tests.

#[derive(Default)]
pub(super) struct PollHooks;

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
