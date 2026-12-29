#[derive(Default)]
pub(in crate::distributed::tcp::coordinator_lease) struct Hooks {}

impl Hooks {
    pub(in crate::distributed::tcp::coordinator_lease) fn granted(&self) {}

    pub(in crate::distributed::tcp::coordinator_lease) fn before_park(&self) {}
}
