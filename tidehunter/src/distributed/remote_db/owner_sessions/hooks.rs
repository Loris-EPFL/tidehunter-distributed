//! Owner exchange faults a test injects into maintenance sessions. Empty
//! outside tests.

#[cfg(not(test))]
mod disabled {
    use crate::distributed::remote_db::write_core::core::WriteCore;
    use crate::distributed::tcp::{Client, TcpError};

    impl WriteCore {
        pub(in super::super) fn arm_owner_fault(&self, _client: &mut Client) {}
        pub(in super::super) fn owner_connect_fault(&self) -> Option<TcpError> {
            None
        }
    }
}

#[cfg(test)]
#[path = "tests/hooks.rs"]
mod enabled;
