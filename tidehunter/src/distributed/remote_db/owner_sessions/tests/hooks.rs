use super::super::OwnerConnections;
use crate::distributed::remote_db::write_core::core::WriteCore;
use crate::distributed::tcp::{Client, TcpError};

impl WriteCore {
    pub(in super::super) fn arm_owner_fault(&self, client: &mut Client) {
        client.fault = self.test_hooks.lock().owner_fault.clone();
    }

    pub(in super::super) fn owner_connect_fault(&self) -> Option<TcpError> {
        let fault = self.test_hooks.lock().owner_fault.clone()?;
        (fault.exchange == "connect").then(|| fault.fire())
    }
}

impl OwnerConnections {
    pub(in crate::distributed::remote_db) fn break_sessions_for_test(&mut self) -> usize {
        let open = self.sessions.iter_mut().flatten();
        open.map(Client::break_session_for_test).count()
    }
}
