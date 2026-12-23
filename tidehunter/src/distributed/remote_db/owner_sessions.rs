//! Owner sessions beside the write, read, lease and durable-poll sessions: at
//! most one per owner, opened at its first use. A relocation pass drops its
//! sessions with itself; the database keeps one set for its counter reads and
//! one for the retries of left files.

use super::write_core::core::WriteCore;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::{Client, ClientTlsConfig};
use std::ops::Deref;

pub(super) struct OwnerSessions<C> {
    core: C,
    connections: OwnerConnections,
}

/// The sessions of an [`OwnerSessions`], which one operation can keep for the
/// next.
#[derive(Default)]
pub(in crate::distributed::remote_db) struct OwnerConnections {
    /// Loads the identity files once, at the first session.
    tls: Option<ClientTlsConfig>,
    /// One slot per endpoint, in endpoint order; empty before the first use.
    sessions: Box<[Option<Client>]>,
}

impl OwnerConnections {
    #[cfg(test)]
    pub(super) fn break_sessions_for_test(&mut self) -> usize {
        let open = self.sessions.iter_mut().flatten();
        open.map(Client::break_session_for_test).count()
    }
}

impl<C: Deref<Target = WriteCore>> OwnerSessions<C> {
    pub(super) fn new(core: C) -> Self {
        Self::resume(core, OwnerConnections::default())
    }

    /// Continues with the sessions that [`Self::into_connections`] returned.
    pub(super) fn resume(core: C, mut connections: OwnerConnections) -> Self {
        if connections.sessions.is_empty() {
            connections.sessions = core.config.endpoints.iter().map(|_| None).collect();
        }
        Self { core, connections }
    }

    pub(super) fn into_connections(self) -> OwnerConnections {
        self.connections
    }

    /// Drops the session of the owner at `node`; its next use opens a new one.
    pub(super) fn close(&mut self, node: usize) {
        if let Some(slot) = self.connections.sessions.get_mut(node) {
            *slot = None;
        }
    }

    /// The sessions of the owners `wanted` names, in endpoint order, opened one
    /// by one as needed: one borrow per owner, so that each runs on its own
    /// thread. An owner that cannot be reached is left out, and the first such
    /// error is returned beside the rest.
    pub(super) fn get_each(
        &mut self,
        wanted: impl Fn(usize) -> bool,
    ) -> (Vec<(usize, &mut Client)>, Result<(), LocalDbError>) {
        let mut opened = Ok(());
        for node in 0..self.connections.sessions.len() {
            if wanted(node) {
                opened = opened.and(self.get(node).map(drop));
            }
        }
        let sessions = self
            .connections
            .sessions
            .iter_mut()
            .enumerate()
            .filter(|(node, _)| wanted(*node))
            .filter_map(|(node, slot)| slot.as_mut().map(|client| (node, client)))
            .collect();
        (sessions, opened)
    }

    /// The session of the owner at endpoint index `node`. A kept session that
    /// a failed exchange broke is opened again.
    pub(super) fn get(&mut self, node: usize) -> Result<&mut Client, LocalDbError> {
        let (Some(slot), Some(endpoint)) = (
            self.connections.sessions.get_mut(node),
            self.core.config.endpoints.get(node),
        ) else {
            return Err(LocalDbError::new("unknown maintenance owner"));
        };
        if let Some(client) = slot.take().filter(|client| !client.is_broken()) {
            return Ok(slot.insert(client));
        }
        let config = &self.core.config;
        let tls_config = match &self.connections.tls {
            Some(tls_config) => tls_config.clone(),
            None => self
                .connections
                .tls
                .insert(
                    config
                        .tls
                        .client_config_with_identity()
                        .map_err(LocalDbError::component)?,
                )
                .clone(),
        };
        let mut tls = config.tls.clone();
        tls.server_name = endpoint.server_name.clone();
        let mut client = Client::connect_shared(
            &endpoint.address,
            &tls,
            tls_config,
            config.timeout,
            config.partition_config(1, endpoint.partition),
            &self.core.shape,
        )
        .map_err(|error| {
            LocalDbError::new(format!(
                "maintenance session to partition {} failed: {error}",
                endpoint.partition
            ))
        })?;
        // A retirement request first disconnects the coordinator's own idle
        // read controllers of the victim files (`evict_retirement_files`). A
        // session without the pool skips that step and the owner then finds
        // the lanes' cached connection pins on the victims.
        if let Some(pool) = &self.core.live_pool {
            client.set_live_pool(pool.clone());
        }
        Ok(slot.insert(client))
    }
}
