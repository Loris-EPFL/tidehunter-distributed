//! Owner sessions beside the write, read, lease and durable-poll sessions: at
//! most one per owner, opened at its first use. A maintenance operation (a
//! relocation pass with its retirements, or one retry of left files) drops its
//! sessions with itself; the database keeps one set for its counter reads.

use super::write_core::core::WriteCore;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::{Client, ClientTlsConfig};
use std::ops::Deref;

pub(super) struct OwnerSessions<C> {
    core: C,
    /// Loads the identity files once, at the first session.
    tls: Option<ClientTlsConfig>,
    /// One slot per endpoint, in endpoint order.
    sessions: Box<[Option<Client>]>,
}

impl<C: Deref<Target = WriteCore>> OwnerSessions<C> {
    pub(super) fn new(core: C) -> Self {
        let sessions = core.config.endpoints.iter().map(|_| None).collect();
        Self {
            core,
            tls: None,
            sessions,
        }
    }

    /// Drops the session of the owner at `node`; its next use opens a new one.
    pub(super) fn close(&mut self, node: usize) {
        if let Some(slot) = self.sessions.get_mut(node) {
            *slot = None;
        }
    }

    /// The session of the owner at endpoint index `node`.
    pub(super) fn get(&mut self, node: usize) -> Result<&mut Client, LocalDbError> {
        let (Some(slot), Some(endpoint)) = (
            self.sessions.get_mut(node),
            self.core.config.endpoints.get(node),
        ) else {
            return Err(LocalDbError::new("unknown maintenance owner"));
        };
        if let Some(client) = slot {
            return Ok(client);
        }
        let config = &self.core.config;
        let tls_config = match &self.tls {
            Some(tls_config) => tls_config.clone(),
            None => self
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
