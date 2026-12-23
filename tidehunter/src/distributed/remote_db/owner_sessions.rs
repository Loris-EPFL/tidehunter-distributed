//! The sessions of one maintenance operation (a relocation pass with its
//! retirements, or one retry of left files): at most one per owner, opened at
//! its first use and dropped with the operation. They are apart from the
//! write, read, lease and durable-poll sessions.

use super::write_core::core::WriteCore;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::{Client, ClientTlsConfig};

pub(super) struct OwnerSessions<'a> {
    core: &'a WriteCore,
    /// Loads the identity files once, at the first session.
    tls: Option<ClientTlsConfig>,
    /// One slot per endpoint, in endpoint order.
    sessions: Box<[Option<Client>]>,
}

impl<'a> OwnerSessions<'a> {
    pub(super) fn new(core: &'a WriteCore) -> Self {
        Self {
            core,
            tls: None,
            sessions: core.config.endpoints.iter().map(|_| None).collect(),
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
        for node in 0..self.sessions.len() {
            if wanted(node) {
                opened = opened.and(self.get(node).map(drop));
            }
        }
        let sessions = self
            .sessions
            .iter_mut()
            .enumerate()
            .filter(|(node, _)| wanted(*node))
            .filter_map(|(node, slot)| slot.as_mut().map(|client| (node, client)))
            .collect();
        (sessions, opened)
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
