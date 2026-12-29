//! The first stage of an open: the controller pool and the owner sessions.

use super::*;
use crate::distributed::nvmeof::live_connect::{
    LiveConnectionRegistry, RegistryMode, keep_alive_tmo,
};
use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
use crate::distributed::nvmeof::live_pool::{ControllerResourceBudget, LiveControllerPool};
use crate::distributed::tcp::ClientTlsConfig;

/// The controller pool of this database, over the connection journal in its
/// directory. A controller the previous incarnation left can be adopted.
pub(super) fn controller_pool(
    path: &Path,
    config: &RemoteDatabaseConfig,
    budget: Option<ControllerResourceBudget>,
) -> Result<Arc<LiveControllerPool>, LocalDbError> {
    // The keep-alive fits the resume budget of this configuration, so a target
    // still holding the old controller expires inside it.
    let registry = LiveConnectionRegistry::open_with_keep_alive(
        &path.join("live-nvme-connections"),
        RegistryMode::Adopt,
        keep_alive_tmo(config.live_nvme.io_timeout_ms),
        crate::distributed::tcp::live_archive::archive_queue_floor(
            &config.live_nvme,
            crate::parallelism::available(),
        ),
    )
    .map_err(|error| {
        LocalDbError::with_kind(error.kind(), format!("connection registry: {error}"))
    })?;
    let clients = config
        .endpoints
        .len()
        .checked_mul(RemoteDatabaseConfig::READ_CONNECTIONS_PER_OWNER)
        .ok_or_else(|| LocalDbError::new("live client capacity overflow"))?;
    let controllers = clients
        .checked_mul(config.read_grants_per_owner + 1)
        .ok_or_else(|| LocalDbError::new("live controller capacity overflow"))?;
    let pool = LiveControllerPool::with_resource_budget(registry, controllers, clients, budget)
        .map_err(|error| {
            LocalDbError::with_kind(error.kind(), format!("controller pool: {error}"))
        })?;
    Ok(Arc::new(pool))
}

/// The sessions of an open. The write sessions fence and recover first; the
/// read sessions prepare beside them and read nothing until recovery ends.
pub(super) struct Sessions {
    pub(super) tls: ClientTlsConfig,
    pub(super) reads: transports::ReadSetup,
    /// One per owner, in endpoint order.
    pub(super) clients: Vec<Client>,
}

pub(super) fn connect_owners(
    config: &RemoteDatabaseConfig,
    shape: &KeyShape,
    manifest: &AuthorityManifest,
    pool: &Arc<LiveControllerPool>,
    metrics: &Arc<LiveNvmeMetrics>,
    fixture: LiveFixture,
    stats: &mut RecoveryStats,
) -> Result<Sessions, LocalDbError> {
    let tls_started = Instant::now();
    let tls = config.tls.client_config_with_identity().map_err(|error| {
        LocalDbError::with_kind(error.kind(), format!("TLS client config: {error}"))
    })?;
    stats.tls_config_ns = elapsed(tls_started);
    let reads = transports::ReadSetup::start(
        config.clone(),
        shape.clone(),
        tls.clone(),
        Arc::clone(pool),
        Arc::clone(metrics),
        fixture,
    )?;
    let connected = transports::connect(config, shape, &tls, 1, pool, metrics, fixture)?;
    stats.connection_setup_ns = connected.elapsed_ns;
    stats.created_connections = connected.clients.len() as u64;
    for client in &connected.clients {
        let status = client.connected_status();
        fencing_generations::check_owner_status(status.partition.partition, status, manifest)?;
        stats.add_connection(client.connect_profile());
    }
    Ok(Sessions {
        tls,
        reads,
        clients: connected.clients,
    })
}
