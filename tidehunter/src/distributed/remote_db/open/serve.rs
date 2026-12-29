//! The last stage of an open: what runs once the new epoch is durably served.

use super::*;
use crate::distributed::tcp::ClientTlsConfig;

/// The sessions the durable-cut poller opens, one per owner.
pub(super) fn durable_cut_targets(
    config: &RemoteDatabaseConfig,
    tls_config: &ClientTlsConfig,
    shape: &KeyShape,
) -> Vec<durable_cut::PollTarget> {
    config
        .endpoints
        .iter()
        .map(|endpoint| {
            let mut tls = config.tls.clone();
            tls.server_name = endpoint.server_name.clone();
            let address = endpoint.address.clone();
            let client_config = tls_config.clone();
            let timeout = config.timeout;
            // Owners register with the epoch-1 inventory, as in `transports`.
            let expected = config.partition_config(1, endpoint.partition);
            let shape = shape.clone();
            let opened = std::sync::atomic::AtomicBool::new(false);
            durable_cut::PollTarget {
                partition: endpoint.partition,
                // The first session opens in `start`, before this epoch can
                // append; the lane waits on readiness and the poller's stop
                // wake. That one connect has the whole `timeout`, as nothing
                // retries it. A durable wait has `timeout`: a quarter of it for
                // a reconnect leaves time for others when one gets no answer.
                connect: Box::new(move |stop| {
                    // Relaxed: the calls are ordered by the thread spawn
                    // between `start` and the poller.
                    let order = std::sync::atomic::Ordering::Relaxed;
                    let within = if opened.swap(true, order) {
                        timeout / 4
                    } else {
                        timeout
                    };
                    Client::connect_progress_shared(
                        &address,
                        &tls,
                        client_config.clone(),
                        timeout,
                        within,
                        expected.clone(),
                        &shape,
                        stop,
                    )
                }),
            }
        })
        .collect()
}

/// Records what this open resolved and what every owner serves. The file is
/// evidence only and is replaced atomically.
pub(super) fn write_settings(
    database: &RemoteDatabase,
    owner_statuses: &[NodeStatus],
) -> Result<(), LocalDbError> {
    let settings_shape = database
        .core
        .shape
        .to_yaml()
        .map_err(LocalDbError::component)?;
    write_effective_settings(
        &database.core.path,
        &database.core.config,
        &settings_shape,
        owner_statuses,
    )
}
