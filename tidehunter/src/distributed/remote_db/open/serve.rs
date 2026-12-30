//! The last stage of an open: what runs once the new epoch is durably served.

use super::*;
use crate::distributed::tcp::ClientTlsConfig;

/// The sessions the durable-cut poller opens, one per owner, as the holder
/// watch opens its own.
pub(super) fn durable_cut_targets(
    config: &RemoteDatabaseConfig,
    tls_config: &ClientTlsConfig,
    shape: &KeyShape,
) -> Vec<durable_cut::PollTarget> {
    let timeout = config.timeout;
    holder_watch::targets(config, tls_config, shape)
        .into_iter()
        .map(|holder_watch::CheckTarget { partition, connect }| {
            let opened = std::sync::atomic::AtomicBool::new(false);
            durable_cut::PollTarget {
                partition,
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
                    connect(stop, within)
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
