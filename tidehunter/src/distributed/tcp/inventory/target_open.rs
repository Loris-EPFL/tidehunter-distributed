use crate::distributed::nvmeof::LiveTargetConfig;
use crate::distributed::nvmeof::live_target::{LiveTargetIdentity, LiveTargetManager};
use std::io;

/// Opens the node's live target: a new one, or with `expected` the one of the
/// persisted identity marker.
pub(super) fn open(
    config: LiveTargetConfig,
    expected: Option<LiveTargetIdentity>,
) -> io::Result<LiveTargetManager> {
    match expected {
        Some(identity) => LiveTargetManager::open_existing(config, identity),
        None => LiveTargetManager::open(config),
    }
}
