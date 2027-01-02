//! The target opener of test builds, which can emulate configfs.

use crate::distributed::nvmeof::LiveTargetConfig;
use crate::distributed::nvmeof::live_target::{LiveTargetIdentity, LiveTargetManager};
use std::cell::RefCell;
use std::io;
use std::path::PathBuf;

std::thread_local! {
    static LIVE_FIXTURE: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

/// Selects configfs emulation for the node that `open` opens; it still
/// commissions and validates the normal durable marker while it holds the node
/// lock, before it recovers WALs.
pub(in crate::distributed::tcp) fn with_live_target_fixture<R>(
    configfs: PathBuf,
    open: impl FnOnce() -> R,
) -> R {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            LIVE_FIXTURE.with(|fixture| fixture.borrow_mut().take());
        }
    }
    LIVE_FIXTURE.with(|fixture| assert!(fixture.borrow_mut().replace(configfs).is_none()));
    let _reset = Reset;
    open()
}

pub(in crate::distributed::tcp::inventory) fn open(
    config: LiveTargetConfig,
    expected: Option<LiveTargetIdentity>,
) -> io::Result<LiveTargetManager> {
    if let Some(configfs) = LIVE_FIXTURE.with(|fixture| fixture.borrow().clone()) {
        return match expected {
            Some(identity) => LiveTargetManager::open_existing_fixture(config, configfs, identity),
            None => LiveTargetManager::open_fixture(config, configfs),
        };
    }
    match expected {
        Some(identity) => LiveTargetManager::open_existing(config, identity),
        None => LiveTargetManager::open(config),
    }
}
