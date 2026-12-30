use super::LiveFixture;
use crate::distributed::hybrid::loader::AllocationView;
use crate::distributed::nvmeof::live_pool::ControllerResourceBudget;
use crate::distributed::remote_db::failure::FirstFailure;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::Client;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// What steers one open.
#[derive(Default)]
pub(in crate::distributed::remote_db) struct OpenHooks {
    #[cfg(feature = "test-utils")]
    fixture: LiveFixture,
}

#[cfg(feature = "test-utils")]
impl OpenHooks {
    pub(in crate::distributed::remote_db) fn local_fixture(buffered: bool) -> Self {
        Self {
            fixture: LiveFixture {
                buffered: Some(buffered),
            },
        }
    }
}

impl OpenHooks {
    #[inline]
    pub(in crate::distributed::remote_db) fn fixture(&self) -> LiveFixture {
        #[cfg(feature = "test-utils")]
        {
            self.fixture
        }
        #[cfg(not(feature = "test-utils"))]
        {
            LiveFixture::default()
        }
    }

    #[inline]
    pub(in crate::distributed::remote_db) fn resource_budget(
        &mut self,
    ) -> Option<ControllerResourceBudget> {
        None
    }

    /// Opens that reserved a generation and did not serve came in a row.
    #[inline]
    pub(in crate::distributed::remote_db) fn wait_before_reservation(&self, wait: Duration) {
        std::thread::sleep(wait);
    }

    /// The epoch whose sequences start above 0, and where (test opens).
    #[inline]
    pub(in crate::distributed::remote_db) fn first_sequence(&self) -> Option<(u64, u64)> {
        None
    }

    /// The new fencing generation is durable; no owner is fenced.
    #[inline]
    pub(in crate::distributed::remote_db) fn after_reservation(&self) -> Result<(), LocalDbError> {
        Ok(())
    }

    /// The fence of one owner is about to be sent on `client`.
    #[inline]
    pub(in crate::distributed::remote_db) fn before_fence(
        &self,
        _client: &mut Client,
        _epoch: u64,
        _holder: [u8; 16],
    ) {
    }

    /// How many of `owners` this open fences.
    #[inline]
    pub(in crate::distributed::remote_db) fn fence_count(&self, owners: usize) -> usize {
        owners
    }

    #[inline]
    pub(in crate::distributed::remote_db) fn after_fences(&self) -> Result<(), LocalDbError> {
        Ok(())
    }

    #[inline]
    pub(in crate::distributed::remote_db) fn during_replay(&self) -> Result<(), LocalDbError> {
        Ok(())
    }

    #[inline]
    pub(in crate::distributed::remote_db) fn after_read_setup(&self) -> Result<(), LocalDbError> {
        Ok(())
    }

    #[inline]
    pub(in crate::distributed::remote_db) fn after_cut_record(&self) -> Result<(), LocalDbError> {
        Ok(())
    }

    /// `Served` is durable; trim maintenance has not run.
    #[inline]
    pub(in crate::distributed::remote_db) fn after_served(&self) -> Result<(), LocalDbError> {
        Ok(())
    }
}

/// Runs on the open thread just before the index table opens.
#[inline]
pub(in crate::distributed::remote_db) fn before_table_open() -> Result<(), LocalDbError> {
    Ok(())
}

/// Runs on the archive open thread.
#[inline]
pub(in crate::distributed::remote_db) fn in_archive_open(_database: [u8; 16]) {}

/// What a test reads from, or injects into, one write worker.
pub(in crate::distributed::remote_db) struct WorkerHooks {}

impl WorkerHooks {
    #[inline]
    pub(in crate::distributed::remote_db) fn new(
        _failure: &Arc<AtomicBool>,
        _first_failure: &Arc<OnceLock<FirstFailure>>,
        _partition: u32,
        _allocations: &Arc<AllocationView>,
    ) -> Self {
        Self {}
    }
}

/// Runs in a write worker after it drained its queue and before it submits.
#[derive(Default)]
pub(in crate::distributed::remote_db) struct SubmitHook {}

impl SubmitHook {
    #[inline]
    pub(in crate::distributed::remote_db) fn before_submit(&self) {}
}
