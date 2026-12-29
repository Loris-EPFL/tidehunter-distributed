use super::LiveFixture;
use crate::distributed::hybrid::loader::AllocationView;
use crate::distributed::nvmeof::live_pool::ControllerResourceBudget;
use crate::distributed::remote_db::failure::FirstFailure;
use crate::distributed::storage::LocalDbError;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};

/// What steers one open.
#[derive(Default)]
pub(in crate::distributed::remote_db) struct OpenHooks {
    #[cfg(feature = "test-utils")]
    fixture: LiveFixture,
    #[cfg(feature = "test-utils")]
    fail_after_fences: Option<usize>,
}

#[cfg(feature = "test-utils")]
impl OpenHooks {
    pub(in crate::distributed::remote_db) fn local_fixture(buffered: bool) -> Self {
        Self {
            fixture: LiveFixture {
                buffered: Some(buffered),
            },
            ..Self::default()
        }
    }

    /// An open that stops after `owners` fences.
    pub(in crate::distributed::remote_db) fn fail_after_fences(owners: usize) -> Self {
        Self {
            fail_after_fences: Some(owners),
            ..Self::default()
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

    /// The new fencing generation is durable; no owner is fenced.
    #[inline]
    pub(in crate::distributed::remote_db) fn after_reservation(&self) -> Result<(), LocalDbError> {
        Ok(())
    }

    /// How many of `owners` this open fences.
    #[inline]
    pub(in crate::distributed::remote_db) fn fence_count(&self, owners: usize) -> usize {
        #[cfg(feature = "test-utils")]
        if let Some(count) = self.fail_after_fences {
            return count;
        }
        owners
    }

    #[inline]
    pub(in crate::distributed::remote_db) fn after_fences(&self) -> Result<(), LocalDbError> {
        #[cfg(feature = "test-utils")]
        if self.fail_after_fences.is_some() {
            return Err(LocalDbError::new(
                "injected coordinator interruption during partial fencing",
            ));
        }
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
