use super::LiveFixture;
use crate::distributed::hybrid::loader::AllocationView;
use crate::distributed::nvmeof::live_pool::ControllerResourceBudget;
use crate::distributed::remote_db::failure::FirstFailure;
use crate::distributed::remote_db::fencing_generations::TrimCrash;
use crate::distributed::remote_db::holder_watch::CheckHook;
use crate::distributed::remote_db::write_core::test_completion::TestCompletion;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::Client;
use parking_lot::Mutex;
use std::cell::RefCell;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock, PoisonError};
use std::time::Duration;

/// Where an open stops with an injected error.
#[derive(Clone, Copy)]
pub(in crate::distributed::remote_db) enum OpenInterruption {
    AfterFences(usize),
    AfterReadSetup,
    DuringReplay,
    /// After the durable-cut record is persisted, before the epoch activates.
    AfterCutRecord,
    /// After the reservation is durable, before any owner is fenced.
    AfterReservation,
    /// After `Served(g)` is durable, before offline trim maintenance.
    AfterServed,
    /// Inside the offline trim transaction.
    Trim(TrimCrash),
}

/// What steers one open.
#[derive(Default)]
pub(in crate::distributed::remote_db) struct OpenHooks {
    fixture: LiveFixture,
    pub(in crate::distributed::remote_db) interruption: Option<OpenInterruption>,
    /// The watch's send decision per owner, so a test can count checks and
    /// silence one owner without a stopped owner.
    pub(in crate::distributed::remote_db) check_hook: Option<CheckHook>,
    /// The initiator device budget the archive open uses.
    pub(in crate::distributed::remote_db) pool_budget: Option<ControllerResourceBudget>,
    /// Runs once the generation is reserved, before any owner is fenced, so a
    /// test can let another open run between the two.
    pub(in crate::distributed::remote_db) on_reservation: Option<Box<dyn Fn() + Send + Sync>>,
    /// Every owner applies this open's fence, then its session breaks before
    /// the open sees the reply.
    pub(in crate::distributed::remote_db) lose_fence_replies: bool,
    /// The waits an open asked for; a test open records them and does not
    /// sleep.
    pub(in crate::distributed::remote_db) waits: Arc<Mutex<Vec<Duration>>>,
    /// The epoch whose sequences start above 0, and where.
    pub(in crate::distributed::remote_db) first_sequence: Option<(u64, u64)>,
}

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
            interruption: Some(OpenInterruption::AfterFences(owners)),
            ..Self::default()
        }
    }

    pub(in crate::distributed::remote_db) fn fixture(&self) -> LiveFixture {
        self.fixture
    }

    pub(in crate::distributed::remote_db) fn resource_budget(
        &mut self,
    ) -> Option<ControllerResourceBudget> {
        self.pool_budget.take()
    }

    fn interrupt(&self, matches: bool, message: &str) -> Result<(), LocalDbError> {
        if matches {
            return Err(LocalDbError::new(message));
        }
        Ok(())
    }

    pub(in crate::distributed::remote_db) fn first_sequence(&self) -> Option<(u64, u64)> {
        self.first_sequence
    }

    /// Opens that reserved a generation and did not serve came in a row.
    pub(in crate::distributed::remote_db) fn wait_before_reservation(&self, wait: Duration) {
        self.waits.lock().push(wait);
    }

    /// The new fencing generation is durable; no owner is fenced.
    pub(in crate::distributed::remote_db) fn after_reservation(&self) -> Result<(), LocalDbError> {
        if let Some(run) = &self.on_reservation {
            run();
        }
        self.interrupt(
            matches!(self.interruption, Some(OpenInterruption::AfterReservation)),
            "injected interruption after reservation",
        )
    }

    /// The fence of one owner is about to be sent on `client`.
    pub(in crate::distributed::remote_db) fn before_fence(
        &self,
        client: &mut Client,
        epoch: u64,
        holder: [u8; 16],
    ) {
        if self.lose_fence_replies {
            client
                .fence_to(epoch, holder, Vec::new())
                .expect("the owner applies the fence whose reply is lost");
            client.break_session_for_test();
        }
    }

    /// How many of `owners` this open fences.
    pub(in crate::distributed::remote_db) fn fence_count(&self, owners: usize) -> usize {
        match self.interruption {
            Some(OpenInterruption::AfterFences(count)) => count,
            _ => owners,
        }
    }

    pub(in crate::distributed::remote_db) fn after_fences(&self) -> Result<(), LocalDbError> {
        self.interrupt(
            matches!(self.interruption, Some(OpenInterruption::AfterFences(_))),
            "injected coordinator interruption during partial fencing",
        )
    }

    pub(in crate::distributed::remote_db) fn during_replay(&self) -> Result<(), LocalDbError> {
        self.interrupt(
            matches!(self.interruption, Some(OpenInterruption::DuringReplay)),
            "injected interruption during WAL replay",
        )
    }

    pub(in crate::distributed::remote_db) fn after_read_setup(&self) -> Result<(), LocalDbError> {
        self.interrupt(
            matches!(self.interruption, Some(OpenInterruption::AfterReadSetup)),
            "injected interruption after read setup",
        )
    }

    pub(in crate::distributed::remote_db) fn after_cut_record(&self) -> Result<(), LocalDbError> {
        self.interrupt(
            matches!(self.interruption, Some(OpenInterruption::AfterCutRecord)),
            "injected interruption after cut record",
        )
    }

    /// `Served` is durable; trim maintenance has not run.
    pub(in crate::distributed::remote_db) fn after_served(&self) -> Result<(), LocalDbError> {
        self.interrupt(
            matches!(self.interruption, Some(OpenInterruption::AfterServed)),
            "injected interruption after served",
        )
    }

    pub(in crate::distributed::remote_db) fn trim_crash(&self) -> Option<TrimCrash> {
        match self.interruption {
            Some(OpenInterruption::Trim(point)) => Some(point),
            _ => None,
        }
    }
}

type TableOpenHook = Box<dyn FnOnce() -> Result<(), LocalDbError>>;
type ArchiveOpenHook = Box<dyn FnOnce() + Send>;

thread_local! {
    static BEFORE_TABLE_OPEN: RefCell<Option<TableOpenHook>> = const { RefCell::new(None) };
}

/// Keyed by database, so concurrent tests do not take each other's hook.
static ARCHIVE_OPEN_HOOK: std::sync::Mutex<Option<([u8; 16], ArchiveOpenHook)>> =
    std::sync::Mutex::new(None);

/// Arms the hook of the next open of this thread, so a test can observe the
/// table open overlapping the archive opens or inject a table-open error.
pub(in crate::distributed::remote_db) fn set_before_table_open_hook(hook: Option<TableOpenHook>) {
    BEFORE_TABLE_OPEN.with(|slot| *slot.borrow_mut() = hook);
}

/// Arms the hook of the archive open thread of `database`.
pub(in crate::distributed::remote_db) fn set_archive_open_hook(
    database: [u8; 16],
    hook: Option<ArchiveOpenHook>,
) {
    *ARCHIVE_OPEN_HOOK
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = hook.map(|hook| (database, hook));
}

/// Runs on the open thread just before the index table opens.
pub(in crate::distributed::remote_db) fn before_table_open() -> Result<(), LocalDbError> {
    match BEFORE_TABLE_OPEN.with(|slot| slot.borrow_mut().take()) {
        Some(hook) => hook(),
        None => Ok(()),
    }
}

/// Runs on the archive open thread.
pub(in crate::distributed::remote_db) fn in_archive_open(database: [u8; 16]) {
    let mut slot = ARCHIVE_OPEN_HOOK
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if slot.as_ref().is_some_and(|(armed, _)| *armed == database)
        && let Some((_, hook)) = slot.take()
    {
        hook();
    }
}

/// What a test reads from, or injects into, one write worker.
pub(in crate::distributed::remote_db) struct WorkerHooks {
    pub(in crate::distributed::remote_db) failure: Arc<AtomicBool>,
    pub(in crate::distributed::remote_db) first_failure: Arc<OnceLock<FirstFailure>>,
    pub(in crate::distributed::remote_db) partition: u32,
    pub(in crate::distributed::remote_db) test_completion: Option<Arc<TestCompletion>>,
    pub(in crate::distributed::remote_db) allocation: Arc<AllocationView>,
}

impl WorkerHooks {
    pub(in crate::distributed::remote_db) fn new(
        failure: &Arc<AtomicBool>,
        first_failure: &Arc<OnceLock<FirstFailure>>,
        partition: u32,
        allocations: &Arc<AllocationView>,
    ) -> Self {
        Self {
            failure: Arc::clone(failure),
            first_failure: Arc::clone(first_failure),
            partition,
            test_completion: None,
            allocation: Arc::clone(allocations),
        }
    }
}

type SubmitAction = Box<dyn FnOnce() + Send>;

/// A one-shot action a write worker runs inside its frame-submission block,
/// after the top-of-turn drain and before the pre-submit re-drain. A test arms
/// it to make a group READY exactly in the window that re-drain exists for.
#[derive(Clone, Default)]
pub(in crate::distributed::remote_db) struct SubmitSeam(Arc<Mutex<Option<SubmitAction>>>);

impl SubmitSeam {
    pub(in crate::distributed::remote_db) fn arm(&self, action: impl FnOnce() + Send + 'static) {
        *self.0.lock() = Some(Box::new(action));
    }

    /// Takes the armed action, so it runs in exactly one submitting turn.
    pub(in crate::distributed::remote_db) fn take(&self) -> Option<SubmitAction> {
        self.0.lock().take()
    }
}

/// Runs in a write worker after it drained its queue and before it submits.
#[derive(Default)]
pub(in crate::distributed::remote_db) struct SubmitHook(
    pub(in crate::distributed::remote_db) Option<SubmitSeam>,
);

impl SubmitHook {
    pub(in crate::distributed::remote_db) fn before_submit(&self) {
        if let Some(action) = self.0.as_ref().and_then(SubmitSeam::take) {
            action();
        }
    }
}
