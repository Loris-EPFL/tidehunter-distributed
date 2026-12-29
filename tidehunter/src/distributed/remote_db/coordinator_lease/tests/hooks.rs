use super::super::{DEADLINE_MARGIN, FAILED, LeaseValidity, VALID, nanos};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// One decision per renewal attempt: `true` sends the request, `false` drops
/// it, so a test can stop one owner's renewals without a clock or a stopped
/// owner.
pub(in crate::distributed::remote_db) type SendHook = Arc<dyn Fn(usize) -> bool + Send + Sync>;

/// Set by [`LeaseValidity::lapse_for_test`]: a later renewal cannot repair the
/// lapse, so a test that injects one never races the renewer thread for the
/// failure it asserts.
#[derive(Default)]
pub(in crate::distributed::remote_db) struct StampHooks {
    terminal: AtomicBool,
}

impl StampHooks {
    pub(in crate::distributed::remote_db) fn lapsed(&self) -> bool {
        self.terminal.load(Ordering::Acquire)
    }
}

#[derive(Clone)]
pub(in crate::distributed::remote_db) struct RenewHooks(Option<SendHook>);

impl RenewHooks {
    pub(in crate::distributed::remote_db) fn new(hook: Option<SendHook>) -> Self {
        Self(hook)
    }

    pub(in crate::distributed::remote_db) fn send(&self, owner: usize) -> bool {
        self.0.as_ref().is_none_or(|hook| hook(owner))
    }
}

impl LeaseValidity {
    /// A stamp that is already expired, for the submission-gate tests.
    pub(crate) fn expired_for_test() -> Self {
        Self {
            base: Instant::now(),
            valid_until_ns: AtomicU64::new(0),
            state: AtomicU8::new(VALID),
            hooks: StampHooks::default(),
        }
    }

    /// A stamp that is valid for an hour, so a test can lapse it at a chosen
    /// step boundary instead of before the resume.
    pub(crate) fn fresh_for_test() -> Self {
        let stamp = Self::new(Instant::now());
        // One hour, far beyond any test's own wait bounds.
        stamp
            .valid_until_ns
            .store(3_600_000_000_000, Ordering::Release);
        stamp
    }

    /// Re-arm this stamp as a grant measured from now, for a test that renews
    /// mid-episode. The deadline keeps the real margin (`DEADLINE_MARGIN`), and
    /// the stamp stays non-terminal, so a later `lapse_for_test` still refuses
    /// the next check. `Duration::ZERO` acts as an expired stamp.
    pub(crate) fn renew_for_test(&self, granted: Duration) {
        // `valid_until_ns` is measured from `base`, not from now: add the time
        // already elapsed, as `store_grant` does, so the grant starts here.
        self.valid_until_ns.store(
            nanos(self.base.elapsed())
                .saturating_add(nanos(granted))
                .saturating_sub(nanos(DEADLINE_MARGIN)),
            Ordering::Release,
        );
        self.state.store(VALID, Ordering::Release);
    }

    /// Lapse this owner's lease from a test and keep it lapsed.
    ///
    /// A resume step runs on the worker thread while the renewer of the same
    /// owner runs on its own, so a lapse that a renewal could repair would make
    /// the assertion time-dependent. `terminal` is `Release`-stored first and
    /// `Acquire`-loaded by every lease check, so the lapse is visible to the
    /// worker at its next step boundary.
    pub(crate) fn lapse_for_test(&self) {
        self.hooks.terminal.store(true, Ordering::Release);
        self.state.store(FAILED, Ordering::Release);
    }
}

impl super::super::super::RemoteDatabase {
    /// `open_local_live_fixture` with a renewal send hook: `hook(owner)`
    /// returns `false` to drop that owner's next renewal request, so a test can
    /// stop one owner's renewals without stopping the owner.
    pub(crate) fn open_local_live_fixture_with_lease_hook(
        path: &std::path::Path,
        shape: &crate::key_shape::KeyShape,
        config: super::super::super::RemoteDatabaseConfig,
        lease_hook: SendHook,
    ) -> Result<Self, crate::distributed::storage::LocalDbError> {
        Self::open_inner_with(
            path,
            shape,
            config,
            crate::metrics::Metrics::new(),
            None,
            None,
            Some(lease_hook),
            None,
            Some(false),
        )
    }
}
