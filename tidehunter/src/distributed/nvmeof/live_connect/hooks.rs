//! Events the connection code reports so that tests can observe them or decide
//! their outcome. In a production build the hook types are zero-sized and every
//! method does nothing; test builds replace this file.

use super::*;

/// Hooks of one owned controller's teardown.
#[derive(Default)]
pub(super) struct ControllerHooks;

impl ControllerHooks {
    /// The outcome that replaces the whole teardown, if any.
    #[inline]
    pub(super) fn disconnect(&self, _deadline: Instant) -> Option<io::Result<()>> {
        None
    }

    /// Returns true when the hook took the place of the keep-alive command.
    #[inline]
    pub(super) fn raise_keep_alive(&self, _deadline: Instant, _secs: u32) -> bool {
        false
    }

    /// Runs after the keep-alive raise, before the delete.
    #[inline]
    pub(super) fn after_keep_alive(&self) {}
}

/// Hooks of one controller's namespace resolution.
#[derive(Default)]
pub(super) struct ResolverHooks;

impl ResolverHooks {
    /// The event watch to open instead of the kernel's.
    #[inline]
    pub(super) fn namespace_watch(&self) -> Option<&NamespaceWatchFactory> {
        None
    }

    /// The binding to return for a disk that was found, instead of opening its
    /// device.
    #[inline]
    pub(super) fn binding(
        &self,
        _resolver: &LiveNamespaceResolver,
        _nsid: u32,
        _uuid: [u8; 16],
        _access: LiveNamespaceAccess,
    ) -> Option<io::Result<LiveNamespaceBinding>> {
        None
    }
}

/// Hooks of the connects made through one registry.
#[derive(Default)]
pub(super) struct RegistryHooks;

impl RegistryHooks {
    /// The clock of the connect deadline checks.
    #[inline]
    pub(super) fn now(&self) -> Instant {
        Instant::now()
    }

    /// How long the removal of one controller a previous run left may take.
    #[inline]
    pub(super) fn removal_limit(&self) -> Duration {
        CLEANUP_TIMEOUT
    }

    /// Runs after the intent is durable and before the connect worker starts.
    #[inline]
    pub(super) fn after_reserve(&self) -> io::Result<()> {
        Ok(())
    }

    /// Runs before the connect worker is spawned; an error stands in for the
    /// spawn's.
    #[inline]
    pub(super) fn spawn_worker(&self) -> io::Result<()> {
        Ok(())
    }

    /// What the connect worker returns instead of creating a controller.
    #[inline]
    pub(super) fn connect_worker(
        &self,
        _registry: &LiveConnectionRegistry,
        _intent_path: &Path,
        _target: &LiveConnectTarget,
    ) -> Option<io::Result<LiveController>> {
        None
    }

    /// The errno of a fabrics control write to fail without making it.
    #[inline]
    pub(super) fn control_write_errno(&self) -> Option<i32> {
        None
    }
}
