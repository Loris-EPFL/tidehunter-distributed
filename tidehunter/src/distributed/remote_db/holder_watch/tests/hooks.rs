use std::sync::Arc;

/// One decision per check: `true` sends it, `false` drops it, so a test can
/// count checks and silence one owner without stopping it.
pub(in crate::distributed::remote_db) type CheckHook = Arc<dyn Fn(usize) -> bool + Send + Sync>;

#[derive(Clone)]
pub(in crate::distributed::remote_db) struct CheckHooks(Option<CheckHook>);

impl CheckHooks {
    pub(in crate::distributed::remote_db) fn new(hook: Option<CheckHook>) -> Self {
        Self(hook)
    }

    pub(in crate::distributed::remote_db) fn send(&self, owner: usize) -> bool {
        self.0.as_ref().is_none_or(|hook| hook(owner))
    }
}

impl super::super::super::RemoteDatabase {
    /// `open_local_live_fixture` with a check hook.
    pub(crate) fn open_local_live_fixture_with_check_hook(
        path: &std::path::Path,
        shape: &crate::key_shape::KeyShape,
        config: super::super::super::RemoteDatabaseConfig,
        check_hook: CheckHook,
    ) -> Result<Self, crate::distributed::storage::LocalDbError> {
        let mut hooks = crate::distributed::remote_db::hooks::OpenHooks::local_fixture(false);
        hooks.check_hook = Some(check_hook);
        Self::open_inner_with(path, shape, config, crate::metrics::Metrics::new(), hooks)
    }
}
