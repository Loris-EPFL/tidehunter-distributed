use super::super::{HostStep, OwnerHost, OwnerHostConfig, TcpError};
use crate::distributed::tcp::inventory::with_live_target_fixture;
use crate::metrics::Metrics;
use std::path::PathBuf;
use std::sync::Arc;

/// Runs at a persisted lifecycle boundary; an error abandons the operation
/// there.
#[cfg(test)]
pub(crate) type StepHook = Arc<dyn Fn(HostStep) -> Result<(), TcpError> + Send + Sync>;

#[derive(Default)]
pub(in crate::distributed::tcp::host) struct Hooks {
    fixture_configfs: Option<PathBuf>,
    #[cfg(test)]
    step_hook: parking_lot::Mutex<Option<StepHook>>,
}

impl Hooks {
    pub(in crate::distributed::tcp::host) fn step(&self, step: HostStep) -> Result<(), TcpError> {
        #[cfg(test)]
        {
            let hook = self.step_hook.lock().clone();
            if let Some(hook) = hook {
                return hook(step);
            }
        }
        let _ = step;
        Ok(())
    }

    pub(in crate::distributed::tcp::host) fn fixture_configfs(&self) -> Option<PathBuf> {
        self.fixture_configfs.clone()
    }

    pub(in crate::distributed::tcp::host) fn open_database<R>(
        &self,
        open: impl FnOnce() -> R,
    ) -> R {
        match &self.fixture_configfs {
            Some(configfs) => with_live_target_fixture(configfs.clone(), open),
            None => open(),
        }
    }
}

impl OwnerHost {
    /// Test harnesses: every database this host opens uses the ordinary-file
    /// live target fixture under `configfs` (`hosts`, `ports`, `subsystems`)
    /// instead of kernel nvmet. Journal-only: it does not prove target drain.
    pub fn open_with_live_fixture(
        config: OwnerHostConfig,
        metrics: Arc<Metrics>,
        configfs: PathBuf,
    ) -> Result<Arc<Self>, TcpError> {
        let hooks = Hooks {
            fixture_configfs: Some(configfs),
            ..Hooks::default()
        };
        Self::open_inner(config, metrics, hooks)
    }

    /// Install a hook that runs at every persisted lifecycle boundary.
    #[cfg(test)]
    pub(crate) fn set_step_hook(&self, hook: Option<StepHook>) {
        *self.core.hooks.step_hook.lock() = hook;
    }
}
