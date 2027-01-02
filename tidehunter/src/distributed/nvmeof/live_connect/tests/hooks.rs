//! The hooks of test builds: what a test arms here, the connection code meets.

use super::*;
use std::collections::VecDeque;
use std::sync::PoisonError;
use std::sync::atomic::AtomicU32;

pub(super) type DisconnectHook = Arc<dyn Fn(Instant) -> io::Result<()> + Send + Sync>;
pub(super) type KeepAliveHook = Arc<dyn Fn(Instant, u32) + Send + Sync>;
pub(super) type ConnectClock = Arc<dyn Fn() -> Instant + Send + Sync>;

pub(super) struct ControllerHooks {
    /// Stand-in for the teardown, so pool tests can drive the production
    /// shutdown path without kernel controllers.
    pub(super) disconnect: Option<DisconnectHook>,
    /// Stand-in for the pre-delete keep-alive raise, so that fixture controllers
    /// do not touch `/dev` and tests can observe the call order.
    pub(super) keep_alive: Option<KeepAliveHook>,
    /// Lets a kernel test read the target's timer back before the delete.
    pub(super) after_keep_alive: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for ControllerHooks {
    fn default() -> Self {
        Self {
            disconnect: None,
            keep_alive: Some(Arc::new(|_, _| {})),
            after_keep_alive: None,
        }
    }
}

impl ControllerHooks {
    pub(super) fn disconnect(&self, deadline: Instant) -> Option<io::Result<()>> {
        self.disconnect.as_ref().map(|hook| hook(deadline))
    }

    pub(super) fn raise_keep_alive(&self, deadline: Instant, secs: u32) -> bool {
        let Some(hook) = &self.keep_alive else {
            return false;
        };
        hook(deadline, secs);
        true
    }

    pub(super) fn after_keep_alive(&self) {
        if let Some(hook) = &self.after_keep_alive {
            hook();
        }
    }
}

#[derive(Default)]
pub(super) struct ResolverHooks {
    /// Event watch in place of the kernel's uevent socket.
    pub(super) watch: Option<NamespaceWatchFactory>,
    /// Binding returned after the disk wait, so that a resolver test needs no
    /// block device under `/dev`.
    pub(super) binding_file: Option<PathBuf>,
}

impl ResolverHooks {
    pub(super) fn namespace_watch(&self) -> Option<&NamespaceWatchFactory> {
        self.watch.as_ref()
    }

    pub(super) fn binding(
        &self,
        resolver: &LiveNamespaceResolver,
        nsid: u32,
        uuid: [u8; 16],
        access: LiveNamespaceAccess,
    ) -> Option<io::Result<LiveNamespaceBinding>> {
        let file = self.binding_file.as_ref()?;
        if access == LiveNamespaceAccess::ReadWrite
            && resolver.target.transport == NvmeofTransport::Rdma
            && let Err(error) = resolver.inline.admit_double(&resolver.target.nqn)
        {
            return Some(Err(error));
        }
        Some(Ok(LiveNamespaceBinding {
            namespace_path: file.clone(),
            transport: resolver.target.transport,
            nqn: resolver.target.nqn.clone(),
            uuid,
            nsid,
            bytes: resolver.target.bytes,
            block_size: resolver.target.block_size,
            access,
        }))
    }
}

/// Holds a connect worker before it creates a controller, so that a caller can
/// time out while the worker is still alive.
pub(super) struct WorkerPause {
    entered: mpsc::SyncSender<()>,
    release: mpsc::Receiver<()>,
    /// The released worker reports a controller instead of a timeout.
    succeeds: bool,
}

#[derive(Default)]
pub(super) struct RegistryHooks {
    /// Armed fabrics control writes that fail with `ECONNRESET` before they
    /// reach the kernel, with their intent already durable.
    pub(super) connect_rejected: AtomicU32,
    /// Armed connects that fail after their intent is durable, as a `create`
    /// whose verify finds the new controller stopped does.
    pub(super) after_reserve_lost: AtomicU32,
    /// Armed connect worker spawns that fail.
    pub(super) spawn_refused: AtomicU32,
    pub(super) worker_pauses: Mutex<VecDeque<WorkerPause>>,
    pub(super) connect_clock: Mutex<Option<ConnectClock>>,
    /// Stand-in for the time limit of one removal.
    pub(super) removal_limit: Mutex<Option<Duration>>,
}

/// Takes one of the armed events of `count`.
fn take(count: &AtomicU32) -> bool {
    count
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |armed| {
            armed.checked_sub(1)
        })
        .is_ok()
}

impl RegistryHooks {
    pub(super) fn now(&self) -> Instant {
        let clock = self
            .connect_clock
            .lock()
            .ok()
            .and_then(|clock| clock.clone());
        match clock {
            Some(clock) => clock(),
            None => Instant::now(),
        }
    }

    pub(super) fn removal_limit(&self) -> Duration {
        self.removal_limit
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .unwrap_or(CLEANUP_TIMEOUT)
    }

    pub(super) fn after_reserve(&self) -> io::Result<()> {
        if take(&self.after_reserve_lost) {
            return Err(controller_lost_error());
        }
        Ok(())
    }

    pub(super) fn spawn_worker(&self) -> io::Result<()> {
        if take(&self.spawn_refused) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(())
    }

    pub(super) fn connect_worker(
        &self,
        registry: &LiveConnectionRegistry,
        intent_path: &Path,
        target: &LiveConnectTarget,
    ) -> Option<io::Result<LiveController>> {
        let pause = match self.worker_pauses.lock() {
            Ok(mut pauses) => pauses.pop_front(),
            Err(_) => return Some(Err(invalid("worker pause poisoned"))),
        }?;
        let _ = pause.entered.send(());
        let _ = pause.release.recv();
        if pause.succeeds {
            return Some(LiveController::late_for_test(
                registry,
                intent_path.to_owned(),
                target,
            ));
        }
        Some(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "test: the released connect worker fails",
        )))
    }

    pub(super) fn control_write_errno(&self) -> Option<i32> {
        take(&self.connect_rejected).then_some(libc::ECONNRESET)
    }

    pub(super) fn push_worker_pause(
        &self,
        succeeds: bool,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, entered_rx) = mpsc::sync_channel(1);
        let (release_tx, release) = mpsc::sync_channel(1);
        self.worker_pauses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(WorkerPause {
                entered,
                release,
                succeeds,
            });
        (entered_rx, release_tx)
    }
}
