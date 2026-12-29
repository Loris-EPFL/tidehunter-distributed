//! Test form of the readiness-wait hooks: an event record of one side of the
//! progress lane, and scripted readiness results.

use super::super::Woke;
use parking_lot::Mutex;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::Duration;

/// Watchdog for scripted waits: only a hang reaches it.
const SCRIPT_WATCHDOG: Duration = Duration::from_secs(120);

/// Consecutive empty sweeps after which a hook reports a spin. A loop that waits
/// on readiness never has more than one empty sweep before a wait entry.
pub(in crate::distributed::tcp) const SPIN_LIMIT: u64 = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::distributed::tcp) enum HookEvent {
    /// The owner hub registered request `id`.
    Parked(u64),
    /// Wait entry number `entry` while request `id` was outstanding.
    Waiting {
        entry: u64,
        id: u64,
    },
    Woke(Woke),
    /// The owner session harvested the completion of request `id`.
    Completed(u64),
    /// `SPIN_LIMIT` consecutive empty sweeps without a wait entry.
    Spin,
}

/// One scripted readiness result. Each step applies to one wait; later waits
/// use real readiness.
pub(in crate::distributed::tcp) enum ScriptStep {
    Finish(Woke),
    /// The wait fails as `poll` does when the readiness capability is lost.
    Fail(&'static str),
}

type Script = Arc<Mutex<mpsc::Receiver<ScriptStep>>>;
type Injection = Box<dyn FnOnce() + Send>;

/// Instrumentation of one side of the progress lane (one client, or every
/// progress session of one node). Each side's loop is single-threaded;
/// counters use Relaxed and tests read them after a channel event, which orders
/// them.
pub(in crate::distributed::tcp) struct WaitHook {
    events: mpsc::SyncSender<HookEvent>,
    lost: AtomicBool,
    readiness_disabled: AtomicBool,
    script: Mutex<Option<Script>>,
    before_poll: Mutex<Option<Injection>>,
    entries: AtomicU64,
    empty_run: AtomicU64,
    repeated: AtomicU64,
}

impl WaitHook {
    pub(in crate::distributed::tcp) fn new() -> (Arc<Self>, mpsc::Receiver<HookEvent>) {
        let (events, received) = mpsc::sync_channel(4096);
        (
            Arc::new(Self {
                events,
                lost: AtomicBool::new(false),
                readiness_disabled: AtomicBool::new(false),
                script: Mutex::new(None),
                before_poll: Mutex::new(None),
                entries: AtomicU64::new(0),
                empty_run: AtomicU64::new(0),
                repeated: AtomicU64::new(0),
            }),
            received,
        )
    }

    fn send(&self, event: HookEvent) {
        if self.events.try_send(event).is_err() {
            self.lost.store(true, Ordering::Relaxed);
        }
    }

    pub(in crate::distributed::tcp) fn lost_events(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

    /// Scripted readiness: the next wait blocks on the returned channel.
    pub(in crate::distributed::tcp) fn script(&self) -> mpsc::SyncSender<ScriptStep> {
        let (steps, received) = mpsc::sync_channel(16);
        *self.script.lock() = Some(Arc::new(Mutex::new(received)));
        steps
    }

    /// Negative control: the loop keeps its active progress path.
    pub(in crate::distributed::tcp) fn disable_readiness(&self) {
        self.readiness_disabled.store(true, Ordering::Relaxed);
    }

    fn readiness_enabled(&self) -> bool {
        !self.readiness_disabled.load(Ordering::Relaxed)
    }

    /// Run `inject` once at the next wait entry, immediately before `poll`.
    pub(in crate::distributed::tcp) fn inject_before_poll(
        &self,
        inject: impl FnOnce() + Send + 'static,
    ) {
        *self.before_poll.lock() = Some(Box::new(inject));
    }

    pub(in crate::distributed::tcp) fn entries(&self) -> u64 {
        self.entries.load(Ordering::Relaxed)
    }

    /// Empty sweeps that followed another empty sweep with no wait between.
    pub(in crate::distributed::tcp) fn repeated_empty_sweeps(&self) -> u64 {
        self.repeated.load(Ordering::Relaxed)
    }

    fn sweep(&self, progressed: bool) {
        if progressed {
            self.empty_run.store(0, Ordering::Relaxed);
            return;
        }
        let run = self.empty_run.fetch_add(1, Ordering::Relaxed) + 1;
        if run > 1 {
            self.repeated.fetch_add(1, Ordering::Relaxed);
        }
        if run == SPIN_LIMIT {
            self.send(HookEvent::Spin);
        }
    }

    /// A wait entry. Returns the scripted result in scripted mode.
    fn enter(&self, id: u64) -> Option<io::Result<Woke>> {
        self.empty_run.store(0, Ordering::Relaxed);
        let entry = self.entries.fetch_add(1, Ordering::Relaxed) + 1;
        self.send(HookEvent::Waiting { entry, id });
        if let Some(inject) = self.before_poll.lock().take() {
            inject();
        }
        let script = self.script.lock().clone()?;
        let step = script
            .lock()
            .recv_timeout(SCRIPT_WATCHDOG)
            .expect("scripted readiness watchdog: the test hung");
        *self.script.lock() = None;
        Some(match step {
            ScriptStep::Finish(woke) => Ok(woke),
            ScriptStep::Fail(reason) => Err(io::Error::other(reason)),
        })
    }
}

/// Observer of one side's waits: the hook a test installed, if any.
#[derive(Clone, Default)]
pub(in crate::distributed::tcp) struct Probe(pub(in crate::distributed::tcp) Option<Arc<WaitHook>>);

impl Probe {
    pub(in crate::distributed::tcp) fn sweep(&self, progressed: bool) {
        if let Some(hook) = &self.0 {
            hook.sweep(progressed);
        }
    }

    pub(in crate::distributed::tcp) fn readiness_enabled(&self) -> bool {
        self.0.as_ref().is_none_or(|hook| hook.readiness_enabled())
    }

    pub(in crate::distributed::tcp) fn completed(&self, id: u64) {
        if let Some(hook) = &self.0 {
            hook.send(HookEvent::Completed(id));
        }
    }

    pub(in crate::distributed::tcp) fn parked(&self, id: u64) {
        if let Some(hook) = &self.0 {
            hook.send(HookEvent::Parked(id));
        }
    }
}

/// Observer of one wait, with the outstanding request.
#[derive(Default)]
pub(in crate::distributed::tcp) struct WaitProbe(Option<(Arc<WaitHook>, u64)>);

impl WaitProbe {
    pub(in crate::distributed::tcp) fn arm(&mut self, probe: &Probe, id: u64) {
        self.0 = probe.0.clone().map(|hook| (hook, id));
    }

    /// The scripted result of the wait, if it is not to poll.
    pub(in crate::distributed::tcp) fn enter(&mut self) -> Option<io::Result<Woke>> {
        let (hook, id) = self.0.as_ref()?;
        hook.enter(*id)
    }

    pub(in crate::distributed::tcp) fn woke(self, woke: Woke) {
        if let Some((hook, _)) = self.0 {
            hook.send(HookEvent::Woke(woke));
        }
    }
}
