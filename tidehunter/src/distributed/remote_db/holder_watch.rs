//! The coordinator's watch on the generation it holds: one thread per owner
//! asks whether this open still holds it, on a session of its own, so no check
//! waits behind a write.
//!
//! An owner that no longer holds the generation for this open fails the
//! database at once: another open fenced a newer one, which write-protected
//! the older files before it read them, or the owner restarted. Only the first
//! stops that owner's write session; after a restart nothing was taken, and
//! the fail-stop still writes out what it holds. Nothing else fails the
//! database: an owner that does not answer is asked again on a new session for
//! as long as the database is open, and nothing expires, so a stall, a pause or
//! a cut network never fails it. A second open beside a running one needs a
//! copy of the directory, since the directory lock admits one open.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use super::super::storage::LocalDbError;
use super::super::tcp::{Client, HolderState, TcpError, WakeFd};
use super::write_core::core::WriteCore;

mod hooks;
#[cfg(test)]
pub(super) use hooks::CheckHook;
use hooks::CheckHooks;

/// The pause between two checks of one owner.
const CHECK_PAUSE: Duration = Duration::from_secs(1);
/// The longest wait for one check and for one reconnect, so that an owner that
/// answers again is heard soon after.
const CHECK_BUDGET: Duration = Duration::from_secs(10);

/// One owner's session factory. The closure opens a dedicated plain session
/// within the given time, interrupted by `stop` during its handshake.
pub(super) struct CheckTarget {
    pub partition: u32,
    pub connect: Box<dyn Fn(Arc<WakeFd>, Duration) -> Result<Client, TcpError> + Send>,
}

/// The session targets of one database: one dedicated plain session per
/// endpoint, over the epoch-1 inventory the owner registered with. Its
/// handshake is interruptible by the watch's stop wake, like the durable-cut
/// poller's.
pub(super) fn targets(
    config: &super::RemoteDatabaseConfig,
    tls_config: &super::super::tcp::ClientTlsConfig,
    shape: &crate::key_shape::KeyShape,
) -> Vec<CheckTarget> {
    config
        .endpoints
        .iter()
        .map(|endpoint| {
            let mut tls = config.tls.clone();
            tls.server_name = endpoint.server_name.clone();
            let address = endpoint.address.clone();
            let client_config = tls_config.clone();
            let timeout = config.timeout;
            let expected = config.partition_config(1, endpoint.partition);
            let shape = shape.clone();
            CheckTarget {
                partition: endpoint.partition,
                connect: Box::new(move |stop, within| {
                    Client::connect_progress_shared(
                        &address,
                        &tls,
                        client_config.clone(),
                        timeout,
                        within,
                        expected.clone(),
                        &shape,
                        stop,
                    )
                }),
            }
        })
        .collect()
}

/// A stop flag that wakes a parked watch thread at once. A leaf lock: it is
/// never taken while another lock is held, and no I/O runs under it.
#[derive(Default)]
struct Stop {
    stopped: Mutex<bool>,
    changed: Condvar,
}

impl Stop {
    /// Set the stop under the guard `wait` checks it under, then notify. A
    /// parking_lot notify outside that guard can fall between the check and the
    /// park, where no waiter is registered yet, and is dropped.
    fn stop(&self) {
        let mut stopped = self.stopped.lock();
        *stopped = true;
        self.changed.notify_all();
    }

    /// Wait up to `duration` for the stop. Returns true when stopped.
    fn wait(&self, duration: Duration) -> bool {
        let mut stopped = self.stopped.lock();
        if !*stopped {
            self.changed.wait_for(&mut stopped, duration);
        }
        *stopped
    }
}

/// The watch threads of one database, one per endpoint.
pub(super) struct HolderWatch {
    /// One flag per endpoint, set once that owner answered that another open
    /// took the database, before the database fails. Its write session reads
    /// it before a resume step, a queue connect and the last writes.
    superseded: Vec<Arc<AtomicBool>>,
    stop: Arc<Stop>,
    wakes: Vec<Arc<WakeFd>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl HolderWatch {
    /// Ask every owner once, then start one thread per owner.
    ///
    /// Every owner must answer at open that this open holds the generation. No
    /// thread is started before every one did.
    pub(super) fn start(
        targets: Vec<CheckTarget>,
        epoch: u64,
        holder: [u8; 16],
        core: Arc<WriteCore>,
        #[cfg(test)] check_hook: Option<CheckHook>,
    ) -> Result<Self, LocalDbError> {
        let mut targets = targets;
        let open_within = core.config.timeout;
        // Ask every owner at once. A failure returns the error of the first
        // failed owner in endpoint order, as a serial sweep would.
        let sessions = super::endpoint_map(&mut targets, |_, target| {
            let partition = target.partition;
            let wake = Arc::new(WakeFd::for_progress("holder watch stop wake").map_err(
                |error| {
                    LocalDbError::new(format!(
                        "holder watch wake for partition {partition}: {error}"
                    ))
                },
            )?);
            let mut client = (target.connect)(wake.clone(), open_within).map_err(|error| {
                LocalDbError::new(format!(
                    "holder check session to partition {partition}: {error}"
                ))
            })?;
            let state = client
                .check_holder(epoch, holder, open_within)
                .map_err(|error| {
                    LocalDbError::new(format!(
                        "holder check to partition {partition} at open: {error}"
                    ))
                })?;
            if state != HolderState::Held {
                return Err(lost_error(partition, state));
            }
            Ok((wake, client))
        })?;
        let check_hooks = CheckHooks::new(
            #[cfg(test)]
            check_hook,
        );
        // Built before the threads, so that a failed spawn drops it, which
        // stops and joins those that already run.
        let mut watch = Self {
            superseded: targets.iter().map(|_| Arc::default()).collect(),
            stop: Arc::default(),
            wakes: sessions.iter().map(|(wake, _)| wake.clone()).collect(),
            threads: Mutex::new(Vec::with_capacity(targets.len())),
        };
        let budget = open_within.min(CHECK_BUDGET);
        for (index, (target, (wake, client))) in targets.into_iter().zip(sessions).enumerate() {
            let context = WatchContext {
                index,
                epoch,
                holder,
                budget,
                superseded: watch.superseded[index].clone(),
                stop: watch.stop.clone(),
                wake,
                core: core.clone(),
                hooks: check_hooks.clone(),
            };
            let thread = thread::Builder::new()
                .name(format!("holder-watch-{}", target.partition))
                .spawn(move || context.run(target, client))
                .map_err(|error| LocalDbError::new(format!("holder watch thread: {error}")))?;
            watch.threads.get_mut().push(thread);
        }
        Ok(watch)
    }

    /// The takeover flag that owner `index`'s write session reads.
    pub(super) fn superseded(&self, index: usize) -> Arc<AtomicBool> {
        self.superseded[index].clone()
    }

    /// Stop every thread and join it. Safe to call twice; the second call
    /// joins nothing.
    pub(super) fn stop(&self) {
        self.stop.stop();
        for wake in &self.wakes {
            let _ = wake.signal();
        }
        let threads = std::mem::take(&mut *self.threads.lock());
        for thread in threads {
            let _ = thread.join();
        }
    }
}

impl Drop for HolderWatch {
    fn drop(&mut self) {
        self.stop();
    }
}

fn lost_error(partition: u32, state: HolderState) -> LocalDbError {
    let why = match state {
        HolderState::TakenOver => "the database was opened elsewhere",
        _ => "the owner restarted",
    };
    LocalDbError::with_kind(
        std::io::ErrorKind::ConnectionAborted,
        format!("owner partition {partition} no longer holds this open's generation: {why}"),
    )
}

/// The state of one owner's watch thread.
struct WatchContext {
    index: usize,
    epoch: u64,
    holder: [u8; 16],
    budget: Duration,
    superseded: Arc<AtomicBool>,
    stop: Arc<Stop>,
    wake: Arc<WakeFd>,
    core: Arc<WriteCore>,
    hooks: CheckHooks,
}

impl WatchContext {
    /// Designed to run until `HolderWatch` stops it or the owner answers no:
    /// every turn waits on the stop and asks at most once.
    fn run(self, target: CheckTarget, client: Client) {
        let CheckTarget { partition, connect } = target;
        let mut session = Some(client);
        while !self.stop.wait(CHECK_PAUSE) {
            if !self.hooks.send(self.index) {
                continue;
            }
            if session.is_none() {
                session = connect(self.wake.clone(), self.budget).ok();
            }
            let Some(client) = session.as_mut() else {
                continue;
            };
            match client.check_holder(self.epoch, self.holder, self.budget) {
                Ok(HolderState::Held) => {}
                Ok(state) => {
                    // A restarted owner forgot its holder and nobody took the
                    // database: the fail-stop still writes out what it holds.
                    if state == HolderState::TakenOver {
                        // Release pairs with the write session's Acquire.
                        self.superseded.store(true, Ordering::Release);
                    }
                    self.core.fail(lost_error(partition, state));
                    return;
                }
                // No answer: ask on a new session.
                Err(_) => session = None,
            }
        }
    }
}

#[cfg(test)]
mod tests;

impl super::RemoteDatabase {
    /// Close the engine. The watch stops first: a sealed generation has no
    /// holder, so a check answered after the Seal would read as a refusal.
    pub(super) fn close_engine<T>(
        &self,
        run: impl FnOnce(&Arc<WriteCore>) -> Result<T, LocalDbError>,
    ) -> Result<T, LocalDbError> {
        self.holder_watch.stop();
        let stats_sessions = self.stats_sessions.lock().take();
        drop(stats_sessions);
        run(&self.core)
    }

    /// Teardown of the live targets through the same close contract as `shutdown`.
    pub(super) fn shutdown_live_target_final(
        &self,
    ) -> Result<Vec<(u32, super::super::nvmeof::LiveTargetStats)>, LocalDbError> {
        self.close_engine(|core| core.shutdown_live_target_final())
    }
}
