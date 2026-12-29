//! Coordinator side of the coordinator lease: one renewer thread per owner, and
//! the lock-free validity stamp that every leased write checks before it
//! submits.
//!
//! A renewer owns a dedicated session to its owner and never shares the write
//! worker's client, so a renewal can never wait behind a leased frame. It
//! measures validity from the send time and the owner grants from the receive
//! time, so the coordinator's deadline always ends before the owner's grant
//! (Gray & Cheriton).
//!
//! The first grant of every owner must succeed at open. A later lapse on any
//! owner is fail-stop for the database: the coordinator fails the whole write
//! core with `ConnectionAborted`, as a disk failure stops single Tidehunter.
//! There is no degraded mode.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::super::storage::LocalDbError;
use super::super::tcp::{Client, TcpError, WakeFd};
use super::write_core::core::WriteCore;

mod hooks;
#[cfg(test)]
pub(super) use hooks::SendHook;
use hooks::{RenewHooks, StampHooks};

/// The holder's right is valid until this owner's deadline.
const VALID: u8 = 0;
/// The last renewal failed; a write may still land inside the stamped deadline.
const SUSPECT: u8 = 1;
/// The stamped deadline passed: terminal until reopen.
const FAILED: u8 = 2;
/// The holder's deadline ends this much before the grant it measured, so the
/// owner's grant always expires later than the holder's right.
const DEADLINE_MARGIN: Duration = Duration::from_millis(500);
/// The shortest bound of one renewal exchange, so that a renewer that wakes at
/// the end of the lease can still renew: the owner's grant outlasts the
/// holder's right by [`DEADLINE_MARGIN`].
const MIN_RENEW_EXCHANGE: Duration = Duration::from_millis(50);
/// The renewer's validity stamp for one owner. Every field is read lock-free
/// by the write worker of that owner, so a submission never waits for the
/// renewer.
pub(crate) struct LeaseValidity {
    /// One coordinator-local clock for every owner of this database.
    base: Instant,
    /// `base`-relative nanoseconds at which the holder's right ends.
    valid_until_ns: AtomicU64,
    state: AtomicU8,
    hooks: StampHooks,
}

impl LeaseValidity {
    fn new(base: Instant) -> Self {
        Self {
            base,
            valid_until_ns: AtomicU64::new(0),
            state: AtomicU8::new(VALID),
            hooks: Default::default(),
        }
    }

    /// The submission-time gate of a leased frame. A lapsed lease refuses the
    /// write before it is encoded.
    pub(crate) fn ensure_writable(&self, partition: u32) -> Result<(), TcpError> {
        if self.lapsed() {
            return Err(TcpError::with_kind(
                std::io::ErrorKind::ConnectionAborted,
                format!("coordinator lease lapsed on owner partition {partition}"),
            ));
        }
        Ok(())
    }

    /// True when this owner's lease has lapsed. One `Acquire` load of the
    /// stamped deadline, and one of the terminal state, in that order: a grant
    /// that lands between the two loads only makes the check more permissive.
    fn lapsed(&self) -> bool {
        if self.hooks.lapsed() {
            return true;
        }
        if self.state.load(Ordering::Acquire) == FAILED {
            return true;
        }
        nanos(self.base.elapsed()) >= self.valid_until_ns.load(Ordering::Acquire)
    }

    /// The instant this owner's right ends, on the coordinator's clock. A write
    /// resume never runs past it: the lease is the authority, so the budget is
    /// the earlier of this deadline and the resume's own bound.
    pub(crate) fn admitted_until(&self) -> Instant {
        self.base
            .checked_add(Duration::from_nanos(
                self.valid_until_ns.load(Ordering::Acquire),
            ))
            .unwrap_or(self.base)
    }

    /// What is left of the holder's right.
    fn left(&self) -> Duration {
        self.admitted_until()
            .saturating_duration_since(Instant::now())
    }

    /// The bound of one renewal exchange: the cadence, cut to what is left of
    /// the right.
    fn exchange_budget(&self, cadence: Duration) -> Duration {
        cadence.min(self.left()).max(MIN_RENEW_EXCHANGE)
    }

    /// The bound of one reconnect: half of what is left of the right, so that
    /// another attempt still fits when this one gets no answer, and never past
    /// its end. The cadence does not cap it: an owner that needs longer than
    /// that to connect must still be reached.
    fn connect_budget(&self) -> Duration {
        let left = self.left();
        (left / 2).max(MIN_RENEW_EXCHANGE).min(left)
    }

    /// Install a grant measured from `sent`. The deadline ends
    /// [`DEADLINE_MARGIN`] before the owner's grant does.
    fn store_grant(&self, sent: Duration, granted_ms: u32) {
        let deadline = nanos(sent)
            .saturating_add(u64::from(granted_ms).saturating_mul(1_000_000))
            .saturating_sub(nanos(DEADLINE_MARGIN));
        self.valid_until_ns.store(deadline, Ordering::Release);
        self.state.store(VALID, Ordering::Release);
    }

    fn store_state(&self, state: u8) {
        self.state.store(state, Ordering::Release);
    }
}

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

/// One owner's renewal session factory. The closure opens a dedicated plain
/// session within the given time, interrupted by `stop` during its handshake.
pub(super) struct RenewTarget {
    pub partition: u32,
    pub connect: Box<dyn Fn(Arc<WakeFd>, Duration) -> Result<Client, TcpError> + Send>,
}

/// The renewal session targets of one database: one dedicated plain session
/// per endpoint, over the epoch-1 inventory the owner registered with. Its
/// handshake is interruptible by the renewer's stop wake, like the durable-cut
/// poller's.
pub(super) fn targets(
    config: &super::RemoteDatabaseConfig,
    tls_config: &super::super::tcp::ClientTlsConfig,
    shape: &crate::key_shape::KeyShape,
) -> Vec<RenewTarget> {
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
            RenewTarget {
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

/// A stop flag that wakes a parked renewer at once. A leaf lock: it is never
/// taken while another lock is held, and no I/O runs under it.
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

/// The renewers of one database, one per endpoint in endpoint order.
pub(super) struct CoordinatorLease {
    validity: Vec<Arc<LeaseValidity>>,
    stop: Arc<Stop>,
    /// Set when the database starts closing: renewals continue, but a renewal
    /// failure is no longer a failure of the database.
    closing: Arc<AtomicBool>,
    wakes: Vec<Arc<WakeFd>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl CoordinatorLease {
    /// Grant the lease of every owner once, then start one renewer per owner.
    ///
    /// The first grant of every owner must succeed: without it the coordinator
    /// holds no right to write, so open fails with the renewal's error. No
    /// thread is started before every first grant succeeded.
    pub(super) fn start(
        targets: Vec<RenewTarget>,
        epoch: u64,
        holder: [u8; 16],
        duration_ms: u32,
        core: Arc<WriteCore>,
        #[cfg(test)] send_hook: Option<SendHook>,
    ) -> Result<Self, LocalDbError> {
        let base = Instant::now();
        let mut targets = targets;
        let open_within = core.config.timeout;
        // Ask every owner at once. A failure returns the error of the first
        // failed owner in endpoint order, as a serial sweep would.
        let grants = super::endpoint_map(&mut targets, |_, target| {
            let wake = Arc::new(WakeFd::for_progress("coordinator lease stop wake").map_err(
                |error| {
                    LocalDbError::new(format!(
                        "coordinator lease wake for partition {}: {error}",
                        target.partition
                    ))
                },
            )?);
            let mut client = (target.connect)(wake.clone(), open_within).map_err(|error| {
                LocalDbError::new(format!(
                    "coordinator lease session to partition {}: {error}",
                    target.partition
                ))
            })?;
            let sent = base.elapsed();
            let granted = client
                .renew_coordinator_lease(epoch, holder, duration_ms)
                .map_err(|error| {
                    LocalDbError::new(format!(
                        "coordinator lease renewal to partition {} at open: {error}",
                        target.partition
                    ))
                })?;
            Ok((wake, client, granted, sent))
        })?;
        let wakes: Vec<Arc<WakeFd>> = grants.iter().map(|(wake, ..)| wake.clone()).collect();
        let validity: Vec<Arc<LeaseValidity>> = grants
            .iter()
            .map(|(_, _, granted, sent)| {
                let stamp = Arc::new(LeaseValidity::new(base));
                stamp.store_grant(*sent, *granted);
                stamp
            })
            .collect();
        let stop = Arc::new(Stop::default());
        let closing = Arc::new(AtomicBool::new(false));
        let renew_hooks = RenewHooks::new(
            #[cfg(test)]
            send_hook,
        );
        let mut threads = Vec::with_capacity(targets.len());
        for (index, (target, (_, client, granted, _))) in
            targets.into_iter().zip(grants).enumerate()
        {
            let validity = validity[index].clone();
            let thread_stop = stop.clone();
            let wake = wakes[index].clone();
            let core = core.clone();
            let closing = closing.clone();
            let cadence =
                Duration::from_millis(u64::from(granted) / 5).max(Duration::from_millis(1));
            let hooks = renew_hooks.clone();
            let spawned = thread::Builder::new()
                .name(format!("coordinator-lease-{}", target.partition))
                .spawn(move || {
                    renew_loop(
                        index,
                        target,
                        client,
                        epoch,
                        holder,
                        duration_ms,
                        validity,
                        base,
                        thread_stop,
                        wake,
                        cadence,
                        core,
                        closing,
                        hooks,
                    );
                });
            match spawned {
                Ok(thread) => threads.push(thread),
                Err(error) => {
                    stop.stop();
                    for wake in &wakes {
                        let _ = wake.signal();
                    }
                    return Err(LocalDbError::new(format!(
                        "coordinator lease renewer thread: {error}"
                    )));
                }
            }
        }
        Ok(Self {
            validity,
            stop,
            closing,
            wakes,
            threads: Mutex::new(threads),
        })
    }

    /// The validity stamp of `owner`, in endpoint order.
    pub(super) fn validity(&self, owner: usize) -> Arc<LeaseValidity> {
        self.validity[owner].clone()
    }

    /// The database stopped accepting writes and is sealing its owners.
    /// Renewals continue until `stop`, so a Seal slower than the lease cannot
    /// lapse it; from here a renewal failure is not a database failure.
    pub(super) fn begin_close(&self) {
        self.closing.store(true, Ordering::Release);
    }

    /// Stop every renewer and join it. Safe to call twice; the second call
    /// joins nothing. Called after the owners sealed.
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

impl Drop for CoordinatorLease {
    fn drop(&mut self) {
        self.stop();
    }
}

/// One owner's renewal loop. It is designed to run until `CoordinatorLease`
/// stops it: every iteration waits on the stop or attempts one renewal, and a
/// lapse returns after the one fail-stop.
#[allow(
    clippy::too_many_arguments,
    reason = "the loop's state is one renewer: session, authority, stamp, stop and clock"
)]
fn renew_loop(
    index: usize,
    target: RenewTarget,
    mut client: Client,
    epoch: u64,
    holder: [u8; 16],
    duration_ms: u32,
    validity: Arc<LeaseValidity>,
    base: Instant,
    stop: Arc<Stop>,
    wake: Arc<WakeFd>,
    mut cadence: Duration,
    core: Arc<WriteCore>,
    closing: Arc<AtomicBool>,
    hooks: RenewHooks,
) {
    let RenewTarget { partition, connect } = target;
    let mut pause = cadence;
    loop {
        if stop.wait(pause) {
            return;
        }
        let mut renewed = false;
        if hooks.send(index) {
            let sent = base.elapsed();
            let within = validity.exchange_budget(cadence);
            match client.renew_coordinator_lease_within(epoch, holder, duration_ms, within) {
                Ok(granted) => {
                    validity.store_grant(sent, granted);
                    cadence =
                        Duration::from_millis(u64::from(granted) / 5).max(Duration::from_millis(1));
                    renewed = true;
                }
                Err(_) => {
                    validity.store_state(SUSPECT);
                    // A transport failure leaves the session unusable: replace
                    // it and confirm once at once, then keep the cadence. While
                    // the database closes the owner may have sealed already, so
                    // its refusal is expected and a new session buys nothing.
                    if !closing.load(Ordering::Acquire)
                        && let Ok(mut fresh) = connect(wake.clone(), validity.connect_budget())
                    {
                        let sent = base.elapsed();
                        if let Ok(granted) = fresh.renew_coordinator_lease_within(
                            epoch,
                            holder,
                            duration_ms,
                            validity.exchange_budget(cadence),
                        ) {
                            validity.store_grant(sent, granted);
                            cadence = Duration::from_millis(u64::from(granted) / 5)
                                .max(Duration::from_millis(1));
                            renewed = true;
                        }
                        client = fresh;
                    }
                }
            }
        } else {
            validity.store_state(SUSPECT);
        }
        // A failed cycle retries sooner: the lease has less time left.
        pause = if renewed { cadence } else { cadence / 4 };
        if nanos(base.elapsed()) >= validity.valid_until_ns.load(Ordering::Acquire) {
            if closing.load(Ordering::Acquire) {
                // The database is closing: its owners seal under a live lease,
                // then this thread is stopped. A lapse is not a failure here.
                return;
            }
            // Terminal for this database: a read-only owner is a failed disk.
            validity.store_state(FAILED);
            core.fail(LocalDbError::with_kind(
                std::io::ErrorKind::ConnectionAborted,
                format!("coordinator lease lapsed on owner partition {partition}"),
            ));
            return;
        }
    }
}

#[cfg(test)]
mod tests;

impl super::RemoteDatabase {
    /// Close the engine with the renewers alive: they run through the owners'
    /// seal sweep and stop after it, so a slow close cannot lapse the lease.
    /// `begin_close` makes a renewal failure during the close a no-op.
    pub(super) fn close_engine<T>(
        &self,
        run: impl FnOnce(&Arc<WriteCore>) -> Result<T, LocalDbError>,
    ) -> Result<T, LocalDbError> {
        self.lease.begin_close();
        let stats_sessions = self.stats_sessions.lock().take();
        drop(stats_sessions);
        let result = run(&self.core);
        self.lease.stop();
        result
    }

    /// Teardown of the live targets through the same close contract as `shutdown`.
    pub(super) fn shutdown_live_target_final(
        &self,
    ) -> Result<Vec<(u32, super::super::nvmeof::LiveTargetStats)>, LocalDbError> {
        self.close_engine(|core| core.shutdown_live_target_final())
    }
}

/// Default coordinator lease duration of a configuration that omits it.
pub(super) fn default_ms() -> u32 {
    5_000
}
