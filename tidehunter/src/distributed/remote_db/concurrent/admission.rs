//! Admission of writes: how much may be unfinished, and who waits for it.

use super::super::*;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicU8, Ordering};
pub(in crate::distributed::remote_db) use tidehunter_sync_core::ledger::{
    Charge as WriteGrant, OwnerCharge,
};
use tidehunter_sync_core::ledger::{Ledger, Limits, MAX_PACKED_HIGH};

#[cfg(test)]
mod test_access;
#[cfg(test)]
pub(in crate::distributed::remote_db) use test_access::AdmissionCharges;
#[cfg(test)]
pub(in crate::distributed::remote_db) use test_access::one_request;

/// The write bounds, fixed at open.
#[derive(Clone, Copy, Debug)]
pub(in crate::distributed::remote_db) struct WriteBounds {
    /// Unfinished batches of one owner: versions without a terminal state.
    pub(in crate::distributed::remote_db) share: usize,
    /// Pending requests of all owners: writes until their terminal state. The
    /// unfinished batches never exceed them.
    pub(in crate::distributed::remote_db) unfinished: usize,
    /// Allocated versions the published prefix has not crossed yet.
    pub(in crate::distributed::remote_db) ring: usize,
    /// Pending bytes of one owner that already holds some. A write larger than
    /// the free bytes can wait at the head of the queue of all owners, holding
    /// back later writes of every owner while one owner holds its full part.
    pub(in crate::distributed::remote_db) owner_bytes: usize,
}

impl WriteBounds {
    pub(in crate::distributed::remote_db) fn new(
        config: &RemoteDatabaseConfig,
        owners: usize,
    ) -> Self {
        let bytes = config.max_pending_bytes;
        #[cfg(test)]
        if config.fixed_window {
            let window = config.max_pending_batches;
            return Self {
                share: window,
                unfinished: window,
                ring: window,
                owner_bytes: bytes,
            };
        }
        // At least one write window per owner; few owners split all of
        // `max_pending_batches`.
        let share = config
            .leased_in_flight_bound()
            .max(config.max_pending_batches.div_ceil(owners));
        let unfinished = config.max_pending_batches.max(owners * share);
        Self {
            share,
            unfinished,
            // Room for finished versions above an unresolved one, so one slow
            // owner does not stop the others.
            ring: unfinished + WAL_REPLAY_WINDOW_BATCHES,
            // Leaves the other owners their part of the byte budget.
            owner_bytes: if owners == 1 {
                bytes
            } else {
                bytes - bytes / owners
            },
        }
    }
}

/// The queued writes. Its mutex is the only writer of the ledger's gate.
#[derive(Default)]
pub(super) struct WaitQueues {
    /// Waiters stopped by a limit of all owners, in arrival order.
    pub(super) waiters: VecDeque<Arc<AdmissionWaiter>>,
    /// Waiters stopped by one owner's share, per endpoint in arrival order.
    pub(super) owner_waiters: Vec<VecDeque<Arc<AdmissionWaiter>>>,
    /// Arrival number of the next waiter.
    pub(super) next_ticket: u64,
    pub(super) live_waiters: usize,
}

/// Admission of writes: the charges are atomics in the ledger, and a write that
/// fits takes no lock. The queue mutex serves a write that does not fit and the
/// releases made while one waits.
pub(in crate::distributed::remote_db) struct Admission {
    pub(super) ledger: Ledger,
    pub(super) queue: Mutex<WaitQueues>,
    // Cold shutdown/diagnostic wait paired with queue. Its watchers raise the
    // ledger's gate, so releases take the mutex and notify them.
    pub(super) drained: parking_lot::Condvar,
    pub(super) limits: Limits,
    pub(super) bounds: WriteBounds,
    pub(super) partition_batches: usize,
    pub(super) reference_bytes: usize,
    /// How long a write may park waiting for admission credit. The configured
    /// admission budget; absent config means the outcome timeout.
    pub(super) timeout: Duration,
    pub(super) first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
}
/// What a caller still holds of its grant: the parts not yet handed to a slot.
/// Each version's part returns at its terminal state.
pub(in crate::distributed::remote_db) struct WriteCredit<'a> {
    pub(super) admission: &'a Admission,
    pub(super) charge: WriteGrant,
}

impl WriteCredit<'_> {
    /// Moves one version's part to its slot. Called under the allocation
    /// locks before its sequence is taken: a panic after that keeps the
    /// charge rather than returning a slot of an unknown version.
    pub(in crate::distributed::remote_db) fn hand_to_slot(&mut self, part: &WriteGrant) {
        self.charge.subtract(part);
    }
}

impl Drop for WriteCredit<'_> {
    #[expect(
        clippy::expect_used,
        reason = "a credit that holds more than the ledger is a programmer error, not backpressure"
    )]
    fn drop(&mut self) {
        self.admission
            .release(&self.charge)
            .expect("a credit holds its charge");
    }
}

pub(super) const WAITER_QUEUED: u8 = 0;
pub(super) const WAITER_GRANTED: u8 = 1;
pub(super) const WAITER_CLOSED: u8 = 2;

pub(super) struct AdmissionWaiter {
    pub(super) ticket: u64,
    pub(super) grant: WriteGrant,
    pub(super) thread: thread::Thread,
    pub(super) state: AtomicU8,
}

/// One node per live blocked call. There is no independent producer of nodes:
/// queue length is bounded by live blocked callers, not by admitted batch count.
/// This guard also returns a grant if the blocked call unwinds before claiming it.
pub(super) struct WaitingReservation<'a> {
    pub(super) admission: &'a Admission,
    pub(super) waiter: Arc<AdmissionWaiter>,
    pub(super) claimed: bool,
}

impl Drop for WaitingReservation<'_> {
    #[expect(
        clippy::expect_used,
        reason = "a granted waiter that the ledger does not hold is a programmer error"
    )]
    fn drop(&mut self) {
        if self.claimed {
            return;
        }
        let mut queues = self.admission.queue.lock();
        if queues.remove_waiter(&self.waiter) {
            self.admission.ledger.lower(1);
        } else if self.waiter.state.load(Ordering::Relaxed) == WAITER_GRANTED {
            // The mutex transfers ownership of the whole grant exactly once.
            // This thread serves the queues below.
            self.admission
                .ledger
                .release(&self.waiter.grant)
                .expect("a grant is returned once");
        }
        queues.live_waiters -= 1;
        let granted = self.admission.grant_waiters(&mut queues);
        drop(queues);
        wake_granted(granted);
    }
}

impl WaitQueues {
    /// Takes a queued waiter out of whichever queue holds it.
    pub(super) fn remove_waiter(&mut self, waiter: &Arc<AdmissionWaiter>) -> bool {
        for queue in std::iter::once(&mut self.waiters).chain(&mut self.owner_waiters) {
            if let Some(position) = queue.iter().position(|entry| Arc::ptr_eq(entry, waiter)) {
                queue.remove(position);
                return true;
            }
        }
        false
    }

    pub(super) fn queued(&self) -> usize {
        self.waiters.len() + self.owner_waiters.iter().map(VecDeque::len).sum::<usize>()
    }
}

pub(super) fn wake_granted(granted: SmallVec<[Arc<AdmissionWaiter>; 4]>) {
    for waiter in granted {
        waiter.thread.unpark();
    }
}

impl Admission {
    pub(in crate::distributed::remote_db) fn for_open(
        database: &super::write_core::core::OpenState,
    ) -> Arc<Self> {
        let owners = database.clients.len();
        let bounds = WriteBounds::new(&database.config, owners);
        let max_bytes = database.config.max_pending_bytes;
        // Config validation keeps both far below the ledger's packed words:
        // 23 bits of requests above 40 bits of bytes.
        assert!(
            bounds.unfinished < MAX_PACKED_HIGH && max_bytes < u32::MAX as usize,
            "admission bounds exceed the ledger: {} writes, {max_bytes} bytes",
            bounds.unfinished
        );
        Arc::new(Self {
            ledger: Ledger::new(owners),
            queue: Mutex::new(WaitQueues {
                owner_waiters: vec![VecDeque::new(); owners],
                ..WaitQueues::default()
            }),
            drained: parking_lot::Condvar::new(),
            limits: Limits {
                requests: bounds.unfinished,
                bytes: max_bytes,
                slots: bounds.ring,
                share: bounds.share,
                owner_bytes: bounds.owner_bytes,
            },
            bounds,
            partition_batches: database.config.storage.max_batches_per_partition.min(1024),
            reference_bytes: database.config.storage.max_reference_metadata_bytes,
            timeout: database.config.effective_admission_timeout(),
            first_failure: Arc::clone(&database.first_failure),
        })
    }

    /// Peak pending requests and bytes. A request is pending from its grant
    /// until its version's terminal state.
    pub(in crate::distributed::remote_db) fn pipeline_peaks(&self) -> (usize, usize) {
        self.ledger.peaks()
    }

    /// Returns a charge: a caller's unused grant at its drop, or a version's
    /// part at its terminal state. A part copied from a slot under its guard
    /// cannot refer to a reused generation.
    pub(in crate::distributed::remote_db) fn release(
        &self,
        part: &WriteGrant,
    ) -> Result<(), LocalDbError> {
        if part.is_empty() {
            return Ok(());
        }
        let serve = self
            .ledger
            .release(part)
            .map_err(|_| LocalDbError::new("release exceeds admission charge"))?;
        if serve {
            self.serve();
        }
        Ok(())
    }

    pub(in crate::distributed::remote_db) fn return_slots(
        &self,
        count: usize,
    ) -> Result<(), LocalDbError> {
        self.release(&WriteGrant {
            slots: count,
            ..WriteGrant::default()
        })
        .map_err(|_| LocalDbError::new("slot release exceeds admission charge"))
    }

    pub(super) fn serve(&self) {
        let mut queues = self.queue.lock();
        let granted = self.grant_waiters(&mut queues);
        drop(queues);
        wake_granted(granted);
    }

    pub(in crate::distributed::remote_db) fn bounds(&self) -> WriteBounds {
        self.bounds
    }

    /// One owner's unfinished batches, read without the lock to route a write.
    pub(in crate::distributed::remote_db) fn unfinished_of(&self, owner: usize) -> usize {
        self.ledger.batches_of(owner)
    }

    pub(super) fn fits_reference(&self, batches: usize, records: usize) -> bool {
        check_frame_capacity(
            self.partition_batches,
            self.reference_bytes,
            batches,
            records,
        )
        .is_ok()
    }

    /// Takes `grant` when it fits. A `false` obliges the caller to serve the
    /// queues before it waits or returns.
    pub(super) fn take(&self, grant: &WriteGrant) -> bool {
        self.ledger
            .try_take(grant, &self.limits, |batches, records| {
                self.fits_reference(batches, records)
            })
    }

    /// The owner whose share, byte share or reference directory `grant`
    /// overflows. An owner holding no bytes takes one grant of any size.
    pub(super) fn blocking_owner(&self, grant: &WriteGrant) -> Option<usize> {
        self.ledger
            .blocking_owner(grant, &self.limits, |batches, records| {
                self.fits_reference(batches, records)
            })
    }

    /// Grants waiters while the limits of all owners allow, the oldest first
    /// among those whose owner has room. A head of the queue of all owners
    /// that its owner stops moves to that owner's queue, in arrival order.
    pub(super) fn grant_waiters(
        &self,
        queues: &mut WaitQueues,
    ) -> SmallVec<[Arc<AdmissionWaiter>; 4]> {
        let mut granted = SmallVec::new();
        while !self.ledger.closed() {
            while let Some(owner) = queues
                .waiters
                .front()
                .and_then(|head| self.blocking_owner(&head.grant))
            {
                let Some(waiter) = queues.waiters.pop_front() else {
                    break;
                };
                let queue = &mut queues.owner_waiters[owner];
                let at = queue.partition_point(|other| other.ticket < waiter.ticket);
                queue.insert(at, waiter);
            }
            let Some(queue) = self.next_queue(queues) else {
                break;
            };
            let waiters = match queue {
                Some(owner) => &mut queues.owner_waiters[owner],
                None => &mut queues.waiters,
            };
            let Some(grant) = waiters.front().map(|head| head.grant) else {
                break;
            };
            // A take that loses against a caller that passed the gate before
            // this waiter raised it is served by that caller's release.
            if !self.ledger.fits_total(&grant, &self.limits) || !self.take(&grant) {
                break;
            }
            let Some(waiter) = waiters.pop_front() else {
                break;
            };
            self.ledger.lower(1);
            // Release publishes the exact reservation before unpark. The
            // caller checks with Acquire, including when unpark precedes its
            // first park.
            waiter.state.store(WAITER_GRANTED, Ordering::Release);
            granted.push(waiter);
        }
        debug_assert!(queues.queued() <= queues.live_waiters);
        if self.ledger.closed() || self.ledger.held().0 == 0 {
            self.drained.notify_all();
        }
        granted
    }

    /// The queue with the oldest head that only the limits of all owners can
    /// stop: an owner's queue, else `Some(None)` for the queue of all owners.
    pub(super) fn next_queue(&self, queues: &WaitQueues) -> Option<Option<usize>> {
        queues
            .owner_waiters
            .iter()
            .enumerate()
            .filter_map(|(owner, queue)| {
                queue
                    .front()
                    .filter(|head| self.blocking_owner(&head.grant).is_none())
                    .map(|head| (head.ticket, Some(owner)))
            })
            .chain(queues.waiters.front().map(|head| (head.ticket, None)))
            .min_by_key(|&(ticket, _)| ticket)
            .map(|(_, queue)| queue)
    }

    /// Queues behind the limit that stops the grant: its owner's share or an
    /// earlier waiter of that owner, else the limits of all owners. The caller
    /// raised the gate for it.
    pub(super) fn enqueue_grant<'a>(
        &'a self,
        queues: &mut WaitQueues,
        grant: WriteGrant,
    ) -> WaitingReservation<'a> {
        let waiter = Arc::new(AdmissionWaiter {
            ticket: queues.next_ticket,
            grant,
            thread: thread::current(),
            state: AtomicU8::new(WAITER_QUEUED),
        });
        queues.next_ticket += 1;
        queues.live_waiters += 1;
        let owner = self.blocking_owner(&grant).or_else(|| {
            grant
                .owner
                .map(|charge| charge.owner)
                .filter(|&owner| !queues.owner_waiters[owner].is_empty())
        });
        match owner {
            Some(owner) => queues.owner_waiters[owner].push_back(waiter.clone()),
            None => queues.waiters.push_back(waiter.clone()),
        }
        debug_assert!(queues.queued() <= queues.live_waiters);
        WaitingReservation {
            admission: self,
            waiter,
            claimed: false,
        }
    }

    pub(in crate::distributed::remote_db) fn reserve_grant(
        &self,
        grant: WriteGrant,
        block: bool,
        healthy: impl Fn() -> Result<(), LocalDbError>,
    ) -> Result<WriteCredit<'_>, LocalDbError> {
        // A grant above the byte budget runs alone; this bound only keeps the
        // ledger's packed word far from overflow.
        if grant.bytes >= u32::MAX as usize {
            return Err(LocalDbError::new(
                "write exceeds the largest admission charge",
            ));
        }
        if grant.requests == 0
            || grant.requests > self.bounds.unfinished
            || grant.slots > self.bounds.unfinished
        {
            return Err(LocalDbError::new("write exceeds admission window capacity"));
        }
        if let Some(charge) = grant.owner {
            if charge.owner >= self.ledger.owners() {
                return Err(LocalDbError::new("invalid admission owner charge"));
            }
            if charge.batches > self.bounds.share {
                return Err(LocalDbError::new(
                    "write exceeds one owner's admission share",
                ));
            }
            check_frame_capacity(
                self.partition_batches,
                self.reference_bytes,
                charge.batches,
                charge.records,
            )
            .map_err(LocalDbError::component)?;
        }
        healthy()?;
        let credit = || WriteCredit {
            admission: self,
            charge: grant,
        };
        // Nobody waits: take without the mutex.
        if self.ledger.open() && self.take(&grant) {
            return Ok(credit());
        }
        let deadline = Instant::now() + self.timeout;
        let mut queues = self.queue.lock();
        // A take that did not fit may have failed a waiter's retry or been
        // seen by a drain watcher: serve them, closed or not.
        let granted = self.grant_waiters(&mut queues);
        // A failure since `healthy` closes admission under this mutex: before
        // here this returns, after here `close` wakes the queued waiter.
        // Closed, nothing was granted.
        if self.ledger.closed() {
            return Err(self.closed_error());
        }
        // Raised before the retry: a release after it takes the mutex.
        self.ledger.raise();
        // No earlier waiter of this owner, and none waiting only for the
        // limits of all owners.
        let no_earlier_waiter = grant
            .owner
            .is_none_or(|charge| queues.owner_waiters[charge.owner].is_empty())
            && self.next_queue(&queues).is_none();
        let taken = no_earlier_waiter && self.take(&grant);
        if taken || !block {
            self.ledger.lower(1);
            drop(queues);
            wake_granted(granted);
            return if taken {
                Ok(credit())
            } else {
                Err(LocalDbError::with_kind(
                    std::io::ErrorKind::WouldBlock,
                    "TCP authority admission capacity reached",
                ))
            };
        }
        let mut waiting = self.enqueue_grant(&mut queues, grant);
        drop(queues);
        wake_granted(granted);
        // Deadline bounds this predicate loop, including spurious unparks.
        loop {
            match waiting.waiter.state.load(Ordering::Acquire) {
                WAITER_GRANTED => {
                    healthy()?;
                    let mut queues = self.queue.lock();
                    if self.ledger.closed() {
                        return Err(self.closed_error());
                    }
                    queues.live_waiters -= 1;
                    waiting.claimed = true;
                    return Ok(credit());
                }
                WAITER_CLOSED => return Err(self.closed_error()),
                _ => {
                    // Health is checked before enqueue and again at claim. A
                    // failure or shutdown while queued always reaches this
                    // waiter through close() (WAITER_CLOSED); rechecking here
                    // would cancel a queued grant before it can be claimed.
                    if Instant::now() >= deadline {
                        return Err(LocalDbError::new("write admission deadline expired"));
                    }
                    thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
                }
            }
        }
    }

    pub(in crate::distributed::remote_db) fn wait_until(
        &self,
        deadline: Instant,
        done: impl Fn() -> bool,
        healthy: impl Fn() -> Result<(), LocalDbError>,
    ) -> Result<(), LocalDbError> {
        let mut queues = self.queue.lock();
        self.ledger.raise();
        let result = loop {
            if done() {
                break Ok(());
            }
            if let Err(error) = healthy() {
                break Err(error);
            }
            if Instant::now() >= deadline {
                break Err(LocalDbError::new("write shutdown deadline expired"));
            }
            self.drained.wait_until(&mut queues, deadline);
        };
        self.ledger.lower(1);
        result
    }

    pub(in crate::distributed::remote_db) fn notify_lifecycle(&self) {
        let _queues = self.queue.lock();
        self.drained.notify_all();
    }

    pub(super) fn closed_error(&self) -> LocalDbError {
        LocalDbError::new(failure_context(
            &self.first_failure,
            "write authority closed",
        ))
    }

    pub(in crate::distributed::remote_db) fn close(&self) {
        let mut queues = self.queue.lock();
        self.ledger.close();
        self.drained.notify_all();
        let mut waiters = std::mem::take(&mut queues.waiters);
        for queue in &mut queues.owner_waiters {
            waiters.append(queue);
        }
        self.ledger.lower(waiters.len());
        drop(queues);
        for waiter in waiters {
            // Release/Acquire also covers shutdown before the caller parks.
            waiter.state.store(WAITER_CLOSED, Ordering::Release);
            waiter.thread.unpark();
        }
    }
}
