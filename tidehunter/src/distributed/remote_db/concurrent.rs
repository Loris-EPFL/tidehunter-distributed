//! Independent committed reads and one bounded, pipelined write owner.
//!
//! eRPC §§3.1–3.2 and `ReFlex` §§3–4 separate admission from completion; the
//! owner never waits for a single append before accepting another batch. Like
//! `FoundationDB` §§2.3–2.6, read cuts and durable ordered publication remain
//! separate from scheduling. This RF1 path still requires synced WAL receipts.
use super::super::hybrid::read::ValueReader;
use super::super::hybrid::table::HybridTable;
use super::super::hybrid::{SnapshotConfig, StoredSnapshot, spawn_snapshot_thread};
use super::super::native_publication::member_positions;
#[allow(clippy::wildcard_imports)]
// Private implementation shares its parent's internal types.
use super::*;
use crate::lock_metrics::ProbedMutex;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};

mod reads;

/// The write bounds, fixed at open.
#[derive(Clone, Copy, Debug)]
pub(super) struct WriteBounds {
    /// Unfinished batches of one owner: versions without a terminal state,
    /// and retries waiting for one.
    pub(super) share: usize,
    /// Pending requests of all owners: writes and their duplicates until their
    /// terminal state. The unfinished batches never exceed them.
    pub(super) unfinished: usize,
    /// Allocated versions the published prefix has not crossed yet.
    pub(super) ring: usize,
    /// Pending bytes of one owner that already holds some. A write larger than
    /// the free bytes can wait at the head of the queue of all owners, holding
    /// back later writes of every owner while one owner holds its full part.
    pub(super) owner_bytes: usize,
}

impl WriteBounds {
    pub(super) fn new(config: &RemoteDatabaseConfig, owners: usize) -> Self {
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

#[derive(Default)]
struct CheckpointBudget {
    partition_batches: Vec<usize>,
    partition_records: Vec<usize>,
    partition_bytes: Vec<usize>,
    /// `partition_batches` mirrored for routing, which reads it unlocked.
    loads: Arc<[OwnerLoad]>,
}

/// One owner's unfinished batches, on its own cache line.
#[derive(Default)]
#[repr(align(64))]
struct OwnerLoad(AtomicUsize);

impl CheckpointBudget {
    /// Mirrors one owner's batch count. Relaxed: a routing hint, and the grant
    /// checks the share under the budget mutex.
    fn publish_load(&self, owner: usize) {
        if let Some(load) = self.loads.get(owner) {
            load.0
                .store(self.partition_batches[owner], Ordering::Relaxed);
        }
    }
}

#[derive(Default)]
struct WriteBudget {
    requests: usize,
    bytes: usize,
    slots: usize,
    peak_requests: usize,
    peak_bytes: usize,
    closed: bool,
    /// Waiters stopped by a limit of all owners, in arrival order.
    waiters: VecDeque<Arc<AdmissionWaiter>>,
    /// Waiters stopped by one owner's share, per endpoint in arrival order.
    owner_waiters: Vec<VecDeque<Arc<AdmissionWaiter>>>,
    /// Arrival number of the next waiter.
    next_ticket: u64,
    live_waiters: usize,
    checkpoint: CheckpointBudget,
}
/// One FIFO grant covers one segment of a window, whose writes all go to one
/// owner.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::distributed::remote_db) struct WriteGrant {
    pub requests: usize,
    pub bytes: usize,
    /// Ring slots: one per new version.
    pub slots: usize,
    /// `None` for retries answered from the retry window.
    pub owner: Option<OwnerCharge>,
}

/// Unfinished work of one owner: a version until its terminal state, or a
/// retry waiting for one.
#[derive(Clone, Copy, Debug)]
pub(in crate::distributed::remote_db) struct OwnerCharge {
    pub owner: usize,
    pub batches: usize,
    pub records: usize,
    pub bytes: usize,
}

impl WriteGrant {
    #[cfg(test)]
    fn request(bytes: usize) -> Self {
        Self {
            requests: 1,
            bytes,
            ..Self::default()
        }
    }

    /// Adds one plan's owner work; a segment names one owner.
    pub fn add_owner(&mut self, more: OwnerCharge) -> Result<(), LocalDbError> {
        let Some(held) = &mut self.owner else {
            self.owner = Some(more);
            return Ok(());
        };
        if held.owner != more.owner {
            return Err(LocalDbError::new("a write segment names two owners"));
        }
        let overflow = || LocalDbError::new("owner reservation overflow");
        held.batches = held
            .batches
            .checked_add(more.batches)
            .ok_or_else(overflow)?;
        held.records = held
            .records
            .checked_add(more.records)
            .ok_or_else(overflow)?;
        held.bytes = held.bytes.checked_add(more.bytes).ok_or_else(overflow)?;
        Ok(())
    }

    fn is_empty(&self) -> bool {
        self.requests == 0 && self.bytes == 0 && self.slots == 0 && self.owner.is_none()
    }

    /// Takes `part`, which this grant holds, out of it.
    fn subtract(&mut self, part: &Self) {
        self.requests -= part.requests;
        self.bytes -= part.bytes;
        self.slots -= part.slots;
        if let (Some(held), Some(part)) = (&mut self.owner, part.owner) {
            held.batches -= part.batches;
            held.records -= part.records;
            held.bytes -= part.bytes;
            if held.batches == 0 {
                self.owner = None;
            }
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::distributed::remote_db) struct AdmissionCharges {
    pub requests: usize,
    pub bytes: usize,
    pub slots: usize,
    pub partition_batches: usize,
    pub partition_records: usize,
    pub partition_bytes: usize,
}

pub(super) struct Admission {
    /// The global request/byte/slot/partition ledger. Every write acquires it
    /// at least twice, so it is charged to `LockClass::AdmissionBudget`: its
    /// wait is the admission queue and its hold the ledger update.
    budget: ProbedMutex<WriteBudget>,
    // Cold shutdown/diagnostic wait paired with budget. Reuse completers notify
    // under this existing mutex, so shutdown needs no new hot-path lock.
    drained: parking_lot::Condvar,
    bounds: WriteBounds,
    max_bytes: usize,
    partition_batches: usize,
    reference_bytes: usize,
    /// Partition count of the ledger, fixed at open. Read once per reservation
    /// so the fast path takes the budget mutex exactly once.
    partitions: usize,
    loads: Arc<[OwnerLoad]>,
    /// How long a write may park waiting for admission credit. The configured
    /// admission budget; absent config means the outcome timeout.
    timeout: Duration,
    first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
}
/// What a caller still holds of its grant: everything before allocation, then
/// only its retries. Each version's part returns at its terminal state.
pub(in crate::distributed::remote_db) struct WriteCredit {
    admission: Arc<Admission>,
    charge: WriteGrant,
}

impl WriteCredit {
    /// Moves one version's part to its slot. Called under the allocation
    /// locks before its sequence is taken: a panic after that keeps the
    /// charge rather than returning a slot of an unknown version.
    pub(in crate::distributed::remote_db) fn hand_to_slot(&mut self, part: &WriteGrant) {
        self.charge.subtract(part);
    }
}

impl Drop for WriteCredit {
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

const WAITER_QUEUED: u8 = 0;
const WAITER_GRANTED: u8 = 1;
const WAITER_CLOSED: u8 = 2;

struct AdmissionWaiter {
    ticket: u64,
    grant: WriteGrant,
    thread: thread::Thread,
    state: AtomicU8,
}

/// One node per live blocked call. There is no independent producer of nodes:
/// queue length is bounded by live blocked callers, not by admitted batch count.
/// This guard also returns a grant if the blocked call unwinds before claiming it.
struct WaitingReservation<'a> {
    admission: &'a Admission,
    waiter: Arc<AdmissionWaiter>,
    claimed: bool,
}

impl Drop for WaitingReservation<'_> {
    fn drop(&mut self) {
        if self.claimed {
            return;
        }
        let mut budget = self.admission.budget.lock();
        if budget.remove_waiter(&self.waiter) {
        } else if self.waiter.state.load(Ordering::Relaxed) == WAITER_GRANTED {
            // The mutex transfers ownership of the whole grant exactly once.
            Admission::uncharge(&mut budget, &self.waiter.grant);
        }
        budget.live_waiters -= 1;
        let granted = self.admission.grant_waiters(&mut budget);
        drop(budget);
        wake_granted(granted);
    }
}

impl WriteBudget {
    /// Takes a queued waiter out of whichever queue holds it.
    fn remove_waiter(&mut self, waiter: &Arc<AdmissionWaiter>) -> bool {
        for queue in std::iter::once(&mut self.waiters).chain(&mut self.owner_waiters) {
            if let Some(position) = queue.iter().position(|entry| Arc::ptr_eq(entry, waiter)) {
                queue.remove(position);
                return true;
            }
        }
        false
    }

    fn queued(&self) -> usize {
        self.waiters.len() + self.owner_waiters.iter().map(VecDeque::len).sum::<usize>()
    }
}

fn wake_granted(granted: SmallVec<[Arc<AdmissionWaiter>; 4]>) {
    for waiter in granted {
        waiter.thread.unpark();
    }
}

impl Admission {
    pub(super) fn for_open(database: &super::write_core::core::OpenState) -> Arc<Self> {
        let loads: Arc<[OwnerLoad]> = database
            .clients
            .iter()
            .map(|_| OwnerLoad::default())
            .collect();
        Arc::new(Self {
            budget: ProbedMutex::new(
                WriteBudget {
                    checkpoint: CheckpointBudget {
                        partition_batches: vec![0; database.clients.len()],
                        partition_records: vec![0; database.clients.len()],
                        partition_bytes: vec![0; database.clients.len()],
                        loads: Arc::clone(&loads),
                    },
                    owner_waiters: vec![VecDeque::new(); database.clients.len()],
                    ..WriteBudget::default()
                },
                crate::lock_metrics::LockClass::AdmissionBudget,
            ),
            drained: parking_lot::Condvar::new(),
            bounds: WriteBounds::new(&database.config, database.clients.len()),
            max_bytes: database.config.max_pending_bytes,
            partition_batches: database.config.storage.max_batches_per_partition.min(1024),
            reference_bytes: database.config.storage.max_reference_metadata_bytes,
            partitions: database.clients.len(),
            loads,
            timeout: database.config.effective_admission_timeout(),
            first_failure: Arc::clone(&database.first_failure),
        })
    }

    /// Peak pending requests and bytes. A request is pending from its grant
    /// until its version's terminal state, or until the caller drops a retry.
    pub(in crate::distributed::remote_db) fn pipeline_peaks(&self) -> (usize, usize) {
        let budget = self.budget.lock();
        (budget.peak_requests, budget.peak_bytes)
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn queued_waiters(&self) -> usize {
        self.budget.lock().queued()
    }

    /// Every charged dimension, copied under the budget mutex.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn charges(&self) -> AdmissionCharges {
        Self::charges_of(&self.budget.lock())
    }

    #[cfg(test)]
    fn charges_of(budget: &WriteBudget) -> AdmissionCharges {
        AdmissionCharges {
            requests: budget.requests,
            bytes: budget.bytes,
            slots: budget.slots,
            partition_batches: budget.checkpoint.partition_batches.iter().sum(),
            partition_records: budget.checkpoint.partition_records.iter().sum(),
            partition_bytes: budget.checkpoint.partition_bytes.iter().sum(),
        }
    }

    /// Waits on the existing drained condvar until `done` holds. Every release
    /// path notifies it through grant_waiters once no request credit remains,
    /// so callers must not hold an unreleased request credit while waiting.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn wait_charges(
        &self,
        deadline: Instant,
        done: impl Fn(AdmissionCharges) -> bool,
    ) -> bool {
        let mut budget = self.budget.lock_parking();
        loop {
            if done(Self::charges_of(&budget)) {
                return true;
            }
            if self.drained.wait_until(&mut budget, deadline).timed_out() {
                return done(Self::charges_of(&budget));
            }
        }
    }

    /// Returns a charge: a caller's unused grant at its drop, or a version's
    /// part at its terminal state. A part copied from a slot under its guard
    /// cannot refer to a reused generation.
    pub(super) fn release(&self, part: &WriteGrant) -> Result<(), LocalDbError> {
        if part.is_empty() {
            return Ok(());
        }
        let mut budget = self.budget.lock();
        if !Self::holds(&budget, part) {
            return Err(LocalDbError::new("release exceeds admission charge"));
        }
        Self::uncharge(&mut budget, part);
        let granted = self.grant_waiters(&mut budget);
        drop(budget);
        wake_granted(granted);
        Ok(())
    }

    pub(super) fn return_slots(&self, count: usize) -> Result<(), LocalDbError> {
        if count == 0 {
            return Ok(());
        }
        let mut budget = self.budget.lock();
        if count > budget.slots {
            return Err(LocalDbError::new("slot release exceeds admission charge"));
        }
        budget.slots -= count;
        let granted = self.grant_waiters(&mut budget);
        drop(budget);
        wake_granted(granted);
        Ok(())
    }

    pub(super) fn bounds(&self) -> WriteBounds {
        self.bounds
    }

    /// One owner's unfinished batches, read without the lock to route a write.
    pub(super) fn unfinished_of(&self, owner: usize) -> usize {
        self.loads[owner].0.load(Ordering::Relaxed)
    }

    fn fits(&self, budget: &WriteBudget, grant: &WriteGrant) -> bool {
        self.blocking_owner(budget, grant).is_none() && self.fits_all_owners(budget, grant)
    }

    /// The limits shared by all owners.
    fn fits_all_owners(&self, budget: &WriteBudget, grant: &WriteGrant) -> bool {
        let within = |held: usize, more: usize, limit: usize| {
            held.checked_add(more).is_some_and(|total| total <= limit)
        };
        within(budget.requests, grant.requests, self.bounds.unfinished)
            && within(budget.bytes, grant.bytes, self.max_bytes)
            && within(budget.slots, grant.slots, self.bounds.ring)
    }

    /// The owner whose share, byte share or reference directory `grant`
    /// overflows. An owner holding no bytes takes one grant of any size.
    fn blocking_owner(&self, budget: &WriteBudget, grant: &WriteGrant) -> Option<usize> {
        let charge = grant.owner?;
        let checkpoint = &budget.checkpoint;
        let batches = checkpoint.partition_batches[charge.owner].saturating_add(charge.batches);
        let records = checkpoint.partition_records[charge.owner].saturating_add(charge.records);
        let held_bytes = checkpoint.partition_bytes[charge.owner];
        let full = batches > self.bounds.share
            || (held_bytes > 0
                && held_bytes.saturating_add(charge.bytes) > self.bounds.owner_bytes)
            || ReferenceDirectory::check_fresh_total_capacity(
                self.partition_batches,
                self.reference_bytes,
                batches,
                records,
            )
            .is_err();
        full.then_some(charge.owner)
    }

    fn charge_grant(budget: &mut WriteBudget, grant: &WriteGrant) {
        // The complete predicate was checked under this same budget mutex.
        budget.requests += grant.requests;
        budget.bytes += grant.bytes;
        budget.slots += grant.slots;
        if let Some(charge) = grant.owner {
            budget.checkpoint.partition_batches[charge.owner] += charge.batches;
            budget.checkpoint.publish_load(charge.owner);
            budget.checkpoint.partition_records[charge.owner] += charge.records;
            budget.checkpoint.partition_bytes[charge.owner] += charge.bytes;
        }
        budget.peak_requests = budget.peak_requests.max(budget.requests);
        budget.peak_bytes = budget.peak_bytes.max(budget.bytes);
    }

    fn holds(budget: &WriteBudget, part: &WriteGrant) -> bool {
        let checkpoint = &budget.checkpoint;
        part.requests <= budget.requests
            && part.bytes <= budget.bytes
            && part.slots <= budget.slots
            && part.owner.is_none_or(|charge| {
                checkpoint
                    .partition_batches
                    .get(charge.owner)
                    .is_some_and(|&held| charge.batches <= held)
                    && charge.records <= checkpoint.partition_records[charge.owner]
                    && charge.bytes <= checkpoint.partition_bytes[charge.owner]
            })
    }

    fn uncharge(budget: &mut WriteBudget, part: &WriteGrant) {
        assert!(Self::holds(budget, part), "a grant is returned once");
        budget.requests -= part.requests;
        budget.bytes -= part.bytes;
        budget.slots -= part.slots;
        if let Some(charge) = part.owner {
            budget.checkpoint.partition_batches[charge.owner] -= charge.batches;
            budget.checkpoint.publish_load(charge.owner);
            budget.checkpoint.partition_records[charge.owner] -= charge.records;
            budget.checkpoint.partition_bytes[charge.owner] -= charge.bytes;
        }
    }

    #[cfg(test)]
    fn charge(budget: &mut WriteBudget, bytes: usize) {
        Self::charge_grant(budget, &WriteGrant::request(bytes));
    }

    /// Grants waiters while the limits of all owners allow, the oldest first
    /// among those whose owner has room. A head of the queue of all owners
    /// that its owner stops moves to that owner's queue, in arrival order.
    fn grant_waiters(&self, budget: &mut WriteBudget) -> SmallVec<[Arc<AdmissionWaiter>; 4]> {
        let mut granted = SmallVec::new();
        while !budget.closed {
            while let Some(owner) = budget
                .waiters
                .front()
                .and_then(|head| self.blocking_owner(budget, &head.grant))
            {
                let Some(waiter) = budget.waiters.pop_front() else {
                    break;
                };
                let queue = &mut budget.owner_waiters[owner];
                let at = queue.partition_point(|other| other.ticket < waiter.ticket);
                queue.insert(at, waiter);
            }
            let Some(queue) = self.next_queue(budget) else {
                break;
            };
            let waiters = match queue {
                Some(owner) => &mut budget.owner_waiters[owner],
                None => &mut budget.waiters,
            };
            let Some(grant) = waiters.front().map(|head| head.grant) else {
                break;
            };
            if !self.fits_all_owners(budget, &grant) {
                break;
            }
            let waiters = match queue {
                Some(owner) => &mut budget.owner_waiters[owner],
                None => &mut budget.waiters,
            };
            let Some(waiter) = waiters.pop_front() else {
                break;
            };
            Self::charge_grant(budget, &grant);
            // Release publishes the exact reservation before unpark. The
            // caller checks with Acquire, including when unpark precedes its
            // first park.
            waiter.state.store(WAITER_GRANTED, Ordering::Release);
            granted.push(waiter);
        }
        debug_assert!(budget.queued() <= budget.live_waiters);
        if budget.closed || budget.requests == 0 {
            self.drained.notify_all();
        }
        granted
    }

    /// The queue with the oldest head that only the limits of all owners can
    /// stop: an owner's queue, else `Some(None)` for the queue of all owners.
    fn next_queue(&self, budget: &WriteBudget) -> Option<Option<usize>> {
        budget
            .owner_waiters
            .iter()
            .enumerate()
            .filter_map(|(owner, queue)| {
                queue
                    .front()
                    .filter(|head| self.blocking_owner(budget, &head.grant).is_none())
                    .map(|head| (head.ticket, Some(owner)))
            })
            .chain(budget.waiters.front().map(|head| (head.ticket, None)))
            .min_by_key(|&(ticket, _)| ticket)
            .map(|(_, queue)| queue)
    }

    /// Queues behind the limit that stops the grant: its owner's share or an
    /// earlier waiter of that owner, else the limits of all owners.
    fn enqueue_grant<'a>(
        &'a self,
        budget: &mut WriteBudget,
        grant: WriteGrant,
    ) -> WaitingReservation<'a> {
        let waiter = Arc::new(AdmissionWaiter {
            ticket: budget.next_ticket,
            grant,
            thread: thread::current(),
            state: AtomicU8::new(WAITER_QUEUED),
        });
        budget.next_ticket += 1;
        budget.live_waiters += 1;
        let owner = self.blocking_owner(budget, &grant).or_else(|| {
            grant
                .owner
                .map(|charge| charge.owner)
                .filter(|&owner| !budget.owner_waiters[owner].is_empty())
        });
        match owner {
            Some(owner) => budget.owner_waiters[owner].push_back(waiter.clone()),
            None => budget.waiters.push_back(waiter.clone()),
        }
        debug_assert!(budget.queued() <= budget.live_waiters);
        WaitingReservation {
            admission: self,
            waiter,
            claimed: false,
        }
    }

    #[cfg(test)]
    fn enqueue<'a>(&'a self, budget: &mut WriteBudget, bytes: usize) -> WaitingReservation<'a> {
        self.enqueue_grant(budget, WriteGrant::request(bytes))
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn reserve(
        self: &Arc<Self>,
        bytes: usize,
        healthy: impl Fn() -> Result<(), LocalDbError>,
    ) -> Result<WriteCredit, LocalDbError> {
        self.reserve_grant(WriteGrant::request(bytes), true, healthy)
    }

    pub(in crate::distributed::remote_db) fn reserve_grant(
        self: &Arc<Self>,
        grant: WriteGrant,
        block: bool,
        healthy: impl Fn() -> Result<(), LocalDbError>,
    ) -> Result<WriteCredit, LocalDbError> {
        if grant.bytes > self.max_bytes {
            return Err(LocalDbError::new("write exceeds admission byte budget"));
        }
        if grant.requests == 0
            || grant.requests > self.bounds.unfinished
            || grant.slots > self.bounds.unfinished
        {
            return Err(LocalDbError::new("write exceeds admission window capacity"));
        }
        if let Some(charge) = grant.owner {
            if charge.owner >= self.partitions {
                return Err(LocalDbError::new("invalid admission owner charge"));
            }
            if charge.batches > self.bounds.share {
                return Err(LocalDbError::new(
                    "write exceeds one owner's admission share",
                ));
            }
            ReferenceDirectory::check_fresh_total_capacity(
                self.partition_batches,
                self.reference_bytes,
                charge.batches,
                charge.records,
            )
            .map_err(LocalDbError::component)?;
        }
        let deadline = Instant::now() + self.timeout;
        let mut budget = self.budget.lock();
        debug_assert_eq!(
            self.partitions,
            budget.checkpoint.partition_batches.len(),
            "the partition count cached at open matches the admission ledger"
        );
        healthy()?;
        if budget.closed {
            return Err(self.closed_error());
        }
        // No earlier waiter of this owner, and none waiting only for the
        // limits of all owners.
        let no_earlier_waiter = grant
            .owner
            .is_none_or(|charge| budget.owner_waiters[charge.owner].is_empty())
            && self.next_queue(&budget).is_none();
        if no_earlier_waiter && self.fits(&budget, &grant) {
            Self::charge_grant(&mut budget, &grant);
            return Ok(WriteCredit {
                admission: self.clone(),
                charge: grant,
            });
        }
        if !block {
            return Err(LocalDbError::new(
                "TCP authority admission capacity reached",
            ));
        }
        let mut waiting = self.enqueue_grant(&mut budget, grant);
        drop(budget);
        // Deadline bounds this predicate loop, including spurious unparks.
        loop {
            match waiting.waiter.state.load(Ordering::Acquire) {
                WAITER_GRANTED => {
                    healthy()?;
                    let mut budget = self.budget.lock();
                    if budget.closed {
                        return Err(self.closed_error());
                    }
                    budget.live_waiters -= 1;
                    waiting.claimed = true;
                    return Ok(WriteCredit {
                        admission: self.clone(),
                        charge: waiting.waiter.grant,
                    });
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
        let mut budget = self.budget.lock_parking();
        loop {
            if done() {
                return Ok(());
            }
            healthy()?;
            if Instant::now() >= deadline {
                return Err(LocalDbError::new("write shutdown deadline expired"));
            }
            self.drained.wait_until(&mut budget, deadline);
        }
    }

    pub(in crate::distributed::remote_db) fn notify_lifecycle(&self) {
        let _budget = self.budget.lock();
        self.drained.notify_all();
    }

    fn closed_error(&self) -> LocalDbError {
        LocalDbError::new(failure_context(
            &self.first_failure,
            "write authority closed",
        ))
    }

    pub(super) fn close(&self) {
        let mut budget = self.budget.lock();
        budget.closed = true;
        self.drained.notify_all();
        let mut waiters = std::mem::take(&mut budget.waiters);
        for queue in &mut budget.owner_waiters {
            waiters.append(queue);
        }
        drop(budget);
        for waiter in waiters {
            // Release/Acquire also covers shutdown before the caller parks.
            waiter.state.store(WAITER_CLOSED, Ordering::Release);
            waiter.thread.unpark();
        }
    }
}

/// Setup evidence from one owner-monitor connection.
#[cfg(feature = "experimental-fabric")]
pub struct FabricProviderEvidence {
    pub partition: u32,
    pub provider: Option<tidehunter_fabric::ProviderInfo>,
    pub open_profile: Option<tidehunter_fabric::OpenProfile>,
}

type LiveTargetReports = Vec<(u32, super::super::nvmeof::LiveTargetStats)>;

/// Evidence collected only after the final sealed authority and initiator drain.
pub struct LiveFinalShutdownEvidence {
    pub metrics: super::super::nvmeof::live_metrics::LiveNvmeStats,
    pub targets: LiveTargetReports,
}

/// Shared read facade over the caller-allocated, owner-published write engine.
/// A write acknowledgement includes the configured durability contract and
/// atomic publication of its own batch.
pub struct ConcurrentRemoteDatabase {
    database: Arc<RemoteDatabase>,
    admission: Arc<Admission>,
    pub(super) table: Arc<HybridTable>,
    pub(super) reader: Arc<ValueReader>,
    pub(super) reads: Arc<ReadService>,
    pub(super) cache: Arc<ReadCache>,
    write_profile: Arc<Mutex<WriteProfileSnapshot>>,
    live_metrics: Option<Arc<super::super::nvmeof::live_metrics::LiveNvmeMetrics>>,
    pub(crate) write_timeline: Arc<WriteTimeline>,
    pub(super) shape: KeyShape,
    pub(super) config: RemoteDatabaseConfig,
    pub(super) epoch: u64,
    pub(super) read_resolve_ns: AtomicU64,
    pub(super) value_read_ns: AtomicU64,
    io_clients: Vec<(u32, ControlHandle)>,
}

fn owner_timeline_error(
    owner: u32,
    phase: &'static str,
    error: LocalDbError,
) -> super::super::write_timeline::OwnerTimelineError {
    let mut message = error.to_string();
    let truncated = message.len() > 128;
    if truncated {
        let mut end = 128;
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
    }
    super::super::write_timeline::OwnerTimelineError {
        owner,
        phase,
        message,
        truncated,
    }
}

impl ConcurrentRemoteDatabase {
    /// Owner persistence counters summed over owners, for benchmark boundaries.
    pub fn storage_stats(
        &self,
    ) -> Result<crate::distributed::storage::PartitionStats, LocalDbError> {
        self.database.storage_stats()
    }

    /// The provisioned database identity of the wrapped authority.
    pub fn database_id(&self) -> [u8; 16] {
        self.database.database_id()
    }

    /// Owner persistence counters of each owner, in endpoint order.
    pub fn storage_stats_by_partition(
        &self,
    ) -> Result<Vec<(u32, crate::distributed::storage::PartitionStats)>, LocalDbError> {
        self.database.storage_stats_by_partition()
    }

    /// Upper mutation version of the published cut (the logical frontier);
    /// `None` before the first publication. Benchmark observation only.
    pub fn published_frontier(
        &self,
    ) -> Result<Option<crate::distributed::types::MutationVersion>, LocalDbError> {
        self.ensure_healthy()?;
        self.database.core.publisher.request(|reply| {
            crate::distributed::remote_db::write_core::publisher_actor::ControlMsg::Frontier {
                reply,
            }
        })
    }

    pub fn live_nvmeof_stats(&self) -> Option<super::super::nvmeof::live_metrics::LiveNvmeStats> {
        self.live_metrics.as_ref().map(|metrics| metrics.snapshot())
    }

    /// Test observation: the shared write engine, for the hooks a crash or
    /// checkpoint test installs before it drives the adapter.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn core_for_test(
        &self,
    ) -> &Arc<super::write_core::core::WriteCore> {
        &self.database.core
    }

    pub(crate) fn arm_write_timeline(
        &self,
        limit: usize,
        sample_every: usize,
    ) -> Result<(), LocalDbError> {
        self.write_timeline
            .arm(limit, sample_every)
            .map_err(LocalDbError::new)?;
        if limit == 0 {
            for (_, client) in &self.io_clients {
                let _ = client.control(|client| {
                    client.leased_tail_arm(0);
                    Ok(())
                });
            }
            return Ok(());
        }
        for (_, client) in &self.io_clients {
            if let Err(error) = client.owner_timeline_arm(limit) {
                let mut failures = Vec::new();
                for (partition, client) in &self.io_clients {
                    if let Err(cleanup) = client.control(|client| client.owner_timeline_arm(0)) {
                        failures.push(format!("owner {partition}: {cleanup}"));
                    }
                }
                let _ = self.write_timeline.finish();
                return Err(LocalDbError::new(format!(
                    "owner timeline arm failed: {error}; disarm failures: {}",
                    failures.join(", ")
                )));
            }
        }
        Ok(())
    }

    fn collect_leased_tail(
        &self,
        deadline: Option<Instant>,
        errors: &mut Vec<super::super::write_timeline::OwnerTimelineError>,
    ) -> super::super::write_timeline::LeasedTailHistogram {
        let mut total = super::super::write_timeline::LeasedTailHistogram::default();
        for (partition, client) in &self.io_clients {
            let result = if let Some(deadline) = deadline {
                client.control_until(deadline, |client| Ok(client.leased_tail_collect()))
            } else {
                client.control(|client| Ok(client.leased_tail_collect()))
            };
            match result {
                Ok(histogram) => total.add(&histogram),
                Err(error) => errors.push(owner_timeline_error(*partition, "tail", error)),
            }
        }
        total
    }

    pub(crate) fn finish_write_timeline(
        &self,
    ) -> Result<super::super::write_timeline::WriteTimelineExport, LocalDbError> {
        if !self.write_timeline.enabled() {
            return Err(LocalDbError::new("write timeline is not armed"));
        }
        let mut records = Vec::new();
        let mut dropped = 0u64;
        let mut incomplete = 0u64;
        let mut captured = 0;
        let mut errors = Vec::new();
        for (partition, client) in &self.io_clients {
            match client.control(|client| Ok(client.owner_timeline_fetch_partial())) {
                Ok((mut page, owner_dropped, owner_incomplete, fetch_error)) => {
                    for record in &mut page {
                        record.owner = *partition;
                    }
                    records.extend(page);
                    dropped = dropped.saturating_add(owner_dropped);
                    incomplete = incomplete.saturating_add(owner_incomplete);
                    if let Some(error) = fetch_error {
                        errors.push(owner_timeline_error(
                            *partition,
                            "fetch",
                            LocalDbError::component(error),
                        ));
                    } else {
                        captured += 1;
                    }
                }
                Err(error) => errors.push(owner_timeline_error(*partition, "fetch", error)),
            }
        }
        let mut leased_tail = self.collect_leased_tail(None, &mut errors);
        for (partition, client) in &self.io_clients {
            if let Err(error) = client.control(|client| client.owner_timeline_arm(0)) {
                errors.push(owner_timeline_error(*partition, "disarm", error));
            }
        }
        self.write_timeline.set_owner_records(
            records,
            dropped,
            incomplete,
            self.io_clients.len(),
            captured,
            errors,
        );
        let mut export = self.write_timeline.finish().map_err(LocalDbError::new)?;
        leased_tail.finalize();
        export.leased_tail = Some(leased_tail);
        Ok(export)
    }
    pub(crate) fn finish_write_timeline_until(
        &self,
        deadline: Instant,
    ) -> Result<super::super::write_timeline::WriteTimelineExport, LocalDbError> {
        if !self.write_timeline.enabled() {
            return Err(LocalDbError::new("write timeline is not armed"));
        }
        let mut records = Vec::new();
        let mut dropped = 0u64;
        let mut incomplete = 0u64;
        let mut captured = 0;
        let mut errors = Vec::new();
        for (partition, client) in &self.io_clients {
            let mut offset = 0usize;
            let mut owner_dropped = 0u64;
            let mut owner_incomplete = 0u64;
            loop {
                match client.control_until(deadline, move |client| {
                    client.owner_timeline_page_until(offset, deadline)
                }) {
                    Ok((mut page, page_dropped, page_incomplete, more)) => {
                        for record in &mut page {
                            record.owner = *partition;
                        }
                        offset += page.len();
                        records.extend(page);
                        owner_dropped = page_dropped;
                        owner_incomplete = page_incomplete;
                        if !more {
                            captured += 1;
                            break;
                        }
                    }
                    Err(error) => {
                        errors.push(owner_timeline_error(*partition, "fetch", error));
                        break;
                    }
                }
            }
            dropped = dropped.saturating_add(owner_dropped);
            incomplete = incomplete.saturating_add(owner_incomplete);
        }
        let mut leased_tail = self.collect_leased_tail(Some(deadline), &mut errors);
        for (partition, client) in &self.io_clients {
            if let Err(error) = client.control_until(deadline, move |client| {
                client.owner_timeline_arm_until(0, deadline)
            }) {
                errors.push(owner_timeline_error(*partition, "disarm", error));
            }
        }
        let mut export = self
            .write_timeline
            .finish_with_owner_until(
                deadline,
                super::super::write_timeline::OwnerTimelineCollection {
                    records,
                    dropped,
                    incomplete,
                    expected: self.io_clients.len(),
                    captured,
                    errors,
                },
            )
            .map_err(LocalDbError::new)?;
        leased_tail.finalize();
        export.leased_tail = Some(leased_tail);
        Ok(export)
    }
    /// Setup-time evidence for the existing owner-monitor connections only.
    #[cfg(feature = "experimental-fabric")]
    pub fn fabric_provider_evidence(&self) -> Vec<FabricProviderEvidence> {
        self.io_clients
            .iter()
            .map(|(partition, client)| {
                let client = client.client.lock();
                FabricProviderEvidence {
                    partition: *partition,
                    provider: client.provider_info().cloned(),
                    open_profile: client.connect_profile().fabric_open,
                }
            })
            .collect()
    }

    pub fn register_nvmeof_metrics(
        &self,
        registry: &prometheus::Registry,
    ) -> Result<(), LocalDbError> {
        if let Some(metrics) = &self.live_metrics {
            super::super::nvmeof::live_prometheus::register(registry, metrics.clone())
                .map_err(LocalDbError::component)?;
        }
        Ok(())
    }

    /// Share the existing engine after resolving the caller's earlier submissions.
    pub fn new(db: RemoteDatabase) -> Result<Self, LocalDbError> {
        db.ensure_healthy()?;
        db.drain()?;
        let database = Arc::new(db);
        let core = &database.core;
        let this = Self {
            admission: Arc::clone(&core.admission),
            table: Arc::clone(&core.table),
            reader: Arc::clone(&database.reader),
            reads: Arc::clone(&core.reads),
            cache: Arc::clone(&core.read_cache),
            write_profile: Arc::clone(&core.write_profile),
            live_metrics: core.live_metrics.clone(),
            write_timeline: Arc::clone(&core.write_timeline),
            shape: core.shape.clone(),
            config: core.config.clone(),
            epoch: core.epoch,
            read_resolve_ns: AtomicU64::new(0),
            value_read_ns: AtomicU64::new(0),
            io_clients: core
                .config
                .endpoints
                .iter()
                .zip(&core.clients)
                .map(|(endpoint, worker)| (endpoint.partition, worker.control_handle()))
                .collect(),
            database: Arc::clone(&database),
        };
        // Native cadence: a root per `snapshot_written_bytes` of published value
        // bytes or per hour, never on a put or a get. The thread holds a `Weak`
        // and ends with the database or at the first failed pass, which poisons
        // the engine (native's fail-stop `expect`); dropping the handle detaches
        // it.
        drop(
            spawn_snapshot_thread(
                Arc::downgrade(&database),
                SnapshotConfig::native(this.table.config().snapshot_written_bytes),
            )
            .map_err(|error| LocalDbError::new(format!("spawn snapshot thread: {error}")))?,
        );
        Ok(this)
    }

    pub(super) fn ensure_healthy(&self) -> Result<(), LocalDbError> {
        self.database.core.ensure_healthy()
    }

    #[cfg(test)]
    pub(super) fn database_for_test(&self) -> Arc<RemoteDatabase> {
        Arc::clone(&self.database)
    }

    /// The shared write core, for maintenance passes in sibling modules.
    pub(super) fn write_core(&self) -> &Arc<super::write_core::core::WriteCore> {
        &self.database.core
    }

    pub(super) fn poison(&self, cause: &LocalDbError) {
        // One fail-stop path: records the exact cause, closes Admission,
        // resolves every unresolved slot as unknown and wakes owner workers.
        self.database.poison(cause);
    }

    /// # Errors
    /// Rejects reads after an observed authority, transport, or shutdown failure.
    pub fn validate_cached_read(&self) -> Result<(), LocalDbError> {
        self.ensure_healthy()
    }

    /// The coordinator's native index, for the iterator and snapshot paths.
    pub(in crate::distributed) fn hybrid_table(&self) -> &HybridTable {
        &self.table
    }

    /// Cold snapshot of the coordinator index's logical memory gauges,
    /// refreshed only when its interval elapsed and the reporter is enabled.
    pub(crate) fn report_memory_stats_if_due(&self) -> Option<crate::large_table::MemorySnapshot> {
        self.hybrid_table().report_memory_stats_if_due()
    }

    /// The value path: a position names an owner member frame; the reader
    /// fetches it, verifies the native CRC and decodes the entry.
    pub(crate) fn value_reader(&self) -> &ValueReader {
        &self.reader
    }

    /// Wait for the published prefix to cover every submitted write, exactly
    /// as [`RemoteDatabase::drain`]. A held checkpoint calls this before it
    /// pins: in `native` visibility an acknowledgement does not wait for the
    /// global floor, so only a drain makes the pinned cut include every
    /// acknowledged write.
    ///
    /// # Errors
    /// Returns the first failure context or the prefix-wait deadline error.
    pub(crate) fn drain(&self) -> Result<(), LocalDbError> {
        self.database.drain()
    }

    /// The publication watermark: every batch below it is visible.
    ///
    /// # Errors
    /// Rejects reads after an observed authority, transport, or shutdown failure.
    pub fn published_cut(&self) -> Result<BatchVersion, LocalDbError> {
        self.ensure_healthy()?;
        let cut = self.table.current();
        self.ensure_healthy()?;
        Ok(cut)
    }

    pub fn metadata_history_bytes(&self) -> usize {
        self.database.core.metadata_history_bytes()
    }

    /// Submit one complete batch and wait for synced, ordered publication.
    ///
    /// `operation` comes from the caller's own counter or generator, never from
    /// untrusted input: the maps keyed by it do not resist chosen collisions.
    ///
    /// # Errors
    /// Returns validation, admission-budget, storage, publication, or owner errors.
    /// An uncertain version requires recovery, not an assumed failed append.
    pub fn write_batch(
        &self,
        operation: [u8; 16],
        mutations: Vec<Mutation>,
    ) -> Result<BatchVersion, LocalDbError> {
        self.write_batch_inner(operation, mutations, None)
    }

    pub(crate) fn write_batch_traced(
        &self,
        operation: [u8; 16],
        mutations: Vec<Mutation>,
        sample: Option<WriteTimelineSample>,
    ) -> Result<BatchVersion, LocalDbError> {
        self.write_batch_inner(operation, mutations, sample)
    }

    fn write_batch_inner(
        &self,
        operation: [u8; 16],
        mutations: Vec<Mutation>,
        sample: Option<WriteTimelineSample>,
    ) -> Result<BatchVersion, LocalDbError> {
        self.database.core.write(operation, mutations, sample)
    }

    /// Commit one singleton `DropCells` batch over the inclusive reduced-cell
    /// range and wait for its ordered publication. One WAL batch whatever the
    /// number of keys or cells; the caller validates the endpoints first.
    ///
    /// # Errors
    /// Returns validation, capacity, storage or publication errors. After an
    /// unknown owner completion the error carries the uncertain version.
    pub(crate) fn drop_cells(
        &self,
        operation: [u8; 16],
        keyspace: crate::key_shape::KeySpace,
        first_cell: crate::cell::CellId,
        last_cell: crate::cell::CellId,
    ) -> Result<BatchVersion, LocalDbError> {
        self.database.core.write_drop_cells(
            operation,
            Mutation::DropCells {
                keyspace,
                first_cell,
                last_cell,
            },
        )
    }

    /// Native `relocation_batch_max_bytes`, bounded by the admission byte budget
    /// so one chunk of copies never exceeds what the coordinator may hold.
    pub(crate) fn relocation_batch_max_bytes(&self) -> usize {
        self.table
            .config()
            .to_native_config()
            .relocation_batch_max_bytes()
            .min(self.config.max_pending_bytes)
    }

    /// Writes one chunk of relocation copies to the serving generation and
    /// returns where each landed, in input order.
    ///
    /// Each copy is a `Put` of the source member's own bytes (the key, the value
    /// and the native record encoding are unchanged, so the payload CRC the
    /// index stores still verifies the copy). The chunk is split into as many
    /// format-5 batches as the batch limits require. A relocated batch takes an
    /// allocator version and publishes in order but inserts nothing into the
    /// index and is skipped by replay, so a copy can never override a later
    /// write of its key. The caller must wait for the owners to make the copies
    /// durable ([`WriteCore::await_copies_durable`]) before it re-points the
    /// index at them: a native-tier acknowledgement is only the owner's page
    /// cache.
    ///
    /// # Errors
    /// A copy that cannot fit one batch, or any storage, publication or owner
    /// error; the copies already written stay unreferenced in the log.
    pub(crate) fn write_relocated_batch(
        &self,
        keyspace: KeySpace,
        cell: &crate::cell::CellId,
        copies: &[(Bytes, Bytes, BatchVersion)],
    ) -> Result<RelocatedCopies, LocalDbError> {
        let limits = self.config.storage.batch_limits;
        let mutations: Vec<Mutation> = copies
            .iter()
            .map(|(key, value, _)| Mutation::Put {
                keyspace,
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        let mut members = Vec::with_capacity(mutations.len());
        let mut last_version: Option<BatchVersion> = None;
        let mut start = 0;
        while start < mutations.len() {
            let take = CompleteBatch::fitting_prefix_len(&mutations[start..], limits);
            if take == 0 {
                return Err(LocalDbError::new(format!(
                    "a relocation copy in cell {cell:?} exceeds the batch limits"
                )));
            }
            let (written, version) =
                self.write_relocated_chunk(mutations[start..start + take].to_vec())?;
            members.extend(written);
            last_version =
                Some(last_version.map_or(version, |last: BatchVersion| last.max(version)));
            start += take;
        }
        let last_version = last_version
            .ok_or_else(|| LocalDbError::new("a relocation copy chunk wrote no batch"))?;
        Ok(RelocatedCopies {
            members,
            last_version,
        })
    }

    fn write_relocated_chunk(
        &self,
        mutations: Vec<Mutation>,
    ) -> Result<(Vec<RelocatedMember>, BatchVersion), LocalDbError> {
        let operation: [u8; 16] = rand::random();
        let (version, address) = self
            .database
            .core
            .write_relocated(operation, mutations.clone())?;
        // The batch is deterministic in (id, version, members): encoding it again
        // yields the frame the owner stored, from which every member address and
        // payload CRC follows exactly as publication derives them.
        let id = BatchId {
            database: self.config.storage.database,
            operation,
        };
        let batch = CompleteBatch::new_relocated(
            &self.shape,
            id,
            version,
            mutations,
            self.config.storage.batch_limits,
        )
        .map_err(LocalDbError::component)?;
        let members = member_positions(&batch, address)
            .map_err(LocalDbError::component)?
            .into_iter()
            .map(|(address, payload_crc)| RelocatedMember {
                address,
                payload_crc,
            })
            .collect();
        Ok((members, version))
    }

    /// Snapshot passes that were a no-op only because a reader latch held the
    /// flush frontier below the stored head. Diagnostic, exported as the
    /// `snapshot_latch_deferrals` gauge.
    pub(crate) fn snapshot_latch_deferrals(&self) -> u64 {
        self.table.snapshot_latch_deferrals()
    }

    /// How full the owner-stream table is against its control-region bound;
    /// exported as the `retained_streams` / `retained_stream_pressure` gauges
    /// and read once after open to request a priority relocation pass.
    pub(crate) fn stream_pressure(&self) -> super::stream_positions::StreamPressure {
        self.write_core().stream_pressure()
    }

    /// Files below an adopted start that the last retirement left; exported as
    /// the `relocation_files_left` gauge.
    pub(crate) fn relocation_files_left(&self) -> u64 {
        self.write_core().retirement_left.load(Ordering::Relaxed)
    }

    /// Exports the retirement gauge through the caller's sink: the streams a
    /// pass found without a stored row.
    pub(crate) fn visit_retirement_gauges(&self, set: &mut impl FnMut(&'static str, u64)) {
        set("retirement_missing_rows", self.retirement_missing_rows());
    }

    /// Seeded start streams a retirement pass found with no row in the region
    /// this process stored (summed over passes); exported as the
    /// `retirement_missing_rows` gauge. Zero unless an invariant broke.
    pub(crate) fn retirement_missing_rows(&self) -> u64 {
        self.write_core()
            .retirement_missing_rows
            .load(Ordering::Relaxed)
    }

    /// Retirement requests answered `Busy` because a reader pins a victim
    /// file (one count per reply, whether the controller pool or an owner
    /// answered); exported as the `retirement_busy_replies` gauge. Non-zero for
    /// long means a reader holds old files.
    pub(crate) fn retirement_busy_replies(&self) -> u64 {
        self.write_core()
            .retirement_busy_replies
            .load(Ordering::Relaxed)
    }

    /// Older-generation rows stored without a known durable end; exported as
    /// the `older_rows_without_end` gauge. Zero unless an invariant broke.
    pub(crate) fn older_rows_without_end(&self) -> u64 {
        self.table.older_rows_without_end()
    }

    /// Named index rebuild: native `force_rebuild_control_region`. Force-flushes
    /// every dirty cell at the current flush frontier and stores one region, even
    /// when the head did not move. Takes no write gate; later writes proceed.
    ///
    /// # Errors
    /// Returns an observed authority failure, an owner drain failure or an
    /// index/control-region persistence error.
    pub(crate) fn force_rebuild_index(&self) -> Result<StoredSnapshot, LocalDbError> {
        self.ensure_healthy()?;
        let frontier = self.table.last_processed();
        self.write_core().snapshot_table_for_relocation(frontier)
    }

    pub fn read_cache_stats(&self) -> ReadCacheStats {
        self.cache.stats()
    }
    pub fn read_cache_shard_stats(&self) -> super::ReadCacheShardStats {
        self.cache.shard_stats()
    }
    pub fn per_keyspace_read_cache_stats(
        &self,
    ) -> [PerKeyspaceReadCacheStats; KEYSPACE_COUNTER_COUNT] {
        self.cache.per_keyspace_stats()
    }
    pub fn stats(&self) -> LocalDbStats {
        let mut stats = self.database.core.database_stats();
        stats.read_resolve_ns += self.read_resolve_ns.load(Ordering::Relaxed);
        stats.read_resolve_ns_available = self.read_profile_enabled();
        stats.value_read_ns += self.value_read_ns.load(Ordering::Relaxed);
        stats
    }
    pub fn pipeline_stats(&self) -> PipelineStats {
        self.database.core.pipeline_stats()
    }

    /// Visit one local-only snapshot of write owner, checkpoint, and cache metrics.
    /// This performs no diagnostic RPC and does not enable sampled profiling.
    pub fn visit_write_metrics(&self, visit: impl FnOnce(WriteMetricsSnapshot)) {
        let write_profile = *self.write_profile.lock();
        visit(WriteMetricsSnapshot {
            authority: self.database.core.authority_write_stats(),
            pipeline: self.pipeline_stats(),
            read_cache: self.cache.stats(),
            write_profile,
        });
    }
    /// Bounded metrics snapshot; lock contention makes the whole snapshot unavailable.
    pub fn try_visit_write_metrics(&self, visit: impl FnOnce(WriteMetricsSnapshot)) -> Option<()> {
        // Copy each domain separately; metrics must not introduce a reverse
        // stats/Admission→slot lock order.
        let stored = self.database.core.stats.write();
        let mut pipeline = self.database.core.stats.pipeline();
        let (requests, bytes) = {
            let budget = self.admission.budget.try_lock()?;
            (budget.peak_requests, budget.peak_bytes)
        };
        let profile = *self.write_profile.try_lock()?;
        pipeline.concurrent_pending_peak = requests;
        pipeline.concurrent_queue_bytes_peak = bytes;
        pipeline.concurrent_queued_peak = requests;
        pipeline.append_requests = self
            .database
            .core
            .clients
            .iter()
            .map(|worker| worker.accounting.formed.load(Ordering::Relaxed))
            .sum();
        let snapshot = WriteMetricsSnapshot {
            authority: stored,
            pipeline,
            read_cache: self.cache.stats(),
            write_profile: profile,
        };
        visit(snapshot);
        Some(())
    }
    pub fn try_metadata_history_bytes(&self) -> Option<usize> {
        self.database.core.try_metadata_history_bytes()
    }
    pub fn try_read_cache_stats(&self) -> Option<ReadCacheStats> {
        Some(self.cache.stats())
    }
    pub fn try_stats(&self) -> Option<LocalDbStats> {
        let core = &self.database.core;
        let mut stats = core.stats.database();
        // Relaxed diagnostic counters; see WriteCore::database_stats.
        stats.read_resolve_ns += core.read_resolve_ns.load(Ordering::Relaxed)
            + self.read_resolve_ns.load(Ordering::Relaxed);
        stats.read_resolve_ns_available = self.read_profile_enabled();
        stats.value_read_ns +=
            core.value_read_ns.load(Ordering::Relaxed) + self.value_read_ns.load(Ordering::Relaxed);
        Some(stats)
    }
    pub fn try_per_keyspace_read_cache_stats(
        &self,
    ) -> Option<[PerKeyspaceReadCacheStats; KEYSPACE_COUNTER_COUNT]> {
        Some(self.cache.per_keyspace_stats())
    }
    /// Explicit flush: wait until every batch allocated before the call is
    /// published, synced on its owner and covered by the durable cut. It waits
    /// on the cut; it runs no owner control barrier.
    ///
    /// # Errors
    /// A failed database or owner returns an error; a wedged owner returns
    /// `TimedOut` after `config.timeout`.
    pub fn flush_durable(&self) -> Result<(), LocalDbError> {
        self.database.core.flush_durable()
    }

    /// Engine recovery evidence of this open.
    pub fn recovery_stats(&self) -> RecoveryStats {
        self.database.recovery_stats()
    }
    /// Durable-cut progress of this epoch; `enabled` is false when untracked.
    pub fn durable_cut_stats(&self) -> super::DurableCutStats {
        self.database.core.durable_cut_stats()
    }
    /// Request advisory mapped-WAL eviction on every owner at a quiescent boundary.
    /// The owner control handler visits all retained source epochs, not just the
    /// current writer epoch. Callers must exclude concurrent reads and writes.
    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    pub fn evict_mapped_wal_for_benchmark(
        &self,
    ) -> Result<Vec<(u32, crate::read_probe::ReadEvidence)>, LocalDbError> {
        self.ensure_healthy()?;
        self.reads.ensure_idle()?;
        // The reply can wake its caller just before the owner drops its credit.
        // Wait for that bounded retirement rather than spuriously failing.
        let deadline = Instant::now() + self.config.timeout;
        let mut budget = self.admission.budget.lock_parking();
        while budget.requests != 0 {
            let now = Instant::now();
            if now >= deadline {
                return Err(LocalDbError::new(
                    "writes did not drain before mapped-WAL eviction",
                ));
            }
            self.admission.drained.wait_for(&mut budget, deadline - now);
        }
        drop(budget);
        if self.config.read_cache_bytes != 0 {
            return Err(LocalDbError::new(
                "mapped-WAL eviction requires disabled coordinator read cache",
            ));
        }
        let epoch = self.epoch;
        let result = self
            .io_clients
            .iter()
            .map(|(partition, client)| {
                client
                    .control(move |client| client.read_evidence_for_benchmark(epoch, true))
                    .map(|evidence| (*partition, evidence))
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.ensure_healthy()?;
        Ok(result)
    }
    pub fn read_admission_generation(&self) -> u64 {
        self.reads.admission_generation()
    }
    /// Wait for read credit to change after `observed`. Ordinary reads pass
    /// `None`: like a native read, load alone never fails them (see
    /// `ReadService::wait_admission`).
    ///
    /// # Errors
    /// Returns an expired explicit deadline, failure, or closed-owner error.
    pub fn wait_read_admission(
        &self,
        observed: u64,
        deadline: Option<Instant>,
    ) -> Result<(), LocalDbError> {
        self.ensure_healthy()?;
        self.reads.wait_admission(observed, deadline)?;
        self.ensure_healthy()
    }
    /// # Errors
    /// Returns write-owner, transport, or shutdown failures after joining progress.
    pub fn shutdown(mut self) -> Result<(), LocalDbError> {
        self.stop()
    }

    /// Final campaign teardown, distinct from ordinary close/reopen.
    /// Returns only owner-reported target evidence after successful drain and seal.
    pub fn shutdown_live_target_final(mut self) -> Result<LiveFinalShutdownEvidence, LocalDbError> {
        let metrics = self
            .live_metrics
            .take()
            .ok_or_else(|| LocalDbError::new("live NVMe is not configured"))?;
        let targets = self.database.shutdown_live_target_final()?;
        Ok(LiveFinalShutdownEvidence {
            metrics: metrics.snapshot(),
            targets,
        })
    }
    /// Arm a fresh bounded profile after warm-up has drained.
    pub fn arm_write_profile(&self, limit: usize) -> Result<(), LocalDbError> {
        self.database.core.arm_write_profile(limit)
    }
    /// Drain admitted writes and finalize any partial opt-in storage write profiles.
    /// This is the only call apart from the configured sample boundary that may
    /// perform profile-control RPCs; the metrics visitor remains local-only.
    pub fn finish_write_profile(&self) -> Result<(), LocalDbError> {
        self.database.core.finish_write_profile()
    }
    fn stop(&mut self) -> Result<(), LocalDbError> {
        self.database.shutdown()
    }
}
impl Drop for ConcurrentRemoteDatabase {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod get_many_geometry_tests;

#[cfg(test)]
mod trace_tests;

/// Where one relocation copy landed: the member frame address and the CRC-32 of
/// its payload, which the pass compares with the indexed CRC of the source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RelocatedMember {
    pub(crate) address: super::super::types::PhysicalValueAddress,
    pub(crate) payload_crc: u32,
}

/// The copies of one chunk, as written: where each landed (input order) and
/// the highest version a copy batch took. A relocated batch inserts nothing
/// into the index, so that version is what the durable cut has to cover before
/// the caller re-points at the copies.
#[derive(Clone, Debug)]
pub(crate) struct RelocatedCopies {
    pub(crate) members: Vec<RelocatedMember>,
    pub(crate) last_version: BatchVersion,
}
