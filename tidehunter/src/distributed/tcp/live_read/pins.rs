//! One owner-wide set of live WAL file pins shared by every read lane.
//!
//! A pin token protects one owner WAL file from retirement. One token is
//! resolved per distinct `(authority, partition, generation, file)` and is
//! shared by all lanes; the owner cap therefore counts distinct files rather
//! than lanes times files. Each lane holds a reference while its grant has
//! that file's namespace slot attached. The hot inline read path only checks
//! its lane's ready slot; it never takes this set's locks.
//!
//! Capacity is the owner live-pin cap minus the explicit non-lane reserve.
//! A resolve acquires its reference while the entry is installed, so a ready
//! lease cannot be evicted before its caller attaches the namespace. Insertion
//! first evicts the least-recently-used unreferenced entry and only keeps the
//! fresh token once the victim's release succeeded; if every entry is
//! referenced, the set asks the other lanes once per episode to detach one
//! idle namespace slot and returns `Wait` on the owner release eventfd.

use super::*;
use crate::distributed::nvmeof::NvmeofTransport;
use crate::distributed::nvmeof::live_storage::{LIVE_PIN_CAPACITY, NON_LANE_LIVE_PIN_RESERVE};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

pub(crate) const OWNER_PIN_CAPACITY: usize = LIVE_PIN_CAPACITY - NON_LANE_LIVE_PIN_RESERVE;
const PIN_SHARDS: usize = 16;
/// Bounded deadline for release-only control exchanges that have no caller
/// deadline of their own (idle release, retirement close, shutdown).
pub(crate) const PIN_RELEASE_DEADLINE: Duration = Duration::from_secs(2);

/// `(authority epoch, partition, generation, WAL file index)`.
pub(crate) type PinKey = (u64, u32, u64, u64);

#[derive(Clone, Debug)]
pub(crate) struct PinLocation {
    pub bytes: u64,
    pub block_size: u32,
    pub address: String,
    pub service: u16,
    pub transport: NvmeofTransport,
    #[cfg_attr(not(any(test, feature = "test-utils")), allow(dead_code))]
    pub path: Option<std::path::PathBuf>,
}

/// Atomic referenced-ready result of [`OwnerPins::resolve`].
///
/// `Ready` carries one reference to the owner pin, taken under the shard lock
/// that also guards eviction. Callers either transfer that reference to an
/// attached namespace slot with [`PinLease::disarm`] or let the lease drop.
#[derive(Debug)]
pub(crate) enum PinAcquire {
    Ready {
        location: PinLocation,
        lease: PinLease,
    },
    Wait,
}

/// One reference to a shared owner pin. Dropping an armed lease detaches the
/// reference and wakes lanes waiting on an actual release.
pub(crate) struct PinLease {
    pins: Arc<OwnerPins>,
    key: PinKey,
    armed: bool,
}

impl PinLease {
    #[cfg(test)]
    pub(crate) fn key(&self) -> PinKey {
        self.key
    }

    /// The reference now belongs to an attached namespace slot.
    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PinLease {
    fn drop(&mut self) {
        if self.armed {
            self.pins.detach(self.key);
        }
    }
}

impl std::fmt::Debug for PinLease {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PinLease")
            .field("key", &self.key)
            .field("armed", &self.armed)
            .finish()
    }
}

struct PinEntry {
    token: [u8; 16],
    session: u64,
    location: PinLocation,
    refs: usize,
    last_used: u64,
}

struct UnreleasedQueue {
    pins: Vec<UnreleasedPin>,
    /// Flushes currently processing a batch. While nonzero, `pending` stays
    /// true even if the queue is momentarily empty.
    active: usize,
}

struct LaneCallback {
    lane: usize,
    callback: Arc<dyn Fn() + Send + Sync>,
}

pub(crate) struct OwnerPins {
    capacity: usize,
    shards: Box<[Mutex<HashMap<PinKey, PinEntry>>]>,
    /// Serializes capacity-changing misses/evictions across lanes. Never taken
    /// by the inline admission path or by the lookup fast path.
    resolve_lock: Mutex<()>,
    /// Dedicated owner pin-control client; its control session owns every
    /// shared token. Held only across control RPCs, never by inline admission.
    control: Mutex<Option<Client>>,
    dedicated: bool,
    /// Dedicated control session whose pins the cached entries belong to.
    /// Zero while that session is being replaced or after it was lost.
    active_session: AtomicU64,
    /// A dedicated control session broke while lane namespace slots were
    /// attached: its owner pins are gone, so the read authority must stop.
    session_lost: AtomicBool,
    /// Tokens whose release has not yet succeeded. Their owner reservations
    /// stay counted in `count` until release succeeds or their session dies.
    unreleased: Mutex<UnreleasedQueue>,
    unreleased_pending: AtomicBool,
    /// Owner-held pin reservations: entries in `shards` plus queued releases.
    count: AtomicUsize,
    clock: AtomicU64,
    release_waker: Option<LiveReadWaker>,
    /// Dedicated wake source for the coordinator's retirement waiter. It is
    /// signalled when a pin reference drops to zero and drained only by the
    /// retirement waiter, never shared with a lane's wake.
    retirement_waker: Option<LiveReadWaker>,
    /// One full-set release broadcast per episode until an actual detach or
    /// successful release re-arms it.
    release_requested: AtomicBool,
    callbacks: Mutex<Vec<LaneCallback>>,
    #[cfg(test)]
    fixture_pins: Mutex<std::collections::VecDeque<[u8; 16]>>,
    #[cfg(test)]
    resolves: AtomicU64,
}

impl OwnerPins {
    /// `client` is the owner's dedicated pin-control client (its control
    /// session owns every shared token). `None` is the test/single-lane
    /// fallback that resolves through the calling lane's client.
    pub(crate) fn new(capacity: usize, client: Option<Client>) -> Result<Self, TcpError> {
        Ok(Self::build(
            capacity,
            client,
            Some(LiveReadWaker::new()?),
            Some(LiveReadWaker::new()?),
        ))
    }

    /// Default cache construction before a lane installs its owner set: no
    /// release waiter is needed until the real owner pin set is installed.
    pub(crate) fn new_without_waker(capacity: usize) -> Self {
        Self::build(capacity, None, None, None)
    }

    fn build(
        capacity: usize,
        client: Option<Client>,
        release_waker: Option<LiveReadWaker>,
        retirement_waker: Option<LiveReadWaker>,
    ) -> Self {
        let active_session = client.as_ref().map_or(0, Client::read_session);
        let shards = (0..PIN_SHARDS)
            .map(|_| Mutex::new(HashMap::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            capacity: capacity.max(1),
            shards,
            resolve_lock: Mutex::new(()),
            dedicated: client.is_some(),
            control: Mutex::new(client),
            active_session: AtomicU64::new(active_session),
            session_lost: AtomicBool::new(false),
            unreleased: Mutex::new(UnreleasedQueue {
                pins: Vec::new(),
                active: 0,
            }),
            unreleased_pending: AtomicBool::new(false),
            count: AtomicUsize::new(0),
            clock: AtomicU64::new(1),
            release_waker,
            retirement_waker,
            release_requested: AtomicBool::new(false),
            callbacks: Mutex::new(Vec::new()),
            #[cfg(test)]
            fixture_pins: Mutex::new(std::collections::VecDeque::new()),
            #[cfg(test)]
            resolves: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// Owner-held pin reservations: cached entries plus pending releases.
    #[cfg(test)]
    pub(crate) fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    pub(crate) fn wake_fd(&self) -> Option<std::os::unix::io::RawFd> {
        use std::os::fd::AsRawFd;
        self.release_waker.as_ref().map(|waker| waker.0.as_raw_fd())
    }

    /// The dedicated retirement waiter's eventfd, if this pin set has one.
    pub(crate) fn retirement_wake_fd(&self) -> Option<std::os::unix::io::RawFd> {
        use std::os::fd::AsRawFd;
        self.retirement_waker
            .as_ref()
            .map(|waker| waker.0.as_raw_fd())
    }

    /// Drain the retirement waiter's eventfd after it observed readability.
    pub(crate) fn drain_retirement_wake(&self) {
        if let Some(waker) = &self.retirement_waker {
            let _ = waker.drain();
        }
    }

    fn wake_release_waiter(&self) {
        if let Some(waker) = &self.release_waker {
            let _ = waker.wake();
        }
    }

    pub(crate) fn wake_retirement_waiter(&self) {
        if let Some(waker) = &self.retirement_waker {
            let _ = waker.wake();
        }
    }

    pub(crate) fn session_lost(&self) -> bool {
        self.session_lost.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn mark_session_lost_for_test(&self) {
        self.session_lost.store(true, Ordering::Release);
    }

    pub(crate) fn session_lost_error(&self) -> TcpError {
        TcpError::new("owner pin control session lost with attached namespace slots")
    }

    /// Replaces a broken dedicated pin-control session. Without any attached
    /// pin reference, cached entries belong only to the closed session and can
    /// be discarded safely. With an attached slot, the owner already released
    /// that slot's pin when the old session closed; fail stop instead of
    /// serving reads against a released pin.
    fn ensure_dedicated_session_locked(
        &self,
        client: &mut Client,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        if !client.broken {
            return Ok(());
        }
        self.active_session.store(0, Ordering::Release);
        let mut has_references = false;
        for shard in self.shards.iter() {
            if let Ok(entries) = shard.lock()
                && entries.values().any(|entry| entry.refs > 0)
            {
                has_references = true;
                break;
            }
        }
        if has_references {
            self.session_lost.store(true, Ordering::Release);
            self.wake_release_waiter();
            return Err(self.session_lost_error());
        }
        let mut removed = 0usize;
        for shard in self.shards.iter() {
            if let Ok(mut entries) = shard.lock() {
                removed += entries.len();
                entries.clear();
            }
        }
        if removed > 0 {
            self.count.fetch_sub(removed, Ordering::AcqRel);
        }
        client.replace_read_session(deadline)?;
        let session = client.read_session();
        self.active_session.store(session, Ordering::Release);
        if let Ok(mut queue) = self.unreleased.lock() {
            let before = queue.pins.len();
            queue.pins.retain(|pin| pin.session == session);
            let dropped = before - queue.pins.len();
            if dropped > 0 {
                self.count.fetch_sub(dropped, Ordering::AcqRel);
            }
            self.sync_unreleased_flag_locked(&queue);
        }
        self.release_requested.store(false, Ordering::Release);
        self.wake_release_waiter();
        Ok(())
    }

    pub(crate) fn register_lane(&self, lane: usize, callback: Arc<dyn Fn() + Send + Sync>) {
        if let Ok(mut callbacks) = self.callbacks.lock() {
            callbacks.push(LaneCallback { lane, callback });
        }
    }

    pub(crate) fn release_requested(&self) -> bool {
        self.release_requested.load(Ordering::Acquire)
    }

    pub(crate) fn take_release_request(&self) -> bool {
        self.release_requested.swap(false, Ordering::AcqRel)
    }

    fn shard(&self, key: PinKey) -> &Mutex<HashMap<PinKey, PinEntry>> {
        let index = ((key.3 as usize).wrapping_mul(31) ^ (key.2 as usize) ^ (key.0 as usize))
            & (PIN_SHARDS - 1);
        &self.shards[index]
    }

    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    fn sync_unreleased_flag_locked(&self, queue: &UnreleasedQueue) {
        self.unreleased_pending.store(
            !queue.pins.is_empty() || queue.active > 0,
            Ordering::Release,
        );
    }

    fn enqueue_unreleased(&self, pin: UnreleasedPin) {
        let mut queue = match self.unreleased.lock() {
            Ok(queue) => queue,
            Err(_) => return,
        };
        if pin.token == [0; 16] {
            self.count.fetch_sub(1, Ordering::AcqRel);
            return;
        }
        queue.pins.push(pin);
        self.sync_unreleased_flag_locked(&queue);
    }

    /// A hit takes one reference under the same shard lock that guards
    /// eviction. No owner exchange and no mutex shared with control RPCs.
    fn acquire_existing(self: &Arc<Self>, key: PinKey) -> Option<(PinLocation, PinLease)> {
        let mut shard = self.shard(key).lock().ok()?;
        let entry = shard.get_mut(&key)?;
        if self.dedicated {
            let active_session = self.active_session.load(Ordering::Acquire);
            if self.session_lost() || active_session == 0 || entry.session != active_session {
                return None;
            }
        }
        entry.refs += 1;
        entry.last_used = self.tick();
        let location = entry.location.clone();
        drop(shard);
        Some((
            location,
            PinLease {
                pins: Arc::clone(self),
                key,
                armed: true,
            },
        ))
    }

    fn has_unreferenced(&self) -> bool {
        self.shards.iter().any(|shard| {
            shard
                .lock()
                .is_ok_and(|entries| entries.values().any(|entry| entry.refs == 0))
        })
    }

    /// Test-only synthetic pin for a unit fixture that fakes the owner
    /// permanent export; no owner token exists, so release skips it.
    pub(crate) fn acquire_synthetic(
        self: &Arc<Self>,
        key: PinKey,
        location: PinLocation,
    ) -> PinLease {
        let mut shard = match self.shard(key).lock() {
            Ok(shard) => shard,
            Err(_) => {
                // Poisoned shard: return a lease whose drop detaches no entry.
                return PinLease {
                    pins: Arc::clone(self),
                    key,
                    armed: false,
                };
            }
        };
        if let Some(entry) = shard.get_mut(&key) {
            entry.refs += 1;
            entry.last_used = self.tick();
        } else {
            shard.insert(
                key,
                PinEntry {
                    token: [0; 16],
                    session: 0,
                    location,
                    refs: 1,
                    last_used: self.tick(),
                },
            );
            self.count.fetch_add(1, Ordering::AcqRel);
        }
        drop(shard);
        PinLease {
            pins: Arc::clone(self),
            key,
            armed: true,
        }
    }

    /// Ensure one shared pin exists for the file and return a lease carrying
    /// its reference. A hit updates its LRU stamp and takes the reference with
    /// no owner exchange. A miss resolves one token through the dedicated
    /// control session, evicting an unreferenced LRU entry whose release
    /// succeeds or asking other lanes to release one if the set is full.
    #[allow(
        clippy::too_many_arguments,
        reason = "the shared pin resolve carries the owner, file identity, requester lane and read deadline"
    )]
    pub(crate) fn resolve(
        self: &Arc<Self>,
        lane_client: &mut Client,
        authority: u64,
        partition: u32,
        generation: u64,
        file: u64,
        address: crate::distributed::types::PhysicalValueAddress,
        requester: Option<usize>,
        deadline: Instant,
    ) -> Result<PinAcquire, TcpError> {
        if self.session_lost() {
            return Err(self.session_lost_error());
        }
        let key = (authority, partition, generation, file);
        if let Some((location, lease)) = self.acquire_existing(key) {
            return Ok(PinAcquire::Ready { location, lease });
        }
        let _resolve = self
            .resolve_lock
            .lock()
            .map_err(|_| TcpError::new("owner pin set poisoned"))?;
        // Best-effort retry of earlier failed releases; a stale queued failure
        // does not hide a valid hit or block room that is still reserved.
        let _ = self.flush_unreleased_until(lane_client, deadline);
        if self.session_lost() {
            return Err(self.session_lost_error());
        }
        if let Some((location, lease)) = self.acquire_existing(key) {
            return Ok(PinAcquire::Ready { location, lease });
        }
        if self.count.load(Ordering::Acquire) >= self.capacity && !self.has_unreferenced() {
            self.request_lane_release(requester);
            return Ok(PinAcquire::Wait);
        }
        #[cfg(test)]
        let fixture_token = self
            .fixture_pins
            .lock()
            .ok()
            .and_then(|mut pins| pins.pop_front());
        #[cfg(not(test))]
        let fixture_token: Option<[u8; 16]> = None;

        let (token, location, session) = if let Some(token) = fixture_token {
            #[cfg(test)]
            {
                self.resolves.fetch_add(1, Ordering::Relaxed);
                let session = if self.dedicated {
                    self.control
                        .lock()
                        .ok()
                        .and_then(|control| control.as_ref().map(Client::read_session))
                        .unwrap_or(0)
                } else {
                    lane_client.read_session()
                };
                let location = PinLocation {
                    bytes: lane_client.expected.wal_file_bytes,
                    block_size: 4096,
                    address: "127.0.0.1".into(),
                    service: 0,
                    transport: NvmeofTransport::Tcp,
                    path: None,
                };
                (token, location, session)
            }
            #[cfg(not(test))]
            {
                let _ = token;
                unreachable!()
            }
        } else {
            let (token, session, entry) = if self.dedicated {
                let mut control = self
                    .control
                    .lock()
                    .map_err(|_| TcpError::new("owner pin control client poisoned"))?;
                let client = control
                    .as_mut()
                    .ok_or_else(|| TcpError::new("owner pin control client missing"))?;
                self.ensure_dedicated_session_locked(client, deadline)?;
                let locations = {
                    let _timing =
                        LiveReadTiming::start(&client.live_counters, LiveTimingStage::Control);
                    client.resolve_live_records(authority, &[address])?
                };
                (
                    locations.epoch_pin_token,
                    client.read_session(),
                    locations.entries.into_iter().next(),
                )
            } else {
                let locations = {
                    let _timing =
                        LiveReadTiming::start(&lane_client.live_counters, LiveTimingStage::Control);
                    lane_client.resolve_live_records(authority, &[address])?
                };
                (
                    locations.epoch_pin_token,
                    lane_client.read_session(),
                    locations.entries.into_iter().next(),
                )
            };
            if let Some(entry) = entry {
                let location = PinLocation {
                    bytes: entry.binding.bytes,
                    block_size: entry.binding.block_size,
                    address: entry.binding.address,
                    service: entry.binding.service,
                    transport: entry.binding.transport,
                    path: Some(entry.segment.path),
                };
                (token, location, session)
            } else {
                self.count.fetch_add(1, Ordering::AcqRel);
                self.enqueue_unreleased(UnreleasedPin {
                    authority,
                    session,
                    token,
                });
                let _ = self.flush_unreleased_until(lane_client, deadline);
                return Err(TcpError::new("missing live location"));
            }
        };
        // The owner issued this token; reserve one capacity slot until it is
        // installed or successfully handed back.
        self.count.fetch_add(1, Ordering::AcqRel);
        // Another lane can only insert while this call holds `resolve_lock` for
        // the resolve, except a fixture test; release a duplicate.
        if let Some((existing, lease)) = self.acquire_existing(key) {
            self.hand_back_fresh(lane_client, authority, session, token, deadline);
            return Ok(PinAcquire::Ready {
                location: existing,
                lease,
            });
        }
        if self.count.load(Ordering::Acquire) > self.capacity {
            match self.evict_lru_locked(lane_client, deadline) {
                Ok(true) => {}
                Ok(false) => {
                    self.hand_back_fresh(lane_client, authority, session, token, deadline);
                    self.request_lane_release(requester);
                    return Ok(PinAcquire::Wait);
                }
                Err(error) => {
                    self.hand_back_fresh(lane_client, authority, session, token, deadline);
                    return Err(error);
                }
            }
        }
        if self.count.load(Ordering::Acquire) > self.capacity {
            // Older failed releases still hold owner reservations; return the
            // fresh token rather than exceed the lane share of the owner cap.
            self.hand_back_fresh(lane_client, authority, session, token, deadline);
            self.request_lane_release(requester);
            return Ok(PinAcquire::Wait);
        }
        let entry = PinEntry {
            token,
            session,
            location: location.clone(),
            refs: 1,
            last_used: self.tick(),
        };
        {
            let mut shard = self
                .shard(key)
                .lock()
                .map_err(|_| TcpError::new("owner pin shard poisoned"))?;
            shard.insert(key, entry);
        }
        Ok(PinAcquire::Ready {
            location,
            lease: PinLease {
                pins: Arc::clone(self),
                key,
                armed: true,
            },
        })
    }

    fn hand_back_fresh(
        &self,
        lane_client: &mut Client,
        authority: u64,
        session: u64,
        token: [u8; 16],
        deadline: Instant,
    ) {
        if token == [0; 16] {
            self.count.fetch_sub(1, Ordering::AcqRel);
            return;
        }
        self.enqueue_unreleased(UnreleasedPin {
            authority,
            session,
            token,
        });
        let _ = self.flush_unreleased_until(lane_client, deadline);
    }

    /// Take one reference for an attached namespace slot (unit fixtures only;
    /// production callers take their reference atomically from `resolve`).
    #[cfg(test)]
    pub(crate) fn attach(&self, key: PinKey) -> bool {
        let Ok(mut shard) = self.shard(key).lock() else {
            return false;
        };
        let Some(entry) = shard.get_mut(&key) else {
            return false;
        };
        entry.refs += 1;
        entry.last_used = self.tick();
        true
    }

    /// Drop one attached-slot reference. A zero reference count makes the
    /// entry eligible, re-arms the full-set broadcast and wakes lanes on the
    /// actual release eventfd.
    pub(crate) fn detach(&self, key: PinKey) -> bool {
        let mut became_free = false;
        if let Ok(mut shard) = self.shard(key).lock()
            && let Some(entry) = shard.get_mut(&key)
        {
            entry.refs = entry.refs.saturating_sub(1);
            entry.last_used = self.tick();
            became_free = entry.refs == 0;
        }
        if became_free {
            self.release_requested.store(false, Ordering::Release);
            self.wake_release_waiter();
            self.wake_retirement_waiter();
        }
        became_free
    }

    /// Hot-path check used by inline admission: one atomic load, no lock.
    pub(crate) fn has_unreleased(&self) -> bool {
        self.unreleased_pending.load(Ordering::Acquire)
    }

    pub(crate) fn flush_unreleased(&self, lane_client: &mut Client) {
        let _ = self.flush_unreleased_until(lane_client, Instant::now() + PIN_RELEASE_DEADLINE);
    }

    pub(crate) fn flush_unreleased_until(
        &self,
        lane_client: &mut Client,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        if self.dedicated {
            let mut control = self
                .control
                .lock()
                .map_err(|_| TcpError::new("owner pin control client poisoned"))?;
            let client = control
                .as_mut()
                .ok_or_else(|| TcpError::new("owner pin control client missing"))?;
            self.ensure_dedicated_session_locked(client, deadline)?;
            self.flush_batch(Some(client), lane_client, deadline)
        } else {
            self.flush_batch(None, lane_client, deadline)
        }
    }

    fn flush_batch(
        &self,
        mut control: Option<&mut Client>,
        lane_client: &mut Client,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        let batch = {
            let mut queue = self
                .unreleased
                .lock()
                .map_err(|_| TcpError::new("owner pin queue poisoned"))?;
            queue.active += 1;
            self.sync_unreleased_flag_locked(&queue);
            std::mem::take(&mut queue.pins)
        };
        let mut failed = Vec::new();
        let mut first_error: Option<TcpError> = None;
        let mut iter = batch.into_iter();
        while let Some(pin) = iter.next() {
            if pin.token == [0; 16] {
                continue;
            }
            if Instant::now() >= deadline {
                failed.push(pin);
                failed.extend(iter);
                first_error.get_or_insert_with(|| {
                    TcpError::with_kind(
                        std::io::ErrorKind::TimedOut,
                        "owner pin release deadline expired",
                    )
                });
                break;
            }
            let result = if let Some(client) = control.as_deref_mut() {
                if pin.session != client.read_session() {
                    // The old control session closed; the owner dropped its
                    // pins with that session, so the release needs no exchange.
                    self.count.fetch_sub(1, Ordering::AcqRel);
                    continue;
                }
                if client.broken {
                    match self.ensure_dedicated_session_locked(client, deadline) {
                        Ok(()) => {
                            if pin.session != client.read_session() {
                                self.count.fetch_sub(1, Ordering::AcqRel);
                                continue;
                            }
                        }
                        Err(error) => {
                            failed.push(pin);
                            failed.extend(iter);
                            first_error.get_or_insert(error);
                            break;
                        }
                    }
                }
                if let Some(counters) = &client.live_counters {
                    counters.record_metadata_request();
                }
                let _control =
                    LiveReadTiming::start(&client.live_counters, LiveTimingStage::Control);
                client.release_live_epoch_pin(pin.authority, pin.token)
            } else {
                if lane_client.broken || pin.session != lane_client.read_session() {
                    self.count.fetch_sub(1, Ordering::AcqRel);
                    continue;
                }
                if let Some(counters) = &lane_client.live_counters {
                    counters.record_metadata_request();
                }
                lane_client.release_live_epoch_pin(pin.authority, pin.token)
            };
            match result {
                Ok(()) => {
                    self.count.fetch_sub(1, Ordering::AcqRel);
                    self.release_requested.store(false, Ordering::Release);
                    self.wake_release_waiter();
                }
                Err(error) => {
                    let stop = matches!(
                        error.kind(),
                        std::io::ErrorKind::NotConnected | std::io::ErrorKind::TimedOut
                    );
                    failed.push(pin);
                    first_error.get_or_insert(error);
                    if stop {
                        failed.extend(iter);
                        break;
                    }
                }
            }
        }
        if let Ok(mut queue) = self.unreleased.lock() {
            queue.pins.extend(failed);
            queue.active = queue.active.saturating_sub(1);
            self.sync_unreleased_flag_locked(&queue);
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn evict_lru_locked(
        &self,
        lane_client: &mut Client,
        deadline: Instant,
    ) -> Result<bool, TcpError> {
        let mut victim: Option<(PinKey, u64)> = None;
        for shard in self.shards.iter() {
            let Ok(entries) = shard.lock() else {
                continue;
            };
            for (key, entry) in entries.iter() {
                if entry.refs != 0 {
                    continue;
                }
                if victim.is_none_or(|(_, last)| entry.last_used < last) {
                    victim = Some((*key, entry.last_used));
                }
            }
        }
        let Some((key, _)) = victim else {
            return Ok(false);
        };
        let removed = self
            .shard(key)
            .lock()
            .ok()
            .and_then(|mut shard| match shard.get(&key) {
                Some(entry) if entry.refs == 0 => shard.remove(&key),
                _ => None,
            });
        let Some(entry) = removed else {
            return Ok(false);
        };
        if entry.token == [0; 16] {
            self.count.fetch_sub(1, Ordering::AcqRel);
            return Ok(true);
        }
        let release = (|| -> Result<(), TcpError> {
            if self.dedicated {
                let mut control = self
                    .control
                    .lock()
                    .map_err(|_| TcpError::new("owner pin control client poisoned"))?;
                let client = control
                    .as_mut()
                    .ok_or_else(|| TcpError::new("owner pin control client missing"))?;
                self.ensure_dedicated_session_locked(client, deadline)?;
                if entry.session != client.read_session() {
                    return Ok(());
                }
                if let Some(counters) = &client.live_counters {
                    counters.record_metadata_request();
                }
                let _control =
                    LiveReadTiming::start(&client.live_counters, LiveTimingStage::Control);
                client.release_live_epoch_pin(key.0, entry.token)
            } else if lane_client.broken || entry.session != lane_client.read_session() {
                Ok(())
            } else {
                if let Some(counters) = &lane_client.live_counters {
                    counters.record_metadata_request();
                }
                lane_client.release_live_epoch_pin(key.0, entry.token)
            }
        })();
        match release {
            Ok(()) => {
                self.count.fetch_sub(1, Ordering::AcqRel);
                self.release_requested.store(false, Ordering::Release);
                self.wake_release_waiter();
                Ok(true)
            }
            Err(error) => {
                // The victim already left the map, so no read can reuse it;
                // keep its reservation counted and queue the token for retry.
                self.enqueue_unreleased(UnreleasedPin {
                    authority: key.0,
                    session: entry.session,
                    token: entry.token,
                });
                Err(error)
            }
        }
    }

    /// Broadcast one full-set release request per episode. The requester is
    /// skipped: its wait observes only actual release/detach eventfd wakes.
    fn request_lane_release(&self, requester: Option<usize>) {
        if self.release_requested.swap(true, Ordering::AcqRel) {
            return;
        }
        let callbacks = self
            .callbacks
            .lock()
            .map(|callbacks| {
                callbacks
                    .iter()
                    .map(|entry| (entry.lane, Arc::clone(&entry.callback)))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        for (lane, callback) in callbacks {
            if Some(lane) == requester {
                continue;
            }
            callback();
        }
    }

    /// Release entries for files the owner is retiring when no lane has their
    /// namespace slot attached. `files` are byte offsets of the retired WAL
    /// files and `file_bytes` converts them to WAL file indices.
    pub(crate) fn release_retired_files(
        &self,
        lane_client: &mut Client,
        generation: u64,
        file_bytes: u64,
        files: &[u64],
    ) -> Result<bool, TcpError> {
        let mut removed = Vec::new();
        let mut remaining = false;
        for shard in self.shards.iter() {
            let Ok(mut entries) = shard.lock() else {
                continue;
            };
            let keys: Vec<PinKey> = entries
                .iter()
                .filter_map(|(key, entry)| {
                    let file = key.3;
                    let offset = file.saturating_mul(file_bytes);
                    if key.2 == generation && files.contains(&offset) {
                        if entry.refs == 0 {
                            Some(*key)
                        } else {
                            remaining = true;
                            None
                        }
                    } else {
                        None
                    }
                })
                .collect();
            for key in keys {
                if let Some(entry) = entries.remove(&key) {
                    removed.push((key, entry));
                }
            }
        }
        let mut queued = Vec::new();
        for (key, entry) in removed {
            if entry.token == [0; 16] {
                self.count.fetch_sub(1, Ordering::AcqRel);
                continue;
            }
            queued.push(UnreleasedPin {
                authority: key.0,
                session: entry.session,
                token: entry.token,
            });
        }
        for pin in queued {
            self.enqueue_unreleased(pin);
        }
        let _ = self.flush_unreleased_until(lane_client, Instant::now() + PIN_RELEASE_DEADLINE);
        Ok(!remaining)
    }

    /// Release every unreferenced cached entry (an idle lane's grant close).
    pub(crate) fn release_unreferenced(&self, lane_client: &mut Client) -> Result<(), TcpError> {
        let mut removed = Vec::new();
        for shard in self.shards.iter() {
            let Ok(mut entries) = shard.lock() else {
                continue;
            };
            let keys: Vec<PinKey> = entries
                .iter()
                .filter_map(|(key, entry)| (entry.refs == 0).then_some(*key))
                .collect();
            for key in keys {
                if let Some(entry) = entries.remove(&key) {
                    removed.push((key, entry));
                }
            }
        }
        let mut queued = Vec::new();
        for (key, entry) in removed {
            if entry.token == [0; 16] {
                self.count.fetch_sub(1, Ordering::AcqRel);
                continue;
            }
            queued.push(UnreleasedPin {
                authority: key.0,
                session: entry.session,
                token: entry.token,
            });
        }
        for pin in queued {
            self.enqueue_unreleased(pin);
        }
        let _ = self.flush_unreleased_until(lane_client, Instant::now() + PIN_RELEASE_DEADLINE);
        Ok(())
    }

    /// Test fallback: a lane whose client session changed loses the tokens
    /// owned by that session when no dedicated pin client exists.
    pub(crate) fn drop_session_if_shared(&self, session: u64) {
        if self.dedicated {
            return;
        }
        let mut removed = 0usize;
        for shard in self.shards.iter() {
            if let Ok(mut entries) = shard.lock() {
                let before = entries.len();
                entries.retain(|_, entry| entry.session == session);
                removed += before - entries.len();
            }
        }
        self.count.fetch_sub(removed, Ordering::AcqRel);
    }

    #[cfg(test)]
    pub(crate) fn push_fixture_pin(&self, token: [u8; 16]) {
        if let Ok(mut pins) = self.fixture_pins.lock() {
            pins.push_back(token);
        }
    }

    #[cfg(test)]
    pub(crate) fn resolves(&self) -> u64 {
        self.resolves.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn refs(&self, key: PinKey) -> usize {
        self.shard(key)
            .lock()
            .ok()
            .and_then(|entries| entries.get(&key).map(|entry| entry.refs))
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn contains(&self, key: PinKey) -> bool {
        self.shard(key)
            .lock()
            .ok()
            .is_some_and(|entries| entries.contains_key(&key))
    }

    #[cfg(test)]
    pub(crate) fn install_test_pin(
        &self,
        key: PinKey,
        token: [u8; 16],
        location: PinLocation,
        session: u64,
    ) {
        if let Ok(mut shard) = self.shard(key).lock() {
            if let Some(entry) = shard.get_mut(&key) {
                entry.token = token;
                entry.location = location;
                entry.session = session;
                entry.last_used = self.tick();
            } else {
                shard.insert(
                    key,
                    PinEntry {
                        token,
                        session,
                        location,
                        refs: 0,
                        last_used: self.tick(),
                    },
                );
                self.count.fetch_add(1, Ordering::AcqRel);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn push_unreleased(&self, authority: u64, session: u64, token: [u8; 16]) {
        self.count.fetch_add(1, Ordering::AcqRel);
        self.enqueue_unreleased(UnreleasedPin {
            authority,
            session,
            token,
        });
    }

    #[cfg(test)]
    pub(crate) fn retarget_unreleased(&self, index: usize, authority: u64) {
        if let Ok(mut queue) = self.unreleased.lock()
            && let Some(pin) = queue.pins.get_mut(index)
        {
            pin.authority = authority;
        }
    }

    #[cfg(test)]
    pub(crate) fn unreleased_len(&self) -> usize {
        self.unreleased
            .lock()
            .map(|queue| queue.pins.len())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn unreleased_tokens(&self) -> Vec<[u8; 16]> {
        self.unreleased
            .lock()
            .map(|queue| queue.pins.iter().map(|pin| pin.token).collect())
            .unwrap_or_default()
    }
}
