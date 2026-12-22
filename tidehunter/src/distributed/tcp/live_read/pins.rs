//! One owner-wide set of live WAL file pins shared by every direct reader.
//!
//! A pin token protects one owner WAL file from retirement. One token is
//! resolved per distinct `(authority, partition, generation, file)` and is
//! shared by all readers; the owner cap therefore counts distinct files rather
//! than readers times files. Each grant holds a reference while it has that
//! file's namespace slot attached; direct reads only load the published slot
//! snapshot and never take this set's locks.
//!
//! Capacity is the owner live-pin cap minus the explicit non-read reserve.
//! A resolve acquires its reference while the entry is installed, so a ready
//! lease cannot be evicted before its caller attaches the namespace. Insertion
//! first evicts the least-recently-used unreferenced entry and only keeps the
//! fresh token once the victim's release succeeded; if every entry is
//! referenced, the set records one release request per episode and returns
//! `Wait` on the owner release eventfd.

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
    #[cfg(any(test, feature = "test-utils"))]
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
    /// Dedicated sessions that broke while namespace slots held their pins.
    /// A slot attached before the last one has no owner pin any more: its
    /// holder retires it and opens the file again.
    lost_sessions: AtomicU64,
    /// Tokens whose release has not yet succeeded. Their owner reservations
    /// stay counted in `count` until release succeeds or their session dies.
    unreleased: Mutex<UnreleasedQueue>,
    unreleased_pending: AtomicBool,
    /// Owner-held pin reservations: entries in `shards` plus queued releases.
    count: AtomicUsize,
    clock: AtomicU64,
    /// One full-set release request per episode until an actual detach or
    /// successful release re-arms it.
    release_requested: AtomicBool,
}

impl OwnerPins {
    /// `client` is the owner's dedicated pin-control client (its control
    /// session owns every shared token). `None` is the test/single-lane
    /// fallback that resolves through the calling lane's client.
    pub(crate) fn new(capacity: usize, client: Option<Client>) -> Result<Self, TcpError> {
        Ok(Self::build(capacity, client))
    }

    pub(crate) fn new_without_client(capacity: usize) -> Self {
        Self::build(capacity, None)
    }

    fn build(capacity: usize, client: Option<Client>) -> Self {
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
            lost_sessions: AtomicU64::new(0),
            unreleased: Mutex::new(UnreleasedQueue {
                pins: Vec::new(),
                active: 0,
            }),
            unreleased_pending: AtomicBool::new(false),
            count: AtomicUsize::new(0),
            clock: AtomicU64::new(1),
            release_requested: AtomicBool::new(false),
        }
    }

    /// Owner-held pin reservations: cached entries plus pending releases.
    #[cfg(test)]
    pub(crate) fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    /// Number of sessions that broke under attached slots. Acquire pairs with
    /// the Release increment. A reader that misses a newer count uses a slot
    /// as a read in flight does.
    pub(crate) fn lost_sessions(&self) -> u64 {
        self.lost_sessions.load(Ordering::Acquire)
    }

    /// Replace the dedicated pin-control session if it broke. A no-op without
    /// one.
    pub(crate) fn ensure_session(&self, deadline: Instant) -> Result<(), TcpError> {
        if !self.dedicated {
            return Ok(());
        }
        let mut control = self
            .control
            .lock()
            .map_err(|_| TcpError::new("owner pin control client poisoned"))?;
        let client = control
            .as_mut()
            .ok_or_else(|| TcpError::new("owner pin control client missing"))?;
        self.ensure_dedicated_session_locked(client, deadline)
    }

    #[cfg(test)]
    pub(crate) fn break_session_for_test(&self) {
        if let Ok(mut control) = self.control.lock()
            && let Some(client) = control.as_mut()
        {
            client.break_session_for_test();
        }
    }

    /// Replaces a broken dedicated pin-control session. The owner dropped the
    /// old session's pins with it, and no late answer of that session can
    /// reach the new connection. Unreferenced entries go. Referenced ones keep
    /// their references for the slots that hold them, which retire after the
    /// `lost_sessions` change; a new pin of the same file takes them over.
    /// Reads already in flight finish: a file is revoked, drained and
    /// tombstoned before it is unlinked, and they read their own descriptor.
    fn ensure_dedicated_session_locked(
        &self,
        client: &mut Client,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        if !client.broken {
            return Ok(());
        }
        // Zero on a failed replacement too, so that no entry is served and a
        // later call tries again. Only the first pass counts the loss.
        let first = self.active_session.swap(0, Ordering::AcqRel) != 0;
        let mut removed = 0usize;
        let mut referenced = false;
        for shard in self.shards.iter() {
            if let Ok(mut entries) = shard.lock() {
                entries.retain(|_, entry| {
                    let keep = entry.refs > 0;
                    referenced |= keep;
                    removed += usize::from(!keep);
                    keep
                });
            }
        }
        if removed > 0 {
            self.count.fetch_sub(removed, Ordering::AcqRel);
        }
        if first && referenced {
            // Release: pairs with `lost_sessions`.
            self.lost_sessions.fetch_add(1, Ordering::Release);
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
        Ok(())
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
            if active_session == 0 || entry.session != active_session {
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
        reason = "the shared pin resolve carries the owner, file identity and read deadline"
    )]
    pub(crate) fn resolve(
        self: &Arc<Self>,
        lane_client: &mut Client,
        authority: u64,
        partition: u32,
        generation: u64,
        file: u64,
        address: crate::distributed::types::PhysicalValueAddress,
        deadline: Instant,
    ) -> Result<PinAcquire, TcpError> {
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
        if let Some((location, lease)) = self.acquire_existing(key) {
            return Ok(PinAcquire::Ready { location, lease });
        }
        if self.count.load(Ordering::Acquire) >= self.capacity && !self.has_unreferenced() {
            self.request_release();
            return Ok(PinAcquire::Wait);
        }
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
        let (token, location, session) = if let Some(entry) = entry {
            let location = PinLocation {
                bytes: entry.binding.bytes,
                block_size: entry.binding.block_size,
                address: entry.binding.address,
                service: entry.binding.service,
                transport: entry.binding.transport,
                #[cfg(any(test, feature = "test-utils"))]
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
        };
        // The owner issued this token; reserve one capacity slot until it is
        // installed or successfully handed back.
        self.count.fetch_add(1, Ordering::AcqRel);
        // Another caller can only insert while this call holds `resolve_lock`
        // for the resolve; release a duplicate.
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
                    self.request_release();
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
            // fresh token rather than exceed the read share of the owner cap.
            self.hand_back_fresh(lane_client, authority, session, token, deadline);
            self.request_release();
            return Ok(PinAcquire::Wait);
        }
        let mut entry = PinEntry {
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
            // An entry of a lost session keeps the references of slots that
            // are still retiring; this pin takes them and its reservation.
            if let Some(stale) = shard.get(&key) {
                entry.refs += stale.refs;
                self.count.fetch_sub(1, Ordering::AcqRel);
            }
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
        }
        became_free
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

    /// Record one full-set release request per episode.
    fn request_release(&self) {
        self.release_requested.store(true, Ordering::Release);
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
}
