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
//! Insertion first evicts the least-recently-used unreferenced entry. If every
//! entry is referenced, the set asks every lane to detach one idle namespace
//! slot and returns `Wait`; the requester waits on the release eventfd and
//! retries until its request deadline.

use super::*;
use crate::distributed::nvmeof::NvmeofTransport;
use crate::distributed::nvmeof::live_storage::{LIVE_PIN_CAPACITY, NON_LANE_LIVE_PIN_RESERVE};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

pub(crate) const OWNER_PIN_CAPACITY: usize = LIVE_PIN_CAPACITY - NON_LANE_LIVE_PIN_RESERVE;
const PIN_SHARDS: usize = 16;

/// `(authority epoch, partition, generation, WAL file index)`.
pub(crate) type PinKey = (u64, u32, u64, u64);

#[derive(Clone, Debug)]
pub(crate) struct PinLocation {
    pub bytes: u64,
    pub block_size: u32,
    pub address: String,
    pub service: u16,
    pub transport: NvmeofTransport,
    pub path: Option<std::path::PathBuf>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PinAcquire {
    Ready,
    Wait,
}

struct PinEntry {
    token: [u8; 16],
    session: u64,
    location: PinLocation,
    refs: usize,
    last_used: u64,
}

struct PinOps {
    client: Option<Client>,
    dedicated: bool,
    unreleased: Vec<UnreleasedPin>,
}

pub(crate) struct OwnerPins {
    capacity: usize,
    shards: Box<[Mutex<HashMap<PinKey, PinEntry>>]>,
    ops: Mutex<PinOps>,
    count: AtomicUsize,
    clock: AtomicU64,
    release_waker: Option<LiveReadWaker>,
    release_requested: AtomicBool,
    callbacks: Mutex<Vec<Arc<dyn Fn() + Send + Sync>>>,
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
        Ok(Self::build(capacity, client, Some(LiveReadWaker::new()?)))
    }

    /// Default cache construction before a lane installs its owner set: no
    /// release waiter is needed until the real owner pin set is installed.
    pub(crate) fn new_without_waker(capacity: usize) -> Self {
        Self::build(capacity, None, None)
    }

    fn build(
        capacity: usize,
        client: Option<Client>,
        release_waker: Option<LiveReadWaker>,
    ) -> Self {
        let shards = (0..PIN_SHARDS)
            .map(|_| Mutex::new(HashMap::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            capacity: capacity.max(1),
            shards,
            ops: Mutex::new(PinOps {
                dedicated: client.is_some(),
                client,
                unreleased: Vec::new(),
            }),
            count: AtomicUsize::new(0),
            clock: AtomicU64::new(1),
            release_waker,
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

    #[cfg(test)]
    pub(crate) fn count(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    pub(crate) fn wake_fd(&self) -> Option<std::os::unix::io::RawFd> {
        use std::os::fd::AsRawFd;
        self.release_waker.as_ref().map(|waker| waker.0.as_raw_fd())
    }

    pub(crate) fn register_lane(&self, callback: Arc<dyn Fn() + Send + Sync>) {
        if let Ok(mut callbacks) = self.callbacks.lock() {
            callbacks.push(callback);
        }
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

    fn location(&self, key: PinKey) -> Option<PinLocation> {
        let mut shard = self.shard(key).lock().ok()?;
        let entry = shard.get_mut(&key)?;
        entry.last_used = self.tick();
        Some(entry.location.clone())
    }

    /// Test-only synthetic pin for a unit fixture that fakes the owner
    /// permanent export; no owner token exists, so release skips it.
    pub(crate) fn ensure_synthetic(&self, key: PinKey, location: PinLocation) {
        if self.location(key).is_some() {
            return;
        }
        let entry = PinEntry {
            token: [0; 16],
            session: 0,
            location,
            refs: 0,
            last_used: self.tick(),
        };
        if let Ok(mut shard) = self.shard(key).lock() {
            shard.insert(key, entry);
            self.count.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Ensure one shared pin exists for the file. A hit updates its LRU stamp
    /// and returns its location with no owner exchange. A miss resolves one
    /// token through the dedicated control session, evicting an unreferenced
    /// LRU entry or asking lanes to release one if the set is full.
    #[allow(
        clippy::too_many_arguments,
        reason = "the shared pin resolve carries the owner, file identity and read deadline"
    )]
    pub(crate) fn resolve(
        &self,
        lane_client: &mut Client,
        authority: u64,
        partition: u32,
        generation: u64,
        file: u64,
        address: crate::distributed::types::PhysicalValueAddress,
        deadline: Instant,
    ) -> Result<(PinAcquire, Option<PinLocation>), TcpError> {
        let key = (authority, partition, generation, file);
        if let Some(location) = self.location(key) {
            return Ok((PinAcquire::Ready, Some(location)));
        }
        let mut ops = self
            .ops
            .lock()
            .map_err(|_| TcpError::new("owner pin set poisoned"))?;
        self.flush_locked(&mut ops, lane_client);
        if let Some(location) = self.location(key) {
            return Ok((PinAcquire::Ready, Some(location)));
        }
        if self.count.load(Ordering::Acquire) >= self.capacity {
            if self.evict_lru_locked(&mut ops, lane_client) {
                // Room was made; fall through to resolve.
            } else {
                drop(ops);
                self.request_lane_release();
                return Ok((PinAcquire::Wait, None));
            }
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
                let session = if ops.dedicated {
                    ops.client.as_ref().map_or(0, Client::read_session)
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
            let (token, session, entry) = {
                let client: &mut Client = if ops.dedicated {
                    ops.client
                        .as_mut()
                        .ok_or_else(|| TcpError::new("owner pin control client missing"))?
                } else {
                    &mut *lane_client
                };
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
                ops.unreleased.push(UnreleasedPin {
                    authority,
                    session,
                    token,
                });
                self.flush_locked(&mut ops, lane_client);
                return Err(TcpError::new("missing live location"));
            }
        };
        // Another lane can only insert while this call holds `ops` for the
        // resolve, except a fixture test; recheck and release a duplicate.
        if let Some(existing) = self.location(key) {
            ops.unreleased.push(UnreleasedPin {
                authority,
                session,
                token,
            });
            self.flush_locked(&mut ops, lane_client);
            return Ok((PinAcquire::Ready, Some(existing)));
        }
        let entry = PinEntry {
            token,
            session,
            location: location.clone(),
            refs: 0,
            last_used: self.tick(),
        };
        {
            let mut shard = self
                .shard(key)
                .lock()
                .map_err(|_| TcpError::new("owner pin shard poisoned"))?;
            shard.insert(key, entry);
        }
        self.count.fetch_add(1, Ordering::AcqRel);
        let _ = deadline;
        Ok((PinAcquire::Ready, Some(location)))
    }

    /// Take one reference for an attached namespace slot. Fails if the entry
    /// vanished before the attach (full-set eviction race); the caller retries.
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

    /// Drop one attached-slot reference. The entry stays cached until evicted
    /// or released; a zero reference count makes it eligible and wakes a lane
    /// waiting for room.
    pub(crate) fn detach(&self, key: PinKey) {
        let mut became_free = false;
        if let Ok(mut shard) = self.shard(key).lock()
            && let Some(entry) = shard.get_mut(&key)
        {
            entry.refs = entry.refs.saturating_sub(1);
            entry.last_used = self.tick();
            became_free = entry.refs == 0;
        }
        if became_free && let Some(waker) = &self.release_waker {
            let _ = waker.wake();
        }
    }

    pub(crate) fn has_unreleased(&self) -> bool {
        self.ops
            .lock()
            .map(|ops| !ops.unreleased.is_empty())
            .unwrap_or(true)
    }

    pub(crate) fn flush_unreleased(&self, lane_client: &mut Client) {
        if let Ok(mut ops) = self.ops.lock() {
            self.flush_locked(&mut ops, lane_client);
        }
    }

    fn flush_locked(&self, ops: &mut PinOps, lane_client: &mut Client) {
        let session = if ops.dedicated {
            ops.client.as_ref().map_or(0, Client::read_session)
        } else {
            lane_client.read_session()
        };
        ops.unreleased.retain(|pin| {
            if ops.dedicated {
                pin.session == session
            } else {
                pin.session == session && !lane_client.broken
            }
        });
        let mut index = 0;
        while index < ops.unreleased.len() {
            let UnreleasedPin {
                authority, token, ..
            } = ops.unreleased[index];
            if token == [0; 16] {
                ops.unreleased.remove(index);
                continue;
            }
            let result = if ops.dedicated {
                match ops.client.as_mut() {
                    Some(client) => {
                        if let Some(counters) = &client.live_counters {
                            counters.record_metadata_request();
                        }
                        client.release_live_epoch_pin(authority, token)
                    }
                    None => Ok(()),
                }
            } else {
                if let Some(counters) = &lane_client.live_counters {
                    counters.record_metadata_request();
                }
                lane_client.release_live_epoch_pin(authority, token)
            };
            match result {
                Ok(()) => {
                    ops.unreleased.remove(index);
                }
                Err(_) => index += 1,
            }
        }
    }

    fn evict_lru_locked(&self, ops: &mut PinOps, lane_client: &mut Client) -> bool {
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
            return false;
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
            return false;
        };
        self.count.fetch_sub(1, Ordering::AcqRel);
        ops.unreleased.push(UnreleasedPin {
            authority: key.0,
            session: entry.session,
            token: entry.token,
        });
        self.flush_locked(ops, lane_client);
        true
    }

    fn request_lane_release(&self) {
        self.release_requested.store(true, Ordering::Release);
        let callbacks = self
            .callbacks
            .lock()
            .map(|callbacks| callbacks.clone())
            .unwrap_or_default();
        for callback in callbacks {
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
    ) -> Result<(), TcpError> {
        let mut ops = self
            .ops
            .lock()
            .map_err(|_| TcpError::new("owner pin set poisoned"))?;
        let mut removed = Vec::new();
        for shard in self.shards.iter() {
            let Ok(mut entries) = shard.lock() else {
                continue;
            };
            let keys: Vec<PinKey> = entries
                .iter()
                .filter_map(|(key, entry)| {
                    let file = key.3;
                    let offset = file.saturating_mul(file_bytes);
                    (key.2 == generation && entry.refs == 0 && files.contains(&offset))
                        .then_some(*key)
                })
                .collect();
            for key in keys {
                if let Some(entry) = entries.remove(&key) {
                    removed.push((key, entry));
                }
            }
        }
        for (key, entry) in removed {
            self.count.fetch_sub(1, Ordering::AcqRel);
            ops.unreleased.push(UnreleasedPin {
                authority: key.0,
                session: entry.session,
                token: entry.token,
            });
        }
        self.flush_locked(&mut ops, lane_client);
        Ok(())
    }

    /// Release every unreferenced cached entry (an idle lane's grant close).
    pub(crate) fn release_unreferenced(&self, lane_client: &mut Client) -> Result<(), TcpError> {
        let mut ops = self
            .ops
            .lock()
            .map_err(|_| TcpError::new("owner pin set poisoned"))?;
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
        for (key, entry) in removed {
            self.count.fetch_sub(1, Ordering::AcqRel);
            ops.unreleased.push(UnreleasedPin {
                authority: key.0,
                session: entry.session,
                token: entry.token,
            });
        }
        self.flush_locked(&mut ops, lane_client);
        Ok(())
    }

    /// Test fallback: a lane whose client session changed loses the tokens
    /// owned by that session when no dedicated pin client exists.
    pub(crate) fn drop_session_if_shared(&self, session: u64) {
        let dedicated = self.ops.lock().map(|ops| ops.dedicated).unwrap_or(true);
        if dedicated {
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
        if let Ok(mut ops) = self.ops.lock() {
            ops.unreleased.push(UnreleasedPin {
                authority,
                session,
                token,
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn retarget_unreleased(&self, index: usize, authority: u64) {
        if let Ok(mut ops) = self.ops.lock()
            && let Some(pin) = ops.unreleased.get_mut(index)
        {
            pin.authority = authority;
        }
    }

    #[cfg(test)]
    pub(crate) fn unreleased_len(&self) -> usize {
        self.ops.lock().map(|ops| ops.unreleased.len()).unwrap_or(0)
    }
}
