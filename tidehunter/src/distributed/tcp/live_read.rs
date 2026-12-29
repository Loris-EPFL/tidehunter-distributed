//! Owner-pinned live WAL member grants for direct reads.
//!
//! One control actor per owner owns [`LiveReadCache`] and serializes boundary
//! work: opening grants, pinning files, retirement and lost-controller
//! recovery. Each calling thread reads on its own private ring and checks an
//! immutable grant snapshot without taking this cache's locks. Verified member
//! values are slices of the aligned I/O blocks (no copy); a retained value
//! keeps its whole block alive, so a long-lived cache should copy before
//! retaining.
use super::live_control::local_fixture;
use super::{Client, TcpError, controller_teardown_deadline, namespace_open_error};
use crate::distributed::nvmeof::live_connect::LiveConnectTarget;
use crate::distributed::nvmeof::live_io::{NamespaceSlot, ReadIoDelta};
use crate::distributed::nvmeof::live_metrics::{
    LiveNamespaceIdentity, LiveNvmeCounters, LiveRouteEvidence, LiveTimingStage,
};
use crate::distributed::nvmeof::live_namespace::{LiveNamespace, LiveNamespaceAccess};
use crate::distributed::nvmeof::live_pool::{LiveControllerLease, LivePoolAcquisition};
use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
use crate::distributed::tcp::live_wire::{LiveArchiveEntry, LiveArchiveShard};
use crate::distributed::types::PhysicalValueAddress;
use connect::{ConnectError, connect_budget, failed, failed_io, pool_deadline};
use hooks::{CacheHooks, GrantHooks};
use std::collections::{BTreeMap, HashMap};
use std::os::fd::{AsRawFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tidehunter_sync_core::read::{Acquire, Release, Retire, RetireGate};

pub(crate) const LIVE_READ_CACHE_CAPACITY: usize = 32;
/// Bounded metadata charged for one cached grant: its 1024-slot namespace
/// table plus the grant record itself.
pub(crate) const LIVE_READ_GRANT_METADATA_BYTES: usize = 8192 + 256;
/// Bounded metadata charged for one cached file pin.
pub(crate) const LIVE_READ_PIN_METADATA_BYTES: usize = 128;
pub(super) struct LiveReadTiming {
    counters: Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>,
    stage: LiveTimingStage,
    started: Instant,
}
impl LiveReadTiming {
    pub(super) fn start(
        counters: &Option<Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>>,
        stage: LiveTimingStage,
    ) -> Option<Self> {
        counters.as_ref().map(|counters| Self {
            counters: counters.clone(),
            stage,
            started: Instant::now(),
        })
    }
}
impl Drop for LiveReadTiming {
    fn drop(&mut self) {
        self.counters.record_timing(
            self.stage,
            self.started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            1,
        );
    }
}

/// Record one pre-computed delta of a read ring's counters.
pub(crate) fn record_read_io_delta(
    counters: &LiveNvmeCounters,
    delta: ReadIoDelta,
    recovery: bool,
) {
    if !delta.active {
        return;
    }
    if recovery {
        counters.record_recovery_read(delta.operations, delta.bytes);
    } else {
        counters.record_read(delta.operations, delta.bytes);
    }
    counters.record_copy_bytes_avoided(delta.copy_bytes_avoided);
    if delta.read_eio_retries | delta.read_eio_exhausted != 0 {
        counters.record_read_eio(delta.read_eio_retries, delta.read_eio_exhausted);
    }
    counters.record_read_enters(delta.enters);
    counters.record_timing(LiveTimingStage::Queue, delta.queue_ns, delta.submissions);
    counters.record_timing(LiveTimingStage::Submit, delta.submit_ns, delta.submissions);
    counters.record_timing(
        LiveTimingStage::Completion,
        delta.submit_to_cq_ns,
        delta.completions,
    );
}

/// Direct-read owner control cache: file grants, attached file slots and
/// unreleased owner pins.
///
/// Every mutation runs on the owner's control actor. A read only loads the
/// published slot snapshot; this cache never creates a lane ring or a lane
/// worker.
pub(crate) struct LiveReadCache {
    grants: Vec<Grant>,
    files: HashMap<(u64, usize), Arc<FileSlot>>,
    pending_retire: Vec<Arc<FileSlot>>,
    /// Grant id and slot of the last file detached for room: the next search
    /// starts after it.
    release_hand: Option<(u64, usize)>,
    hooks: CacheHooks,
    grant_capacity: usize,
    grant_lookup: HashMap<GrantKey, usize>,
    archive_lookup: HashMap<(u64, u64), ArchiveSlot>,
    wal_file_bytes: u64,
    owner_pins: Arc<OwnerPins>,
    /// `OwnerPins::lost_sessions` that the attached slots are current with.
    lost_pins: u64,
    read_counters: Option<Arc<LiveNvmeCounters>>,
    connect_timeout_ms: u64,
    authority: Arc<std::sync::atomic::AtomicU64>,
    client_session: u64,
    next_grant: u64,
    clock: u64,
}

impl LiveReadCache {
    /// Share the database's serving authority generation across owners.
    pub(crate) fn set_authority_handle(&mut self, authority: Arc<std::sync::atomic::AtomicU64>) {
        self.authority = authority;
    }

    /// The owner's WAL file size, captured so address-to-grant lookup and
    /// subsystem scopes need no client lock on the inline path.
    pub(crate) fn set_wal_file_bytes(&mut self, file_bytes: u64) {
        self.wal_file_bytes = file_bytes;
    }

    pub(crate) fn set_grant_capacity(&mut self, capacity: usize) {
        let capacity = capacity.max(1);
        if self.grants.is_empty() {
            self.grants = Vec::with_capacity(capacity);
        }
        self.grant_capacity = capacity;
    }

    pub(crate) fn set_owner_pins(&mut self, pins: Arc<OwnerPins>) {
        self.owner_pins = pins;
    }

    /// Build the owner-wide control cache for direct reads. It publishes
    /// immutable grant snapshots and never creates a lane ring.
    pub(crate) fn for_control() -> Self {
        Self {
            grants: Vec::with_capacity(LIVE_READ_CACHE_CAPACITY),
            files: HashMap::new(),
            pending_retire: Vec::new(),
            release_hand: None,
            hooks: Default::default(),
            grant_capacity: LIVE_READ_CACHE_CAPACITY,
            grant_lookup: HashMap::new(),
            archive_lookup: HashMap::new(),
            wal_file_bytes: 0,
            owner_pins: Arc::new(OwnerPins::new_without_client(OWNER_PIN_CAPACITY)),
            lost_pins: 0,
            read_counters: None,
            connect_timeout_ms: 0,
            authority: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            client_session: 0,
            next_grant: 1,
            clock: 0,
        }
    }

    /// Record this control cache's counters and connect timeout.
    pub(crate) fn set_read_context(
        &mut self,
        counters: Option<Arc<LiveNvmeCounters>>,
        connect_timeout_ms: u64,
    ) {
        self.read_counters = counters;
        self.connect_timeout_ms = connect_timeout_ms;
    }

    pub(crate) fn connect_timeout_ms(&self) -> u64 {
        self.connect_timeout_ms
    }

    /// Before another grant: at the capacity, retire the least recently used
    /// idle one. When every grant has a read in flight the cache goes over its
    /// capacity, because a read must not fail for want of a grant; the busy
    /// ones are bounded by the reads in flight.
    fn make_grant_room(&mut self, client: &mut Client) -> Result<(), TcpError> {
        // Also retires the grants an earlier overshoot left, once they are idle.
        while self.grants.len() >= self.grant_capacity {
            let victim = lru_victim((0..self.grants.len()).map(|index| {
                (
                    index,
                    self.grant_evictable(index),
                    self.grants[index].last_used,
                )
            }));
            let Some(victim) = victim else {
                break;
            };
            self.retire(client, victim)?;
            if let Some(counters) = &client.live_counters {
                counters.record_grant_eviction();
            }
        }
        Ok(())
    }

    /// Index a newly opened grant in the direct lookup table.
    fn push_grant(&mut self, grant: Grant) -> usize {
        let index = self.grants.len();
        let key = grant.scope.key();
        self.grants.push(grant);
        self.grant_lookup.insert(key, index);
        index
    }

    fn rebuild_grant_lookup(&mut self) {
        self.grant_lookup.clear();
        for (index, grant) in self.grants.iter().enumerate() {
            self.grant_lookup.insert(grant.scope.key(), index);
        }
    }

    /// Whether a grant may serve under the current authority and session.
    fn grant_usable(&self, grant: &Grant, authority: u64, session: u64) -> bool {
        !grant.broken
            && (authority == 0 || grant.authority == authority)
            && (session == 0 || grant.session == session)
    }

    fn authority(&self) -> u64 {
        self.authority.load(Ordering::Acquire)
    }

    fn sync_client_session(&mut self, client: &Client) {
        let session = client.read_session();
        if session == self.client_session {
            return;
        }
        self.client_session = session;
        self.owner_pins.drop_session_if_shared(session);
    }

    fn ensure_authority(&self, epoch: u64) -> u64 {
        if self.authority() == 0 {
            let _ = self
                .authority
                .compare_exchange(0, epoch, Ordering::AcqRel, Ordering::Acquire);
        }
        self.authority()
    }

    pub(crate) fn release_pins(&mut self, client: &mut Client) -> Result<(), TcpError> {
        self.owner_pins.release_unreferenced(client)
    }

    fn fail_grant(&mut self, index: usize) {
        self.grants[index].broken = true;
    }

    /// The cached grant that serves `position` under the current authority. A
    /// grant opened under an older authority is never reused: its owner pin
    /// belongs to a generation this database no longer serves.
    ///
    /// Lookup is direct through `grant_lookup`. The linear fallback is only
    /// for unit fixtures that push grants into `grants` themselves; every
    /// production mutation keeps the map in step.
    fn slot_attached(&self, grant_index: usize, slot_index: usize) -> bool {
        let Some(grant) = self.grants.get(grant_index) else {
            return false;
        };
        grant
            .scope
            .slots
            .get(slot_index)
            .is_some_and(Option::is_some)
            || self.files.contains_key(&(grant.id, slot_index))
    }

    fn has_grant_slot(&self, grant_index: usize, generation: u64, file: u64) -> bool {
        let Some(grant) = self.grants.get(grant_index) else {
            return false;
        };
        let Some(slot_index) = grant.scope.slot_index(generation, file) else {
            return false;
        };
        self.slot_attached(grant_index, slot_index)
    }

    /// The direct file slot for one position, if its grant and namespace are
    /// attached and the slot is not retiring.
    pub(crate) fn direct_file(&self, position: &PhysicalValueAddress) -> Option<Arc<FileSlot>> {
        let (grant_index, slot_index) = self.find_grant(position)?;
        let grant = self.grants.get(grant_index)?;
        let file = self.files.get(&(grant.id, slot_index))?.clone();
        (!file.is_retiring()).then_some(file)
    }

    /// The direct file slot for a grant and slot index.
    fn direct_file_at(&self, grant_index: usize, slot_index: usize) -> Option<Arc<FileSlot>> {
        let grant = self.grants.get(grant_index)?;
        self.files.get(&(grant.id, slot_index)).cloned()
    }

    /// The current immutable snapshot of attached direct file slots. The
    /// control actor calls this after every grant or slot mutation.
    pub(crate) fn direct_snapshot(
        &self,
        authority: u64,
        session: u64,
    ) -> Vec<((u64, u32, u64), Arc<FileSlot>)> {
        let mut snapshot = Vec::new();
        for (index, grant) in self.grants.iter().enumerate() {
            if !self.grant_usable(grant, authority, session) {
                continue;
            }
            for slot_index in 0..grant.scope.slots.len() {
                if !self.slot_attached(index, slot_index) {
                    continue;
                }
                let Some((generation, file)) = grant.scope.slot_identity(slot_index) else {
                    continue;
                };
                let Some(file_slot) = self.direct_file_at(index, slot_index) else {
                    continue;
                };
                if file_slot.is_retiring() {
                    continue;
                }
                snapshot.push(((generation, grant.scope.partition, file), file_slot));
            }
        }
        snapshot
    }

    fn find_grant_key(&self, generation: u64, partition: u32, subsystem: u64) -> Option<usize> {
        let authority = self.authority();
        let session = self.client_session;
        let key = (generation, partition, subsystem);
        if let Some(&index) = self.grant_lookup.get(&key)
            && let Some(grant) = self.grants.get(index)
            && grant.scope.key() == key
            && self.grant_usable(grant, authority, session)
        {
            return Some(index);
        }
        self.grants.iter().position(|grant| {
            grant.scope.key() == key && self.grant_usable(grant, authority, session)
        })
    }

    fn find_grant(&self, position: &PhysicalValueAddress) -> Option<(usize, usize)> {
        let authority = self.authority();
        let session = self.client_session;
        if self.wal_file_bytes != 0 {
            let file = position.offset / self.wal_file_bytes;
            let generation = position.segment_generation;
            let archive = self.archive_lookup.get(&(generation, file)).copied();
            let key = match archive {
                Some(archive) => (
                    ARCHIVE_GENERATION,
                    position.partition,
                    u64::from(archive.shard),
                ),
                None => (generation, position.partition, file / FILES_PER_SUBSYSTEM),
            };
            if let Some(&index) = self.grant_lookup.get(&key)
                && let Some(grant) = self.grants.get(index)
                && grant.scope.key() == key
                && self.grant_usable(grant, authority, session)
            {
                let slot_index = match archive {
                    Some(archive) => {
                        debug_assert!(
                            grant.scope.covers(position),
                            "archive lookup and grant archive_slots disagree for ({generation}, {file})"
                        );
                        usize::try_from(archive.slot_index).ok()
                    }
                    None if grant.scope.covers(position) => {
                        usize::try_from(file % grant.scope.files_per_subsystem).ok()
                    }
                    None => None,
                };
                if let Some(slot_index) = slot_index
                    && self.slot_attached(index, slot_index)
                {
                    return Some((index, slot_index));
                }
            }
        }
        // A cache built without an authority handle or a client session (unit
        // tests) accepts every grant; production sets both at lane build.
        self.grants.iter().enumerate().find_map(|(index, grant)| {
            if !self.grant_usable(grant, authority, session) || !grant.scope.covers(position) {
                return None;
            }
            let file = position.offset / grant.scope.file_bytes;
            let slot_index = grant.scope.slot_index(position.segment_generation, file)?;
            self.slot_attached(index, slot_index)
                .then_some((index, slot_index))
        })
    }
}

mod connect;
mod grant;
#[cfg_attr(not(test), path = "live_read/hooks.rs")]
#[cfg_attr(test, path = "live_read/tests/hooks.rs")]
mod hooks;
mod open;
mod pins;
mod prefetch;
mod retire;

use grant::*;
pub(crate) use grant::{FileSlot, WalFileOffsets};
pub(crate) use pins::{OWNER_PIN_CAPACITY, OwnerPins, PinAcquire, PinKey, PinLease, PinLocation};

#[cfg(test)]
pub(crate) mod tests;
