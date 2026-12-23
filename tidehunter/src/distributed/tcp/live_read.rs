//! Owner-pinned live WAL member grants for direct reads.
//!
//! One control actor per owner owns [`LiveReadCache`] and serializes boundary
//! work: opening grants, pinning files, retirement and lost-controller
//! recovery. Each calling thread reads on its own private ring and checks an
//! immutable grant snapshot without taking this cache's locks. Verified member
//! values are slices of the aligned I/O blocks (no copy); a retained value
//! keeps its whole block alive, so a long-lived cache should copy before
//! retaining.
use super::{Client, TcpError};
use crate::distributed::nvmeof::live_connect::{ControllerAdoption, LiveConnectTarget};
use crate::distributed::nvmeof::live_io::{LiveIoStats, NamespaceSlot, ReadIoDelta};
use crate::distributed::nvmeof::live_metrics::{
    LiveNamespaceIdentity, LiveNvmeCounters, LiveRouteEvidence, LiveTimingStage,
};
use crate::distributed::nvmeof::live_namespace::{LiveNamespace, LiveNamespaceAccess};
use crate::distributed::nvmeof::live_pool::{LiveControllerLease, LivePoolAcquisition};
use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
use crate::distributed::remote_db::ReadTraceChild;
use crate::distributed::tcp::live_wire::{LiveArchiveEntry, LiveArchiveShard};
use crate::distributed::types::PhysicalValueAddress;
use connect::{ConnectError, connect_budget, failed, failed_io, pool_deadline};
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

pub(super) fn record_read_io_stats(
    counters: &LiveNvmeCounters,
    before: &LiveIoStats,
    after: &LiveIoStats,
    recovery: bool,
) {
    if after.submissions == before.submissions
        && after.completions == before.completions
        && after.enters == before.enters
        && after.copy_bytes_avoided == before.copy_bytes_avoided
        && after.read_eio_retries == before.read_eio_retries
        && after.read_eio_exhausted == before.read_eio_exhausted
    {
        return;
    }
    let operations = after
        .completed_read_ops
        .saturating_sub(before.completed_read_ops);
    let bytes = after
        .completed_read_bytes
        .saturating_sub(before.completed_read_bytes);
    if recovery {
        counters.record_recovery_read(operations, bytes);
    } else {
        counters.record_read(operations, bytes);
    }
    counters.record_copy_bytes_avoided(
        after
            .copy_bytes_avoided
            .saturating_sub(before.copy_bytes_avoided),
    );
    counters.record_read_eio(
        after
            .read_eio_retries
            .saturating_sub(before.read_eio_retries),
        after
            .read_eio_exhausted
            .saturating_sub(before.read_eio_exhausted),
    );
    counters.record_read_enters(after.enters.saturating_sub(before.enters));
    let ns = |n: u128| n.min(u64::MAX as u128) as u64;
    counters.record_timing(
        LiveTimingStage::Queue,
        ns(after.queue_ns.saturating_sub(before.queue_ns)),
        after.submissions.saturating_sub(before.submissions),
    );
    counters.record_timing(
        LiveTimingStage::Submit,
        ns(after.submit_ns.saturating_sub(before.submit_ns)),
        after.submissions.saturating_sub(before.submissions),
    );
    counters.record_timing(
        LiveTimingStage::Completion,
        ns(after.submit_to_cq_ns.saturating_sub(before.submit_to_cq_ns)),
        after.completions.saturating_sub(before.completions),
    );
}

/// Record one pre-computed delta. Field for field what
/// [`record_read_io_stats`] records, without a second copy of the block.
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

/// `queue/io_poll` of an opened block device, or `None` when the attribute is
/// absent (a kernel without poll support, or a test fixture). The caller must
/// never assume IOPOLL support from the controller geometry alone.
pub(crate) fn block_io_poll_at(
    block_root: &std::path::Path,
    namespace: &std::path::Path,
) -> Option<bool> {
    let name = namespace.file_name()?.to_str()?;
    let value = std::fs::read_to_string(block_root.join(name).join("queue/io_poll")).ok()?;
    Some(value.trim() == "1")
}

/// The ring choice for one grant. A missing attribute is not an assumption of
/// support: production uses the interrupt ring and counts the grant. The
/// caller gives `cfg(test)` fixtures without a sysfs device their configured
/// ring; the fake-sysfs test still exercises `None` explicitly.
pub(crate) fn grant_ring_polled(requested: bool, device_poll: Option<bool>) -> bool {
    requested && device_poll == Some(true)
}

/// A polled lane ring is admitted only when the controller readback carries the
/// configured poll queues; otherwise `io_uring` would submit HIPRI reads to a
/// queue without poll support and return EOPNOTSUPP.
pub(crate) fn polled_geometry_matches(
    geometry: &crate::distributed::nvmeof::LiveQueueGeometry,
    controller: &crate::distributed::nvmeof::live_metrics::LiveControllerEvidence,
) -> bool {
    controller.queue_count == geometry.io_queues + geometry.poll_queues + 1
        && controller.sqsize == geometry.queue_size - 1
}

struct Grant {
    id: u64,
    scope: GrantScope,
    /// Authority generation this grant was opened under. A grant is never used
    /// for a later generation: its owner pin belongs to the old authority.
    authority: u64,
    /// Control session this grant's owner pin belongs to. The owner releases a
    /// session's pins when that session closes, so a grant of an older session
    /// is never reused.
    session: u64,
    /// Lane flights admitted through this grant and not yet harvested. The
    /// ring is shared by every grant of the lane; this per-grant count keeps
    /// retirement from detaching a namespace that still has I/O.
    active: usize,
    /// Lane clock value at the last use; the smallest is evicted first.
    last_used: u64,
    /// Its namespace failed: never submit again, retire when drained.
    broken: bool,
    /// Test override for the controller-lost probe: a local-file grant has no
    /// kernel controller to inspect.
    #[cfg(test)]
    controller_lost: Option<bool>,
    // The lease outlives every descriptor on the shared ring: retirement
    // detaches the grant's namespace slots before dropping the lease.
    // `None` only for grants over local files in tests.
    lease: Option<Arc<LiveControllerLease>>,
}

/// One owner WAL subsystem, keyed by `(generation, partition, subsystem)`.
/// One grant covers all of that subsystem's WAL namespaces (up to
/// [`FILES_PER_SUBSYSTEM`] files): namespaces attach lazily into `slots`, so
/// reading more files of a generation never evicts the grant.
type GrantKey = (u64, u32, u64);

/// Sentinel generation of an archive grant. One archive shard serves files of
/// many older generations, so the grant is keyed by the shard, not by a WAL
/// generation; `archive_slots` maps each `(generation, file)` to its slot.
const ARCHIVE_GENERATION: u64 = 0;

/// One archive snapshot entry: the shard grant that serves it and the slot
/// index of its namespace inside that grant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ArchiveSlot {
    shard: u32,
    slot_index: u64,
}

/// Byte offsets of retired WAL files, one per file start. The eviction API
/// takes offsets, not file indices, so callers cannot mix the two units.
#[derive(Clone, Debug, Default)]
pub(crate) struct WalFileOffsets(Vec<u64>);

impl WalFileOffsets {
    pub(crate) fn from_offsets(offsets: Vec<u64>) -> Self {
        Self(offsets)
    }
    pub(crate) fn from_file_indices(indices: &[u64], file_bytes: u64) -> Self {
        Self(
            indices
                .iter()
                .map(|&file| file.saturating_mul(file_bytes))
                .collect(),
        )
    }
    pub(crate) fn as_slice(&self) -> &[u64] {
        &self.0
    }
}

struct GrantScope {
    /// Owner WAL file generation these exports belong to. Grants are keyed by
    /// the address, never the batch epoch: a relocated position keeps its
    /// logical batch and names the generation that holds its bytes. An archive
    /// grant uses [`ARCHIVE_GENERATION`] and `archive_slots`.
    generation: u64,
    partition: u32,
    subsystem: u64,
    files_per_subsystem: u64,
    file_bytes: u64,
    slots: Vec<Option<NamespaceSlot>>,
    /// Archive shard slot map: `(generation, file_index) -> slot index`.
    archive_slots: Option<BTreeMap<(u64, u64), u64>>,
}

impl GrantScope {
    fn slot_index(&self, generation: u64, file: u64) -> Option<usize> {
        let slot = match &self.archive_slots {
            Some(map) => *map.get(&(generation, file))?,
            None if generation == self.generation => file % self.files_per_subsystem,
            None => return None,
        };
        usize::try_from(slot).ok()
    }

    /// The `(generation, file_index)` identity of a slot, for owner pin
    /// detach and idle-slot release.
    fn slot_identity(&self, slot: usize) -> Option<(u64, u64)> {
        match &self.archive_slots {
            Some(map) => map.iter().find_map(|(&(generation, file), &index)| {
                (index == slot as u64).then_some((generation, file))
            }),
            None => Some((
                self.generation,
                self.subsystem
                    .saturating_mul(self.files_per_subsystem)
                    .saturating_add(slot as u64),
            )),
        }
    }
    fn key(&self) -> GrantKey {
        (self.generation, self.partition, self.subsystem)
    }
    fn covers(&self, position: &PhysicalValueAddress) -> bool {
        if position.partition != self.partition {
            return false;
        }
        let file = position.offset / self.file_bytes;
        match &self.archive_slots {
            Some(map) => map.contains_key(&(position.segment_generation, file)),
            None => {
                position.segment_generation == self.generation
                    && file / self.files_per_subsystem == self.subsystem
            }
        }
    }
}

impl Grant {
    fn outstanding(&self) -> usize {
        self.active
    }
}

/// One owner pin whose release exchange has not completed. `session` names the
/// control session that owns the pin: the owner drops a closed session's pins
/// with the session, so a queued release is discarded without an exchange once
/// the client advances its session or breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct UnreleasedPin {
    pub(crate) authority: u64,
    pub(crate) session: u64,
    pub(crate) token: [u8; 16],
}

/// Whether the lane holds a referenced pin for the file a read needs.
#[derive(Debug)]
enum PinReady {
    /// The shared pin exists and this lease owns one reference for the slot
    /// the caller is about to attach.
    Ready {
        location: PinLocation,
        lease: PinLease,
    },
    /// The owner pin set is full; the requester waits on the release wake and
    /// retries until its request deadline.
    Wait,
}

struct InFlightRequest {
    positions: Vec<PhysicalValueAddress>,
    deadline: Instant,
    trace: Option<ReadTraceChild>,
    waiting_pool: bool,
    waiting_pins: bool,
    connect_since: Option<Instant>,
}

enum Opened {
    Grant(usize),
    /// Every grant slot is busy; retry after a flight completes.
    NoCapacity,
    /// This pass made no progress: a pin table entry is busy or the
    /// controller pool had no free slot. The next progress pass retries.
    Retry,
}

impl InFlightRequest {
    /// One-member request used by the direct control actor to reuse the
    /// existing grant open path.
    fn new_single(position: PhysicalValueAddress, deadline: Instant) -> Self {
        Self {
            positions: vec![position],
            deadline,
            trace: None,
            waiting_pool: false,
            waiting_pins: false,
            connect_since: None,
        }
    }
}
/// The grant to evict: the least recently used one that is idle and healthy.
/// Items are `(index, evictable, last_used)`.
fn lru_victim(grants: impl Iterator<Item = (usize, bool, u64)>) -> Option<usize> {
    grants
        .filter(|&(_, evictable, _)| evictable)
        .min_by_key(|&(_, _, last_used)| last_used)
        .map(|(index, _, _)| index)
}

/// Whether a grant's pinned controller is verifiably gone.
fn grant_controller_lost(grant: &Grant) -> bool {
    #[cfg(test)]
    if let Some(lost) = grant.controller_lost {
        return lost;
    }
    grant
        .lease
        .as_ref()
        .is_some_and(|lease| lease.controller_lost())
}

/// One attached namespace file of a grant in the direct read path.
///
/// The slot owns the namespace handle and the owner pin reference for the
/// file. A read takes an active reference through [`FileSlot::try_acquire`]
/// after admission and releases it only after the terminal CQE, including a
/// quarantined completion. Retirement clears the snapshot entry, starts the
/// [`RetireGate`], and releases the owner pin when the gate reports no active
/// reader. The handle and pin therefore outlive every DMA reference.
pub(crate) struct FileSlot {
    namespace: Arc<LiveNamespace>,
    gate: RetireGate,
    controller_lost: std::sync::atomic::AtomicBool,
    key: PinKey,
    lease: Option<Arc<LiveControllerLease>>,
    /// Read since the last pass that looked for a file to detach.
    used: std::sync::atomic::AtomicBool,
}

impl FileSlot {
    fn new(
        namespace: Arc<LiveNamespace>,
        key: PinKey,
        lease: Option<Arc<LiveControllerLease>>,
    ) -> Self {
        Self {
            namespace,
            gate: RetireGate::new(),
            controller_lost: std::sync::atomic::AtomicBool::new(false),
            key,
            lease,
            used: std::sync::atomic::AtomicBool::new(true),
        }
    }

    /// The controller lease this file's namespace belongs to, if any.
    pub(crate) fn lease(&self) -> Option<&Arc<LiveControllerLease>> {
        self.lease.as_ref()
    }

    pub(crate) fn mark_controller_lost(&self) {
        self.controller_lost.store(true, Ordering::Release);
    }

    pub(crate) fn controller_lost(&self) -> bool {
        self.controller_lost.load(Ordering::Acquire)
    }

    pub(crate) fn fd(&self) -> RawFd {
        self.namespace.file.as_raw_fd()
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.namespace.bytes
    }

    pub(crate) fn pin_key(&self) -> PinKey {
        self.key
    }

    /// Take one active reference. False means the slot is retiring; when the
    /// back-off released the last active reference of a deferred retirement,
    /// `notify` is true and the caller must publish a retire-pending notice.
    pub(crate) fn try_acquire(&self) -> Result<(), bool> {
        // Relaxed: a hint for the choice of a file to detach; it publishes no
        // data. Stored only when clear, so warm reads do not write the line.
        if !self.used.load(Ordering::Relaxed) {
            self.used.store(true, Ordering::Relaxed);
        }
        match self.gate.try_enter() {
            Acquire::Entered => Ok(()),
            Acquire::Retiring { notify } => Err(notify),
        }
    }

    /// Release one active reference. `Ok(true)` means the last active
    /// reference noticed a deferred retirement and the actor must be warned.
    pub(crate) fn release(&self) -> Result<bool, ()> {
        match self.gate.release() {
            Release::Released { notify } => Ok(notify),
            Release::Underflow => Err(()),
        }
    }

    /// Start retirement. True means no active reference remains and the pin
    /// may be released now; false means the last release will notify.
    pub(crate) fn begin_retire(&self) -> bool {
        match self.gate.begin_retire() {
            Retire::Retired => true,
            Retire::Deferred => false,
        }
    }

    pub(crate) fn active(&self) -> usize {
        self.gate.active()
    }

    pub(crate) fn is_retiring(&self) -> bool {
        self.gate.is_retiring()
    }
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
    /// Ring mode chosen by the owner's live namespaces. All direct rings use
    /// the same completion mode.
    ring_polled: Option<bool>,
    #[cfg(test)]
    next_resolve_fault: Option<std::io::ErrorKind>,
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
            ring_polled: None,
            #[cfg(test)]
            next_resolve_fault: None,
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

    fn synthetic_pin(client: &Client) -> bool {
        #[cfg(test)]
        {
            client.synthetic_permanent_pin
        }
        #[cfg(not(test))]
        {
            let _ = client;
            false
        }
    }

    fn ensure_authority(&self, epoch: u64) -> u64 {
        if self.authority() == 0 {
            let _ = self
                .authority
                .compare_exchange(0, epoch, Ordering::AcqRel, Ordering::Acquire);
        }
        self.authority()
    }

    /// Answer the next resolve with an error of `kind`.
    #[cfg(test)]
    pub(crate) fn fail_next_resolve_for_test(&mut self, kind: std::io::ErrorKind) {
        self.next_resolve_fault = Some(kind);
    }

    /// Mark every cached grant's controller lost for the next direct read
    /// test, without retiring the grant yet. The failed read's rescue path
    /// must evict the lease and reopen through a fresh controller.
    #[cfg(test)]
    pub(crate) fn force_controller_lost_for_test(&mut self) {
        for grant in &mut self.grants {
            grant.controller_lost = Some(true);
            if let Some(lease) = &grant.lease {
                lease.force_controller_lost(true);
            }
        }
    }

    pub(crate) fn release_pins(&mut self, client: &mut Client) -> Result<(), TcpError> {
        self.owner_pins.release_unreferenced(client)
    }

    fn fail_grant(&mut self, index: usize) {
        self.grants[index].broken = true;
    }

    /// Retire every slot attached under a pin session that was lost: the
    /// owner released its pin, so the next read pins and opens it again.
    fn retire_after_lost_pins(&mut self, client: &mut Client) {
        let lost = self.owner_pins.lost_sessions();
        if lost == self.lost_pins {
            return;
        }
        self.lost_pins = lost;
        let mut ids = Vec::with_capacity(self.grants.len());
        for grant in &mut self.grants {
            grant.broken = true;
            ids.push(grant.id);
        }
        for id in ids {
            self.retire_direct_grant_slots(id);
        }
        self.retire_broken(client);
        if self.finish_pending_retire() {
            let _ = self.release_pins(client);
        }
    }

    /// `OwnerPins::lost_sessions` that the attached slots are current with.
    pub(crate) fn lost_pins(&self) -> u64 {
        self.lost_pins
    }

    fn retire_broken(&mut self, client: &mut Client) {
        for index in (0..self.grants.len()).rev() {
            if self.grants[index].broken && self.grants[index].outstanding() == 0 {
                let _ = self.retire(client, index);
            }
        }
    }

    /// Whether this grant holds no I/O, so it can be retired or made room for.
    /// Whether any direct reader holds or is retiring a file slot of this
    /// grant. A grant with an active direct read cannot be retired or evicted.
    fn direct_grant_busy(&self, index: usize) -> bool {
        let Some(grant) = self.grants.get(index) else {
            return true;
        };
        self.files.iter().any(|((grant_id, _), slot)| {
            *grant_id == grant.id && (slot.active() > 0 || slot.is_retiring())
        })
    }

    /// Whether a cached grant can be evicted for capacity: no legacy request
    /// outstanding and no active direct file slot. A broken idle grant is a
    /// preferred eviction candidate.
    fn grant_evictable(&self, index: usize) -> bool {
        let Some(grant) = self.grants.get(index) else {
            return false;
        };
        grant.outstanding() == 0 && !self.direct_grant_busy(index)
    }

    fn grant_idle(&self, index: usize) -> bool {
        let grant = &self.grants[index];
        grant.outstanding() == 0 && !self.direct_grant_busy(index)
    }

    fn retire(&mut self, client: &mut Client, index: usize) -> Result<(), TcpError> {
        if !self.grant_idle(index) {
            return Err(TcpError::new("live read grant has I/O in flight"));
        }
        let grant = self.grants.remove(index);
        self.release_grant_pin_refs(&grant);
        drop(grant);
        self.rebuild_grant_lookup();
        self.release_pending(client)
    }
    fn release_pending(&mut self, client: &mut Client) -> Result<(), TcpError> {
        self.owner_pins.flush_unreleased(client);
        Ok(())
    }

    /// Release the shared pin references for every namespace slot attached to
    /// a grant, removing direct file slots first. Called before a grant is
    /// dropped or its slots are cleared.
    fn release_grant_pin_refs(&mut self, grant: &Grant) {
        let scope = &grant.scope;
        for slot_index in 0..scope.slots.len() {
            let file_slot = self.files.remove(&(grant.id, slot_index));
            let attached =
                file_slot.is_some() || scope.slots.get(slot_index).is_some_and(Option::is_some);
            if !attached {
                continue;
            }
            let Some((generation, file)) = scope.slot_identity(slot_index) else {
                continue;
            };
            if let Some(file_slot) = file_slot {
                if file_slot.begin_retire() {
                    self.owner_pins.detach(file_slot.pin_key());
                } else {
                    self.pending_retire.push(file_slot);
                }
            } else {
                self.owner_pins
                    .detach((grant.authority, scope.partition, generation, file));
            }
        }
    }

    /// Ensure the owner-wide shared pin exists for `generation`'s WAL
    /// `file`. A hit updates its LRU stamp with no owner exchange; a miss
    /// resolves one token through the owner pin set.
    ///
    /// Safety invariant: a shared pin entry is evicted only with zero lane
    /// slot references, so no read can be admitted against a released pin.
    #[allow(
        clippy::too_many_arguments,
        reason = "the shared pin lookup carries the owner, file identity and request deadline"
    )]
    fn ensure_pin(
        &mut self,
        client: &mut Client,
        authority: u64,
        partition: u32,
        address: crate::distributed::types::PhysicalValueAddress,
        generation: u64,
        file: u64,
        deadline: Instant,
    ) -> Result<PinReady, TcpError> {
        let key = (authority, partition, generation, file);
        match self.owner_pins.resolve(
            client, authority, partition, generation, file, address, deadline,
        )? {
            PinAcquire::Ready { location, lease } => Ok(PinReady::Ready { location, lease }),
            PinAcquire::Wait => {
                if Instant::now() >= deadline {
                    return Err(TcpError::with_kind(
                        std::io::ErrorKind::TimedOut,
                        "live owner pin set is full at the read deadline",
                    ));
                }
                // The caller cannot process a release command while blocked
                // in admission: release the least-recently used idle slot
                // locally first. A local release consumes the current episode
                // so the next loop pass does not detach a second slot.
                if self.release_one_idle_slot(Some(key)) {
                    let _ = self.owner_pins.take_release_request();
                }
                Ok(PinReady::Wait)
            }
        }
    }

    fn acquire_synthetic_pin(&self, key: PinKey, location: PinLocation) -> PinReady {
        let lease = self.owner_pins.acquire_synthetic(key, location.clone());
        PinReady::Ready { location, lease }
    }

    /// Detach exactly one idle namespace slot, leaving its grant and the other
    /// slots intact. This is the lane-local half of owner pin-set fullness: a
    /// full set wakes every lane to release one slot with zero in-flight
    /// operations, never retiring a whole subsystem grant. A file read since
    /// the last pass is passed over once (second chance).
    pub(crate) fn release_one_idle_slot(&mut self, keep: Option<PinKey>) -> bool {
        // The first pass clears the flags it passes over. The second takes any
        // idle slot, so files that are all in use cannot block a new one.
        let Some((index, slot_index)) = self
            .idle_slot(keep, true)
            .or_else(|| self.idle_slot(keep, false))
        else {
            return false;
        };
        let grant = &self.grants[index];
        let grant_id = grant.id;
        let Some((generation, file)) = grant.scope.slot_identity(slot_index) else {
            return false;
        };
        let key = (grant.authority, grant.scope.partition, generation, file);
        self.release_hand = Some((grant_id, slot_index));
        if let Some(file_slot) = self.files.remove(&(grant_id, slot_index)) {
            if file_slot.begin_retire() {
                self.owner_pins.detach(key)
            } else {
                self.pending_retire.push(file_slot);
                false
            }
        } else {
            self.owner_pins.detach(key)
        }
    }

    /// The first attached slot after `release_hand`, once around, with no read
    /// in flight and other than `keep`. With `spare_used`, a file read since an
    /// earlier pass is passed over and its flag cleared.
    fn idle_slot(&self, keep: Option<PinKey>, spare_used: bool) -> Option<(usize, usize)> {
        let grants = self.grants.len();
        if grants == 0 {
            return None;
        }
        let (first, from) = self
            .release_hand
            .and_then(|(id, slot)| {
                let index = self.grants.iter().position(|grant| grant.id == id)?;
                Some((index, slot + 1))
            })
            .unwrap_or((0, 0));
        // The grant of the hand is searched twice: after it first, up to it last.
        for step in 0..=grants {
            let index = (first + step) % grants;
            let grant = &self.grants[index];
            if grant.outstanding() != 0 {
                continue;
            }
            let slots = grant.scope.slots.len();
            let range = if step == 0 {
                from.min(slots)..slots
            } else if step == grants {
                0..from.min(slots)
            } else {
                0..slots
            };
            for slot_index in range {
                if !self.slot_attached(index, slot_index) {
                    continue;
                }
                let file_slot = self.files.get(&(grant.id, slot_index));
                if file_slot.is_some_and(|slot| slot.active() > 0 || slot.is_retiring()) {
                    continue;
                }
                let Some((generation, file)) = grant.scope.slot_identity(slot_index) else {
                    continue;
                };
                if keep == Some((grant.authority, grant.scope.partition, generation, file)) {
                    continue;
                }
                // Relaxed: see `FileSlot::try_acquire`.
                if spare_used
                    && file_slot.is_some_and(|slot| slot.used.swap(false, Ordering::Relaxed))
                {
                    continue;
                }
                return Some((index, slot_index));
            }
        }
        None
    }

    /// Retire the direct file slots of one generation's victim WAL files.
    /// Returns true when every victim slot is gone from the grant cache and no
    /// unrepired pin reference remains; a deferred slot stays in
    /// `pending_retire` and its last reader (or the reaper) sends the retire
    /// notice. The control actor never blocks for an active reader here.
    pub(crate) fn evict_direct_retirement(
        &mut self,
        client: &mut Client,
        generation: u64,
        files: &WalFileOffsets,
    ) -> Result<bool, TcpError> {
        self.sync_client_session(client);
        let file_bytes = client.expected.wal_file_bytes;
        let victims: Vec<u64> = files
            .as_slice()
            .iter()
            .map(|offset| offset / file_bytes)
            .collect();
        let mut deferred = false;
        let mut matched = Vec::<(u64, usize, u64, u64)>::new();
        for (index, grant) in self.grants.iter().enumerate() {
            for slot_index in 0..grant.scope.slots.len() {
                let Some(file_slot) = self.direct_file_at(index, slot_index) else {
                    continue;
                };
                let Some((slot_generation, slot_file)) = grant.scope.slot_identity(slot_index)
                else {
                    continue;
                };
                if slot_generation == generation && victims.contains(&slot_file) {
                    matched.push((grant.id, slot_index, slot_generation, slot_file));
                    let _ = file_slot;
                }
            }
        }
        for (grant_id, slot_index, _, _) in matched {
            let Some(file_slot) = self.files.remove(&(grant_id, slot_index)) else {
                continue;
            };
            if file_slot.begin_retire() {
                self.owner_pins.detach(file_slot.pin_key());
            } else {
                self.pending_retire.push(file_slot);
                deferred = true;
            }
        }
        let pins_released = self.owner_pins.release_retired_files(
            client,
            generation,
            file_bytes,
            files.as_slice(),
        )?;
        self.release_pending(client)?;
        Ok(!deferred && pins_released)
    }

    /// Complete pending retirements whose last active reader has released.
    /// Returns whether any pin was released (the caller publishes/wakes).
    pub(crate) fn finish_pending_retire(&mut self) -> bool {
        let mut released = false;
        let mut keep = Vec::new();
        for file_slot in self.pending_retire.drain(..) {
            if file_slot.begin_retire() {
                self.owner_pins.detach(file_slot.pin_key());
                released = true;
            } else {
                keep.push(file_slot);
            }
        }
        self.pending_retire = keep;
        released
    }

    pub(crate) fn has_pending_retire(&self) -> bool {
        !self.pending_retire.is_empty()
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

    /// The cached `(grant index, slot index)` of a member while its grant is
    /// still the same usable grant and its namespace slot is still attached.
    fn open_grant(
        &mut self,
        client: &mut Client,
        epoch: u64,
        state: &mut InFlightRequest,
        position: usize,
        connect_timeout: Duration,
    ) -> Result<Opened, TcpError> {
        let authority = self.ensure_authority(epoch);
        // A member whose address names the generation the write core currently
        // serves is read through the permanent per-owner export; every other
        // generation resolves its pinned subsystem. Selection is by the
        // address and the current authority, never the batch epoch nor a lane
        // epoch fixed when the read service was built.
        if client.live_config.is_some() && state.positions[position].segment_generation == authority
        {
            return self.open_permanent(client, authority, state, position, connect_timeout);
        }
        let address = state.positions[position];
        let files = FILES_PER_SUBSYSTEM;
        let file_bytes = client.expected.wal_file_bytes;
        let file = address.offset / file_bytes;
        let generation = address.segment_generation;
        let partition = address.partition;
        let archive_binding = if client.live_config.is_some() {
            let archive = client
                .live_archive(authority)
                .ok_or_else(|| TcpError::new("live archive snapshot is not open"))?;
            Some(archive.resolve(generation, file).ok_or_else(|| {
                TcpError::with_kind(
                    std::io::ErrorKind::NotFound,
                    "live WAL file is not in the archive snapshot",
                )
            })?)
        } else {
            None
        };
        let archive_slots = archive_binding.as_ref().map(|binding| {
            client
                .live_archive(authority)
                .map(|archive| archive.slot_map(binding.shard))
                .unwrap_or_default()
        });
        let grant_generation = if archive_binding.is_some() {
            ARCHIVE_GENERATION
        } else {
            generation
        };
        let subsystem = archive_binding
            .as_ref()
            .map_or(file / files, |binding| u64::from(binding.shard));
        let name = if let Some(binding) = &archive_binding {
            crate::distributed::nvmeof::live_storage::WalExportName {
                subsystem: u64::from(binding.shard),
                subsystem_id: [0; 16],
                nqn: binding.nqn.clone(),
                nsid: binding.nsid,
                uuid: binding.uuid,
            }
        } else {
            wal_export_name(
                files,
                client.expected.inventory.database,
                client.expected.partition,
                generation,
                file,
            )
        };
        // An older generation's files share the subsystem of their
        // `(generation, partition, subsystem)`; attach a new namespace to the
        // cached grant instead of opening a second grant for the same NQN.
        // `ensure_pin` may retire an idle grant to make room for the pin, so
        // the grant is looked up again after the pin is held and the slot is
        // attached only if that grant survived.
        if let Some(index) = self.find_grant_key(grant_generation, partition, subsystem) {
            if self.has_grant_slot(index, generation, file) {
                return Ok(Opened::Grant(index));
            }
            let key = (authority, partition, generation, file);
            let ready = if Self::synthetic_pin(client) {
                self.acquire_synthetic_pin(
                    key,
                    PinLocation {
                        bytes: file_bytes,
                        block_size: 4096,
                        address: String::new(),
                        service: 0,
                        transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
                        #[cfg(any(test, feature = "test-utils"))]
                        path: None,
                    },
                )
            } else {
                self.ensure_pin(
                    client,
                    authority,
                    partition,
                    address,
                    generation,
                    file,
                    state.deadline,
                )?
            };
            let (location, mut lease) = match ready {
                PinReady::Ready { location, lease } => (location, lease),
                PinReady::Wait => {
                    state.waiting_pins = true;
                    return Ok(Opened::Retry);
                }
            };
            #[cfg(not(any(test, feature = "test-utils")))]
            let _ = &location;
            let since = *state.connect_since.get_or_insert_with(Instant::now);
            let deadline = connect_budget(state.deadline, since, connect_timeout);
            if let Some(index) = self.find_grant_key(grant_generation, partition, subsystem) {
                if self.has_grant_slot(index, generation, file) {
                    return Ok(Opened::Grant(index));
                }
                #[cfg(any(test, feature = "test-utils"))]
                if client.live_write_local_fixture
                    && let Some(path) = location.path.clone()
                    && let Some(pool) = client.live_pool.as_ref()
                {
                    pool.register_local_namespace(&name.nqn, name.nsid, path)
                        .map_err(TcpError::component)?;
                }
                match self.attach_grant_namespace(client, index, &name, generation, file, deadline)
                {
                    Ok(()) => {
                        lease.disarm();
                        if let Some(counters) = &client.live_counters {
                            counters.record_grant_miss();
                        }
                        state.connect_since = None;
                        return Ok(Opened::Grant(index));
                    }
                    Err(error) => {
                        if error.kind() == std::io::ErrorKind::ConnectionAborted {
                            if let Some(pool) = client.live_pool.as_ref() {
                                let teardown = super::controller_teardown_deadline(
                                    client
                                        .live_config
                                        .as_ref()
                                        .map_or(0, |config| config.connect_timeout_ms),
                                );
                                let _ = pool.evict_lost(&name.nqn, teardown);
                            }
                            let grant = &mut self.grants[index];
                            grant.broken = true;
                        } else if error.kind() != std::io::ErrorKind::TimedOut {
                            self.fail_grant(index);
                        }
                        let _ = self.release_pending(client);
                        return Err(error);
                    }
                }
            }
            // The grant was retired while its pin was being ensured: the lease
            // drops and the fresh grant path below re-resolves the same hit.
        }
        if self.grants.len() >= self.grant_capacity {
            let victim = lru_victim((0..self.grants.len()).map(|index| {
                (
                    index,
                    self.grant_evictable(index),
                    self.grants[index].last_used,
                )
            }));
            let Some(victim) = victim else {
                return Ok(Opened::NoCapacity);
            };
            self.retire(client, victim)?;
            if let Some(counters) = &client.live_counters {
                counters.record_grant_eviction();
            }
        }
        if let Some(counters) = &client.live_counters {
            counters.record_grant_miss();
            counters.record_metadata_request();
        }
        if let Some(trace) = &state.trace {
            trace.event("live_resolve_started");
        }
        let (location, mut lease) = if Self::synthetic_pin(client) {
            match self.acquire_synthetic_pin(
                (authority, partition, generation, file),
                PinLocation {
                    bytes: file_bytes,
                    block_size: 4096,
                    address: String::new(),
                    service: 0,
                    transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
                    #[cfg(any(test, feature = "test-utils"))]
                    path: None,
                },
            ) {
                PinReady::Ready { location, lease } => (location, lease),
                PinReady::Wait => {
                    state.waiting_pins = true;
                    return Ok(Opened::Retry);
                }
            }
        } else {
            match self.ensure_pin(
                client,
                authority,
                partition,
                address,
                generation,
                file,
                state.deadline,
            )? {
                PinReady::Ready { location, lease } => (location, lease),
                PinReady::Wait => {
                    state.waiting_pins = true;
                    return Ok(Opened::Retry);
                }
            }
        };
        #[cfg(any(test, feature = "test-utils"))]
        let fixture_path = client
            .live_write_local_fixture
            .then(|| location.path.clone())
            .flatten();
        let since = *state.connect_since.get_or_insert_with(Instant::now);
        let connect_deadline = connect_budget(state.deadline, since, connect_timeout);
        let id = self.next_grant;
        let (geometry, address, service, transport) = if let Some(binding) = &archive_binding {
            (
                binding.geometry,
                binding.address.clone(),
                binding.service,
                binding.transport,
            )
        } else {
            let geometry = match &client.live_config {
                Some(config) => config.queue_geometry,
                None => {
                    return Err(TcpError::new("live controller pool unavailable"));
                }
            };
            (
                geometry,
                location.address.clone(),
                location.service,
                location.transport,
            )
        };
        let bytes = archive_binding
            .as_ref()
            .map_or(location.bytes, |binding| binding.bytes);
        let target = LiveConnectTarget {
            nqn: name.nqn.clone(),
            uuid: name.uuid,
            nsid: name.nsid,
            bytes,
            block_size: location.block_size,
            address,
            service,
            transport,
            geometry,
        };
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(path) = fixture_path
            && let Some(pool) = client.live_pool.as_ref()
        {
            pool.register_local_namespace(&target.nqn, target.nsid, path)
                .map_err(TcpError::component)?;
        }
        let scope = GrantScope {
            generation: grant_generation,
            partition,
            subsystem,
            files_per_subsystem: files,
            file_bytes,
            slots: vec![None; files as usize],
            archive_slots: archive_slots.clone(),
        };
        match self.connect_scope(
            client,
            authority,
            target,
            scope,
            id,
            LiveNamespaceAccess::ReadShared,
            connect_deadline,
            true,
            true,
        ) {
            Ok(mut grant) => {
                lease.disarm();
                self.next_grant += 1;
                self.clock += 1;
                grant.last_used = self.clock;
                state.connect_since = None;
                let index = self.push_grant(grant);
                Ok(Opened::Grant(index))
            }
            Err(error) => {
                // The armed lease drops here; the shared pin stays cached for
                // the next attempt instead of resolving a fresh one.
                match error {
                    ConnectError::PoolFull(_) if Instant::now() < connect_deadline => {
                        // Wait on the pool capacity wake, not a retry timer.
                        state.waiting_pool = true;
                        Ok(Opened::Retry)
                    }
                    ConnectError::PoolFull(error) => Err(pool_deadline(error)),
                    // The pool's RDMA resource bound is a capacity condition:
                    // the read fails with its kind.
                    ConnectError::BudgetExhausted(error) => {
                        Err(TcpError::with_kind(error.kind(), error.to_string()))
                    }
                    ConnectError::Failed(error) => Err(error),
                }
            }
        }
    }

    /// Resolve one position to an attached direct file slot, opening or
    /// pinning its grant when needed. `Ok(None)` means the open needs a pin or
    /// pool wake before it can make progress.
    pub(crate) fn resolve_direct(
        &mut self,
        client: &mut Client,
        epoch: u64,
        position: PhysicalValueAddress,
        deadline: Instant,
        connect_timeout: Duration,
    ) -> Result<Option<Arc<FileSlot>>, TcpError> {
        // A broken control session answers every request with an error until
        // it is replaced; do that before the first one of this resolve.
        client.replace_read_session(deadline)?;
        self.sync_client_session(client);
        self.owner_pins.ensure_session(deadline)?;
        self.retire_after_lost_pins(client);
        #[cfg(test)]
        if let Some(kind) = self.next_resolve_fault.take() {
            return Err(TcpError::with_kind(
                kind,
                "test: the owner refused the grant",
            ));
        }
        if let Some(slot) = self.direct_file(&position) {
            return Ok(Some(slot));
        }
        let mut state = InFlightRequest::new_single(position, deadline);
        match self.open_grant(client, epoch, &mut state, 0, connect_timeout)? {
            Opened::Grant(_index) => self.direct_file(&position).map(Some).ok_or_else(|| {
                TcpError::with_kind(
                    std::io::ErrorKind::NotFound,
                    "live namespace slot was not attached",
                )
            }),
            Opened::Retry => Ok(None),
            Opened::NoCapacity => Err(TcpError::with_kind(
                std::io::ErrorKind::WouldBlock,
                "live read grant capacity full",
            )),
        }
    }

    /// Retire what a failed read used, so that the next read opens it again.
    /// Nothing records the failure. A device error on a live controller
    /// retires the failed files alone and drops their cached handles. With
    /// `lost`, the controller is evicted and every grant on it is retired, so
    /// that the next grant reconnects. The caller has already released its
    /// active references; a slot with a concurrent reader stays in
    /// `pending_retire` until its last release notifies the control actor.
    pub(crate) fn retire_failed_files(
        &mut self,
        client: &mut Client,
        files: &[Arc<FileSlot>],
        lost: bool,
    ) -> Result<(), TcpError> {
        self.sync_client_session(client);
        if !lost {
            for file_slot in files {
                self.retire_file_slot(file_slot);
            }
            if self.finish_pending_retire() {
                let _ = self.release_pins(client);
            }
            return Ok(());
        }
        let mut target_grant_ids = Vec::<u64>::new();
        let mut target_leases = Vec::<Arc<LiveControllerLease>>::new();
        for file_slot in files {
            let Some(grant_id) = self.files.iter().find_map(|((grant_id, _), slot)| {
                Arc::ptr_eq(slot, file_slot).then_some(*grant_id)
            }) else {
                continue;
            };
            let Some(grant) = self.grants.iter().find(|grant| grant.id == grant_id) else {
                continue;
            };
            if !target_grant_ids.contains(&grant_id) {
                target_grant_ids.push(grant_id);
            }
            if let Some(lease) = grant.lease.clone()
                && !target_leases.iter().any(|known| Arc::ptr_eq(known, &lease))
            {
                target_leases.push(lease);
            }
        }
        for lease in &target_leases {
            if let Some(pool) = client.live_pool.as_ref() {
                let teardown = super::controller_teardown_deadline(self.connect_timeout_ms);
                if let Err(error) = pool.evict_lost(&lease.binding().nqn, teardown) {
                    return Err(TcpError::with_kind(
                        error.kind(),
                        format!("live read cannot evict the lost controller: {error}"),
                    ));
                }
            }
        }
        if !target_leases.is_empty()
            && let Some(counters) = self.read_counters.as_ref()
        {
            counters.record_read_controller_resume();
        }
        let mut ids = Vec::new();
        for grant in &mut self.grants {
            let shares_lease = grant.lease.as_ref().is_some_and(|lease| {
                target_leases
                    .iter()
                    .any(|target| Arc::ptr_eq(lease, target))
            });
            if shares_lease || target_grant_ids.contains(&grant.id) {
                grant.broken = true;
                ids.push(grant.id);
            }
        }
        for ((grant_id, _), slot) in &self.files {
            if ids.contains(grant_id)
                || slot.lease().is_some_and(|lease| {
                    target_leases
                        .iter()
                        .any(|target| Arc::ptr_eq(lease, target))
                })
            {
                slot.mark_controller_lost();
            }
        }
        for grant_id in ids {
            self.retire_direct_grant_slots(grant_id);
        }
        self.retire_broken(client);
        if self.finish_pending_retire() {
            let _ = self.release_pins(client);
        }
        Ok(())
    }

    /// Retire one attached slot and forget its open namespace handle, so that
    /// the next read of the file opens a new one.
    fn retire_file_slot(&mut self, failed: &Arc<FileSlot>) {
        let Some(key) = self
            .files
            .iter()
            .find_map(|(key, slot)| Arc::ptr_eq(slot, failed).then_some(*key))
        else {
            return;
        };
        let Some(file_slot) = self.files.remove(&key) else {
            return;
        };
        if let Some(lease) = file_slot.lease() {
            lease.forget_namespace(&file_slot.namespace);
        }
        if file_slot.begin_retire() {
            self.owner_pins.detach(file_slot.pin_key());
        } else {
            self.pending_retire.push(file_slot);
        }
    }

    /// Start retirement of every direct file slot of one grant and wake a
    /// retirement waiter once a deferred slot may have released.
    fn retire_direct_grant_slots(&mut self, grant_id: u64) {
        let Some(index) = self.grants.iter().position(|grant| grant.id == grant_id) else {
            return;
        };
        let slot_count = self.grants[index].scope.slots.len();
        for slot_index in 0..slot_count {
            if let Some(file_slot) = self.files.remove(&(grant_id, slot_index)) {
                if file_slot.begin_retire() {
                    self.owner_pins.detach(file_slot.pin_key());
                } else {
                    self.pending_retire.push(file_slot);
                }
            }
        }
    }

    /// Close every control-cache grant and release its owner pins. Used when
    /// the read service pauses for a controller switch or stops.
    pub(crate) fn shutdown_control(&mut self, client: &mut Client) -> Result<(), TcpError> {
        let mut index = 0;
        while index < self.grants.len() {
            if self.grant_idle(index) {
                self.retire(client, index)?;
            } else {
                index += 1;
            }
        }
        let pending = std::mem::take(&mut self.pending_retire);
        let mut remain = Vec::new();
        for slot in pending {
            if slot.begin_retire() {
                self.owner_pins.detach(slot.pin_key());
            } else {
                remain.push(slot);
            }
        }
        self.pending_retire = remain;
        self.release_pins(client)?;
        if self.pending_retire.is_empty() {
            Ok(())
        } else {
            Err(TcpError::new(
                "live read pending retire still has active readers",
            ))
        }
    }

    /// Attach one resolved namespace handle to a cached grant and create its
    /// direct file slot. The lane path also attaches the handle to its shared
    /// ring; the owner control cache has no ring and skips that step.
    fn attach_handle_to_grant(
        &mut self,
        index: usize,
        handle: Arc<LiveNamespace>,
        generation: u64,
        file: u64,
    ) -> Result<(), TcpError> {
        let grant = self
            .grants
            .get(index)
            .ok_or_else(|| TcpError::new("live grant missing"))?;
        let slot_index = grant
            .scope
            .slot_index(generation, file)
            .ok_or_else(|| TcpError::new("live namespace slot mapping missing"))?;
        let key = (grant.authority, grant.scope.partition, generation, file);
        let grant_id = grant.id;
        let file_slot = Arc::new(FileSlot::new(handle, key, self.grants[index].lease.clone()));
        self.files.insert((grant_id, slot_index), file_slot);
        Ok(())
    }

    /// Attach one WAL namespace of an already cached subsystem grant. The
    /// caller has already pinned the file (`ensure_pin`), so the grant may
    /// serve reads of this namespace without exposing the file to retirement.
    fn attach_grant_namespace(
        &mut self,
        client: &Client,
        index: usize,
        name: &crate::distributed::nvmeof::live_storage::WalExportName,
        generation: u64,
        file: u64,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        let lease = self.grants[index]
            .lease
            .clone()
            .ok_or_else(|| TcpError::new("live controller lease unavailable"))?;
        let _setup = LiveReadTiming::start(&client.live_counters, LiveTimingStage::NamespaceSetup);
        let (handle, _) = lease
            .namespace(
                name.nsid,
                name.uuid,
                LiveNamespaceAccess::ReadShared,
                deadline,
            )
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::TimedOut {
                    TcpError::with_kind(error.kind(), error.to_string())
                } else {
                    super::namespace_open_error(error)
                }
            })?;
        self.attach_handle_to_grant(index, handle, generation, file)
    }

    fn open_permanent(
        &mut self,
        client: &mut Client,
        authority: u64,
        state: &mut InFlightRequest,
        position: usize,
        connect_timeout: Duration,
    ) -> Result<Opened, TcpError> {
        let address = state.positions[position];
        let file_bytes = client.expected.wal_file_bytes;
        let file = address.offset / file_bytes;
        let files = FILES_PER_SUBSYSTEM;
        let covered = client
            .live_exports
            .as_ref()
            .is_some_and(|(current, _, count)| *current == authority && file < *count);
        // A failed answer is not cached: the next read asks the owner again.
        if !covered {
            client.open_live_exports(authority)?;
        }
        let (live_address, service, transport, exported, geometry) = {
            let (_, info, count) = client
                .live_exports
                .as_ref()
                .ok_or_else(|| TcpError::new("live exports unavailable"))?;
            let config = client
                .live_config
                .as_ref()
                .ok_or_else(|| TcpError::new("live NVMe is not configured"))?;
            (
                info.address.clone(),
                info.service,
                info.transport,
                *count,
                config.queue_geometry,
            )
        };
        if file >= exported {
            return Err(TcpError::new("live WAL file is not exported"));
        }
        let name = wal_export_name(
            files,
            client.expected.inventory.database,
            client.expected.partition,
            authority,
            file,
        );
        let since = *state.connect_since.get_or_insert_with(Instant::now);
        let deadline = connect_budget(state.deadline, since, connect_timeout);
        let partition = client.expected.partition;
        let pin_key = (authority, partition, address.segment_generation, file);
        // A grant's lease can be verified dead after the write path evicted it:
        // never attach a member to that controller. Mark it lost (not a
        // subsystem failure) and fall through to a fresh connect below.
        let session = client.read_session();
        let mut reusable = self.grants.iter().position(|grant| {
            !grant.broken
                && grant.authority == authority
                && grant.session == session
                && grant.scope.covers(&state.positions[position])
        });
        if let Some(index) = reusable {
            let lease = self.grants[index].lease.clone();
            let dead = grant_controller_lost(&self.grants[index]);
            if dead {
                // Retire the dead controller before the connect below: without
                // this, `pool.acquire_shared` returns the same cached dead
                // lease and the fresh grant cannot resolve its namespace.
                if let (Some(pool), Some(lease)) = (client.live_pool.as_ref(), lease.as_ref()) {
                    let teardown = super::controller_teardown_deadline(
                        u64::try_from(connect_timeout.as_millis()).unwrap_or(u64::MAX),
                    );
                    let _ = pool.evict_lost(&lease.binding().nqn, teardown);
                }
                self.grants[index].broken = true;
                reusable = None;
            }
        }
        if let Some(index) = reusable
            && self.has_grant_slot(index, authority, file)
        {
            return Ok(Opened::Grant(index));
        }
        // Pin the file before any member of it can be admitted. The atomic
        // resolve lease carries this call's namespace-slot reference.
        let ready = if Self::synthetic_pin(client) {
            self.acquire_synthetic_pin(
                pin_key,
                PinLocation {
                    bytes: file_bytes,
                    block_size: 4096,
                    address: String::new(),
                    service: 0,
                    transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
                    #[cfg(any(test, feature = "test-utils"))]
                    path: None,
                },
            )
        } else {
            self.ensure_pin(
                client,
                authority,
                partition,
                address,
                address.segment_generation,
                file,
                state.deadline,
            )?
        };
        let mut lease = match ready {
            PinReady::Ready { lease, .. } => lease,
            PinReady::Wait => {
                state.waiting_pins = true;
                return Ok(Opened::Retry);
            }
        };
        if let Some(index) = reusable {
            if self.has_grant_slot(index, authority, file) {
                return Ok(Opened::Grant(index));
            }
            let _setup =
                LiveReadTiming::start(&client.live_counters, LiveTimingStage::NamespaceSetup);
            let result = (|| {
                let lease = self.grants[index]
                    .lease
                    .clone()
                    .ok_or_else(|| TcpError::new("live controller lease unavailable"))?;
                let (handle, _) = lease
                    .namespace(
                        name.nsid,
                        name.uuid,
                        LiveNamespaceAccess::ReadShared,
                        deadline,
                    )
                    .map_err(|error| {
                        if error.kind() == std::io::ErrorKind::TimedOut {
                            TcpError::with_kind(error.kind(), error.to_string())
                        } else {
                            super::namespace_open_error(error)
                        }
                    })?;
                self.attach_handle_to_grant(index, handle, authority, file)?;
                Ok::<(), TcpError>(())
            })();
            if let Err(error) = result {
                // The armed lease drops on return. A namespace setup that hit
                // its deadline is transient: the grant keeps its other
                // namespaces, so a retry may attach again.
                if error.kind() == std::io::ErrorKind::ConnectionAborted {
                    // The pinned controller is verifiably gone. Retire it and
                    // stop using the grant: the request retries and the next
                    // admission reconnects.
                    if let Some(pool) = client.live_pool.as_ref() {
                        let teardown = super::controller_teardown_deadline(
                            client
                                .live_config
                                .as_ref()
                                .map_or(0, |config| config.connect_timeout_ms),
                        );
                        let _ = pool.evict_lost(&name.nqn, teardown);
                    }
                    let grant = &mut self.grants[index];
                    grant.broken = true;
                } else if error.kind() != std::io::ErrorKind::TimedOut {
                    self.fail_grant(index);
                }
                let _ = self.release_pending(client);
                return Err(error);
            }
            lease.disarm();
            if let Some(counters) = &client.live_counters {
                counters.record_grant_miss();
            }
            state.connect_since = None;
            return Ok(Opened::Grant(index));
        }
        // The member is pinned above, before this grant connects: the permanent
        // export is a transport optimization, never an unpinned read.
        let target = LiveConnectTarget {
            nqn: name.nqn,
            uuid: name.uuid,
            nsid: name.nsid,
            bytes: file_bytes,
            block_size: 4096,
            address: live_address,
            service,
            transport,
            geometry,
        };
        if self.grants.len() >= self.grant_capacity {
            let victim = lru_victim((0..self.grants.len()).map(|index| {
                (
                    index,
                    self.grant_evictable(index),
                    self.grants[index].last_used,
                )
            }));
            let Some(victim) = victim else {
                return Ok(Opened::NoCapacity);
            };
            self.retire(client, victim)?;
            if let Some(counters) = &client.live_counters {
                counters.record_grant_eviction();
            }
        }
        let scope = GrantScope {
            // Entering this path means the member's address names the
            // generation the write core currently serves.
            generation: authority,
            partition: client.expected.partition,
            subsystem: name.subsystem,
            files_per_subsystem: files,
            file_bytes,
            slots: vec![None; files as usize],
            archive_slots: None,
        };
        match self.connect_scope(
            client,
            authority,
            target,
            scope,
            self.next_grant,
            LiveNamespaceAccess::ReadShared,
            deadline,
            true,
            true,
        ) {
            Ok(mut grant) => {
                lease.disarm();
                self.next_grant += 1;
                self.clock += 1;
                grant.last_used = self.clock;
                state.connect_since = None;
                if let Some(counters) = &client.live_counters {
                    counters.record_grant_miss();
                }
                let index = self.push_grant(grant);
                Ok(Opened::Grant(index))
            }
            Err(error) => {
                // The armed lease drops on return; the shared pin stays cached
                // for a later attempt.
                match error {
                    ConnectError::PoolFull(_) if Instant::now() < deadline => {
                        state.waiting_pool = true;
                        Ok(Opened::Retry)
                    }
                    // The connect budget is spent with the pool still full: a
                    // deadline, not a broken subsystem.
                    ConnectError::PoolFull(error) => Err(pool_deadline(error)),
                    // The pool's RDMA resource bound is a capacity condition:
                    // the read fails with its kind.
                    ConnectError::BudgetExhausted(error) => {
                        Err(TcpError::with_kind(error.kind(), error.to_string()))
                    }
                    ConnectError::Failed(error) => Err(error),
                }
            }
        }
    }

    /// Warm connected grant skeletons for the current generation's exported
    /// WAL files: controller and namespace are opened, but no slot is marked
    /// ready until a real member pins its file, so no read can run unpinned.
    /// Called only at lane start, off the read admission path.
    pub(crate) fn prefetch_current_grants(
        &mut self,
        client: &mut Client,
        authority: u64,
        // Of each controller connect and each namespace: the whole prefetch
        // grows with the files.
        timeout: Duration,
    ) {
        let Some((_, info, count)) = client.live_exports.as_ref() else {
            return;
        };
        let info = info.clone();
        let count = *count;
        let files = FILES_PER_SUBSYSTEM;
        let file_bytes = client.expected.wal_file_bytes;
        let partition = client.expected.partition;
        let database = client.expected.inventory.database;
        let geometry = match client.live_config.as_ref() {
            Some(config) => config.queue_geometry,
            None => return,
        };
        for file in 0..count {
            let subsystem = file / files;
            if let Some(index) = self.find_grant_key(authority, partition, subsystem) {
                // Pre-open every exported namespace of the current generation
                // in the cached lease, not only the first namespace that
                // connected the controller.
                let Some(lease) = self.grants[index].lease.clone() else {
                    continue;
                };
                let name = wal_export_name(files, database, partition, authority, file);
                let _ = lease.namespace(
                    name.nsid,
                    name.uuid,
                    LiveNamespaceAccess::ReadShared,
                    Instant::now() + timeout,
                );
                continue;
            }
            if self.grants.len() >= self.grant_capacity {
                break;
            }
            let name = wal_export_name(files, database, partition, authority, file);
            let target = LiveConnectTarget {
                nqn: name.nqn,
                uuid: name.uuid,
                nsid: name.nsid,
                bytes: file_bytes,
                block_size: 4096,
                address: info.address.clone(),
                service: info.service,
                transport: info.transport,
                geometry,
            };
            let scope = GrantScope {
                generation: authority,
                partition,
                subsystem,
                files_per_subsystem: files,
                file_bytes,
                slots: vec![None; files as usize],
                archive_slots: None,
            };
            let id = self.next_grant;
            match self.connect_scope(
                client,
                authority,
                target,
                scope,
                id,
                LiveNamespaceAccess::ReadShared,
                Instant::now() + timeout,
                false,
                false,
            ) {
                Ok(grant) => {
                    self.next_grant += 1;
                    self.push_grant(grant);
                }
                Err(_) => break,
            }
        }
    }

    /// Warm one connected grant skeleton per archive shard: the controller and
    /// every namespace of the shard are opened, but no slot is marked ready
    /// until a real member pins its file, so no read can run unpinned. Called
    /// only at lane start, off the read admission path.
    pub(crate) fn prefetch_archive_grants(
        &mut self,
        client: &mut Client,
        authority: u64,
        // As in `prefetch_current_grants`.
        timeout: Duration,
    ) -> Result<(), TcpError> {
        let Some(archive) = client.live_archive(authority) else {
            return Ok(());
        };
        self.archive_lookup.clear();
        for (&(generation, file), entry) in archive.entries() {
            self.archive_lookup.insert(
                (generation, file),
                ArchiveSlot {
                    shard: entry.shard,
                    slot_index: u64::from(entry.nsid.saturating_sub(1)),
                },
            );
        }
        #[cfg(any(test, feature = "test-utils"))]
        if client.is_local_live_fixture() {
            // Local-file fixtures have no kernel controller; the first read
            // registers the pinned file path and connects the archive shard
            // grant.
            return Ok(());
        }
        let shards: Vec<LiveArchiveShard> = archive.shards().cloned().collect();
        let partition = client.expected.partition;
        let file_bytes = client.expected.wal_file_bytes;
        let files = FILES_PER_SUBSYSTEM;
        for shard in shards {
            let entries: Vec<LiveArchiveEntry> = archive
                .entries_for_shard(shard.shard)
                .into_iter()
                .cloned()
                .collect();
            let Some(first) = entries.first() else {
                continue;
            };
            if self
                .find_grant_key(ARCHIVE_GENERATION, partition, u64::from(shard.shard))
                .is_some()
            {
                continue;
            }
            if self.grants.len() >= self.grant_capacity {
                return Err(TcpError::new(
                    "live read grant capacity cannot hold every archive shard",
                ));
            }
            let slot_map = archive.slot_map(shard.shard);
            let target = LiveConnectTarget {
                nqn: shard.nqn.clone(),
                uuid: first.uuid,
                nsid: first.nsid,
                bytes: first.bytes,
                block_size: 4096,
                address: shard.address.clone(),
                service: shard.service,
                transport: shard.transport,
                geometry: shard.geometry,
            };
            let scope = GrantScope {
                generation: ARCHIVE_GENERATION,
                partition,
                subsystem: u64::from(shard.shard),
                files_per_subsystem: files,
                file_bytes,
                slots: vec![None; files as usize],
                archive_slots: Some(slot_map),
            };
            let id = self.next_grant;
            let grant = match self.connect_scope(
                client,
                authority,
                target,
                scope,
                id,
                LiveNamespaceAccess::ReadShared,
                Instant::now() + timeout,
                false,
                false,
            ) {
                Ok(grant) => grant,
                Err(ConnectError::PoolFull(error)) => {
                    return Err(TcpError::with_kind(
                        std::io::ErrorKind::TimedOut,
                        format!("archive shard controller pool full: {error}"),
                    ));
                }
                Err(ConnectError::BudgetExhausted(error)) => {
                    return Err(TcpError::with_kind(error.kind(), error.to_string()));
                }
                Err(ConnectError::Failed(error)) => return Err(error),
            };
            self.next_grant += 1;
            if let Some(lease) = grant.lease.clone() {
                for entry in &entries {
                    lease
                        .namespace(
                            entry.nsid,
                            entry.uuid,
                            LiveNamespaceAccess::ReadShared,
                            Instant::now() + timeout,
                        )
                        .map_err(|error| {
                            if error.kind() == std::io::ErrorKind::TimedOut {
                                TcpError::with_kind(error.kind(), error.to_string())
                            } else {
                                super::namespace_open_error(error)
                            }
                        })?;
                }
            }
            self.push_grant(grant);
        }
        Ok(())
    }

    // One setup path for every subsystem grant. Each argument is a distinct
    // input of its caller; a parameter struct would only rename them.
    #[allow(clippy::too_many_arguments)]
    fn connect_scope(
        &mut self,
        client: &Client,
        authority_epoch: u64,
        target: LiveConnectTarget,
        scope: GrantScope,
        id: u64,
        access: LiveNamespaceAccess,
        connect_deadline: Instant,
        attach: bool,
        evict_lost_on_namespace_error: bool,
    ) -> Result<Grant, ConnectError> {
        let (Some(config), Some(pool)) = (&client.live_config, &client.live_pool) else {
            return Err(failed("live controller pool unavailable"));
        };
        let setup = LiveReadTiming::start(&client.live_counters, LiveTimingStage::NamespaceSetup);
        let adoption = ControllerAdoption::Adopt {
            owner_incarnation: Some(client.connected_status().incarnation),
        };
        let acquisition = if scope.generation == authority_epoch || scope.archive_slots.is_some() {
            // The serving generation uses the permanent per-owner export and
            // an archive shard is a read-only shared controller; neither is a
            // per-generation retirement-eviction target here.
            pool.acquire_shared(
                &target,
                &config.host_nqn,
                config.host_id,
                access,
                adoption,
                connect_deadline,
            )
        } else {
            // Older generations are tagged with their WAL subsystem so the
            // owner's retirement eviction (`evict_files`) disconnects them.
            pool.acquire_file(
                &target,
                &config.host_nqn,
                config.host_id,
                access,
                adoption,
                connect_deadline,
                (
                    scope.partition,
                    scope.generation,
                    scope.subsystem * scope.files_per_subsystem,
                ),
            )
        };
        let (lease, acquisition, timings) = acquisition.map_err(|error| {
            if error.kind() == std::io::ErrorKind::WouldBlock {
                ConnectError::PoolFull(error)
            } else if crate::distributed::nvmeof::live_namespace::controller_lost(&error)
                || pool.entry_lost(&target.nqn)
            {
                // A first connect that failed its verify, or a cached dead
                // lease: the read requeues and reconnects.
                ConnectError::Failed(TcpError::with_kind(
                    std::io::ErrorKind::ConnectionAborted,
                    format!("live controller pool lost the controller: {error}"),
                ))
            } else {
                failed_io(error)
            }
        })?;
        let (namespace, opened) = lease
            .namespace(target.nsid, target.uuid, access, connect_deadline)
            .map_err(|error| {
                if evict_lost_on_namespace_error
                    && crate::distributed::nvmeof::live_namespace::controller_lost(&error)
                {
                    // Retire the dead controller before the retry, so the next
                    // admission connects a new one instead of this lease. The
                    // teardown keeps its own connect window. Prefetch must never
                    // evict a live controller.
                    let teardown = super::controller_teardown_deadline(config.connect_timeout_ms);
                    let _ = pool.evict_lost(&target.nqn, teardown);
                }
                ConnectError::Failed(super::namespace_open_error(error))
            })?;
        drop(setup);
        if let Some(counters) = &client.live_counters {
            let ns = |d: Duration| d.as_nanos().min(u128::from(u64::MAX)) as u64;
            if let Some(connect) = timings.connect {
                counters.record_timing(LiveTimingStage::ControllerConnect, ns(connect), 1);
            }
            if let Some(disconnect) = timings.disconnect {
                counters.record_timing(LiveTimingStage::ControllerDisconnect, ns(disconnect), 1);
            }
            if matches!(acquisition, LivePoolAcquisition::Connected) {
                counters.record_namespace_connect();
            }
        }
        if let Some(metrics) = &client.live_metrics {
            // A shared controller serves every member of its subsystem: name
            // the member this grant opened, not the one used to connect.
            let observed = &opened;
            metrics.record_route(LiveRouteEvidence {
                transport: observed.transport,
                address: target.address.clone(),
                service: target.service,
                host_nqn: config.host_nqn.clone(),
                host_id: config.host_id,
                writer: None,
                namespace_identity: LiveNamespaceIdentity {
                    namespace_path: observed.namespace_path.clone(),
                    controller_instance: lease.controller_instance(),
                    nqn: observed.nqn.clone(),
                    uuid: observed.uuid,
                    nsid: observed.nsid,
                    bytes: observed.bytes,
                    block_size: observed.block_size,
                    controller: lease.evidence(),
                },
            });
        }
        let geometry = target.geometry;
        let poll_requested = geometry.poll_queues > 0;
        let device_poll = if poll_requested {
            block_io_poll_at(std::path::Path::new("/sys/block"), &opened.namespace_path)
        } else {
            None
        };
        let fixture_missing = cfg!(test) && device_poll.is_none();
        let lane_polled = if fixture_missing {
            poll_requested
        } else {
            grant_ring_polled(poll_requested, device_poll)
        };
        let poll_unsupported = poll_requested && device_poll != Some(true) && !fixture_missing;
        if lane_polled
            && let Some(controller) = lease.evidence()
            && !polled_geometry_matches(&geometry, &controller)
        {
            return Err(failed(format!(
                "polled lane ring refused for controller {} namespace {}: controller has queue_count={} sqsize={}, expected {} and {} (nr_poll_queues={})",
                lease.binding().nqn,
                opened.namespace_path.display(),
                controller.queue_count,
                controller.sqsize,
                geometry.io_queues + geometry.poll_queues + 1,
                geometry.queue_size - 1,
                geometry.poll_queues
            )));
        }
        if poll_unsupported {
            return Err(failed(format!(
                "polled read ring refused for controller {} namespace {}: block device has queue/io_poll!=1",
                lease.binding().nqn,
                opened.namespace_path.display()
            )));
        }
        if self.ring_polled.is_some_and(|polled| polled != lane_polled) {
            return Err(failed(
                "live read namespace io_poll mode differs from the service ring mode",
            ));
        }
        self.ring_polled = Some(lane_polled);
        if attach {
            let slot_index = (target.nsid - 1) as usize;
            let key = scope
                .slot_identity(slot_index)
                .map(|(generation, file)| (authority_epoch, scope.partition, generation, file))
                .ok_or_else(|| failed("live namespace slot mapping missing"))?;
            let lease = lease.clone();
            self.files.insert(
                (id, slot_index),
                Arc::new(FileSlot::new(namespace, key, Some(lease))),
            );
        }
        Ok(Grant {
            id,
            scope,
            authority: authority_epoch,
            session: client.read_session(),
            active: 0,
            last_used: 0,
            broken: false,
            #[cfg(test)]
            controller_lost: None,
            lease: Some(lease),
        })
    }
}

mod connect;
mod pins;
pub(crate) use pins::{OWNER_PIN_CAPACITY, OwnerPins, PinAcquire, PinKey, PinLease, PinLocation};

#[cfg(test)]
pub(crate) mod tests;
