//! Direct per-thread live reads of one authority.
//!
//! Each calling thread checks out a private ring from the bounded pool,
//! resolves the members of one call through the per-owner grant snapshots and
//! waits once for its own completion. Boundary work (opening grants, pinning
//! archive files, retirement and lost-controller recovery) is serialized by one
//! control actor per owner. A call with many block bytes takes them from the
//! byte gate before it claims a ring; a caller parked on the gate or on the
//! ring pool holds neither a ring nor a file-slot reference.
use super::*;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::sharded_counter::ShardedCounter;
use crate::distributed::tcp::live_read::{OWNER_PIN_CAPACITY, OwnerPins};
use crate::distributed::types::PhysicalValueAddress;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tidehunter_sync_core::admission::{ByteGate, RingPools};

mod admission;
mod diagnostics;
mod direct;
use self::diagnostics::{ReadDiagnostics, deadline_error};

/// Builder of the deterministic position hash used by the direct grant
/// snapshots, page deduplication, the read rings' maps, publication lookups and
/// the owner's version window. The keys are engine positions, versions and
/// numbers this process assigns, never caller text.
#[derive(Clone, Copy, Default)]
pub(crate) struct PositionHashBuilder;

/// Deterministic multiplicative hash of a position and its owner.
#[derive(Clone, Copy, Default)]
pub(crate) struct PositionHasher(u64);

impl PositionHasher {
    /// 2^64 divided by the golden ratio.
    const MIX: u64 = 0x9E37_79B9_7F4A_7C15;

    fn mix(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(Self::MIX);
    }
}

impl std::hash::Hasher for PositionHasher {
    fn finish(&self) -> u64 {
        self.0 ^ (self.0 >> 32)
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut chunks = bytes.chunks_exact(8);
        for chunk in &mut chunks {
            let mut word = [0u8; 8];
            word.copy_from_slice(chunk);
            self.mix(u64::from_le_bytes(word));
        }
        let rest = chunks.remainder();
        if !rest.is_empty() {
            let mut word = [0u8; 8];
            word[..rest.len()].copy_from_slice(rest);
            self.mix(u64::from_le_bytes(word));
        }
    }

    fn write_u32(&mut self, value: u32) {
        self.mix(u64::from(value));
    }

    fn write_u64(&mut self, value: u64) {
        self.mix(value);
    }

    fn write_usize(&mut self, value: usize) {
        self.mix(value as u64);
    }
}

impl std::hash::BuildHasher for PositionHashBuilder {
    type Hasher = PositionHasher;

    fn build_hasher(&self) -> Self::Hasher {
        PositionHasher::default()
    }
}

/// Descriptors needed per owner beyond the archived WAL files: the files the
/// owner writes during this run (one subsystem of them), sessions and rings.
const FD_HEADROOM_PER_OWNER: u64 = crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM;

/// Warn when the soft open-file limit is too low for `archived` WAL files over
/// `owners` owners and the files this run adds. Called before any namespace
/// opens: each attached file holds a descriptor.
pub(super) fn warn_low_fd_limit(archived: u64, owners: usize) {
    if let Ok(limits) = std::fs::read_to_string("/proc/self/limits")
        && let Some(warning) = fd_limit_warning(&limits, archived, owners)
    {
        eprintln!("{warning}");
    }
}

/// The warning for a soft open-file limit (from `/proc/self/limits`) below what
/// attaching `files` WAL files needs. Reads attach one descriptor per file and
/// fail once the limit is reached.
fn fd_limit_warning(limits: &str, files: u64, owners: usize) -> Option<String> {
    let soft: u64 = limits
        .lines()
        .find_map(|line| line.strip_prefix("Max open files"))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()?;
    let need = files + owners as u64 * FD_HEADROOM_PER_OWNER;
    (soft < need).then(|| {
        format!(
            "open file limit {soft} is below the {need} that reads of {files} archived WAL files and the new files of {owners} owners need; raise LimitNOFILE"
        )
    })
}

const MAX_REQUEST_MEMBERS: usize = 256;

/// Member frames of one call, inline for a get.
pub(crate) type Frames = smallvec::SmallVec<[Bytes; 1]>;
/// A call that must be split: it has too many block bytes for the gate, or no
/// shared ring is free for a page of several owners.
const SPLIT: &str = "read request must split";

/// Lower bound of the pending-read byte budget accepted at open: two 4 KiB
/// blocks and the 4095-byte slack of a small member that crosses a block
/// boundary. A larger value is still read: it takes the whole gate alone.
pub(crate) const MIN_FLIGHT_BYTES: usize = 12_287;

/// Reject a member beyond the frame bound before any device I/O.
fn check_frame_bound(position: &PhysicalValueAddress) -> Result<(), LocalDbError> {
    if position.len as usize > crate::distributed::MAX_FRAME_BYTES {
        return Err(LocalDbError::new("member exceeds read frame bound"));
    }
    Ok(())
}

/// True when a member read failed because the owner no longer names its address.
pub(crate) fn member_read_is_retired(error: &LocalDbError) -> bool {
    error.kind() == std::io::ErrorKind::NotFound
}

/// Map a transport error to a database error without losing its kind.
pub(crate) fn transport_error(error: crate::distributed::tcp::TcpError) -> LocalDbError {
    LocalDbError::with_kind(error.kind(), error.to_string())
}

/// One direct page read: caller-order results plus the members still to fetch.
pub(crate) struct ReadBatch {
    pub(crate) values: Vec<Option<Bytes>>,
    /// `(owner node, address)`, the members of one owner adjacent.
    members: Vec<(usize, PhysicalValueAddress)>,
    /// The result slot of each member.
    slots: Vec<usize>,
    deadline: Instant,
}

impl ReadBatch {
    /// `wanted` holds `(owner node, result slot, address)` of each member.
    pub(crate) fn new(
        service: &ReadService,
        values: Vec<Option<Bytes>>,
        mut wanted: Vec<(usize, usize, PhysicalValueAddress)>,
        deadline: Instant,
    ) -> Result<Self, LocalDbError> {
        for (_, _, position) in &wanted {
            check_frame_bound(position)?;
        }
        if !wanted.is_empty() {
            service
                .state
                .diagnostics
                .batch_pages
                .fetch_add(1, Ordering::Relaxed);
        }
        // The one grouping of the page: one owner's members are adjacent, in
        // slot order, so that a wave split at an owner boundary keeps each
        // owner's batch in one submission.
        wanted.sort_unstable_by_key(|&(node, slot, _)| (node, slot));
        let (members, slots) = wanted
            .iter()
            .map(|&(node, slot, position)| ((node, position), slot))
            .unzip();
        Ok(Self {
            values,
            members,
            slots,
            deadline,
        })
    }

    /// Read the whole page on the calling thread's private ring. A wave above
    /// 256 members splits; so does one that the read path asks to split, at
    /// member boundaries under the same absolute deadline.
    pub(crate) fn read_direct(&mut self, service: &ReadService) -> Result<(), LocalDbError> {
        let waves = self.members.chunks(MAX_REQUEST_MEMBERS);
        for (members, slots) in waves.zip(self.slots.chunks(MAX_REQUEST_MEMBERS)) {
            let frames = service.read_members_before(members, self.deadline)?;
            if frames.len() != slots.len() {
                return Err(LocalDbError::new("remote read count mismatch"));
            }
            for (slot, frame) in slots.iter().zip(frames) {
                let cell = self
                    .values
                    .get_mut(*slot)
                    .ok_or_else(|| LocalDbError::new("remote read result slot out of range"))?;
                *cell = Some(frame);
            }
        }
        Ok(())
    }
}

struct State {
    failed: AtomicBool,
    first_failure: Arc<std::sync::OnceLock<super::FirstFailure>>,
    /// The authority generation this read service serves, fixed when built.
    serving_generation: Arc<AtomicU64>,
    /// The controller pool used to disconnect idle controllers on a poisoned
    /// stop.
    live_pool: Mutex<Option<Arc<LiveControllerPool>>>,
    stopped: AtomicBool,
    /// Block bytes of the reads above what their ring holds.
    gate: ByteGate,
    /// Ring pools of the direct read path, closed when the authority poisons
    /// or stops so every parked ring checkout wakes.
    direct_pool: Mutex<Option<Arc<RingPools>>>,
    /// Remote member requests started, one per direct read call.
    live_read_submissions: ShardedCounter,
    diagnostics: ReadDiagnostics,
}

impl State {
    fn poison(&self) {
        // SeqCst: see `WriteCore::ensure_healthy`.
        self.failed.store(true, Ordering::SeqCst);
        self.gate.close();
        if let Some(pool) = self.direct_pool.lock().as_ref() {
            pool.close();
        }
    }
}

pub(crate) struct ReadService {
    state: Arc<State>,
    direct: Arc<direct::DirectReads>,
    max_bytes: usize,
    timeout: Duration,
}

impl ReadService {
    fn max_bytes(&self) -> usize {
        self.direct.request_budget(self.max_bytes)
    }

    /// Bytes of one owner WAL file.
    pub(crate) fn wal_file_bytes(&self) -> u64 {
        self.direct.wal_file_bytes()
    }

    /// Count a relocation pass deferred by a filter read.
    pub(crate) fn note_relocation_deferral(&self) {
        self.state
            .diagnostics
            .relocation_deferrals
            .fetch_add(1, Ordering::Relaxed);
    }

    #[allow(
        clippy::expect_used,
        reason = "the client list is sized to two clients per owner before this loop"
    )]
    pub(super) fn from_clients(
        config: &RemoteDatabaseConfig,
        epoch: u64,
        clients: Vec<Client>,
        recovery_stats: &mut RecoveryStats,
        first_failure: Arc<std::sync::OnceLock<super::FirstFailure>>,
    ) -> Result<Self, LocalDbError> {
        let owners = config.endpoints.len().max(1);
        let state = Arc::new(State {
            failed: AtomicBool::new(false),
            first_failure,
            serving_generation: Arc::new(AtomicU64::new(epoch)),
            live_pool: Mutex::new(None),
            stopped: AtomicBool::new(false),
            gate: ByteGate::new(owners),
            direct_pool: Mutex::new(None),
            live_read_submissions: ShardedCounter::new(),
            diagnostics: ReadDiagnostics::default(),
        });
        let mut clients = clients.into_iter();
        let mut startups = Vec::with_capacity(owners);
        for _ in 0..owners {
            let pin_client = clients.next().expect("sized client list");
            recovery_stats.add_connection(pin_client.connect_profile());
            if let Some(pool) = pin_client.read_context().2 {
                *state.live_pool.lock() = Some(pool);
            }
            let owner_pins = Arc::new(OwnerPins::new(OWNER_PIN_CAPACITY, Some(pin_client)));
            let control_client = clients.next().expect("sized client list");
            recovery_stats.add_connection(control_client.connect_profile());
            startups.push(direct::OwnerStartup {
                client: Arc::new(Mutex::new(control_client)),
                owner_pins,
            });
        }
        let direct = direct::DirectReads::new(
            Arc::clone(&state),
            epoch,
            config.storage.wal_file_bytes,
            config.max_pending_reads,
            config.max_pending_read_bytes,
            config.read_grants_per_owner,
            config.timeout,
            startups,
        )?;
        Ok(Self {
            state,
            direct: Arc::new(direct),
            max_bytes: config.max_pending_read_bytes,
            timeout: config.timeout,
        })
    }

    /// Read one member on a private ring owned by this calling thread.
    pub(crate) fn read_member_before(
        &self,
        node: usize,
        position: &PhysicalValueAddress,
        deadline: Instant,
    ) -> Result<Frames, LocalDbError> {
        self.direct
            .read_members(&[(node, *position)], deadline, self.max_bytes())
    }

    /// Read several members of one page on private rings owned by this calling
    /// thread. Members are `(owner node, address)` in input order. A page that
    /// the read path asks to split is read in parts under the same deadline.
    pub(crate) fn read_members_before(
        &self,
        members: &[(usize, PhysicalValueAddress)],
        deadline: Instant,
    ) -> Result<Vec<Bytes>, LocalDbError> {
        match self
            .direct
            .read_members(members, deadline, self.max_bytes())
        {
            Err(error) if error.message() == SPLIT && members.len() > 1 => {
                // Split at the first owner boundary so one owner's batch stays
                // one submission; only a single-owner page splits by position.
                let split = members
                    .iter()
                    .position(|(node, _)| *node != members[0].0)
                    .unwrap_or(members.len() / 2);
                let mut frames = self.read_members_before(&members[..split], deadline)?;
                frames.extend(self.read_members_before(&members[split..], deadline)?);
                Ok(frames)
            }
            result => result.map(Frames::into_vec),
        }
    }

    /// SeqCst: see `WriteCore::ensure_healthy`.
    pub(super) fn failed(&self) -> bool {
        self.state.failed.load(Ordering::SeqCst)
    }

    /// Fail closed when the read authority is poisoned or closed.
    pub(crate) fn ensure_healthy(&self) -> Result<(), LocalDbError> {
        if self.failed() || self.state.stopped.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        Ok(())
    }

    pub(super) fn stop(&self) -> Result<(), LocalDbError> {
        let direct_result = self.direct.stop();
        if self.state.failed.load(Ordering::Acquire) {
            let pool = self.state.live_pool.lock().clone();
            if let Some(pool) = pool {
                // The read service is stopped and every control cache is gone;
                // disconnect idle controllers before a poisoned process exits.
                let _ = pool.shutdown_each(self.timeout);
            }
        }
        direct_result
    }

    pub(super) fn begin_poison(&self) {
        self.state.failed.store(true, Ordering::SeqCst);
    }

    pub(super) fn poison(&self) {
        self.state.poison();
    }

    /// Retire the victim file slots of one generation from every owner cache:
    /// the direct owner control actor drops the file pins whose active readers
    /// drained.
    pub(super) fn evict_retirement_grants(
        &self,
        node: usize,
        generation: u64,
        files: &super::super::tcp::live_read::WalFileOffsets,
    ) -> bool {
        self.direct.evict_retirement_grants(node, generation, files)
    }
}

impl Drop for ReadService {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

mod concurrent;

#[cfg(test)]
mod direct_tests;
#[cfg(test)]
mod fd_limit_tests;
#[cfg(test)]
mod test_access;
