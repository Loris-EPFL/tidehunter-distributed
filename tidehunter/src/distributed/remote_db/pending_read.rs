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
use crate::distributed::tcp::live_read::{OWNER_PIN_CAPACITY, OwnerPins};
use crate::distributed::types::PhysicalValueAddress;
use crate::lock_metrics::ShardedCounter;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tidehunter_sync_core::admission::{ByteGate, RingPools};

mod admission;
mod diagnostics;
mod direct;
mod read_trace;
use self::diagnostics::ReadDiagnostics;
pub(crate) use self::diagnostics::deadline_error;
pub use diagnostics::ReadProfileMonitor;
use read_trace::ReadTrace;
pub use read_trace::ReadTraceSnapshot;
pub(crate) use read_trace::{ReadTraceCallGuard, ReadTraceChild};

/// Builder of the deterministic position hash used by the direct grant
/// snapshots, page deduplication and the read rings' maps. The keys are engine
/// positions and numbers this process assigns, never caller text.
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
/// A call that must be split: it has too many block bytes for the gate, or no
/// shared ring is free for a page of several owners.
const SPLIT: &str = "read request must split";

/// Lower bound of the pending-read byte budget accepted at open: two 4 KiB
/// blocks and the 4095-byte slack of a small member that crosses a block
/// boundary. A larger value is still read: it takes the whole gate alone.
pub(crate) const MIN_FLIGHT_BYTES: usize = 12_287;

/// Reject a member beyond the frame bound before any device I/O.
fn check_frame_bound(position: &PhysicalValueAddress) -> Result<(), LocalDbError> {
    (position.len as usize)
        .checked_add(256)
        .filter(|n| *n <= super::super::tcp::HARD_FRAME_LIMIT - 32)
        .map(|_| ())
        .ok_or_else(|| LocalDbError::new("member exceeds read frame bound"))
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
            let frames = service.read_members_before(members, self.deadline, None)?;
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
    owner_diagnostics: Box<[(u32, ReadDiagnostics)]>,
    trace: Arc<ReadTrace>,
}

impl State {
    fn poison(&self) {
        self.failed.store(true, Ordering::Release);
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
    /// Test-only override of `max_bytes`; `usize::MAX` means none.
    #[cfg(test)]
    test_max_bytes: std::sync::atomic::AtomicUsize,
}

impl ReadService {
    #[cfg(test)]
    pub(crate) fn live_pool_for_test(&self) -> Option<Arc<LiveControllerPool>> {
        self.state.live_pool.lock().clone()
    }

    #[cfg(test)]
    pub(crate) fn live_archive_for_test(
        &self,
        epoch: u64,
    ) -> Option<crate::distributed::tcp::ClientLiveArchive> {
        self.direct.live_archive_for_test(epoch)
    }

    #[cfg(not(test))]
    fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    #[cfg(test)]
    fn max_bytes(&self) -> usize {
        match self.test_max_bytes.load(Ordering::Relaxed) {
            usize::MAX => self.max_bytes,
            bytes => bytes,
        }
    }

    /// Replace the immutable read limits for later admissions (tests only).
    #[cfg(test)]
    pub(super) fn set_limits_for_test(&self, max_bytes: Option<usize>) {
        if let Some(bytes) = max_bytes {
            assert_ne!(bytes, usize::MAX);
            self.test_max_bytes.store(bytes, Ordering::Relaxed);
        }
    }
}

impl ReadService {
    /// True while the finite read profile still selects reads.
    pub(crate) fn profile_timing(&self) -> bool {
        self.state.diagnostics.timing()
    }

    /// Count a relocation pass deferred by a filter read.
    pub(crate) fn note_relocation_deferral(&self) {
        self.state
            .diagnostics
            .relocation_deferrals
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Arm one completion result override on the ring of the next read.
    #[cfg(test)]
    pub(crate) fn arm_next_completion_result_for_test(&self, result: i32) {
        self.direct.arm_next_completion_result_for_test(result);
    }

    #[cfg(test)]
    pub(crate) fn read_errors_for_test(&self) -> u64 {
        self.state.diagnostics.read_errors.load(Ordering::Relaxed)
    }

    #[cfg(all(test, feature = "test_methods"))]
    pub(crate) fn relocation_deferrals_for_test(&self) -> u64 {
        self.state
            .diagnostics
            .relocation_deferrals
            .load(Ordering::Relaxed)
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
            owner_diagnostics: config
                .endpoints
                .iter()
                .map(|endpoint| (endpoint.partition, ReadDiagnostics::default()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            trace: Arc::new(ReadTrace::default()),
        });
        let mut clients = clients.into_iter();
        let mut startups = Vec::with_capacity(owners);
        for _ in 0..owners {
            let pin_client = clients.next().expect("sized client list");
            recovery_stats.add_connection(pin_client.connect_profile());
            if let Some(pool) = pin_client.read_context().2 {
                *state.live_pool.lock() = Some(pool);
            }
            let owner_pins = Arc::new(
                OwnerPins::new(OWNER_PIN_CAPACITY, Some(pin_client)).map_err(transport_error)?,
            );
            let control_client = clients.next().expect("sized client list");
            recovery_stats.add_connection(control_client.connect_profile());
            startups.push(direct::OwnerStartup {
                client: Arc::new(Mutex::new(control_client)),
                owner_pins,
            });
        }
        let polled = config.live_nvme.queue_geometry.poll_queues > 0;
        let direct = direct::DirectReads::new(
            Arc::clone(&state),
            epoch,
            config.storage.wal_file_bytes,
            config.max_pending_reads,
            config.max_pending_read_bytes,
            polled,
            config.read_grants_per_owner,
            config.timeout,
            startups,
        )?;
        Ok(Self {
            state,
            direct: Arc::new(direct),
            max_bytes: config.max_pending_read_bytes,
            timeout: config.timeout,
            #[cfg(test)]
            test_max_bytes: std::sync::atomic::AtomicUsize::new(usize::MAX),
        })
    }

    /// Read one member on a private ring owned by this calling thread.
    pub(crate) fn read_member_before(
        &self,
        node: usize,
        position: &PhysicalValueAddress,
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Vec<Bytes>, LocalDbError> {
        self.direct
            .read_members(&[(node, *position)], deadline, trace, self.max_bytes())
    }

    /// Read several members of one page on private rings owned by this calling
    /// thread. Members are `(owner node, address)` in input order. A page that
    /// the read path asks to split is read in parts under the same deadline.
    pub(crate) fn read_members_before(
        &self,
        members: &[(usize, PhysicalValueAddress)],
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Vec<Bytes>, LocalDbError> {
        match self
            .direct
            .read_members(members, deadline, trace, self.max_bytes())
        {
            Err(error) if error.message() == SPLIT && members.len() > 1 => {
                // Split at the first owner boundary so one owner's batch stays
                // one submission; only a single-owner page splits by position.
                let split = members
                    .iter()
                    .position(|(node, _)| *node != members[0].0)
                    .unwrap_or(members.len() / 2);
                let mut frames = self.read_members_before(&members[..split], deadline, trace)?;
                frames.extend(self.read_members_before(&members[split..], deadline, trace)?);
                Ok(frames)
            }
            result => result,
        }
    }

    pub(super) fn ensure_idle(&self) -> Result<(), LocalDbError> {
        if !self.direct.idle() {
            return Err(LocalDbError::new(
                "finish or drop outstanding reads before diagnostics",
            ));
        }
        Ok(())
    }

    pub(super) fn failed(&self) -> bool {
        self.state.failed.load(Ordering::Acquire)
    }

    /// Fail closed when the read authority is poisoned or closed.
    pub(crate) fn ensure_healthy(&self) -> Result<(), LocalDbError> {
        if self.failed() || self.state.stopped.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        Ok(())
    }

    /// Live read submissions so far.
    #[cfg(test)]
    pub(super) fn live_read_submissions_for_test(&self) -> u64 {
        self.state.live_read_submissions.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn direct_rings_created_for_test(&self) -> usize {
        self.direct.rings_created_for_test()
    }

    #[cfg(test)]
    pub(super) fn direct_checked_out_rings_for_test(&self) -> usize {
        self.direct.checked_out_rings_for_test()
    }

    #[cfg(test)]
    pub(super) fn direct_stop_polls_for_test(&self) -> usize {
        self.direct.stop_polls_for_test()
    }

    #[cfg(test)]
    pub(super) fn direct_pause_next_read_entry(
        &self,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        self.direct.pause_next_read_entry()
    }

    /// Hold every byte of the gate, so a read above its ring's share waits.
    #[cfg(test)]
    pub(super) fn hold_gate_for_test(&self) -> Result<admission::GateHold, LocalDbError> {
        let (_, limit) = admission::byte_limits(self.max_bytes(), self.direct.rings_for_test());
        self.state.hold_bytes(
            smallvec::smallvec![(0, usize::MAX)],
            limit,
            Instant::now() + self.timeout,
        )
    }

    pub(super) fn profiles(
        &self,
        enabled: bool,
        reset: bool,
    ) -> Result<Vec<super::super::tcp::ConnectionProfile>, LocalDbError> {
        self.direct.profiles(enabled, reset)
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
        self.state.failed.store(true, Ordering::Release);
    }

    pub(super) fn poison(&self) {
        self.state.poison();
    }

    pub(in crate::distributed::remote_db) fn begin_trace(
        &self,
        caller_id: u64,
        members: usize,
    ) -> Option<ReadTraceCallGuard> {
        self.state.trace.begin(caller_id, members)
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
mod fd_limit_tests {
    use super::fd_limit_warning;

    #[test]
    fn a_short_open_file_limit_is_reported() {
        let limits = "Limit                     Soft Limit           Hard Limit           Units     \n\
                      Max open files            4096                 524288               files     \n";
        assert_eq!(fd_limit_warning(limits, 2048, 2), None);
        let warning = fd_limit_warning(limits, 2049, 2).unwrap();
        assert!(
            warning.contains("limit 4096 is below the 4097"),
            "{warning}"
        );
        assert_eq!(
            fd_limit_warning("Max open files unlimited", 1 << 40, 1),
            None
        );
    }
}
#[cfg(test)]
mod direct_tests;
