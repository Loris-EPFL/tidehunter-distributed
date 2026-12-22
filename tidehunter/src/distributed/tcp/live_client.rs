//! Initiator configuration for the live owner-WAL NVMe-oF data plane.

use super::LiveQueueGeometry;
use serde::{Deserialize, Serialize};

mod commit;
mod committer;
mod leased_lanes;
mod resume;
mod resume_reaper;
mod write_accounting;
use commit::{CommitLedger, CommitRecord};
use committer::CommitCommitter;
pub(crate) use resume::BreakKind;
pub(crate) use resume_reaper::ResumeReaper;
pub(crate) use write_accounting::LiveGroupBudget;
#[cfg(test)]
use write_accounting::record_write_io;
use write_accounting::record_write_timing;

use crate::distributed::nvmeof::live_metrics::LiveTimingStage;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use std::time::Instant;

#[cfg(any(test, feature = "test-utils"))]
static BENCH_LOCAL_BUFFERED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(any(test, feature = "test-utils"))]
fn bench_open_local_file(
    path: &std::path::Path,
    bytes: u64,
    block_size: u32,
    access: crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess,
) -> std::io::Result<crate::distributed::nvmeof::live_namespace::LiveNamespace> {
    use crate::distributed::nvmeof::live_namespace::LiveNamespace;
    // Relaxed: the serial ignored benchmark sets this before creating any queue.
    if BENCH_LOCAL_BUFFERED.load(std::sync::atomic::Ordering::Relaxed) {
        LiveNamespace::open_local_file_buffered(path, bytes, block_size, access)
    } else {
        LiveNamespace::open_local_file(path, bytes, block_size, access)
    }
}

/// Synchronous leased durability mechanism. F6b gained 34–40% throughput at
/// 64 KiB c16 with shared flushes, but lost 6–17% at 1–16 KiB without a threshold.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeasedSync {
    PerFrameFua,
    #[default]
    GroupFlush,
}

/// Stable identity for one storage owner when several owners share a target VM.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveInitiatorIdentity {
    pub host_nqn: String,
    pub host_id: [u8; 16],
}

/// Default archive controller queue size when `archive_queue_size` is unset.
///
/// All namespaces of one archive controller share one blk-mq tag set, with
/// `queue_size - 1` tags per hardware context. The old per-generation layout
/// had several tag sets per owner. A shallow depth parks batch reads in io-wq.
pub const DEFAULT_ARCHIVE_QUEUE_SIZE: u32 = 128;

/// Validated maximum archive controller queue size.
///
/// The open rejects an explicit `archive_queue_size` above this kernel limit.
pub const MAX_ARCHIVE_QUEUE_SIZE: u32 = 128;

/// Bounded initiator resources. The permanent per-owner export's namespace
/// identity is computed from the WAL file index.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveClientConfig {
    pub host_nqn: String,
    /// Stable initiator UUID; must remain the same across authority reopen.
    pub host_id: [u8; 16],
    /// Empty retains the base identity. Otherwise every partition needs an entry.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub owner_identities: std::collections::BTreeMap<u32, LiveInitiatorIdentity>,
    pub max_inflight_requests: usize,
    /// Optional software window. None uses queue credit and owner append occupancy only.
    /// Receipts always release in frame order.
    #[serde(default)]
    pub leased_write_window: Option<usize>,
    #[serde(default)]
    pub leased_sync: LeasedSync,
    /// GroupFlush only: frames whose physical (padded) length is smaller than this use FUA.
    /// Defaults to 65536: F6b gained 34–40% throughput at 64 KiB c16, but lost
    /// 6–17% at 1–16 KiB without a threshold.
    #[serde(default = "LiveClientConfig::default_leased_flush_min_frame_bytes")]
    pub leased_flush_min_frame_bytes: usize,
    pub max_inflight_bytes: usize,
    pub connect_timeout_ms: u64,
    pub io_timeout_ms: u64,
    /// Every granted extent must match this tier.
    pub leased_durability: crate::distributed::durability::DurabilityTier,
    #[serde(default = "default_inline_reads")]
    pub lease_ahead: bool,
    /// Use IOPOLL for leased writes; requires a controller poll queue.
    /// IOPOLL rings cannot submit Fsync, so polled writes keep per-frame FUA.
    #[serde(default)]
    pub polled_writes: bool,
    /// Disable caller-inline reads without changing lane-worker reads.
    #[serde(default = "default_inline_reads")]
    pub inline_reads: bool,
    #[serde(default)]
    pub queue_geometry: LiveQueueGeometry,
    /// Optional explicit archive I/O queue count. Absent uses
    /// `queue_geometry.io_queues`. The value must be in `1..=16`; the open
    /// rejects an invalid value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_io_queues: Option<u32>,
    /// Optional explicit archive queue size. Absent uses
    /// `DEFAULT_ARCHIVE_QUEUE_SIZE` (128). The value must be in `2..=128`; the
    /// open rejects an invalid value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_queue_size: Option<u32>,
    /// Optional cap on the archive read I/O queue count. The archive geometry
    /// otherwise uses `archive_io_queues`; this cap can only lower it. The
    /// value must be in `1..=16`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_read_io_cap: Option<u32>,
}
fn default_inline_reads() -> bool {
    true
}

/// Retained frame bytes per owner worker: two write windows, so one adoption
/// round plus one window of payload is the most a resume can need (D-W1-3).
const RESUME_RETAIN_WINDOWS: usize = 2;
/// Hard cap on retained frame bytes per owner worker.
const RESUME_RETAIN_CAP: usize = 64 * 1024 * 1024;
/// Frames one asynchronous adoption request coalesces before submission. One
/// owner round validates and publishes this many, so the request and the round
/// have the same bound.
const ADOPTION_COALESCE_FRAMES: usize = crate::distributed::storage::ADOPTION_ROUND_FRAMES;
/// Bytes one asynchronous adoption request coalesces before submission. Seals,
/// fences, closes and checkpoints adopt synchronously (`adopt_leased_sync`), so
/// a lifecycle event never waits for this threshold.
const ADOPTION_COALESCE_BYTES: u64 = 4 * 1024 * 1024;
/// Spin budget before the leased write worker blocks in the ring enter.
///
/// One park-to-wake pair of the completed-frame eventfd costs 3.79 us at p50
/// and 41 us at p90 on this class of host, and one poll plus one drain of that
/// descriptor costs 0.2 us. A completion that lands inside the park cost is
/// therefore cheaper to harvest by spinning. The budget equals that p50 cost,
/// so a spin that finds nothing spends no more CPU than the park it avoids,
/// and every slower completion still blocks in the enter. The spin itself runs
/// only when the measured write span puts the next completion inside this
/// budget, so a wait that cannot win gives the time to the submitting enter
/// instead.
const LEASED_WAIT_SPIN_BUDGET: std::time::Duration = std::time::Duration::from_micros(4);
/// Spin iterations between two clock reads of the spin budget. One
/// `spin_loop` is a few nanoseconds on this class of host and one `Instant::now`
/// is 12 ns, so this chunk keeps the clock below a tenth of the loop and the
/// budget overshoot below 0.3 us.
const LEASED_WAIT_SPIN_CHUNK: u32 = 64;
/// EWMA shift of one leased write span: alpha is 1/8.
///
/// The span a frame owes (submission return to CQE harvest) is stable inside
/// one cell: 23.9-25.9 us at concurrency 1 and 41.6-42.1 us at concurrency 16
/// across three ABBA pairs (NativeResidual report, section 2). An estimate
/// that follows a change in eight frames is accurate enough to predict the
/// next completion, and it does not inherit one slow frame.
const LEASED_WRITE_SPAN_EWMA_SHIFT: u32 = 3;
/// One work-wake poll slice on the acknowledgement path. It is the fallback
/// when the ring cannot watch the worker wake: the wait then polls the
/// descriptor itself, and with a flight in the ring the enter below is
/// authoritative. The ring is re-checked between two slices, so a release or
/// adopt signal that races the poll is still seen inside the window.
///
/// One poll(2) costs 0.164 us and a park-to-wake pair costs 3.79 us at p50 and
/// 41 us at p90 on this class of host, so a 50 us slice costs at most one extra
/// syscall on a wait that a working wake ends anyway, and it bounds the
/// no-wake reaction to about the p90 wake cost. `ppoll` carries the interval:
/// `poll` cannot express a timeout below one millisecond.
const LEASED_WAIT_POLL_SLICE: std::time::Duration = std::time::Duration::from_micros(50);
/// Poll slices one wait call may spend. A hard cap, so an interrupted poll
/// cannot extend the syscall count of one call.
const LEASED_WAIT_POLLS: u64 = 20;
/// Longest one wait call stays parked: the window the previous single poll
/// covered. Returning to the caller at this cadence keeps queue merges,
/// shutdown checks and newly admitted work on the same 1 ms progress step, so
/// a stalled frame cannot hold the worker for a whole flight deadline.
///
/// It is the outer bound of the ring wait. The ring normally watches the worker
/// wake with a poll request (`live_io.rs` `register_worker_wake`), so a
/// producer or committer write posts a CQE and ends the enter immediately. A
/// kernel that refuses that request, a released wake, or a silent descriptor
/// leaves this clamp as the bound. The caller repeats the wait until the
/// flight deadline.
const LEASED_WAIT_CLAMP: std::time::Duration =
    std::time::Duration::from_micros(LEASED_WAIT_POLL_SLICE.as_micros() as u64 * LEASED_WAIT_POLLS);

impl LiveClientConfig {
    /// Physical frame threshold selected from the F6b large/small-frame crossover.
    pub const fn default_leased_flush_min_frame_bytes() -> usize {
        65536
    }

    /// Bytes retained for a resume: two write windows, hard capped. The
    /// adaptive seal policy validates that its `target_inflight` frames fit.
    pub(crate) const fn resume_retain_bytes_for(max_inflight_bytes: usize) -> usize {
        let windows = max_inflight_bytes.saturating_mul(RESUME_RETAIN_WINDOWS);
        if windows < RESUME_RETAIN_CAP {
            windows
        } else {
            RESUME_RETAIN_CAP
        }
    }

    /// Acknowledgement contract of a leased write at `tier`.
    pub const fn acknowledgement(
        tier: crate::distributed::durability::DurabilityTier,
    ) -> &'static str {
        use crate::distributed::durability::DurabilityTier;
        match tier {
            DurabilityTier::Native => "leased extent: page-cache write",
            DurabilityTier::Synchronous => {
                "synchronous leased: written and covered by a FUA write or a later namespace flush before acknowledgement; owner frontier root asynchronous"
            }
        }
    }

    fn for_owner(&self, partition: u32) -> Result<std::borrow::Cow<'_, Self>, &'static str> {
        if self.owner_identities.is_empty() {
            return Ok(std::borrow::Cow::Borrowed(self));
        }
        let identity = self
            .owner_identities
            .get(&partition)
            .ok_or("missing live NVMe-oF owner initiator identity")?;
        // Copy only scalar settings, not the map of other owners' identities.
        Ok(std::borrow::Cow::Owned(Self {
            host_nqn: identity.host_nqn.clone(),
            host_id: identity.host_id,
            owner_identities: Default::default(),
            max_inflight_requests: self.max_inflight_requests,
            leased_write_window: self.leased_write_window,
            leased_sync: self.leased_sync,
            leased_flush_min_frame_bytes: self.leased_flush_min_frame_bytes,
            max_inflight_bytes: self.max_inflight_bytes,
            connect_timeout_ms: self.connect_timeout_ms,
            io_timeout_ms: self.io_timeout_ms,
            leased_durability: self.leased_durability,
            lease_ahead: self.lease_ahead,
            polled_writes: self.polled_writes,
            inline_reads: self.inline_reads,
            queue_geometry: self.queue_geometry,
            archive_io_queues: self.archive_io_queues,
            archive_queue_size: self.archive_queue_size,
            archive_read_io_cap: self.archive_read_io_cap,
        }))
    }

    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        self.queue_geometry.validate()?;
        for (partition, identity) in &self.owner_identities {
            if identity.host_id == [0; 16]
                || !identity.host_nqn.starts_with("nqn.")
                || identity.host_nqn.len() > 223
                || !identity
                    .host_nqn
                    .bytes()
                    .all(|b| b.is_ascii_graphic() && b != b',' && b != b'=')
                || self
                    .owner_identities
                    .range(..partition)
                    .any(|(_, previous)| {
                        previous.host_nqn == identity.host_nqn
                            || previous.host_id == identity.host_id
                    })
            {
                return Err("invalid or duplicate live NVMe-oF owner initiator identity");
            }
        }
        if self.polled_writes && self.queue_geometry.poll_queues == 0 {
            return Err("polled live writes require a poll queue");
        }
        if self.queue_geometry.poll_queues > 0 && !self.inline_reads {
            return Err("polled live reads require inline reads");
        }
        if self
            .archive_io_queues
            .is_some_and(|queues| !(1..=16).contains(&queues))
        {
            return Err("invalid archive I/O queue count");
        }
        if self
            .archive_queue_size
            .is_some_and(|size| !(2..=MAX_ARCHIVE_QUEUE_SIZE).contains(&size))
        {
            return Err("invalid archive queue size");
        }
        if self
            .archive_read_io_cap
            .is_some_and(|cap| !(1..=16).contains(&cap))
        {
            return Err("invalid archive read I/O cap");
        }
        if self.host_id == [0; 16]
            || !self.host_nqn.starts_with("nqn.")
            || self.host_nqn.len() > 223
            || !self
                .host_nqn
                .bytes()
                .all(|b| b.is_ascii_graphic() && b != b',' && b != b'=')
            || !(1..=32768).contains(&self.max_inflight_requests)
            || self
                .leased_write_window
                .is_some_and(|window| window == 0 || window > self.max_inflight_requests)
            || self.max_inflight_bytes == 0
            || !(1..=300_000).contains(&self.connect_timeout_ms)
            || !(1..=300_000).contains(&self.io_timeout_ms)
        {
            return Err("invalid live NVMe-oF initiator configuration");
        }
        Ok(())
    }
}

/// Per-owner queue CPU lists for lane pinning. Either controller may be
/// absent when its lease is not cached at open.
#[derive(Clone)]
pub(crate) struct LanePinQueues {
    pub archive: Option<Vec<Vec<usize>>>,
    pub current: Option<Vec<Vec<usize>>>,
}

#[cfg(test)]
thread_local! {
    static LANE_PIN_QUEUES_OVERRIDE: std::cell::RefCell<Option<LanePinQueues>> =
        const { std::cell::RefCell::new(None) };
}

/// Test only: replace the lane pin queue CPU lists for the current thread.
#[cfg(test)]
pub(crate) fn set_lane_pin_queues_override(queues: Option<LanePinQueues>) {
    LANE_PIN_QUEUES_OVERRIDE.with(|slot| *slot.borrow_mut() = queues);
}

pub(crate) struct LiveWriteQueue {
    target: crate::distributed::nvmeof::live_connect::LiveConnectTarget,
    io: crate::distributed::nvmeof::live_io::LiveIo,
    /// The controller lease this queue's namespace was opened through. Read on
    /// an error path to tell a media verdict from a controller the kernel has
    /// already stopped.
    lease: Option<std::sync::Arc<crate::distributed::nvmeof::live_pool::LiveControllerLease>>,
    // Only a failed, admitted leased write owns this snapshot. Detachment moves
    // it with the DMA queue; terminal counts are published once, without timing.
    failed_accounting: Option<FailedWriteAccounting>,
    /// Write-EIO counters of `io` already published to `live_counters`. A page
    /// rewrite spans harvest passes and may end in a drained queue, so the
    /// baseline outlives one pass and every increment is published once.
    write_eio_published: (u64, u64),
    /// Test override for the controller-lost probe: a local-file fixture has no
    /// kernel controller to inspect.
    #[cfg(test)]
    controller_lost: Option<bool>,
    #[cfg(test)]
    drain_pause: Option<WriteDrainPause>,
}

struct FailedWriteAccounting {
    before: crate::distributed::nvmeof::live_io::LiveIoStats,
    counters: std::sync::Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>,
}

#[cfg(test)]
struct WriteDrainPause {
    entered: std::sync::mpsc::SyncSender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

impl LiveWriteQueue {
    /// The caller owns this detached queue, not the client mutex, while waiting.
    pub(crate) fn drain_failed(&mut self) -> Result<(), super::TcpError> {
        #[cfg(test)]
        if let Some(pause) = self.drain_pause.take() {
            pause
                .entered
                .try_send(())
                .map_err(super::TcpError::component)?;
            pause
                .release
                .recv_timeout(std::time::Duration::from_secs(10))
                .map_err(super::TcpError::component)?;
        }
        let result = self.io.shutdown().map_err(super::TcpError::component);
        if self.io.outstanding() == 0 {
            self.publish_failed_counts();
        }
        result.map(|_| ())
    }

    fn publish_failed_counts(&mut self) {
        let Some(accounting) = self.failed_accounting.take() else {
            return;
        };
        let after = self.io.stats();
        accounting.counters.record_write_eio(
            after
                .write_eio_retries
                .saturating_sub(self.write_eio_published.0),
            after
                .write_eio_exhausted
                .saturating_sub(self.write_eio_published.1),
        );
        self.write_eio_published = (after.write_eio_retries, after.write_eio_exhausted);
        let before = &accounting.before;
        accounting.counters.record_write(
            after
                .completed_write_ops
                .saturating_sub(before.completed_write_ops),
            after
                .completed_write_bytes
                .saturating_sub(before.completed_write_bytes),
        );
        accounting.counters.record_terminal_write_outcomes(
            after
                .failed_write_ops
                .saturating_sub(before.failed_write_ops),
            after.short_write_ops.saturating_sub(before.short_write_ops),
            after
                .short_write_bytes
                .saturating_sub(before.short_write_bytes),
        );
    }
}

impl Drop for LiveWriteQueue {
    fn drop(&mut self) {
        // Direct Client drop also retains DMA to terminal retirement. Worker
        // failures detach first, so this never waits under their client mutex.
        if self.io.outstanding() != 0 && self.io.shutdown().is_err() {
            std::process::abort();
        }
        self.publish_failed_counts();
    }
}

#[derive(Clone, Copy, Debug)]
struct LeasedPrefix {
    end: u64,
    count: u64,
    digest: [u8; 32],
}

#[derive(Clone, Copy)]
struct PendingAdoption {
    through: u64,
    close: bool,
    lease_next: bool,
    target: PendingTarget,
}

/// A close declaration this coordinator sent whose outcome it has not
/// validated. A lost or transiently failed reply leaves the owner possibly
/// closed, so a resume re-issues exactly this declaration. The owner answers a
/// repeated close from its stored adoption, so the retry scans and writes
/// nothing.
///
/// `lease_next` says whether the same request also granted a successor. Such a
/// rollover close is recorded but never replayed: the replay would ask for a
/// second successor, and the owner refuses a second grant while the first is
/// open. A `Closing` close never leases a successor.
#[derive(Clone, Debug)]
struct PendingClose {
    target: PendingTarget,
    epoch: u64,
    token: [u8; 16],
    through: u64,
    lease_next: bool,
    witness: Option<crate::distributed::nvmeof::live_storage::LiveCommitWitness>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PendingTarget {
    Current,
    Closing,
    Prelease,
}

/// One caller group of a sealed frame: the version its receipts start at, how
/// many receipts it covers, and the handle its callers park on.
///
/// It rides the frame's [`Slot`] from seal to release, so the worker keeps no
/// parallel submission-order deque of its own.
pub(crate) type LeasedMembers = Vec<(
    crate::distributed::codec::BatchVersion,
    usize,
    crate::distributed::remote_db::write_core::completion::GroupCompletion,
)>;

/// One reserved frame, from seal until its receipts are released.
///
/// A slot names the extent grant that owns its bytes, so a rollover never moves
/// a frame's bookkeeping to an extent the frame was not written to.
struct Slot {
    /// The completion-queue identity the submission returns.
    id: u64,
    token: [u8; 16],
    start: u64,
    end: u64,
    prefix: LeasedPrefix,
    receipts: Vec<super::DurableBatch>,
    members: LeasedMembers,
    deadline: Instant,
    submitted_at: Instant,
    completed: bool,
    durable_at_completion: bool,
    sample: Option<crate::distributed::write_timeline::LiveGroupSample>,
    /// The frame carries a sampled put, so its completion is that put's stage.
    sampled: bool,
    frame_len: usize,
    /// Exact encoded length before block rounding, for the padding evidence of
    /// this frame's release. Zero on a skip slot.
    encoded_len: usize,
    /// User key and value bytes the frame's members carry.
    payload_bytes: u64,
    /// Mutations the frame carries.
    frame_members: u64,
}

/// The §5.5 seal predicate over the facts an owner observes. `k_target` is the
/// adaptive bound of the same turn; `max_wait_us == 0` disables the deadline so
/// the decision never reads a timer.
fn seal_now(
    in_flight: usize,
    k_target: usize,
    max_wait_us: u64,
    frame_full: bool,
    waited_us: u64,
) -> bool {
    frame_full
        || in_flight == 0
        || in_flight < k_target
        || (max_wait_us != 0 && waited_us >= max_wait_us)
}

/// The frames in reservation order, bounded by the number of slots.
///
/// `next_seq - release_seq` is the in-flight count. The assembler is the only
/// writer: reservation appends at `next_seq` and release pops at `release_seq`,
/// so the physical order of the ring is the owner's sequence order (I1).
struct SlotRing {
    slots: Box<[Option<Slot>]>,
    next_seq: u64,
    release_seq: u64,
}

/// Maximum live slots. Every owner append window is bounded by
/// `APPEND_COMMAND_WINDOW`, so a larger window only makes the ring full sooner
/// and defers submission; it never grows the ring.
const LEASED_SLOT_COUNT: usize = crate::distributed::tcp::APPEND_COMMAND_WINDOW;

impl Default for SlotRing {
    fn default() -> Self {
        Self {
            slots: Box::new(std::array::from_fn::<Option<Slot>, LEASED_SLOT_COUNT, _>(
                |_| None,
            )),
            next_seq: 0,
            release_seq: 0,
        }
    }
}

impl SlotRing {
    fn len(&self) -> usize {
        usize::try_from(self.next_seq - self.release_seq).unwrap_or(usize::MAX)
    }

    fn is_empty(&self) -> bool {
        self.next_seq == self.release_seq
    }

    fn is_full(&self) -> bool {
        self.len() == self.slots.len()
    }

    /// Append one sealed frame. Full is the caller's admission decision, so it
    /// is an error here: a silent drop would strand the frame's callers.
    fn push(&mut self, slot: Slot) -> Result<(), super::TcpError> {
        let index = usize::try_from(self.next_seq % self.slots.len() as u64)
            .map_err(|_| super::TcpError::new("leased slot index overflow"))?;
        if self.slots[index].is_some() {
            return Err(super::TcpError::new("leased slot ring is full"));
        }
        self.slots[index] = Some(slot);
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .ok_or_else(|| super::TcpError::new("leased slot sequence overflow"))?;
        Ok(())
    }

    fn front(&self) -> Option<&Slot> {
        if self.is_empty() {
            return None;
        }
        let index = usize::try_from(self.release_seq % self.slots.len() as u64).ok()?;
        self.slots[index].as_ref()
    }

    /// The frame `offset` places behind the release front, for tests.
    #[cfg(test)]
    fn at(&self, offset: usize) -> Option<&Slot> {
        let seq = self.release_seq.checked_add(offset as u64)?;
        if seq >= self.next_seq {
            return None;
        }
        let index = usize::try_from(seq % self.slots.len() as u64).ok()?;
        self.slots[index].as_ref()
    }

    /// Mutable form of [`SlotRing::at`], for tests.
    #[cfg(test)]
    fn at_mut(&mut self, offset: usize) -> Option<&mut Slot> {
        let seq = self.release_seq.checked_add(offset as u64)?;
        if seq >= self.next_seq {
            return None;
        }
        let index = usize::try_from(seq % self.slots.len() as u64).ok()?;
        self.slots[index].as_mut()
    }

    /// The newest reservation, for a test that mutates the frame it just
    /// submitted.
    #[cfg(test)]
    fn back_mut(&mut self) -> Option<&mut Slot> {
        if self.is_empty() {
            return None;
        }
        let seq = self.next_seq.checked_sub(1)?;
        let index = usize::try_from(seq % self.slots.len() as u64).ok()?;
        self.slots[index].as_mut()
    }

    #[cfg(test)]
    fn front_mut(&mut self) -> Option<&mut Slot> {
        if self.is_empty() {
            return None;
        }
        let index = usize::try_from(self.release_seq % self.slots.len() as u64).ok()?;
        self.slots[index].as_mut()
    }

    /// Remove the release-order front. The caller has already proven it
    /// durable and committed.
    fn pop_front(&mut self) -> Option<Slot> {
        let index = usize::try_from(self.release_seq % self.slots.len() as u64).ok()?;
        let slot = self.slots[index].take()?;
        self.release_seq = self.release_seq.checked_add(1)?;
        Some(slot)
    }

    fn iter(&self) -> impl Iterator<Item = &Slot> {
        (self.release_seq..self.next_seq).filter_map(|seq| {
            let index = usize::try_from(seq % self.slots.len() as u64).ok()?;
            self.slots[index].as_ref()
        })
    }

    fn iter_mut(&mut self) -> impl Iterator<Item = &mut Slot> {
        self.slots.iter_mut().filter_map(Option::as_mut)
    }

    fn find_mut(&mut self, id: u64) -> Option<&mut Slot> {
        self.iter_mut()
            .find(|slot| slot.id == id && !slot.completed)
    }

    /// Whether any frame of `token` is still in the ring. A closing extent is
    /// adopted and recycled only when this is false.
    fn has_token(&self, token: [u8; 16]) -> bool {
        self.iter().any(|slot| slot.token == token)
    }
}

struct Extent {
    lease: super::LiveLeased,
    /// Whether a write queue was ever opened for this extent. A never-bound
    /// extent has no written bytes and closes by control adoption without
    /// opening a fabrics connection.
    queue_bound: bool,
    /// Reservation front: the next byte no frame has claimed. One CAS per
    /// sealed frame (design §5.4); the assembler is the only writer today, and
    /// the atomic keeps a second sealer legal without a redesign.
    wal_cursor: std::sync::atomic::AtomicU64,
    written_end: u64,
    acknowledged: LeasedPrefix,
    reserved: LeasedPrefix,
    adopted: LeasedPrefix,
    /// The durable witness: every frame below `committed.end` has a durable
    /// commit record, so its receipts may be released. `written_end` never
    /// passes it because release advances both together.
    committed: LeasedPrefix,
    /// Window 1 at the synchronous tier: at most one frame is in flight, so no
    /// gap can exist. The extent's install record is the whole ledger cost of
    /// the epoch; the release gate follows the tier's own durability and
    /// recovery uses the legacy contiguous bound. A contiguous extent must
    /// never be treated as a `committed_end` bound that could exclude an
    /// acknowledged frame.
    contiguous: bool,
    /// A resume closed this extent at the owner while its rewritten slots
    /// still wait in the release deque. The slots are kept against this extent
    /// until released; the owner already promoted the successor, so its frames
    /// can be declared without another close.
    closed_at_owner: bool,
    /// Highest end handed to the commit committer and not yet superseded. A
    /// record already handed off is never handed off again.
    sent: u64,
    declared_through: u64,
    /// A packed rollover was decided for this grant: no frame may be appended
    /// to it again, not even one that still fits. The switch then flushes what
    /// is appended and waits for the page writes in flight, so its settle
    /// predicate converges under continuous load instead of racing new bytes.
    rollover: bool,
    /// At most 1024 boundaries; full current history settles before submission.
    prefixes: std::collections::VecDeque<LeasedPrefix>,
}

impl Extent {
    /// The reservation front, read once. Only the assembler reserves today, so
    /// this is a plain read on the fast path.
    fn cursor(&self) -> u64 {
        // Acquire pairs with the releasing CAS below and with any reader that
        // derives committed bytes from the reservation.
        self.wal_cursor.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Reserve `len` bytes at the front of this grant. `None` when the frame
    /// does not fit: the caller switches or defers, never rewinds (I2).
    fn reserve(&self, len: u64) -> Option<u64> {
        let mut cursor = self.cursor();
        loop {
            let end = cursor.checked_add(len)?;
            if end > self.lease.extent.end {
                return None;
            }
            match self.wal_cursor.compare_exchange_weak(
                cursor,
                end,
                // AcqRel publishes the reservation and observes a competing
                // one; a failed attempt only needs the fresh value.
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            ) {
                Ok(_) => return Some(cursor),
                Err(actual) => cursor = actual,
            }
        }
    }
}

pub(crate) enum LeasedSubmit {
    Submitted(u64),
    Deferred(Vec<super::CompleteBatch>),
}

/// One write of one encoded frame: the identity its CQE returns, where it lands,
/// how much it covers, and the barrier and deadline it is submitted with.
#[derive(Clone, Copy)]
struct FrameWrite {
    id: u64,
    offset: u64,
    len: usize,
    sync: crate::distributed::nvmeof::live_io::LiveWriteSync,
    deadline: Instant,
}

/// What a submission copies into its DMA buffer before the write.
enum FrameSeal<'a> {
    /// One leased group: its member copies were dispatched to the copy lanes
    /// (or filled inline) before this submission, and the seal places them.
    Group {
        group: &'a crate::distributed::group::LiveFrame,
        assembly: &'a mut leased_lanes::FrameAssembly,
    },
    /// A frame a resume resends from the retained set. A resume is off the hot
    /// path, and its bytes must be identical to the original submission, so it
    /// re-encodes deterministically instead of asking the copy lanes.
    Retained(&'a crate::distributed::group::LiveFrame),
    /// A packed page write: the exact page-range bytes to reproduce, including
    /// the already-written prefix of its first page. The bytes are copied
    /// verbatim, because a rewrite must not depend on the frame alone.
    Packed(&'a [u8]),
    /// The fixed 4 KiB extent tail marker: zeros with the skip header. It has
    /// no member copies, so it is written directly on the ordering thread.
    Skip,
}

/// What a resume re-sends for one retained write.
enum RetainedBytes {
    /// The block layout's frame: re-encoding is deterministic and costs no
    /// hot-path copy, and the owner's receipt digest proves the identity.
    Frame(crate::distributed::group::LiveFrame),
    /// A packed page write: the exact bytes of the whole block range, including
    /// the already-written prefix of its first page. A rewrite must reproduce
    /// that prefix, so the frame alone is not enough.
    Packed {
        /// Page-aligned absolute start of `bytes`.
        start: u64,
        bytes: Vec<u8>,
    },
    /// The extent's fixed 4 KiB tail marker. It carries no frame bytes but is
    /// a write like any other: a detached queue must resend it in stream order
    /// before the next extent's frames are trusted.
    Skip,
}

impl RetainedBytes {
    fn byte_len(&self) -> usize {
        match self {
            Self::Frame(frame) => frame.len(),
            Self::Packed { bytes, .. } => bytes.len(),
            Self::Skip => crate::distributed::group::LIVE_BLOCK_SIZE,
        }
    }
}

/// One submitted write that the owner has not adopted yet, kept so a resume can
/// rewrite it as identical bytes at its identical offset (W1).
struct RetainedFrame {
    /// The extent grant that owns these bytes; it names the binding a rewrite
    /// opens and keeps two extents' frames apart during a rollover.
    token: [u8; 16],
    start: u64,
    end: u64,
    /// The sync the original submission used, so a resent `synchronous` frame
    /// still implies the same barrier before its receipt is released.
    durable_at_completion: bool,
    payload: RetainedBytes,
}

/// One frame a resume resent, as the test observes it: the grant it belongs to,
/// its absolute start, its length and the completion id the resend used.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
struct ResumeRewrite {
    token: [u8; 16],
    start: u64,
    len: usize,
    id: u64,
}

/// One packed page write in flight, design §17.2. Its page range is disjoint
/// from every other in-flight write's range, and a page is never written twice
/// at the same time. One writer (the assembler) owns the list.
struct PackedPendingWrite {
    /// Completion-queue identity of the page write.
    id: u64,
    /// Page-aligned absolute start of the write.
    start: u64,
    /// Page-aligned absolute end of the write, exclusive.
    end: u64,
    /// Absolute end of the frame bytes the write covers. Bytes of its last
    /// page at or above it are the zero padding of the page write.
    through: u64,
    /// The submission's I/O deadline and instant: a page write owes one CQE
    /// exactly like a frame, so a wait parks on it and an expiry takes the
    /// same failure path.
    deadline: Instant,
    submitted_at: Instant,
}

/// Packed frame assembly and page rewrite state of one extent grant.
///
/// `buffer` starts at the page boundary `start` and holds every byte from
/// there to `appended_end()`. A flush writes whole pages; bytes below the
/// locally appended frontier are reproduced identically, so a later rewrite of
/// the same page cannot change an earlier frame (design §16.1). Once a write
/// completes, the buffer keeps only the page that holds the contiguous written
/// frontier, which is the only part a later write must reproduce.
///
/// Writes of distinct pages overlap (design §17.2): `inflight` holds up to the
/// configured bound, their page ranges are disjoint, and a new write starts at
/// the first page above every in-flight write. A completion can arrive out of
/// order, so `done` keeps the completed byte intervals and `written_end` is the
/// contiguous frontier that completed writes cover.
#[derive(Default)]
struct PackedPages {
    token: [u8; 16],
    /// Page-aligned absolute start of `buffer`.
    start: u64,
    buffer: Vec<u8>,
    /// Absolute end of the frame bytes appended so far.
    appended_end: u64,
    /// Absolute end of the contiguous frame-byte prefix that completed page
    /// writes cover. It never regresses, and no frame above it is released.
    written_end: u64,
    /// Page writes the device has not completed yet, in issue order.
    inflight: Vec<PackedPendingWrite>,
    /// Highest appended byte included in a submitted page write with no
    /// unsubmitted hole below it. Used only to attribute a deferred frame's
    /// wait when a page write finally submits its bytes.
    flushed_through: u64,
    /// Completed byte intervals above `written_end`, union-merged and sorted.
    /// Each one waits for an in-flight write below it, so the vector is bounded
    /// by the in-flight bound: at most one interval per unmerged hole.
    done: Vec<(u64, u64)>,
}

impl PackedPages {
    fn reset(&mut self, token: [u8; 16], start: u64) {
        self.token = token;
        self.start = start;
        self.buffer.clear();
        self.appended_end = start;
        self.written_end = start;
        self.inflight.clear();
        self.done.clear();
        self.flushed_through = start;
    }

    /// Highest appended byte covered by submitted page writes with no
    /// unsubmitted hole below it. A submitted write copies its bytes at
    /// submission, so an in-flight write closes a wait before its CQE. A write
    /// above an uncovered hole does not advance the frontier past it.
    fn submitted_frontier(&self) -> u64 {
        let mut frontier = self.written_end;
        for _ in 0..=self.done.len() + self.inflight.len() {
            let mut advanced = false;
            for &(start, end) in &self.done {
                if start <= frontier && end > frontier {
                    frontier = end;
                    advanced = true;
                }
            }
            for write in &self.inflight {
                if write.start <= frontier && write.through > frontier {
                    frontier = write.through;
                    advanced = true;
                }
            }
            if !advanced {
                break;
            }
        }
        frontier.min(self.appended_end)
    }

    /// Absolute offset at which the next frame starts.
    fn appended_end(&self) -> u64 {
        self.appended_end
    }

    /// Append one exact frame at `cursor`. The caller has already reserved
    /// `cursor` in the extent, so the bytes here are exactly the bytes the
    /// reservation names. The member bodies are placed by the copy lanes (or
    /// inline when a lane did not return in time), exactly as the block layout
    /// seals its frame; only the page prefix is the flush's own copy.
    fn append(
        &mut self,
        cursor: u64,
        frame: &crate::distributed::group::LiveFrame,
        lanes: &mut leased_lanes::LeasedLanes,
        assembly: &mut leased_lanes::FrameAssembly,
    ) -> Result<(), super::TcpError> {
        if self.buffer.is_empty() {
            if !cursor.is_multiple_of(crate::distributed::group::packed::PACKED_PAGE_BYTES) {
                return Err(super::TcpError::new(
                    "packed page buffer starts off a page boundary",
                ));
            }
            self.start = cursor;
        }
        if cursor != self.appended_end {
            return Err(super::TcpError::new(
                "packed append moved the write frontier",
            ));
        }
        let at = self.buffer.len();
        let end = at
            .checked_add(frame.len())
            .ok_or_else(|| super::TcpError::new("packed page buffer overflow"))?;
        if self.buffer.len() < end {
            self.buffer.resize(end, 0);
        }
        lanes.seal(frame, assembly, &mut self.buffer[at..end])?;
        self.appended_end = cursor
            .checked_add(frame.len() as u64)
            .ok_or_else(|| super::TcpError::new("packed frame end overflow"))?;
        Ok(())
    }

    /// The page range the next flush writes: whole pages covering the lowest
    /// appended byte not covered by a completed write, capped by the queue's
    /// write bound. `None` when nothing is uncovered or every such page
    /// overlaps an in-flight write, so a page is never written twice at the
    /// same time (design §17.2).
    ///
    /// A range above a covered interval may be written while a lower hole is
    /// blocked by an in-flight write; the two are disjoint pages. A hole below
    /// a higher in-flight write is writable as soon as its own page is free,
    /// even while that higher write still covers the appended frontier.
    fn flush_range(&self, limit: usize, max_write: u64) -> Option<(u64, u64)> {
        if self.inflight.len() >= limit || self.written_end >= self.appended_end {
            return None;
        }
        let page = crate::distributed::group::packed::PACKED_PAGE_BYTES;
        let max_write = max_write / page * page;
        if max_write == 0 {
            return None;
        }
        let mut cursor = self.written_end;
        for &(done_start, done_end) in &self.done {
            if done_end <= cursor {
                continue;
            }
            if done_start > cursor {
                let gap_end = done_start.min(self.appended_end);
                if gap_end > cursor
                    && let Some(range) = self.writable_pages(
                        crate::distributed::group::packed::page_floor(cursor),
                        crate::distributed::group::packed::page_ceil(gap_end),
                        max_write,
                    )
                {
                    return Some(range);
                }
                if gap_end >= self.appended_end {
                    return None;
                }
            }
            cursor = cursor.max(done_end);
            if cursor >= self.appended_end {
                return None;
            }
        }
        if cursor < self.appended_end {
            return self.writable_pages(
                crate::distributed::group::packed::page_floor(cursor),
                crate::distributed::group::packed::page_ceil(self.appended_end),
                max_write,
            );
        }
        None
    }

    /// The lowest whole-page range inside `[start, end)` that overlaps no
    /// in-flight page write, capped at `max_write` bytes.
    fn writable_pages(&self, mut start: u64, end: u64, max_write: u64) -> Option<(u64, u64)> {
        if start >= end {
            return None;
        }
        for _ in 0..=self.inflight.len() {
            if start >= end {
                return None;
            }
            let mut blocking: Option<(u64, u64)> = None;
            for write in &self.inflight {
                if write.start < end
                    && write.end > start
                    && blocking.is_none_or(|(low, _)| write.start < low)
                {
                    blocking = Some((write.start, write.end));
                }
            }
            let Some((blocked_start, blocked_end)) = blocking else {
                let limit = start.saturating_add(max_write).min(end);
                return (limit > start).then_some((start, limit));
            };
            if blocked_start > start {
                let limit = blocked_start.min(end).min(start.saturating_add(max_write));
                if limit > start {
                    return Some((start, limit));
                }
            }
            start = start.max(blocked_end);
        }
        None
    }

    /// Whether a flush can run now.
    fn can_flush(&self, limit: usize) -> bool {
        self.flush_range(limit, u64::MAX).is_some()
    }

    /// Bytes above every submitted write's fill point. A new flush adds them;
    /// bytes below that point wait for an in-flight write's completion.
    fn unwritten_bytes(&self) -> u64 {
        let covered = self
            .inflight
            .iter()
            .map(|write| write.through)
            .max()
            .unwrap_or(self.written_end)
            .max(self.written_end);
        self.appended_end.saturating_sub(covered)
    }

    /// Record one completed page write and advance the contiguous written
    /// frontier over every completed interval it now touches. Returns the entry
    /// that completed, or `None` when `id` is not in flight.
    fn complete(&mut self, id: u64) -> Option<PackedPendingWrite> {
        let index = self.inflight.iter().position(|write| write.id == id)?;
        let entry = self.inflight.remove(index);
        let (mut low, mut high) = (entry.start, entry.through);
        let mut index = 0;
        while index < self.done.len() {
            let (done_start, done_through) = self.done[index];
            if done_through < low || done_start > high {
                index += 1;
            } else {
                low = low.min(done_start);
                high = high.max(done_through);
                // `done` stays sorted: `flush_range` and `covers` walk it in
                // order, so a removal must not move the last interval in front.
                self.done.remove(index);
            }
        }
        if low <= self.written_end {
            self.written_end = self.written_end.max(high);
        } else {
            self.done.push((low, high));
            self.done.sort_unstable();
        }
        Some(entry)
    }

    /// Whether every byte of `[start, end)` is covered by a completed page
    /// write. Intervals are disjoint and sorted, so one forward walk decides.
    fn covers(&self, start: u64, end: u64) -> bool {
        let mut reach = start.max(self.written_end);
        for &(interval_start, interval_end) in &self.done {
            if interval_start > reach {
                break;
            }
            reach = reach.max(interval_end);
            if reach >= end {
                return true;
            }
        }
        reach >= end
    }

    /// Forget an in-flight write whose completion failed: its bytes are
    /// unknown, so no frame it covers may be released. The resume rewrites the
    /// retained page at the same offset.
    fn abort(&mut self, id: u64) {
        self.inflight.retain(|write| write.id != id);
    }

    /// Drop every in-flight record after a break detached the queue that owned
    /// their CQEs. The retained writes and the buffered pages are rewritten at
    /// their own offsets, so no completion can advance the frontier.
    fn abandon_inflight(&mut self) {
        self.inflight.clear();
        self.done.clear();
    }

    /// Drop everything below the page that holds the contiguous written
    /// frontier. Bytes below it are on disk, and every flush copies its own
    /// bytes before submission, so no in-flight write needs the buffer.
    fn trim_to(&mut self, frontier: u64) {
        let keep_from = crate::distributed::group::packed::page_floor(frontier);
        if keep_from > self.start {
            let drop = usize::try_from(keep_from - self.start).unwrap_or(usize::MAX);
            let drop = drop.min(self.buffer.len());
            self.buffer.drain(..drop);
            self.start = keep_from;
        }
    }
}

/// Why a packed frame's page write was not issued at its submission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PackedWaitKind {
    /// W2: the flush policy deferred the frame because the owner queue was
    /// non-empty and fewer than one page of bytes was unwritten.
    Accumulation,
    /// W3: a flush was due, but an in-flight page write of the extent blocked
    /// it (page overlap or the in-flight page-write bound).
    Overlap,
}

/// One packed frame waiting for the page write that submits its last byte.
struct PackedWait {
    /// Absolute end of the frame; the wait ends once a submitted page write
    /// advances the content frontier to this byte.
    end: u64,
    started: Instant,
    kind: PackedWaitKind,
}

/// The earliest deadline of a packed page write the device still owes. A free
/// function so a caller can borrow `packed` beside the writer's mutable queue
/// borrow, exactly as `slot_has_flight` does.
fn packed_write_deadline(packed: &PackedPages) -> Option<Instant> {
    packed.inflight.iter().map(|write| write.deadline).min()
}

/// Whether a slot's bytes have been handed to the device. A packed frame waits
/// in its page buffer until the flush policy fires; its deadline has not
/// started, so a wait must not probe it as a lost flight. Free function so the
/// slot walk can borrow `packed` beside the writer's mutable queue borrow.
fn slot_has_flight(
    packing: crate::distributed::remote_db::FramePacking,
    packed: &PackedPages,
    slot: &Slot,
) -> bool {
    !packing.is_pack()
        || slot.completed
        // A skip marker carries no frame bytes: it is its own submission and
        // waits for its own CQE, which no page write covers.
        || slot.frame_len == 0
        || slot.end <= packed.written_end
        || packed
            .inflight
            .iter()
            .any(|write| write.start < slot.end && slot.start < write.end)
}

/// Fold one measured leased write span into the EWMA.
///
/// Integer arithmetic keeps the budget comparison exact for sub-microsecond
/// spans. Alpha is `1/8` ([`LEASED_WRITE_SPAN_EWMA_SHIFT`]), so one outlier
/// moves the estimate by an eighth of its distance from the history.
fn leased_write_span_ewma(previous: Option<u64>, sample: u64) -> u64 {
    let Some(previous) = previous else {
        return sample;
    };
    let delta = previous.abs_diff(sample) >> LEASED_WRITE_SPAN_EWMA_SHIFT;
    if sample >= previous {
        previous.saturating_add(delta)
    } else {
        previous.saturating_sub(delta)
    }
}

/// The existing per-owner worker owns this state, with no additional lock.
#[derive(Default)]
pub(super) struct LeasedWriter {
    current: Option<Extent>,
    closing: Option<Extent>,
    next: Option<super::LiveLeased>,
    receipt_config: Option<super::PartitionConfig>,
    pending: Option<PendingAdoption>,
    pending_started: Option<Instant>,
    /// The close whose reply this client has not validated. A resume re-issues
    /// it instead of probing, because the owner answers a closed extent only
    /// with the stored summary.
    pending_close: Option<PendingClose>,
    /// First asynchronous adoption submission that found the control slot
    /// busy. Cleared by the successful submit that records the wait, and by a
    /// synchronous settle that closes the extent itself.
    pending_intent: Option<Instant>,
    /// Deadline of the close currently running. A close that must rebind a
    /// released queue retries connect rejection up to this deadline.
    close_deadline: Option<Instant>,
    /// A retained-frame deferral asked the next adoption to flush the written
    /// prefix. Retained frames free only on adoption, and a legal frame above
    /// the remaining retention budget would otherwise defer forever below the
    /// coalescing trigger. Cleared by the submission that serves it, or when no
    /// written prefix is unadopted.
    flush_requested: bool,
    /// The committed-prefix witness (§6.1). One writer: this worker owns the
    /// release order, so it owns the append order. The synchronous witness
    /// path moves this ledger into `committer` at the first extent, and then
    /// appends nothing here.
    commit: CommitLedger,
    /// Recovery contract of this stream. `Native` (the default) writes no
    /// ledger record and declares no witness, so the release gate is exactly
    /// the tier's own durability rule and recovery uses the owner's contiguous
    /// CRC-valid prefix. `CommittedWitness` is the opt-in stricter bound.
    recovery: crate::distributed::remote_db::RecoveryContract,
    /// Group committer of the synchronous witness path. `None` for the native
    /// tier, contiguous epochs and volatile test ledgers.
    committer: Option<CommitCommitter>,
    /// Two deques, allocated at configuration and recycled after validated close.
    prefix_buffers: [std::collections::VecDeque<LeasedPrefix>; 2],
    /// Frames sealed and not yet released, in reservation order. A slot owns
    /// its extent token, its receipt prefix and its caller handles.
    slots: SlotRing,
    /// Bounded member-copy lanes (S4). The ordering thread dispatches a frame's
    /// member copies here, does its own per-frame work while they run, and then
    /// seals. Only this state and the frame path touch it.
    lanes: leased_lanes::LeasedLanes,
    /// Caller handles exported by one release walk, keyed by the frame they
    /// belong to. Only frames that carried caller groups appear: a direct
    /// client's own submissions have none. The worker takes them once per turn.
    released_members: Vec<(u64, LeasedMembers)>,
    completions: Vec<crate::distributed::nvmeof::live_io::LiveCompletion>,
    flight_bound: usize,
    next_flight_id: u64,
    /// Capture is immutable until the flush completes; later completions need
    /// another flush even if the device happened to persist them too.
    flush_in_flight: Option<(u64, u64, Instant)>,
    flush_submitted_at: Option<Instant>,
    /// EWMA of one leased write span (submission return to CQE harvest),
    /// integer nanoseconds with alpha 1/8. The pre-park spin reads it to decide
    /// whether the completion it would wait for falls inside its budget.
    ///
    /// c1 spends 23.9-25.9 us per frame against a 4 us budget, so a spin there
    /// can only see a completion that is already overdue: it hit 0.04% of
    /// 1.264 M waits and cost 0.64-0.83 us of SQE dwell per frame. c16 spends
    /// 41.6-42.1 us and hit 12% of 1.03 M waits, so the gate keeps the spin
    /// there (NativeResidual report, sections 2, 3 (C10) and 5 (F2)). `None`
    /// until the first frame completes: with no history the gate never spins.
    leased_write_span_ewma_ns: Option<u64>,
    flushed_through_seq: u64,
    worker_wake: Option<std::os::fd::RawFd>,
    worker_wake_registered: bool,
    queue_rebound: bool,
    /// Frames submitted but not yet adopted, oldest first. Bound:
    /// `resume_retain_bytes`; full retention turns the next submission into
    /// `LeasedSubmit::Deferred`, never into an unbounded queue.
    retained: std::collections::VecDeque<RetainedFrame>,
    retained_bytes: usize,
    /// Packed frame assembly. Unused in the block layout, where `off` keeps the
    /// writer byte-identical to the earlier implementation.
    packed: PackedPages,
    /// Packed frames whose covering page write has not been submitted yet,
    /// with the gate that deferred them (W2/W3 evidence). Bounded by the
    /// leased flight window; cleared when an extent is installed.
    packed_waits: Vec<PackedWait>,
    /// A detached queue the reaper could not take. It is never dropped on the
    /// worker thread: `take_failed_writer` hands it to the shutdown drain.
    undrained: Option<LiveWriteQueue>,
    /// A resume detached the queue that owned the flights still in the deque,
    /// so no live DMA belongs to any flight. Cleared when a new frame is
    /// submitted, because that frame's CQE the new queue owes.
    queue_detached: bool,
    /// The NQN of the queue a data break detached, so the resume evicts only
    /// that subsystem's controller.
    detached_nqn: Option<String>,
    /// A resume is not re-entrant: it runs on the worker thread, inside the one
    /// client guard of the operation that broke.
    resuming: bool,
    /// Resumes without a frame submitted and adopted between them.
    resume_consecutive: u32,
    /// A probe resume kept the surviving queue and granted the outstanding
    /// work one more window, and no CQE has arrived since. A deadline that
    /// expires while it is set proves the queue does not progress, so the next
    /// resume detaches and rewrites instead of probing again (design 7.3).
    probe_unhealed: bool,
    /// The last failure of this client came from a resume that refused or
    /// failed, so the worker names that stage instead of the operation's own.
    resume_failed: bool,
    /// Test-only count of packed frames the seal gate withheld. Lets a worker
    /// test observe the decision without waiting on elapsed time.
    #[cfg(test)]
    packed_seal_withhelds: u64,
    /// Test-only: fail the next retained skip-marker rewrite once, so a test
    /// covers a second break while the marker is being resent.
    #[cfg(test)]
    fail_marker_rewrite_once: bool,
    #[cfg(test)]
    fail_declare_once: bool,
    /// Set by the read-only resume probe when its entry lease check refused, so
    /// the step log can name the bound that applied. Cleared at the start of
    /// every probe step. Read by the step log; it changes no decision.
    probe_bound_lease: bool,
    /// The transient break that triggered the resume now running or last
    /// failed, recorded before the resume runs so a resume failure can name
    /// the break it was healing. The worker's one thread owns this record; a
    /// successful resume clears it and the next break overwrites it.
    original_break: Option<resume::OriginalBreak>,
    #[cfg(test)]
    resume_retain_bytes: Option<usize>,
    /// The window a session resume grants outstanding work instead of one I/O
    /// deadline, so a test can observe the probe's escalation without waiting.
    #[cfg(test)]
    retime_window: Option<std::time::Duration>,
    /// Resume steps completed by the resume now running, so a test can act at
    /// a step boundary.
    #[cfg(test)]
    resume_steps: u32,
    /// The lease stamp to lapse once `resume_steps` reaches the given count.
    #[cfg(test)]
    lapse_lease_after: Option<(
        u32,
        std::sync::Arc<crate::distributed::remote_db::coordinator_lease::LeaseValidity>,
    )>,
    /// The resume attempt now running, counted from zero per resume. The
    /// episode's internal retry advances it, so a test can tell the attempt
    /// that met a condition from the one that retried it.
    #[cfg(test)]
    resume_attempt: u32,
    /// Steps each finished attempt completed, in attempt order.
    #[cfg(test)]
    attempt_steps: Vec<u32>,
    /// The attempt and completed-step count at which the test's lapse landed.
    #[cfg(test)]
    lapse_at: Option<(u32, u32)>,
    /// The lease stamp to lapse once `rewrites.len()` reaches the given count,
    /// so a test can land the lapse between two frames of one rewrite.
    #[cfg(test)]
    lapse_lease_after_rewrite: Option<(
        u32,
        std::sync::Arc<crate::distributed::remote_db::coordinator_lease::LeaseValidity>,
    )>,
    /// Rounds a resume re-probed a close the owner was still executing.
    #[cfg(test)]
    close_reprobes: u32,
    /// Notified once per declaration close the owner reported as in progress.
    #[cfg(test)]
    close_in_progress: Option<std::sync::mpsc::SyncSender<()>>,
    /// A test rendezvous before the declaration step: the resume announces that
    /// it is about to declare, then waits for the test, so a test can put the
    /// owner into a state that is otherwise a race to enter.
    #[cfg(test)]
    declaration_gate: Option<(
        std::sync::mpsc::SyncSender<()>,
        std::sync::mpsc::Receiver<()>,
    )>,
    /// A test rendezvous at the start of a resume probe, after the session was
    /// rebuilt: the resume announces the probe, then waits for the test. A test
    /// uses it to put the owner in a close that is already executing before the
    /// resume re-issues that close. A mutex lets the read-only probe path take
    /// it; test-only, never contended.
    #[cfg(test)]
    probe_gate: std::sync::Mutex<
        Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
    /// Extents a resume probed, in probe order.
    #[cfg(test)]
    resume_targets: Vec<PendingTarget>,
    /// Frames a resume resent, in submission order.
    #[cfg(test)]
    rewrites: Vec<ResumeRewrite>,
    /// Every completion id a write command used, in submission order.
    #[cfg(test)]
    submitted_ids: Vec<u64>,
    #[cfg(test)]
    next_write_result: Option<i32>,
    /// Report this result on the next frame write's first CQE only, even when
    /// it is negative. Test only: a transient CQE result whose rewrite runs.
    #[cfg(test)]
    next_write_result_once: Option<i32>,
    /// Fail the next queue open with the typed lost-controller error, which is
    /// what a verify of a deleting controller returns before any EIO exists.
    #[cfg(test)]
    fail_next_queue_open: bool,
    #[cfg(test)]
    next_submit_result: Option<i32>,
    /// A raw CQE result that overrides the next group flush's completion.
    #[cfg(test)]
    next_flush_result: Option<i32>,
    /// Force every synchronous frame onto the covering flush, so a K>1 test
    /// does not depend on the lone-frame FUA rule or on a queue drain race.
    #[cfg(test)]
    force_group_flush: bool,
    #[cfg(test)]
    delay_write: bool,
    #[cfg(test)]
    corrupt_next_digest: bool,
    /// Dispatch the next frame's member copies, then return it as deferred
    /// without sealing or submitting: the crash point where a filled stage has
    /// no WAL position (design test 3).
    #[cfg(test)]
    hold_dispatch: bool,
    #[cfg(test)]
    invalidate_adoption_token: bool,
    /// A test may pin the periodic coalescing trigger to one frame, so tests of
    /// the harvest, failure and close machinery keep one request per frame.
    #[cfg(test)]
    adoption_coalesce_frames: Option<usize>,
    /// Fail the next commit-ledger append, so a test proves no receipt is
    /// released when the witness cannot be written.
    #[cfg(test)]
    fail_commit: bool,
    #[cfg(test)]
    drain_pause: Option<WriteDrainPause>,
    #[cfg(test)]
    flight_adoption_waits: u64,
    /// Parks where the registered wake reported `POLLIN` on a wait with no
    /// flight outstanding. A test proves that a real work wake ended that
    /// wait, not the ring and not the deadline clamp; those increment
    /// `leased_worker_waits` too.
    #[cfg(test)]
    wake_pollins: u32,
    /// Skip the pre-park spin, so a test reaches the ring enter with a
    /// completion already posted.
    #[cfg(test)]
    skip_wait_spin: bool,
    #[cfg(test)]
    largest_close_profile: super::AdoptProfile,
    /// Discard the next prelease reply, as a session break loses it, and record
    /// it instead of applying it.
    #[cfg(test)]
    drop_prelease_reply: bool,
    /// The prelease reply [`Self::drop_prelease_reply`] discarded.
    #[cfg(test)]
    lost_prelease: Option<super::LiveLeased>,
    /// Value-WAL allocations of submitted batches, oldest first, when the hybrid
    /// index writer has enabled recording.
    ///
    /// One entry per batch of a submitted group: its logical version and the
    /// batch-frame address that is the input to
    /// [`crate::distributed::hybrid::position::VersionPosition::member`] (the
    /// offset includes the batch's own native CRC header).
    ///
    /// `None` (the default) records nothing, so no other route and no test that
    /// never drains can grow it. The hybrid coordinator enables it with
    /// [`super::Client::enable_lease_reservations`] and drains it with
    /// [`super::Client::take_lease_reservations`] after every successful
    /// submission, so at most one group (`group_limits.max_batches`) is
    /// outstanding: the drain is the bound. Entries are pushed only after the
    /// frame is accepted, so a failed submission leaves none behind.
    reservations: Option<std::collections::VecDeque<(BatchVersion, PhysicalValueAddress)>>,
}

impl LiveWriteQueue {
    fn matches(
        &self,
        binding: &crate::distributed::nvmeof::live_storage::LiveTargetBinding,
    ) -> bool {
        let target = &self.target;
        !binding.readonly
            && target.nqn == binding.nqn
            && target.uuid == binding.uuid
            && target.nsid == binding.nsid
            && target.bytes == binding.bytes
            && target.block_size == binding.block_size
            && target.address == binding.address
            && target.service == binding.service
            && target.transport == binding.transport
    }

    /// Whether this queue's pinned controller is verifiably gone for `error`.
    ///
    /// A local-file fixture has no kernel controller, so it never reports a
    /// loss unless a test overrides the probe.
    fn pinned_controller_lost(
        &self,
        error: &crate::distributed::nvmeof::live_io::LiveIoError,
    ) -> bool {
        lost_controller(
            error,
            self.io.last_write_errno(),
            self.lease.as_ref(),
            #[cfg(test)]
            self.controller_lost,
        )
    }

    /// The same probe for one completion's captured errno. A pass that reaps
    /// several writes no longer leaves the failure's errno in the queue-level
    /// record, so the frame's own verdict must drive the classification.
    fn completion_controller_lost(&self, errno: Option<i32>) -> bool {
        lost_controller(
            &crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
            errno,
            self.lease.as_ref(),
            #[cfg(test)]
            self.controller_lost,
        )
    }
}

/// Whether `error` names a break of `lease`'s controller rather than a device
/// verdict.
///
/// Only `EIO`, `EBADF` and `ENOSPC` are ambiguous: a cancelled command, a dead
/// namespace gendisk and a namespace whose capacity dropped while the kernel
/// stopped it, and each is also what a media or filesystem verdict returns.
/// Every other errno answers with one comparison and no sysfs read, so the write
/// path pays nothing until a break is already being classified. `last_write_errno`
/// is the completed write's errno, which an unknown write records separately.
///
/// `ENOSPC` races the teardown the way the read path's short read does, so it
/// gets one bounded second probe. A real `ENOSPC` on a live controller stays the
/// filesystem's verdict.
///
/// Both inputs are passed in, so an error path that already holds the queue
/// mutably (buffer admission) can still classify without a second borrow.
fn lost_controller(
    error: &crate::distributed::nvmeof::live_io::LiveIoError,
    last_write_errno: Option<i32>,
    lease: Option<&std::sync::Arc<crate::distributed::nvmeof::live_pool::LiveControllerLease>>,
    #[cfg(test)] override_lost: Option<bool>,
) -> bool {
    let errno = match error {
        crate::distributed::nvmeof::live_io::LiveIoError::Io(error) => error.raw_os_error(),
        // A failed write CQE reports no errno of its own: the queue records
        // the completed write's errno next to it.
        crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite => last_write_errno,
        _ => None,
    };
    let Some(errno) = errno.filter(|errno| super::is_lost_io_errno(*errno)) else {
        return false;
    };
    #[cfg(test)]
    if let Some(lost) = override_lost {
        return lost;
    }
    let Some(lease) = lease else {
        return false;
    };
    if lease.controller_lost() {
        return true;
    }
    // `ENOSPC` is the write-side race of the read path's short read: the
    // namespace's capacity reaches zero before sysfs reflects the deletion, so
    // the first probe can still see a live controller. One bounded second
    // probe decides; the probe never loops.
    if errno == libc::ENOSPC {
        std::thread::sleep(super::CONTROLLER_LOSS_REPROBE);
        return lease.controller_lost();
    }
    false
}

impl super::Client {
    pub(crate) fn set_live_pool(
        &mut self,
        pool: std::sync::Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>,
    ) {
        self.live_pool = Some(pool);
    }

    fn lane_controller_nqns(&self) -> Option<(String, String)> {
        let epoch = self.live_exports.as_ref()?.0;
        let database = self.expected.inventory.database;
        let partition = self.expected.partition;
        let archive_nqn = crate::distributed::nvmeof::live_storage::archive_shard_nqn(
            database, partition, epoch, 0,
        );
        let current_nqn = crate::distributed::nvmeof::live_storage::wal_export_name(
            crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM,
            database,
            partition,
            epoch,
            0,
        )
        .nqn;
        Some((archive_nqn, current_nqn))
    }

    /// Read the archive and current queue CPU lists once for this owner. Each
    /// list is `None` when its controller lease is not cached or its queue CPU
    /// list is not readable. Returns `None` only when neither list is readable.
    pub(crate) fn lane_pin_queues(&self) -> Option<LanePinQueues> {
        #[cfg(test)]
        if let Some(queues) = LANE_PIN_QUEUES_OVERRIDE.with(|slot| slot.borrow().clone()) {
            return Some(queues);
        }
        let pool = self.live_pool.as_ref()?;
        let (archive_nqn, current_nqn) = self.lane_controller_nqns()?;
        let current_queues = pool.cached_lease(&current_nqn).and_then(|lease| {
            crate::distributed::nvmeof::live_connect::queue_cpus(&lease.binding().namespace_path)
                .ok()
        });
        let archive_shards = self.archive_plan.map_or(0, |plan| plan.archive_shards);
        let archive_queues = if archive_shards == 0 {
            None
        } else {
            pool.cached_lease(&archive_nqn).and_then(|lease| {
                crate::distributed::nvmeof::live_connect::queue_cpus(
                    &lease.binding().namespace_path,
                )
                .ok()
            })
        };
        if archive_queues.is_none() && current_queues.is_none() {
            return None;
        }
        Some(LanePinQueues {
            archive: archive_queues,
            current: current_queues,
        })
    }

    pub(crate) fn set_live_metrics(
        &mut self,
        metrics: std::sync::Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics>,
    ) -> Result<(), super::TcpError> {
        self.live_counters = Some(metrics.register().map_err(super::TcpError::component)?);
        self.live_metrics = Some(metrics);
        Ok(())
    }

    /// Drain accepted DMA before dropping the cached queue and controller lease.
    /// An error retains the queue so its buffers and namespace remain owned.
    pub(crate) fn drain_live_writer(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        if !self.live_write_failed {
            self.close_leased_extent(released, timeline)?;
        }
        self.drain_live_queue()
    }

    fn drain_live_queue(&mut self) -> Result<(), super::TcpError> {
        if self
            .live_writer
            .as_ref()
            .is_some_and(|writer| writer.io.outstanding() != 0)
        {
            return Err(super::TcpError::new(
                "live DMA remains owned; detach failed queue for drain",
            ));
        }
        let Some(writer) = self.live_writer.as_mut() else {
            return Ok(());
        };
        let completions = writer.io.shutdown().map_err(super::TcpError::component)?;
        self.live_writer.take();
        if !completions.is_empty() {
            return Err(super::TcpError::new(
                "unexpected outstanding live write during drain",
            ));
        }
        Ok(())
    }

    /// Transfer failed DMA ownership without waiting under the client mutex.
    pub(crate) fn take_failed_live_writer(&mut self) -> Option<LiveWriteQueue> {
        // A queue a resume detached but could not hand over comes first: only
        // the shutdown drain may wait for its DMA.
        if let Some(queue) = self.live_leased.undrained.take() {
            return Some(queue);
        }
        if !self.live_write_failed {
            return None;
        }
        let writer = self.live_writer.take()?;
        #[cfg(test)]
        let writer = {
            let mut writer = writer;
            writer.drain_pause = self.live_leased.drain_pause.take();
            writer
        };
        Some(writer)
    }

    /// Stop admission under the same client mutex used by the owner worker.
    /// A queued append cannot recreate a queue after shutdown drains this one.
    #[cfg(test)]
    pub(crate) fn close_live_writer(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        let deadline = Instant::now() + self.timeout;
        self.close_live_writer_until(released, timeline, deadline)
    }

    /// Close the writer with an explicit shutdown deadline for any unavoidable
    /// queue rebind during the close.
    pub(crate) fn close_live_writer_until(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
        deadline: Instant,
    ) -> Result<(), super::TcpError> {
        self.live_writer_closing = true;
        let previous = self.live_leased.close_deadline.replace(deadline);
        let result = self.drain_live_writer(released, timeline);
        self.live_leased.close_deadline = previous;
        result
    }

    pub(crate) fn configure_live_nvme(
        &mut self,
        config: &LiveClientConfig,
        owner_append_occupancy: usize,
    ) -> Result<(), super::TcpError> {
        config.validate().map_err(super::TcpError::new)?;
        let selected = config
            .for_owner(self.expected.partition)
            .map_err(super::TcpError::new)?;
        let config = selected.as_ref();
        if self.live_writer_closing {
            return Err(super::TcpError::new("live writer admission is closed"));
        }
        if !self.connected_status().live_nvmeof || self.has_pending_io() {
            return Err(super::TcpError::new(
                "live NVMe client is not ready for configuration",
            ));
        }
        let capacity = config.max_inflight_requests.min(owner_append_occupancy);
        self.live_leased.flight_bound = capacity;
        self.live_leased.completions.reserve(capacity);
        for buffer in &mut self.live_leased.prefix_buffers {
            if buffer.capacity() == 0 {
                buffer
                    .try_reserve_exact(1024)
                    .map_err(super::TcpError::component)?;
            }
        }
        if self.live_config.as_ref() != Some(config) {
            {
                assert!(
                    self.live_leased.slots.is_empty(),
                    "queue change has waiting leased replies"
                );
                self.drain_live_writer(&mut Vec::new(), None)?;
            }
            self.live_config = Some(selected.into_owned());
            #[cfg(test)]
            {
                self.live_write_local_fixture |= std::env::var_os("TH_MODEL_CHILD_ROOT").is_some();
            }
        }
        Ok(())
    }

    pub(crate) fn live_nvme_configured(&self) -> bool {
        self.live_config.is_some()
    }

    /// This client's live counters, when a benchmark or service registered them.
    pub(crate) fn live_counters(
        &self,
    ) -> Option<&std::sync::Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>> {
        self.live_counters.as_ref()
    }

    pub(crate) fn record_live_write_error(&mut self) {
        self.live_write_failed = true;
        if let Some(counters) = &self.live_counters {
            counters.record_error();
        }
    }
}

#[cfg(test)]
mod packed_tests;
#[cfg(test)]
mod tests;

impl LeasedWriter {
    fn install(&mut self, leased: super::LiveLeased, expected: &super::PartitionConfig) {
        // Client.expected is the immutable handshake identity. Retain one config
        // for shared receipt arithmetic, updating only the granted epoch/generation.
        let receipt_config = self.receipt_config.get_or_insert_with(|| expected.clone());
        receipt_config.inventory.epoch = leased.extent.segment.epoch;
        receipt_config.inventory.segment_generation = leased.extent.segment.generation;
        let start = leased.extent.start;
        let token = leased.extent.token;
        let prefixes = std::mem::take(&mut self.prefix_buffers[0]);
        self.prefix_buffers.swap(0, 1);
        self.current = Some(Extent {
            lease: leased,
            queue_bound: false,
            wal_cursor: std::sync::atomic::AtomicU64::new(start),
            written_end: start,
            acknowledged: LeasedPrefix {
                end: start,
                count: 0,
                digest: [0; 32],
            },
            reserved: LeasedPrefix {
                end: start,
                count: 0,
                digest: [0; 32],
            },
            adopted: LeasedPrefix {
                end: start,
                count: 0,
                digest: [0; 32],
            },
            committed: LeasedPrefix {
                end: start,
                count: 0,
                digest: [0; 32],
            },
            contiguous: false,
            closed_at_owner: false,
            sent: start,
            declared_through: start,
            rollover: false,
            prefixes,
        });
        self.packed.reset(token, start);
        // A new grant has its own byte offsets: prior pending waits belong to
        // the retired extent and are not counted.
        self.packed_waits.clear();
    }

    fn recycle(&mut self, mut extent: Extent) {
        // A closed extent adopted its whole prefix, so its retained frames were
        // pruned already; drop any residue so a later resume cannot rewrite a
        // grant that no longer exists.
        let token = extent.lease.extent.token;
        let mut dropped = 0usize;
        self.retained.retain(|frame| {
            let keep = frame.token != token;
            if !keep {
                dropped += frame.payload.byte_len();
            }
            keep
        });
        self.retained_bytes = self.retained_bytes.saturating_sub(dropped);
        extent.prefixes.clear();
        let index = if self.prefix_buffers[0].capacity() == 0 {
            0
        } else {
            1
        };
        self.prefix_buffers[index] = extent.prefixes;
    }

    /// Forget the recorded close once `target`'s extent is retired. A close of
    /// another extent, or a stale token, never clears it.
    fn clear_pending_close(&mut self, target: PendingTarget, token: [u8; 16]) {
        if self
            .pending_close
            .as_ref()
            .is_some_and(|pending| pending.target == target && pending.token == token)
        {
            self.pending_close = None;
        }
    }

    /// The open grant `token` names, if it is still installed. At most two
    /// extents are alive, so the search is two comparisons.
    fn extent(&self, token: [u8; 16]) -> Option<&Extent> {
        [self.current.as_ref(), self.closing.as_ref()]
            .into_iter()
            .flatten()
            .find(|extent| extent.lease.extent.token == token)
    }
}

/// The mutable grant `token` names. Split out of [`LeasedWriter`] so a caller
/// that still needs another field (the commit ledger, the counters) does not
/// borrow the whole state.
fn extent_mut<'a>(
    current: &'a mut Option<Extent>,
    closing: &'a mut Option<Extent>,
    token: [u8; 16],
) -> Option<&'a mut Extent> {
    if current
        .as_ref()
        .is_some_and(|extent| extent.lease.extent.token == token)
    {
        return current.as_mut();
    }
    closing
        .as_mut()
        .filter(|extent| extent.lease.extent.token == token)
}

impl Extent {
    /// The committed-prefix witness this extent declares to its owner.
    fn witness(&self) -> crate::distributed::nvmeof::live_storage::LiveCommitWitness {
        crate::distributed::nvmeof::live_storage::LiveCommitWitness {
            epoch: self.lease.extent.segment.epoch,
            token: self.lease.extent.token,
            start: self.lease.extent.start,
            committed_end: self.committed.end,
            receipt_count: self.committed.count,
            receipt_digest: self.committed.digest,
        }
    }

    /// Completed writes past the frontier of the last adoption request: the
    /// frames a coalesced request would cover and the bytes from that frontier
    /// to the written end. Frames still owing a receipt are not counted; they
    /// lie beyond `written_end` and the owner cannot adopt them yet.
    fn adoption_backlog(&self) -> (usize, u64) {
        let frames = self
            .prefixes
            .iter()
            .rev()
            .take_while(|prefix| prefix.end > self.declared_through)
            .filter(|prefix| prefix.end <= self.written_end)
            .count();
        (
            frames,
            self.written_end.saturating_sub(self.declared_through),
        )
    }

    fn validate_adoption(
        &mut self,
        pending: PendingAdoption,
        reply: &super::LiveAdopted,
    ) -> Result<(), super::TcpError> {
        let current = &self.lease;
        let adoption = &reply.adoption;
        let submitted_end = self.prefixes.back().map_or(self.adopted.end, |p| p.end);
        // A probe of the closing extent can meet a close the owner already
        // applied, whose reply died with the old session. That is the rollover
        // completing, not a mismatch, but only when the owner adopted the whole
        // prefix this coordinator wrote: anything less would retire an extent
        // whose retained frames still owe a resend.
        let rollover_completed = adoption.closed && !pending.close;
        if adoption.token != current.extent.token
            || adoption.adopted_end < pending.through
            || adoption.adopted_end > submitted_end
            || adoption.adopted_end > current.extent.end
            || (adoption.closed != pending.close && !rollover_completed)
            || (rollover_completed
                && (pending.target != PendingTarget::Closing
                    || (adoption.adopted_end != self.written_end && !self.closed_at_owner)))
            || reply.next.is_some() != pending.lease_next
        {
            return Err(super::TcpError::new(
                "leased adoption identity or frontier mismatch",
            ));
        }
        let prefix = if adoption.adopted_end == self.adopted.end {
            self.adopted
        } else {
            *self
                .prefixes
                .iter()
                .find(|p| p.end == adoption.adopted_end)
                .ok_or_else(|| {
                    super::TcpError::new("leased adoption is not a submitted frame boundary")
                })?
        };
        if adoption.receipt_count != prefix.count || adoption.receipt_digest != prefix.digest {
            return Err(super::TcpError::new(
                "leased adoption receipt count or digest mismatch",
            ));
        }
        if let Some(next) = &reply.next
            && next.extent.start != current.extent.end
        {
            return Err(super::TcpError::new("next leased extent is not contiguous"));
        }
        while self.prefixes.front().is_some_and(|p| p.end <= prefix.end) {
            self.prefixes.pop_front();
        }
        self.adopted = prefix;
        if pending.close && !self.prefixes.is_empty() {
            return Err(super::TcpError::new(
                "closed extent has unadopted submitted frames",
            ));
        }
        Ok(())
    }
}

impl super::Client {
    /// Open this owner stream's commit ledger. Recovery opens it before any
    /// worker starts, so its replay is bounded by the last committed prefix;
    /// the worker that owns the release order appends to it.
    pub(crate) fn set_live_commit_ledger(&mut self, path: &std::path::Path) -> std::io::Result<()> {
        self.live_leased.commit = CommitLedger::open(path)?;
        Ok(())
    }

    /// Select the recovery contract of this stream. `remote_db` sets it at
    /// open, before any worker starts, from `RemoteDatabaseConfig::recovery`.
    /// A client left alone keeps `native`, the contract of native Tidehunter.
    pub(crate) fn set_recovery_contract(
        &mut self,
        contract: crate::distributed::remote_db::RecoveryContract,
    ) {
        self.live_leased.recovery = contract;
    }

    /// Install the database's physical frame layout. The caller validates that
    /// `pack` is used only at the native tier; a client defaults to `off`.
    pub(crate) fn set_frame_packing(
        &mut self,
        packing: crate::distributed::remote_db::FramePacking,
    ) {
        self.frame_packing = packing;
    }

    /// Install the distinct-page bound of the pack layout (design §17.2). The
    /// caller passes `target_inflight` when the document sets it, else the
    /// §19.2 default of two; zero is meaningless and clamped to one.
    pub(crate) fn set_packed_page_inflight(&mut self, limit: usize) {
        self.packed_page_inflight = limit.max(1);
    }

    /// Whether the worker's adaptive seal gate must be bypassed for this
    /// writer. In packed mode the page flush policy replaces K_target/p_min:
    /// a page must never wait for a flight slot the seal gate would withhold.
    /// Keep the transport bound (`in_flight < leased_write_window`) outside.
    pub(crate) fn leased_flush_bypass(&self) -> bool {
        self.frame_packing.is_pack()
    }

    /// The committed-prefix witness byte end of `epoch`, when the ledger holds
    /// one. Recovery bounds the owner's replay at it, but only under the
    /// `committed_witness` contract: under the default `native` contract the
    /// owner's contiguous CRC-valid prefix is the bound and no cut applies.
    pub(crate) fn live_committed_end(&self, epoch: u64) -> Option<u64> {
        if !self.live_leased.recovery.is_committed_witness() {
            return None;
        }
        // Only a witness epoch has a byte cut. A contiguous epoch (window 1 at
        // the synchronous tier) and a lost ledger both return `None`, so
        // recovery falls back to the legacy contiguous CRC-valid prefix: a
        // record that was not synced must never exclude an acknowledged frame.
        self.live_leased.commit.witness_end(epoch)
    }

    /// Drop ledger records of epochs the control region no longer retains.
    pub(crate) fn retain_live_commit_ledger(&mut self, min_epoch: u64) -> std::io::Result<()> {
        self.live_leased.commit.retain_from(min_epoch)
    }

    /// Persist the witnessed-empty prefix of the extent just installed, before
    /// any frame of it can be written.
    ///
    /// Without this record an epoch whose coordinator crashes before its first
    /// acknowledgement has no ledger entry at all, and recovery would replay
    /// the owner's CRC-valid, never-committed suffix. The record names the
    /// extent's start, so the replay cut is "nothing of this extent"; a later
    /// commit advances it. The synchronous tier syncs it before the first
    /// submission, so the bound is as durable as the data it will cover.
    fn begin_leased_extent(&mut self) -> Result<(), super::TcpError> {
        let Some(current) = self.live_leased.current.as_ref() else {
            return Ok(());
        };
        let start = current.committed.end;
        let epoch = current.lease.extent.segment.epoch;
        let token = current.lease.extent.token;
        let synchronous =
            current.lease.tier == crate::distributed::durability::DurabilityTier::Synchronous;
        // Native contract (the default): no install record and no per-frame
        // ledger, so this epoch costs the write path nothing and the release
        // gate is the tier's own durability rule. Recovery keeps the owner's
        // contiguous CRC-valid prefix, which cannot miss a released frame:
        // release is prefix-ordered, so no released frame sits above a hole.
        if !self.live_leased.recovery.is_committed_witness() {
            if let Some(current) = self.live_leased.current.as_mut() {
                current.committed = LeasedPrefix {
                    end: start,
                    count: 0,
                    digest: [0; 32],
                };
                current.sent = start;
            }
            return Ok(());
        }
        // Window 1 has no gap to witness: the contiguous CRC-valid prefix is
        // already an exact bound (today's contract), and writing + syncing a
        // record per frame would tax every synchronous write for nothing.
        let contiguous = synchronous && self.leased_write_window() == 1;
        let record = CommitRecord {
            mode: if contiguous {
                commit::MODE_CONTIGUOUS
            } else {
                commit::MODE_WITNESS
            },
            epoch,
            token,
            committed_end: start,
            frame_count: 0,
            receipt_digest: [0; 32],
        };
        if synchronous
            && !contiguous
            && (self.live_leased.committer.is_some() || self.live_leased.commit.is_backed())
        {
            // The witness path hands the ledger to the group committer at the
            // first extent; the install record is synced there before the
            // first frame can be submitted. A volatile (test) ledger has
            // nothing to sync and keeps the in-memory path.
            if self.live_leased.committer.is_none() {
                let ledger = std::mem::take(&mut self.live_leased.commit);
                let wake = self.live_leased.worker_wake;
                let committer = CommitCommitter::start(ledger, wake).map_err(|error| {
                    self.live_write_failed = true;
                    super::TcpError::with_kind(
                        error.kind(),
                        format!("live commit committer failed to start: {error}"),
                    )
                })?;
                self.live_leased.committer = Some(committer);
            }
            self.hand_off_commit(record, true)?;
        } else {
            let commit = &mut self.live_leased.commit;
            let result = commit
                .append(record)
                .and_then(|()| if synchronous { commit.sync() } else { Ok(()) });
            if let Err(error) = result {
                self.live_write_failed = true;
                return Err(super::TcpError::with_kind(
                    error.kind(),
                    format!("live commit ledger witness failed: {error}"),
                ));
            }
        }
        if let Some(current) = self.live_leased.current.as_mut() {
            current.committed = LeasedPrefix {
                end: start,
                count: 0,
                digest: [0; 32],
            };
            current.contiguous = contiguous;
            current.sent = start;
        }
        Ok(())
    }

    /// Hand `record` to the committer and, when `wait`, park until it is
    /// synced (bounded by the write deadline) or the committer fails. The
    /// worker never performs the `fdatasync` itself.
    fn hand_off_commit(&mut self, record: CommitRecord, wait: bool) -> Result<(), super::TcpError> {
        let timeout = self
            .live_config
            .as_ref()
            .map_or(1000, |config| config.io_timeout_ms);
        let deadline = Instant::now() + std::time::Duration::from_millis(timeout);
        let epoch = record.epoch;
        let end = record.committed_end;
        let mut handed = false;
        loop {
            let committer = self
                .live_leased
                .committer
                .as_ref()
                .ok_or_else(|| super::TcpError::new("commit committer missing"))?;
            if let Some(error) = committer.shared().failure() {
                self.live_write_failed = true;
                return Err(super::TcpError::new(format!(
                    "live commit sync failed: {error}"
                )));
            }
            if !handed {
                match committer.try_commit(record) {
                    Ok(()) => handed = true,
                    Err(std::sync::mpsc::TrySendError::Full(_)) => {}
                    Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                        self.live_write_failed = true;
                        return Err(super::TcpError::new(
                            "commit committer stopped before accepting a record",
                        ));
                    }
                }
            }
            if !wait
                || committer
                    .shared()
                    .synced(epoch)
                    .is_some_and(|r| r.committed_end >= end)
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                self.live_write_failed = true;
                return Err(super::TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "live commit sync deadline expired",
                ));
            }
            std::thread::park_timeout(std::time::Duration::from_micros(200));
        }
    }

    pub(crate) fn install_leased_extent(
        &mut self,
        leased: super::LiveLeased,
    ) -> Result<(), super::TcpError> {
        if !self.valid_live_extent(&leased, leased.extent.segment.epoch) {
            self.live_write_failed = true;
            return Err(super::TcpError::new(
                "leased extent geometry or identity differs",
            ));
        }
        let requested = self
            .live_config
            .as_ref()
            .map(|config| config.leased_durability);
        if requested != Some(leased.tier) {
            self.live_write_failed = true;
            return Err(super::TcpError::new(format!(
                "leased durability mismatch: requested {requested:?}, owner {:?}",
                leased.tier,
            )));
        }
        // I9: a grant may never start below the committed prefix, because those
        // positions are proven and their bytes must not be overwritten. A
        // recovered scan that ends above the witness satisfies it; one below it
        // means committed bytes are missing and the epoch must fail instead of
        // silently reusing them.
        if let Some(record) = self.live_leased.commit.durable(leased.extent.segment.epoch)
            && leased.extent.start < record.committed_end
        {
            self.live_write_failed = true;
            return Err(super::TcpError::new(format!(
                "leased extent starts at {} below the committed witness {}",
                leased.extent.start, record.committed_end
            )));
        }
        if let Some(counters) = &self.live_counters {
            counters.record_lease_profile(leased.profile);
        }
        self.live_leased.install(leased, &self.expected);
        self.begin_leased_extent()?;
        // The next adoption request declares this extent's witness. With
        // lease-ahead it also asks for the successor here.
        if self.lease_ahead() {
            self.submit_leased_adoption(true)?;
        }
        Ok(())
    }

    fn check_leased_adoption(
        &mut self,
        pending: PendingAdoption,
        reply: &super::LiveAdopted,
    ) -> Result<(), super::TcpError> {
        let previous = match pending.target {
            PendingTarget::Current => self.live_leased.current.as_ref(),
            PendingTarget::Closing => self.live_leased.closing.as_ref(),
            PendingTarget::Prelease => None,
        }
        .map_or(0, |extent| extent.adopted.end);
        let extent = match pending.target {
            PendingTarget::Current => self.live_leased.current.as_mut(),
            PendingTarget::Closing => self.live_leased.closing.as_mut(),
            PendingTarget::Prelease => None,
        };
        let result = extent
            .ok_or_else(|| super::TcpError::new("adoption without extent"))?
            .validate_adoption(pending, reply);
        if result.is_err() {
            self.live_write_failed = true;
        }
        if result.is_ok() {
            let adopted_end = reply.adoption.adopted_end;
            self.prune_retained(reply.adoption.token, adopted_end);
            if adopted_end > previous {
                // A frame the owner adopted proves the last resume healed the
                // path, so a later flap starts from a fresh budget.
                self.live_leased.resume_consecutive = 0;
            }
            if let Some(counters) = &self.live_counters {
                counters.record_adopt_profile(reply.profile);
            }
        }
        #[cfg(test)]
        if result.is_ok()
            && pending.close
            && (reply.profile.frames, reply.profile.adopt_ns)
                > (
                    self.live_leased.largest_close_profile.frames,
                    self.live_leased.largest_close_profile.adopt_ns,
                )
        {
            self.live_leased.largest_close_profile = reply.profile;
        }
        result
    }

    fn lease_ahead(&self) -> bool {
        self.live_config
            .as_ref()
            .is_some_and(|config| config.lease_ahead)
    }

    pub(crate) fn leased_adoption_pending(&self) -> bool {
        self.live_leased.pending.is_some()
    }

    fn ensure_leased_healthy(&self) -> Result<(), super::TcpError> {
        if self.live_write_failed {
            Err(super::TcpError::new("live writer authority is poisoned"))
        } else {
            Ok(())
        }
    }

    /// Retire a closing extent the owner closed. The harvest path and the
    /// resume's declaration both run this one bookkeeping.
    fn recycle_closing(&mut self) -> Result<(), super::TcpError> {
        if let Some(closing) = self.live_leased.closing.as_ref()
            && self.live_leased.slots.has_token(closing.lease.extent.token)
        {
            return Err(super::TcpError::new(
                "closed extent still has frames in flight",
            ));
        }
        let closing = self
            .live_leased
            .closing
            .take()
            .ok_or_else(|| super::TcpError::new("closed extent missing"))?;
        let token = closing.lease.extent.token;
        self.live_leased.recycle(closing);
        self.live_leased
            .clear_pending_close(PendingTarget::Closing, token);
        Ok(())
    }

    /// Drop the retained tail marker once its own write completed. A completed
    /// write cannot be lost by a later queue break, so only its slot release or
    /// its successful rewrite still needs bookkeeping.
    fn drop_retained_skip_in(leased: &mut LeasedWriter, token: [u8; 16]) {
        let mut dropped = 0usize;
        leased.retained.retain(|frame| {
            let drop = frame.token == token && matches!(frame.payload, RetainedBytes::Skip);
            if drop {
                dropped += frame.payload.byte_len();
            }
            !drop
        });
        leased.retained_bytes = leased.retained_bytes.saturating_sub(dropped);
    }

    /// Record that the owner closed a closing extent while its rewritten slots
    /// still wait in the release deque. The closed summary proves every slot's
    /// bytes, including the tail marker, so drop its retained entries and
    /// settle its slots now; no later resume may rewrite a closed extent.
    fn mark_closing_closed_at_owner(&mut self, token: [u8; 16]) {
        let mut dropped = 0usize;
        self.live_leased.retained.retain(|frame| {
            let drop = frame.token == token;
            if drop {
                dropped += frame.payload.byte_len();
            }
            !drop
        });
        self.live_leased.retained_bytes = self.live_leased.retained_bytes.saturating_sub(dropped);
        let cursor = self.live_leased.closing.as_ref().map(Extent::cursor);
        for slot in self.live_leased.slots.iter_mut() {
            if slot.token == token && cursor.is_some_and(|cursor| slot.end <= cursor) {
                slot.completed = true;
            }
        }
        if let Some(closing) = self.live_leased.closing.as_mut()
            && closing.lease.extent.token == token
        {
            closing.closed_at_owner = true;
        }
        self.live_leased
            .clear_pending_close(PendingTarget::Closing, token);
    }

    /// Retire the current extent the owner closed. The final close of the
    /// shutdown drain targets `Current`, and a resume that re-issues its lost
    /// declaration runs the same bookkeeping as the synchronous close.
    fn recycle_current(&mut self) -> Result<(), super::TcpError> {
        let Some(current) = self.live_leased.current.as_ref() else {
            return Err(super::TcpError::new("current extent missing"));
        };
        let token = current.lease.extent.token;
        if self.live_leased.slots.has_token(token) {
            return Err(super::TcpError::new(
                "closed extent still has frames in flight",
            ));
        }
        let Some(current) = self.live_leased.current.take() else {
            return Err(super::TcpError::new("current extent missing"));
        };
        self.live_leased.recycle(current);
        self.live_leased
            .clear_pending_close(PendingTarget::Current, token);
        Ok(())
    }

    /// Harvest only; the worker drives the shared reactor before this call.
    pub(crate) fn harvest_leased_adoption(&mut self) -> Result<bool, super::TcpError> {
        self.ensure_leased_healthy()?;
        let Some(pending) = self.live_leased.pending else {
            return Ok(false);
        };
        let extent = match pending.target {
            PendingTarget::Closing => self.live_leased.closing.as_ref(),
            PendingTarget::Current | PendingTarget::Prelease => self.live_leased.current.as_ref(),
        }
        .ok_or_else(|| super::TcpError::new("pending adoption without extent"))?;
        let (epoch, token, end) = (
            extent.lease.extent.segment.epoch,
            extent.lease.extent.token,
            extent.lease.extent.end,
        );
        let result = if pending.target == PendingTarget::Prelease {
            let Some(reply) = self.take_prelease_live_extent(epoch) else {
                return Ok(false);
            };
            reply.and_then(|leased| {
                let tier = self
                    .live_config
                    .as_ref()
                    .map(|config| config.leased_durability);
                if leased.extent.start != end || tier != Some(leased.tier) {
                    return Err(super::TcpError::new(
                        "preleased extent identity, tier or continuity differs",
                    ));
                }
                if let Some(counters) = &self.live_counters {
                    counters.record_lease_profile(leased.profile);
                    counters.record_extent_prelease();
                }
                #[cfg(test)]
                if std::mem::take(&mut self.live_leased.drop_prelease_reply) {
                    // The owner reserved the extent; this session never learned
                    // it, as a break before the reply does.
                    self.live_leased.lost_prelease = Some(leased);
                    return Ok(());
                }
                self.live_leased.next = Some(leased);
                Ok(())
            })
        } else {
            let Some(reply) = self.take_adopt_live_extent(
                epoch,
                token,
                pending.through,
                pending.close,
                pending.lease_next,
            ) else {
                return Ok(false);
            };
            reply.and_then(|reply| self.check_leased_adoption(pending, &reply))
        };
        self.live_leased.pending = None;
        let started = self.live_leased.pending_started.take();
        if result.is_err() {
            self.live_write_failed = true;
        }
        if result.is_ok() {
            #[cfg(test)]
            crate::failpoints::write_model::adoption(
                pending.target != PendingTarget::Prelease,
                false,
            );
            if pending.target != PendingTarget::Prelease
                && let (Some(started), Some(counters)) = (started, &self.live_counters)
            {
                counters.record_timing(
                    LiveTimingStage::AdoptionAsync,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    1,
                );
            }
            if pending.target == PendingTarget::Closing && pending.close {
                self.recycle_closing()?;
            } else if pending.target != PendingTarget::Prelease {
                let extent = match pending.target {
                    PendingTarget::Current => self.live_leased.current.as_mut(),
                    PendingTarget::Closing => self.live_leased.closing.as_mut(),
                    PendingTarget::Prelease => None,
                }
                .ok_or_else(|| super::TcpError::new("adopted extent missing"))?;
                extent.declared_through = extent.declared_through.max(extent.adopted.end);
            }
        }
        result.map(|()| true)
    }

    /// Called after delivering the frame receipts. A busy control slot is not an
    /// error: the next pass submits the accumulated prefix when it becomes free.
    /// `flush` submits the whole written prefix now; a lifecycle event (seal,
    /// fence, close, checkpoint) uses it so adoption never lags that event, and
    /// a retained-frame deferral sets [`LeasedWriter::flush_requested`] to ask
    /// for the same. The periodic write path passes `false` and coalesces a
    /// bounded prefix.
    pub(crate) fn submit_leased_adoption(&mut self, flush: bool) -> Result<(), super::TcpError> {
        self.ensure_leased_healthy()?;
        let Some(target) = self.adoption_target(flush) else {
            // Nothing is unadopted, so a queued intent and a flush request are
            // stale: the retained prefix that could block a frame is gone.
            self.live_leased.pending_intent = None;
            self.live_leased.flush_requested = false;
            return Ok(());
        };
        if self.live_leased.pending.is_some() {
            // Adoption work is ready but the previous round still owns the
            // control slot: this request waits behind that owner round. A
            // prelease is a lease request, not an adoption, and is not counted.
            if target != PendingTarget::Prelease {
                self.arm_adoption_intent();
            }
            return Ok(());
        }
        let extent = match target {
            PendingTarget::Closing => self.live_leased.closing.as_ref(),
            PendingTarget::Current | PendingTarget::Prelease => self.live_leased.current.as_ref(),
        }
        .ok_or_else(|| super::TcpError::new("adoption work without an extent"))?;
        let closing_done = target == PendingTarget::Closing
            && self
                .live_leased
                .closing
                .as_ref()
                .is_some_and(|closing| closing.closed_at_owner);
        if closing_done {
            if self.live_leased.slots.has_token(extent.lease.extent.token) {
                self.arm_adoption_intent();
                return Ok(());
            }
            self.recycle_closing()?;
            return Ok(());
        }
        let close = target == PendingTarget::Closing;
        // I4 + I9: the owner is never asked to read a range the coordinator has
        // not proven. `written_end` never passes the witness, so this clamp is
        // the invariant made explicit.
        let through = extent.written_end.min(extent.committed.end);
        // Only the opt-in contract declares one. Under the native contract the
        // owner adopts the plain written prefix, as before the witness existed.
        let witness = self
            .live_leased
            .recovery
            .is_committed_witness()
            .then(|| extent.witness());
        let (epoch, token) = (extent.lease.extent.segment.epoch, extent.lease.extent.token);
        let frames = if target == PendingTarget::Current {
            extent.adoption_backlog().0
        } else {
            0
        };
        let result = if target == PendingTarget::Prelease {
            self.submit_prelease_live_extent(epoch, token)
        } else {
            self.submit_adopt_live_extent(epoch, token, through, close, false, witness)
        };
        match result {
            Ok(true) => {
                #[cfg(test)]
                crate::failpoints::write_model::adoption(target != PendingTarget::Prelease, true);
                let intent = self.live_leased.pending_intent.take();
                if let (Some(intent), Some(counters)) = (intent, &self.live_counters) {
                    counters.record_adoption_queue_wait(super::elapsed_ns(intent));
                }
                if target != PendingTarget::Prelease {
                    // The submitted frontier covers the retained frames the
                    // deferral asked about; a later deferral asks again.
                    self.live_leased.flush_requested = false;
                }
                self.live_leased.pending_started = Some(Instant::now());
                self.live_leased.pending = Some(PendingAdoption {
                    through,
                    close,
                    lease_next: false,
                    target,
                });
                if target != PendingTarget::Prelease {
                    let extent = if target == PendingTarget::Closing {
                        self.live_leased.closing.as_mut()
                    } else {
                        self.live_leased.current.as_mut()
                    }
                    .ok_or_else(|| super::TcpError::new("submitted extent missing"))?;
                    extent.declared_through = through;
                }
                if let Some(counters) = &self.live_counters {
                    counters.record_metadata_request();
                    if target != PendingTarget::Prelease {
                        counters.record_adoption(false);
                    }
                    if frames != 0 {
                        counters.record_adoption_frontier(frames);
                    }
                }
                Ok(())
            }
            Ok(false) => {
                // The exclusive control slot is busy. Keep one intent per
                // adoption request, so the wait starts at the first refusal.
                if target != PendingTarget::Prelease {
                    self.arm_adoption_intent();
                }
                Ok(())
            }
            Err(error) => {
                self.live_leased.pending_intent = None;
                self.live_write_failed = true;
                Err(error)
            }
        }
    }

    /// The adoption this writer owes now: a closing extent first, then frames
    /// written past the declared frontier. `None` when nothing is unadopted, so
    /// an armed queue-wait intent is stale. A periodic request waits for
    /// `ADOPTION_COALESCE_FRAMES` frames or `ADOPTION_COALESCE_BYTES` bytes;
    /// `flush` drops that threshold for a lifecycle event, and a retained-frame
    /// deferral asks for the same flush so it can never wait forever.
    fn adoption_target(&self, flush: bool) -> Option<PendingTarget> {
        if let Some(closing) = self.live_leased.closing.as_ref() {
            // A close declares the extent's written prefix. A slot still in
            // flight was submitted above that prefix, so the owner must not
            // retire the grant before the release walk proves it.
            if self.live_leased.slots.has_token(closing.lease.extent.token) {
                return None;
            }
            return Some(PendingTarget::Closing);
        }
        let current = self.live_leased.current.as_ref()?;
        if self.lease_ahead() && self.live_leased.next.is_none() {
            return Some(PendingTarget::Prelease);
        }
        let (frames, bytes) = current.adoption_backlog();
        if bytes == 0 {
            return None;
        }
        // Retained frames free only on adoption, and a full retention budget
        // defers submission, so the byte trigger stays below that budget: half
        // of it leaves one window admissible while the adoption runs.
        let byte_trigger = if self.resume_writes {
            ADOPTION_COALESCE_BYTES.min((self.resume_retain_bytes() / 2) as u64)
        } else {
            ADOPTION_COALESCE_BYTES
        };
        (flush
            || self.live_leased.flush_requested
            || frames >= self.adoption_coalesce_frames()
            || bytes >= byte_trigger)
            .then_some(PendingTarget::Current)
    }

    /// Frames a periodic adoption request waits for. Test builds may pin it.
    fn adoption_coalesce_frames(&self) -> usize {
        #[cfg(test)]
        if let Some(frames) = self.live_leased.adoption_coalesce_frames {
            return frames;
        }
        ADOPTION_COALESCE_FRAMES
    }

    /// Starts the queue wait of one adoption request at its first refusal,
    /// whether the refusal came from an in-flight round or a busy control slot.
    fn arm_adoption_intent(&mut self) {
        if self.live_leased.pending_intent.is_some() {
            return;
        }
        self.live_leased.pending_intent = Some(Instant::now());
        if let Some(counters) = &self.live_counters {
            counters.record_adoption_queue_deferral();
        }
    }

    fn wait_leased_adoption(&mut self) -> Result<(), super::TcpError> {
        let mut polling = super::reactor::ActivePoll::default();
        // The existing control slot has a deadline; progress enforces it.
        while self.live_leased.pending.is_some() {
            self.progress_session()?;
            self.harvest_leased_adoption()?;
            if self.live_leased.pending.is_some() {
                self.pause_session_poll(&mut polling);
            }
        }
        Ok(())
    }

    fn wait_closing_extent(&mut self, require_next: bool) -> Result<(), super::TcpError> {
        let mut polling = super::reactor::ActivePoll::default();
        while self.live_leased.closing.is_some()
            || (require_next && self.live_leased.next.is_none())
        {
            // Every caller settles its frames first. A close cannot be
            // declared while one is in flight, so waiting here would never
            // make progress: name the invariant instead of spinning.
            if self
                .live_leased
                .closing
                .as_ref()
                .is_some_and(|closing| self.live_leased.slots.has_token(closing.lease.extent.token))
            {
                return Err(super::TcpError::new(
                    "closing extent still has frames in flight",
                ));
            }
            self.submit_leased_adoption(true)?;
            self.progress_session()?;
            self.harvest_leased_adoption()?;
            if self.live_leased.closing.is_some()
                || (require_next && self.live_leased.next.is_none())
            {
                self.pause_session_poll(&mut polling);
            }
        }
        Ok(())
    }

    fn adopt_leased_sync(&mut self, close: bool, lease_next: bool) -> Result<(), super::TcpError> {
        self.ensure_leased_healthy()?;
        self.wait_leased_adoption()?;
        let Some(current) = &self.live_leased.current else {
            return Ok(());
        };
        let (epoch, token) = (
            current.lease.extent.segment.epoch,
            current.lease.extent.token,
        );
        let through = current.written_end.min(current.committed.end);
        let witness = self
            .live_leased
            .recovery
            .is_committed_witness()
            .then(|| current.witness());
        let pending = PendingAdoption {
            through,
            close,
            lease_next,
            target: PendingTarget::Current,
        };
        // Record the declaration before the request, so a lost reply leaves
        // exactly what a resume must re-issue. A rollover close is recorded
        // too, but the replay skips it: it would need the successor grant that
        // the same request created, which the owner refuses to grant twice.
        if close {
            self.live_leased.pending_close = Some(PendingClose {
                target: PendingTarget::Current,
                epoch,
                token,
                through,
                lease_next,
                witness: witness.clone(),
            });
        }
        if let Some(counters) = &self.live_counters {
            counters.record_metadata_request();
            counters.record_adoption(true);
        }
        let reply =
            self.adopt_live_extent_witnessed(epoch, token, through, close, lease_next, witness)?;
        self.check_leased_adoption(pending, &reply)?;
        #[cfg(test)]
        crate::failpoints::write_model::boundary("leased_adoption_completed");
        if let Some(current) = self.live_leased.current.as_mut() {
            current.declared_through = current.written_end;
        }
        if close && let Some(current) = self.live_leased.current.take() {
            self.live_leased.recycle(current);
        }
        if close {
            self.live_leased
                .clear_pending_close(PendingTarget::Current, token);
        }
        if let Some(next) = reply.next {
            self.install_leased_extent(next)?;
            if let Some(counters) = &self.live_counters {
                counters.record_extent_lease();
            }
        }
        Ok(())
    }

    pub(crate) fn wait_leased_control(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        let result = self.leased_step(BreakKind::Session, "wait_control", |client| {
            client
                .drain_leased_flights(released, timeline)
                .and_then(|()| client.wait_leased_adoption())
        });
        if result.is_err() {
            self.live_write_failed = true;
        }
        result
    }

    pub(crate) fn settle_leased_extent(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        let started = Instant::now();
        let has_extent = self.live_leased.current.is_some();
        // The sequence is idempotent, so a transient break resumes once and
        // runs it again from the owner's real frontier.
        let result = self.leased_step(BreakKind::Session, "settle_extent", |client| {
            client
                .drain_leased_flights(released, timeline)
                .and_then(|()| client.wait_closing_extent(false))
                .and_then(|()| client.adopt_leased_sync(false, false))
        });
        if result.is_err() {
            self.live_write_failed = true;
        } else if has_extent && let Some(counters) = &self.live_counters {
            counters.record_timing(
                LiveTimingStage::AdoptionSettle,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                1,
            );
        }
        // The settle owns the control slot: a queued adoption intent is moot.
        self.live_leased.pending_intent = None;
        result
    }

    pub(crate) fn close_leased_extent(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        self.close_leased_extent_inner(released, timeline, false)
    }

    /// The close of a checkpoint or lifecycle control request. It records how
    /// long the request waited for a pending asynchronous adoption, so a control
    /// stall can be attributed to adoption instead of to its own work.
    pub(crate) fn close_leased_extent_for_control(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        self.close_leased_extent_inner(released, timeline, true)
    }

    fn close_leased_extent_inner(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
        control_wait: bool,
    ) -> Result<(), super::TcpError> {
        // One measurement per close: the first pass stamps it, so a resumed
        // second pass counts nothing rather than the wait twice.
        let mut adoption_wait = None;
        let mut counted = false;
        let close_deadline = self
            .live_leased
            .close_deadline
            .unwrap_or_else(|| Instant::now() + self.timeout);
        let result = self.leased_step(BreakKind::Session, "close_extent", |client| {
            client.ensure_leased_healthy()?;
            client.drain_leased_flights(released, timeline)?;
            if control_wait
                && !counted
                && (client.live_leased.pending.is_some() || client.live_leased.closing.is_some())
            {
                adoption_wait = Some(Instant::now());
                counted = true;
            }
            let adoption_wait = adoption_wait.take();
            client.wait_closing_extent(false)?;
            client.wait_leased_adoption()?;
            if let (Some(started), Some(counters)) = (adoption_wait, &client.live_counters) {
                counters.record_control_adoption_wait(super::elapsed_ns(started));
            }
            // A resumed close can have retired Current already. The successor
            // is independent: with lease-ahead the owner promoted the harvested
            // prelease when it applied that close, so leaving `next` installed
            // here would abandon an open extent and fail the next lease.
            let needs_skip = client.live_leased.current.as_ref().is_some_and(|current| {
                debug_assert!(
                    current.queue_bound || current.written_end == current.lease.extent.start,
                    "an extent wrote bytes without binding its queue"
                );
                current.cursor() != current.lease.extent.end
                    && (current.queue_bound || current.written_end != current.lease.extent.start)
            });
            if needs_skip {
                // The ring is empty here, so `write_leased_skip` reaps its marker
                // before this close declares the prefix below it. Only a written
                // extent has a queue (or rebinds a released one): a never-bound
                // extent is closed by control adoption with through=start.
                client.ensure_leased_queue_until(close_deadline)?;
                client.write_leased_skip()?;
            }
            if client.live_leased.current.is_some() {
                client.adopt_leased_sync(true, false)?;
            }
            if let Some(next) = client.live_leased.next.take() {
                client.live_leased.install(next, &client.expected);
                client.begin_leased_extent()?;
                // A preleased successor has never been bound: close it by
                // control adoption with through=start and no skip frame.
                client.adopt_leased_sync(true, false)?;
            }
            Ok(())
        });
        // The close owns the control slot: a queued adoption intent is moot.
        self.live_leased.pending_intent = None;
        if result.is_err() {
            self.live_write_failed = true;
        }
        result
    }

    fn ensure_leased_queue(&mut self) -> Result<(), super::TcpError> {
        let result = self.ensure_leased_queue_inner();
        if result.is_ok()
            && let Some(current) = self.live_leased.current.as_mut()
        {
            current.queue_bound = true;
        }
        result
    }

    fn ensure_leased_queue_inner(&mut self) -> Result<(), super::TcpError> {
        let bound = match self.live_leased.current.as_ref() {
            Some(current) => self
                .live_writer
                .as_ref()
                .is_some_and(|w| w.matches(&current.lease.binding)),
            None => return Err(super::TcpError::new("live leased extent missing")),
        };
        if bound {
            return Ok(());
        }
        if self.live_writer.is_some() {
            // Replacing a queue that still owns DMA is safe only when nothing
            // waits on it. After a resume detached that queue, no flight is
            // owed a CQE by the one now bound, so the check does not apply.
            if !self.live_leased.queue_detached {
                debug_assert!(self.live_leased.slots.is_empty());
                if !self.live_leased.slots.is_empty() {
                    return Err(super::TcpError::new(
                        "leased queue rebind with writes in flight",
                    ));
                }
            }
            self.live_leased.queue_rebound = true;
            self.drain_live_queue()?;
        }
        // Move the grant out for the open: the helper needs `&mut self` and a
        // reference to the grant, which the borrow checker cannot split across
        // a call. The move is free and a rebind is not the per-frame path.
        let leased = self
            .live_leased
            .current
            .take()
            .ok_or_else(|| super::TcpError::new("live leased extent missing"))?;
        let opened = self.open_leased_queue_with(&leased.lease);
        self.live_leased.current = Some(leased);
        opened
    }

    /// Bind the queue for a close whose released queue must be recreated,
    /// retrying a definitive connect rejection until `deadline`. The wait uses
    /// the #405 namespace/controller event watch when available and otherwise
    /// the degraded exponential backoff; no fixed sleep ignores the deadline.
    fn ensure_leased_queue_until(&mut self, deadline: Instant) -> Result<(), super::TcpError> {
        let mut retry: Option<crate::distributed::nvmeof::live_connect::ConnectRetryWatch> = None;
        let mut backoff = std::time::Duration::from_millis(1);
        loop {
            if Instant::now() >= deadline {
                return Err(super::TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "live close connect retry deadline expired",
                ));
            }
            match self.ensure_leased_queue() {
                Ok(()) => return Ok(()),
                Err(error) if error.is_connect_rejected() => {
                    let watch = retry.get_or_insert_with(
                        crate::distributed::nvmeof::live_connect::ConnectRetryWatch::new,
                    );
                    if let Err(deadline_error) = watch.wait(deadline, &mut backoff) {
                        return Err(super::TcpError::with_kind(
                            deadline_error.kind(),
                            format!("live close connect retry deadline expired: {error}"),
                        ));
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Resume one leased queue open that reported a transient break. The queue
    /// is not bound and no frame of this call is on the device yet; the resume
    /// rewrites any earlier unadopted suffix identically before the open retry.
    fn resume_leased_queue_open(
        &mut self,
        error: super::TcpError,
        request: &'static str,
    ) -> Result<(), super::TcpError> {
        let mut error = error;
        let mut attempt = 1u32;
        loop {
            if attempt < resume::MAX_RESUME_ATTEMPTS && self.break_kind(&error).is_some() {
                attempt += 1;
                self.live_leased.probe_unhealed = false;
                self.record_original_break(BreakKind::Data, request, &error);
                self.resume_after_break(BreakKind::Data)?;
                match self.ensure_leased_queue() {
                    Ok(()) => return Ok(()),
                    Err(next) => {
                        error = next;
                        continue;
                    }
                }
            }
            return Err(error);
        }
    }

    /// Open a write queue on `leased`'s binding. No flight deque precondition:
    /// the caller owns the decision that no live DMA remains on an older queue.
    fn open_leased_queue_with(
        &mut self,
        leased: &super::LiveLeased,
    ) -> Result<(), super::TcpError> {
        use crate::distributed::nvmeof::{
            live_connect::LiveConnectTarget, live_io::LiveIo, live_namespace::LiveNamespaceAccess,
        };
        use std::time::{Duration, Instant};
        #[cfg(test)]
        if std::mem::take(&mut self.live_leased.fail_next_queue_open) {
            // The kernel stopped the pinned controller while this queue was
            // being bound: the verify reports the typed lost cause.
            return Err(super::namespace_open_error(
                crate::distributed::nvmeof::live_namespace::controller_lost_error(),
            ));
        }
        let binding = &leased.binding;
        let config = self
            .live_config
            .as_ref()
            .ok_or_else(|| super::TcpError::new("live NVMe is not configured"))?;
        let target = LiveConnectTarget {
            nqn: binding.nqn.clone(),
            uuid: binding.uuid,
            nsid: binding.nsid,
            bytes: binding.bytes,
            block_size: binding.block_size,
            address: binding.address.clone(),
            service: binding.service,
            transport: binding.transport,
            geometry: config.queue_geometry,
        };
        #[cfg(any(test, feature = "test-utils"))]
        if self.live_write_local_fixture {
            if let Some(pool) = &self.live_pool {
                pool.cache_local_shared_namespace(
                    &target,
                    &config.host_nqn,
                    config.host_id,
                    &leased.extent.segment.path,
                )
                .map_err(super::TcpError::component)?;
            }
            let namespace = bench_open_local_file(
                &leased.extent.segment.path,
                binding.bytes,
                binding.block_size,
                LiveNamespaceAccess::ReadWrite,
            )
            .map_err(super::TcpError::component)?;
            let mut io = LiveIo::new(
                namespace,
                config.max_inflight_requests,
                config.max_inflight_bytes,
                false,
            )
            .map_err(super::TcpError::component)?;
            io.configure_write_pool(self.leased_write_window(), self.leased_write_frame_bytes()?)
                .map_err(super::TcpError::component)?;
            self.live_writer = Some(LiveWriteQueue {
                target,
                io,
                lease: None,
                failed_accounting: None,
                write_eio_published: (0, 0),
                #[cfg(test)]
                controller_lost: None,
                #[cfg(test)]
                drain_pause: None,
            });
            self.register_leased_worker_wake();
            return Ok(());
        }
        let pool = self
            .live_pool
            .as_ref()
            .ok_or_else(|| super::TcpError::new("live controller pool unavailable"))?;
        let deadline = Instant::now() + Duration::from_millis(config.connect_timeout_ms);
        let acquired = pool.acquire_shared(
            &target,
            &config.host_nqn,
            config.host_id,
            LiveNamespaceAccess::ReadWrite,
            crate::distributed::nvmeof::live_connect::ControllerAdoption::Adopt {
                owner_incarnation: Some(self.connected_status().incarnation),
            },
            deadline,
        );
        let (lease, acquisition, _) = match acquired {
            Ok(found) => found,
            Err(error) => {
                // A first connect can fail while it verifies the controller it
                // created, before any entry is cached; a cached Ready lease can
                // also be the dead one a later lane installed. Both carry the
                // same resumable cause. Any other acquisition failure keeps its
                // class.
                let lost = crate::distributed::nvmeof::live_namespace::controller_lost(&error)
                    || pool.entry_lost(&target.nqn);
                return Err(if lost {
                    super::TcpError::with_kind(
                        std::io::ErrorKind::ConnectionAborted,
                        format!("live controller pool lost the controller: {error}"),
                    )
                } else if crate::distributed::nvmeof::live_pool::controller_budget_exhausted(&error)
                {
                    // The pool's RDMA resource bound is a capacity condition,
                    // not a transient transport break: keep its class.
                    super::TcpError::with_kind(
                        error.kind(),
                        format!("live controller resource bound exhausted: {error}"),
                    )
                } else if crate::distributed::nvmeof::live_connect::is_transient_fabrics_rejection(
                    &error,
                ) {
                    // A definitive target rejection with no controller present:
                    // keep the typed transient class so the write takes the
                    // existing transient-break resume path.
                    super::TcpError::connect_rejected(format!(
                        "live controller connect rejected: {error}"
                    ))
                } else {
                    super::TcpError::component(error)
                });
            }
        };
        #[cfg(test)]
        if let Some(wait) = self.late_namespace_wait.take() {
            wait(deadline)?;
        }
        let (namespace, opened) = lease
            .namespace(
                binding.nsid,
                binding.uuid,
                LiveNamespaceAccess::ReadWrite,
                deadline,
            )
            // A controller the kernel stopped while this queue was being bound
            // is the same data break as a cancelled command: the resume
            // evicts the dead lease and reconnects. A live identity mismatch
            // keeps its fatal class.
            .map_err(super::namespace_open_error)?;
        let mut io = LiveIo::new(
            namespace,
            config.max_inflight_requests,
            config.max_inflight_bytes,
            config.polled_writes,
        )
        .map_err(super::TcpError::component)?;
        io.configure_write_pool(self.leased_write_window(), self.leased_write_frame_bytes()?)
            .map_err(super::TcpError::component)?;
        if let Some(counters) = &self.live_counters
            && matches!(
                acquisition,
                crate::distributed::nvmeof::live_pool::LivePoolAcquisition::Connected
            )
        {
            counters.record_namespace_connect();
        }
        if let Some(metrics) = &self.live_metrics {
            // A shared controller serves every member of its subsystem: name
            // the member this queue opened, not the one used to connect.
            let observed = &opened;
            let segment = &leased.extent.segment;
            metrics.record_route(
                crate::distributed::nvmeof::live_metrics::LiveRouteEvidence {
                    transport: observed.transport,
                    address: binding.address.clone(),
                    service: binding.service,
                    host_nqn: config.host_nqn.clone(),
                    host_id: config.host_id,
                    writer: Some(crate::distributed::nvmeof::live_metrics::LiveWriterRoute {
                        epoch: segment.epoch,
                        file_index: segment.file_index,
                        file_identity: Some(
                            crate::distributed::nvmeof::live_target::LiveFileIdentity {
                                path: segment.path.clone(),
                                device: segment.device,
                                inode: segment.inode,
                                bytes: segment.bytes,
                                block_size: segment.block_size,
                            },
                        ),
                    }),
                    namespace_identity:
                        crate::distributed::nvmeof::live_metrics::LiveNamespaceIdentity {
                            namespace_path: observed.namespace_path.clone(),
                            controller_instance: lease.controller_instance(),
                            nqn: observed.nqn.clone(),
                            uuid: observed.uuid,
                            nsid: observed.nsid,
                            bytes: observed.bytes,
                            block_size: observed.block_size,
                            controller: lease.evidence(),
                        },
                },
            );
        }
        self.live_writer = Some(LiveWriteQueue {
            target,
            io,
            lease: Some(lease),
            failed_accounting: None,
            write_eio_published: (0, 0),
            #[cfg(test)]
            controller_lost: None,
            #[cfg(test)]
            drain_pause: None,
        });
        self.register_leased_worker_wake();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn submit_and_drain_leased_group(
        &mut self,
        epoch: u64,
        batches: Vec<super::CompleteBatch>,
        timeline: &crate::distributed::write_timeline::WriteTimeline,
        owner: u32,
    ) -> Result<Vec<super::DurableBatch>, super::TcpError> {
        let LeasedSubmit::Submitted(id) =
            self.submit_leased_group(epoch, batches, timeline, owner, true, false)?
        else {
            return Err(super::TcpError::new("test group unexpectedly deferred"));
        };
        let mut released = Vec::new();
        self.drain_leased_flights(&mut released, Some(timeline))?;
        if released.len() != 1 || released[0].0 != id {
            return Err(super::TcpError::new("test group release differs"));
        }
        Ok(released.remove(0).1)
    }

    pub(crate) fn set_worker_wake(&mut self, fd: std::os::fd::RawFd) {
        self.live_leased.worker_wake = Some(fd);
        self.register_leased_worker_wake();
    }

    pub(crate) fn clear_worker_wake(&mut self) {
        self.live_leased.worker_wake = None;
        self.live_leased.worker_wake_registered = false;
        if let Some(writer) = self.live_writer.as_mut() {
            writer.io.clear_worker_wake();
        }
    }

    fn register_leased_worker_wake(&mut self) {
        self.live_leased.worker_wake_registered = false;
        if self
            .live_config
            .as_ref()
            .is_some_and(|config| config.polled_writes)
        {
            return;
        }
        if let (Some(fd), Some(writer)) = (self.live_leased.worker_wake, &mut self.live_writer) {
            if writer.io.register_worker_wake(fd).is_ok() {
                self.live_leased.worker_wake_registered = true;
            } else if let Some(counters) = &self.live_counters {
                counters.record_leased_eventfd_unavailable();
            }
        }
    }

    /// Hand this frame's member copies to the bounded copy lanes. The lanes
    /// start on first use; a client that cannot start one copies inline, so
    /// this never fails and never waits for capacity.
    fn dispatch_leased_copy(
        &mut self,
        group: &crate::distributed::group::LiveFrame,
    ) -> leased_lanes::FrameAssembly {
        self.live_leased
            .lanes
            .ensure_started(self.expected.partition);
        let assembly = self.live_leased.lanes.dispatch(group);
        if let Some(counters) = &self.live_counters {
            counters.record_leased_copy_jobs(assembly.lane_jobs(), assembly.inline_jobs());
        }
        assembly
    }

    /// Start this owner's copy lanes once. The owner worker calls this before
    /// its first frame, so the lanes carry the owner's thread names and the
    /// worker's shutdown joins them; a direct client starts them on its first
    /// frame instead.
    pub(crate) fn spawn_leased_copy_lanes(&mut self) {
        self.live_leased
            .lanes
            .ensure_started(self.expected.partition);
    }

    /// Close the copy lanes and join them. Bounded: a lane owns at most one
    /// member block when its job channel closes, and a lane parked on the ready
    /// channel is released by closing the receiver.
    pub(crate) fn shutdown_leased_copy_lanes(&mut self) {
        self.live_leased.lanes.shutdown();
    }

    /// Exact encoded length, user payload bytes and member count of one owned
    /// frame. The block layout rounds the written length to a block, so the
    /// exact length comes from the same alignment the encoder applies.
    fn frame_shape(
        group: &crate::distributed::group::LiveFrame,
        packing: crate::distributed::remote_db::FramePacking,
    ) -> Result<(usize, u64, u64), super::TcpError> {
        use crate::distributed::codec::Mutation;
        use crate::distributed::group::LiveFrame;
        let encoded_len = if packing.is_pack() {
            group.len()
        } else {
            LiveFrame::exact_frame_len_for_batches(group.batches())
                .map_err(super::TcpError::component)?
        };
        let mut payload_bytes = 0u64;
        let mut members = 0u64;
        for batch in group.batches() {
            members = members.saturating_add(batch.mutations().len() as u64);
            for mutation in batch.mutations() {
                payload_bytes = match mutation {
                    Mutation::Put { key, value, .. } => {
                        payload_bytes.saturating_add((key.len() + value.len()) as u64)
                    }
                    Mutation::Delete { key, .. } => payload_bytes.saturating_add(key.len() as u64),
                    Mutation::DropCells { .. } => payload_bytes,
                };
            }
        }
        Ok((encoded_len, payload_bytes, members))
    }

    /// Submit one assembled frame, resuming the write path once if the
    /// submission hits a transient transport break (W1). The retry reuses the
    /// same offset and cursor: the failed frame never advanced either. The
    /// member blocks of `assembly` are kept for the retry, so a resumed attempt
    /// seals the identical bytes into its fresh queue buffer.
    ///
    /// Returns the flight id, the two deadlines, whether completion implies
    /// durability, and the copy-to-frame time of the accepted attempt.
    fn submit_leased_frame(
        &mut self,
        offset: u64,
        len: usize,
        queue_empty: bool,
        seal: &mut FrameSeal<'_>,
        timed: bool,
        trace: Option<(
            &crate::distributed::write_timeline::WriteTimeline,
            crate::distributed::write_timeline::LiveGroupSample,
        )>,
    ) -> Result<(u64, Instant, Instant, bool, u64), super::TcpError> {
        use crate::distributed::nvmeof::live_io::LiveWriteSync;
        self.ensure_leased_healthy()?;
        let mut attempt = 1u32;
        loop {
            // Phase 2 self-fence: the lease is the authority on the right to
            // write, and a resume consumes part of the window the first check
            // ran in, so every attempt re-reads it. One `Acquire` load, and the
            // loop runs once on the unresumed path.
            self.check_lease()?;
            // Binding the queue verifies the opened namespace and controller.
            // A controller the kernel stopped is a data break like a failed
            // submission, so it takes the same resume before any frame exists.
            if let Err(error) = self.ensure_leased_queue() {
                if attempt < resume::MAX_RESUME_ATTEMPTS && self.break_kind(&error).is_some() {
                    attempt += 1;
                    self.live_leased.probe_unhealed = false;
                    self.record_original_break(BreakKind::Data, "bind_queue", &error);
                    self.resume_after_break(BreakKind::Data)?;
                    continue;
                }
                return Err(error);
            }
            let config = self
                .live_config
                .as_ref()
                .ok_or_else(|| super::TcpError::new("live config missing"))?;
            let deadline = Instant::now() + std::time::Duration::from_millis(config.io_timeout_ms);
            let id = self
                .live_leased
                .next_flight_id
                .checked_add(1)
                .ok_or_else(|| super::TcpError::new("leased flight ID exhausted"))?;
            let tier = self
                .live_leased
                .current
                .as_ref()
                .ok_or_else(|| super::TcpError::new("leased extent missing"))?
                .lease
                .tier;
            // A window of one frame cannot share a flush; FUA avoids a serial write then flush.
            #[cfg(test)]
            let lone_frame_fua = self.live_leased.slots.is_empty()
                && queue_empty
                && !self.live_leased.force_group_flush;
            #[cfg(not(test))]
            let lone_frame_fua = self.live_leased.slots.is_empty() && queue_empty;
            let durable_at_completion = tier == crate::distributed::durability::DurabilityTier::Native
                || config.leased_sync == LeasedSync::PerFrameFua
                // IOPOLL rings cannot submit Fsync, so polled writes keep per-frame FUA.
                || config.polled_writes
                || self.leased_write_window() == 1
                || len < config.leased_flush_min_frame_bytes
                || lone_frame_fua;
            let sync = if tier == crate::distributed::durability::DurabilityTier::Synchronous
                && durable_at_completion
            {
                LiveWriteSync::Data
            } else {
                LiveWriteSync::None
            };
            let write = FrameWrite {
                id,
                offset,
                len,
                sync,
                deadline,
            };
            match self.write_frame(write, seal, timed, trace) {
                Ok(encode_ns) => {
                    let submitted_at = Instant::now();
                    self.live_leased.next_flight_id = id;
                    // This queue owes the frame's CQE, so a later rebind must
                    // wait for the flight deque again.
                    self.live_leased.queue_detached = false;
                    // The frame is on the queue: its member blocks can serve
                    // another frame. A retry above still had them.
                    if let FrameSeal::Group { assembly, .. } = seal {
                        self.live_leased.lanes.release(assembly);
                    }
                    if sync == LiveWriteSync::Data
                        && let Some(counters) = &self.live_counters
                    {
                        counters.record_fua_write();
                    }
                    return Ok((id, deadline, submitted_at, durable_at_completion, encode_ns));
                }
                Err(error) => {
                    if attempt < resume::MAX_RESUME_ATTEMPTS && self.break_kind(&error).is_some() {
                        attempt += 1;
                        // A failed submission lost the queue itself, so this
                        // resume rewrites rather than probing.
                        self.live_leased.probe_unhealed = false;
                        self.record_original_break(BreakKind::Data, "submit_frame", &error);
                        self.resume_after_break(BreakKind::Data)?;
                        continue;
                    }
                    return Err(error);
                }
            }
        }
    }

    /// One write of one encoded frame into the queue's DMA buffer. The caller
    /// owns the flight bookkeeping; this step only classifies its own errors so
    /// a lost controller stays distinguishable from a rejected command.
    fn write_frame(
        &mut self,
        write: FrameWrite,
        seal: &mut FrameSeal<'_>,
        timed: bool,
        trace: Option<(
            &crate::distributed::write_timeline::WriteTimeline,
            crate::distributed::write_timeline::LiveGroupSample,
        )>,
    ) -> Result<u64, super::TcpError> {
        use crate::distributed::nvmeof::live_io::{LiveIoError, LiveSubmitOutcome};
        use crate::distributed::nvmeof::live_metrics::LiveWriteFailure;
        let FrameWrite {
            id,
            offset,
            len,
            sync,
            deadline,
        } = write;
        let before = {
            let writer = self
                .live_writer
                .as_mut()
                .ok_or_else(|| super::TcpError::new("live queue missing"))?;
            #[cfg(test)]
            if let Some(errno) = std::mem::take(&mut self.live_leased.next_submit_result) {
                writer.io.override_submit_result(errno);
            }
            writer.io.stats()
        };
        // The admission failure below classifies with the same probe as a
        // completion. Borrow the lease field instead of the queue: a disjoint
        // field borrow costs nothing on the frame path, and the probe runs only
        // on a failure.
        let mut buffer = {
            let writer = self
                .live_writer
                .as_mut()
                .ok_or_else(|| super::TcpError::new("live queue missing"))?;
            let lease = writer.lease.as_ref();
            #[cfg(test)]
            let override_lost = writer.controller_lost;
            match writer.io.write_buffer(len) {
                Ok(buffer) => buffer,
                Err(error) => {
                    if let Some(counters) = &self.live_counters {
                        counters.record_leased_write_failure(match error {
                            LiveIoError::Full => LiveWriteFailure::Full,
                            _ => LiveWriteFailure::Failed,
                        });
                    }
                    // Buffer admission carries no device errno of its own, but
                    // the queue can refuse the write because its namespace is
                    // gone: the test seam and a dead gendisk report `EIO`
                    // here. The probe still decides the ambiguous class; every
                    // other error is admission backpressure.
                    let lost = lost_controller(
                        &error,
                        None,
                        lease,
                        #[cfg(test)]
                        override_lost,
                    );
                    return Err(resume::classify_io_error(error, None, lost));
                }
            }
        };
        // The member bytes are already in the copy lanes' blocks (or were
        // copied inline): this is the frame's only ordering-thread byte work,
        // the blocks into the owned buffer plus the headers and frame CRC.
        // One clock read only for a sampled put, as before.
        let encode_started = timed.then(Instant::now);
        let sealed = match seal {
            FrameSeal::Group { group, assembly } => {
                self.live_leased.lanes.seal(group, assembly, &mut buffer)
            }
            FrameSeal::Retained(group) => group
                .encode_into(&mut buffer)
                .map_err(super::TcpError::component),
            FrameSeal::Packed(bytes) => {
                buffer.copy_from_slice(bytes);
                Ok(())
            }
            FrameSeal::Skip => {
                buffer.fill(0);
                buffer[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
                Ok(())
            }
        };
        let encode_ns = encode_started.map_or(0, super::elapsed_ns);
        sealed.inspect_err(|_| {
            if let Some(counters) = &self.live_counters {
                counters.record_leased_write_failure(LiveWriteFailure::Failed);
            }
        })?;
        if let Some((timeline, sample)) = trace {
            timeline.live_group_event(
                Some(sample),
                crate::distributed::write_timeline::WriteTimelineStage::LiveFrameEncoded,
            );
        }
        // The buffer owns its allocation, so submitting it hands that
        // allocation to the queue without borrowing the queue here.
        let writer = self
            .live_writer
            .as_mut()
            .ok_or_else(|| super::TcpError::new("live queue missing"))?;
        #[cfg(test)]
        if let Some(result) = self.live_leased.next_write_result.take() {
            if result < 0 {
                // A negative errno is the device's verdict on this request, so
                // it keeps failing the page commands of its rewrite too.
                writer.io.fail_write_completions_forever(id, result);
            } else {
                writer.io.override_completion_result(id, result);
            }
        }
        #[cfg(test)]
        if let Some(result) = self.live_leased.next_write_result_once.take() {
            // One CQE only: the device reports this once and the rewrite runs.
            writer.io.override_completion_result(id, result);
        }
        let outcome = buffer.submit_write_buffer(&mut writer.io, id, offset, sync, deadline);
        match outcome {
            Ok(LiveSubmitOutcome::Submitted) => {}
            outcome => {
                if let Some(counters) = &self.live_counters {
                    counters.record_leased_write_failure(match &outcome {
                        Ok(LiveSubmitOutcome::Full) | Err(LiveIoError::Full) => {
                            LiveWriteFailure::Full
                        }
                        Err(LiveIoError::Timeout) => LiveWriteFailure::TimedOut,
                        _ => LiveWriteFailure::Failed,
                    });
                }
                let errno = writer.io.last_write_errno();
                return Err(match outcome {
                    Err(error) => {
                        let lost = writer.pinned_controller_lost(&error);
                        resume::classify_io_error(error, errno, lost)
                    }
                    _ => super::TcpError::new("live leased write admission full"),
                });
            }
        }
        if writer.failed_accounting.is_none()
            && let Some(counters) = &self.live_counters
        {
            writer.failed_accounting = Some(FailedWriteAccounting {
                before,
                counters: counters.clone(),
            });
        }
        if let Some((timeline, sample)) = trace {
            // Sampled groups pay one extra submit syscall to expose this boundary.
            // Their completion interval can differ from untraced writes, so the
            // same errno takes the same class here as on the untraced path.
            let lease = writer.lease.as_ref();
            #[cfg(test)]
            let override_lost = writer.controller_lost;
            if writer.io.submit_pending_write().map_err(|error| {
                if let Some(counters) = &self.live_counters {
                    counters.record_unknown_write();
                    counters.record_leased_write_failure(LiveWriteFailure::Failed);
                }
                let lost = lost_controller(
                    &error,
                    None,
                    lease,
                    #[cfg(test)]
                    override_lost,
                );
                resume::classify_io_error(error, None, lost)
            })? {
                timeline.live_group_event(
                    Some(sample),
                    crate::distributed::write_timeline::WriteTimelineStage::LiveIoSubmitted,
                );
            }
        }
        #[cfg(test)]
        self.live_leased.submitted_ids.push(id);
        #[cfg(test)]
        if std::mem::take(&mut self.live_leased.delay_write) {
            let timeout_ms = self
                .live_config
                .as_ref()
                .map_or(0, |config| config.io_timeout_ms);
            std::thread::sleep(std::time::Duration::from_millis(timeout_ms + 1));
        }
        Ok(encode_ns)
    }

    /// Whether the next frame would exceed the retained-frame budget. The
    /// first frame is always admitted, so a budget smaller than one frame still
    /// makes progress.
    fn retention_full(&self, frame_len: usize) -> bool {
        self.resume_writes
            && !self.live_leased.retained.is_empty()
            && self.live_leased.retained_bytes.saturating_add(frame_len)
                > self.resume_retain_bytes()
    }

    /// Drop the retained frames the owner has adopted. Adopted frames are
    /// removed wherever they sit, so a tail marker of another extent never
    /// blocks pruning the frames behind it; the remaining frames keep order.
    fn prune_retained(&mut self, token: [u8; 16], adopted_end: u64) {
        let mut dropped = 0usize;
        self.live_leased.retained.retain(|frame| {
            let drop = frame.token == token && frame.end <= adopted_end;
            if drop {
                dropped += frame.payload.byte_len();
            }
            !drop
        });
        self.live_leased.retained_bytes = self.live_leased.retained_bytes.saturating_sub(dropped);
    }

    /// Retained frame budget: two write windows, hard capped. A test may shrink
    /// it to observe the `Deferred` admission with one window.
    fn resume_retain_bytes(&self) -> usize {
        #[cfg(test)]
        if let Some(bytes) = self.live_leased.resume_retain_bytes {
            return bytes;
        }
        self.live_config.as_ref().map_or(0, |config| {
            LiveClientConfig::resume_retain_bytes_for(config.max_inflight_bytes)
        })
    }

    pub(crate) fn leased_write_window(&self) -> usize {
        self.live_config.as_ref().map_or(1, |config| {
            config
                .leased_write_window
                .unwrap_or(self.live_leased.flight_bound)
        })
    }

    /// Hard bound of the adaptive `K_target`: the flight window, one slot less
    /// than the ring (a tail skip marker can take the last one), at least one.
    pub(crate) fn leased_seal_limit(&self) -> usize {
        self.leased_write_window()
            .min(LEASED_SLOT_COUNT.saturating_sub(1))
            .max(1)
    }

    /// Batches carried by frames that are submitted and not yet harvested. The
    /// owner's seal policy counts them with its staged groups as `unresolved`.
    pub(crate) fn leased_members_in_flight(&self) -> usize {
        self.live_leased
            .slots
            .iter()
            .map(|slot| slot.members.len())
            .sum()
    }

    /// Whether a packed frame must wait instead of sealing now: its end falls
    /// inside a page write already in flight, or the page-write window is
    /// full. Both wait for a page completion; no timer is involved.
    pub(crate) fn leased_packed_seal_withheld(&mut self, frame_len: usize) -> bool {
        let withheld =
            if !self.frame_packing.is_pack() || self.live_leased.packed.inflight.is_empty() {
                false
            } else if self.live_leased.packed.inflight.len() >= self.packed_page_inflight {
                true
            } else if let Some(current) = self.live_leased.current.as_ref() {
                let cursor = current.cursor();
                let highest_end = self
                    .live_leased
                    .packed
                    .inflight
                    .iter()
                    .map(|write| write.end)
                    .max()
                    .unwrap_or(0);
                let frame_end = u64::try_from(frame_len)
                    .ok()
                    .and_then(|len| cursor.checked_add(len))
                    .unwrap_or(u64::MAX);
                frame_end <= highest_end
            } else {
                false
            };
        #[cfg(test)]
        if withheld {
            self.live_leased.packed_seal_withhelds =
                self.live_leased.packed_seal_withhelds.saturating_add(1);
        }
        withheld
    }

    /// The §5.5 seal predicate. A composed, fully ready stage seals when the
    /// next member does not fit, when nothing is in flight (the latency
    /// floor), or when the device has room below the adaptive `K_target`. A
    /// non-zero `max_wait_us` also seals at that deadline; zero never adds a
    /// timer, so the default path keeps today's latency.
    pub(crate) fn leased_seal_now(
        &self,
        k_target: usize,
        max_wait_us: u64,
        frame_full: bool,
        waited_us: u64,
    ) -> bool {
        seal_now(
            self.live_leased.slots.len(),
            k_target,
            max_wait_us,
            frame_full,
            waited_us,
        )
    }

    /// Largest frame one lease can seal: the group byte limit, plus the frame
    /// header, rounded up to a block, exactly as `RemoteDatabase::validate`
    /// bounds `max_inflight_bytes`. It sizes the owned DMA write pool.
    fn leased_write_frame_bytes(&self) -> Result<usize, super::TcpError> {
        let slack = if self.frame_packing.is_pack() {
            // A packed page write reproduces the last page's prefix and pads
            // its last page, so it can exceed the largest frame by two pages.
            8 + 4095 + 2 * 4096
        } else {
            8 + 4095
        };
        self.expected
            .group_limits
            .max_encoded_bytes
            .checked_add(slack)
            .map(|bytes| bytes & !4095)
            .ok_or_else(|| super::TcpError::new("live frame size overflow"))
    }

    pub(crate) fn leased_flights_in_flight(&self) -> usize {
        // A packed page write owes one CQE of its own, and it can outlive every
        // slot it covers, so it counts as a flight for the wait gate.
        self.live_leased
            .slots
            .len()
            .saturating_add(self.live_leased.packed.inflight.len())
    }

    /// Attach a submitted frame's caller groups to its slot. Called by the
    /// worker on the submitting thread, before the next harvest, so the slot
    /// owns the handles for the whole time they can be released.
    pub(crate) fn attach_leased_members(
        &mut self,
        id: u64,
        members: LeasedMembers,
    ) -> Result<(), (LeasedMembers, super::TcpError)> {
        let Some(slot) = self.live_leased.slots.iter_mut().find(|slot| slot.id == id) else {
            return Err((
                members,
                super::TcpError::new("submitted frame has no leased slot"),
            ));
        };
        if slot.frame_len == 0 || !slot.members.is_empty() {
            return Err((
                members,
                super::TcpError::new("leased slot cannot take caller groups"),
            ));
        }
        slot.members = members;
        Ok(())
    }

    /// The oldest unresolved batch version of this stream, when one is known.
    /// A failure record names it so the authority can mark exactly the writes
    /// whose outcome is unknown.
    pub(crate) fn leased_first_unresolved(&self) -> Option<BatchVersion> {
        self.live_leased
            .slots
            .iter()
            .find_map(|slot| slot.members.first().map(|(version, _, _)| *version))
    }

    /// The caller groups of the frames released since the last call, in the
    /// same order as the receipts that release walk returned.
    pub(crate) fn take_released_members(&mut self) -> Vec<(u64, LeasedMembers)> {
        std::mem::take(&mut self.live_leased.released_members)
    }

    /// Every caller group this writer still owes an answer for: released but
    /// not yet handed to publication, then the frames still in the ring.
    pub(crate) fn take_unresolved_members(&mut self) -> Vec<LeasedMembers> {
        let mut members: Vec<LeasedMembers> =
            std::mem::take(&mut self.live_leased.released_members)
                .into_iter()
                .map(|(_, members)| members)
                .collect();
        for slot in self.live_leased.slots.iter_mut() {
            if !slot.members.is_empty() {
                members.push(std::mem::take(&mut slot.members));
            }
        }
        members
    }

    pub(crate) fn progress_leased_flights(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        let result = self.progress_leased_flights_inner(released, timeline);
        if result.is_err() {
            self.live_write_failed = true;
        }
        result
    }

    /// Harvest completions, resuming once when the queue or a frame reports a
    /// transient break (W1). A resumed pass returns `Ok`, so the wrapper never
    /// poisons the writer for a break the resume healed.
    fn progress_leased_flights_inner(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        let mut resumes = 0u32;
        loop {
            match self.progress_leased_flights_once(released, timeline) {
                Err(error) => {
                    let Some(kind) = self.break_kind(&error) else {
                        return Err(error);
                    };
                    if resumes >= resume::MAX_RESUME_ATTEMPTS {
                        return Err(error);
                    }
                    resumes += 1;
                    // A kept queue is a probe of the owner's health: if its
                    // window passes without a CQE the next expiry reports a
                    // data break and only the rewrite remains (design 7.3).
                    self.live_leased.probe_unhealed = kind == BreakKind::Session;
                    self.record_original_break(kind, "progress_flights", &error);
                    self.resume_after_break(kind)?;
                }
                other => return other,
            }
        }
    }

    fn progress_leased_flights_once(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        use crate::distributed::nvmeof::live_io::LiveIoResult;
        use crate::distributed::nvmeof::live_metrics::LiveWriteFailure;
        use crate::distributed::write_timeline::WriteTimelineStage as Stage;
        self.ensure_leased_healthy()?;
        if self.live_leased.slots.is_empty() && self.live_leased.packed.inflight.is_empty() {
            // A wake CQE can remain here: the ring poll fires on producer and
            // committer writes even with no frame in flight. It can make one
            // wait return immediately; the next non-empty pass reaps it. A
            // page write can outlive every slot it covers (a resume rewrote
            // those bytes), and its own CQE still has to be harvested.
            return Ok(());
        }
        // The pre-harvest probe and the trailing probes take separate samples:
        // a flight that expires during the harvest must fail this pass, before
        // it advances the prefix or replies for another flight.
        let now = Instant::now();
        if self
            .live_leased
            .slots
            .iter()
            .find(|slot| {
                !slot.completed
                    && slot_has_flight(self.frame_packing, &self.live_leased.packed, slot)
            })
            .is_some_and(|slot| now >= slot.deadline)
            || packed_write_deadline(&self.live_leased.packed).is_some_and(|at| now >= at)
        {
            if let Some(counters) = &self.live_counters {
                counters.record_leased_write_failure(LiveWriteFailure::TimedOut);
                counters.record_unknown_write();
            }
            // A deadline is a probe, not a verdict: the owner may be overloaded,
            // so the first one keeps the queue and grants one more window. An
            // expiry while `probe_unhealed` is set means that window passed
            // without a single CQE, so the queue does not progress and only a
            // detach-and-rewrite can tell a dead link from an overloaded owner
            // (design 7.3). The data class makes the resume do exactly that.
            return Err(if self.live_leased.probe_unhealed {
                super::TcpError::with_kind(
                    std::io::ErrorKind::ConnectionAborted,
                    "leased write deadline expired after a probe completed no frame",
                )
            } else {
                super::TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "leased write deadline expired",
                )
            });
        }
        let writer = self
            .live_writer
            .as_mut()
            .ok_or_else(|| super::TcpError::new("live queue missing"))?;
        let before = writer
            .failed_accounting
            .as_ref()
            .map_or_else(|| writer.io.stats(), |accounting| accounting.before);
        self.live_leased.completions.clear();
        let progress = writer.io.progress_into(&mut self.live_leased.completions);
        // Publish a rewrite that spanned this pass now. The failed CQE of the
        // first pass delivers no completion, so a per-pass statistics delta
        // would lose the increment; the queue's own baseline cannot.
        if let Some(counters) = &self.live_counters {
            let stats = writer.io.stats();
            if stats.write_eio_retries != writer.write_eio_published.0
                || stats.write_eio_exhausted != writer.write_eio_published.1
            {
                counters.record_write_eio(
                    stats
                        .write_eio_retries
                        .saturating_sub(writer.write_eio_published.0),
                    stats
                        .write_eio_exhausted
                        .saturating_sub(writer.write_eio_published.1),
                );
                writer.write_eio_published = (stats.write_eio_retries, stats.write_eio_exhausted);
            }
        }
        if let Err(error) = progress {
            if let Some(counters) = &self.live_counters {
                counters.record_leased_write_failure(LiveWriteFailure::Failed);
                counters.record_unknown_write();
            }
            let errno = writer.io.last_write_errno();
            let lost = writer.pinned_controller_lost(&error);
            return Err(resume::classify_io_error(error, errno, lost));
        }
        let after = writer.io.stats();
        // The latest completed write's errno, read once under the queue borrow:
        // a lost controller is transient, a rejected or short write is not.
        let write_errno = writer.io.last_write_errno();
        // One answer for every unknown-write verdict of this pass, and only
        // when the errno is ambiguous: a completed write with another errno
        // never pays for the controller probe.
        let write_lost = write_errno.is_some_and(super::is_lost_io_errno)
            && writer.pinned_controller_lost(
                &crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
            );
        let harvested = !self.live_leased.completions.is_empty();
        if harvested {
            // A CQE proves the kept queue still progresses, so a deadline that
            // expires later is a fresh probe, not an escalation (design 7.3).
            self.live_leased.probe_unhealed = false;
            // Publish counts before the completion loop: an error completion
            // returns early, and the terminal counters must still account for
            // the write the kernel retired. Timing stays on the success-only
            // path below so failed writes add no latency samples.
            let completed_ops = after
                .completed_write_ops
                .saturating_sub(before.completed_write_ops);
            let completed_bytes = after
                .completed_write_bytes
                .saturating_sub(before.completed_write_bytes);
            if let Some(accounting) = &mut writer.failed_accounting {
                accounting
                    .counters
                    .record_write(completed_ops, completed_bytes);
                accounting.counters.record_write_eio(
                    after
                        .write_eio_retries
                        .saturating_sub(writer.write_eio_published.0),
                    after
                        .write_eio_exhausted
                        .saturating_sub(writer.write_eio_published.1),
                );
                writer.write_eio_published = (after.write_eio_retries, after.write_eio_exhausted);
                accounting.counters.record_terminal_write_outcomes(
                    after
                        .failed_write_ops
                        .saturating_sub(before.failed_write_ops),
                    after.short_write_ops.saturating_sub(before.short_write_ops),
                    after
                        .short_write_bytes
                        .saturating_sub(before.short_write_bytes),
                );
                accounting.before = after;
            } else if let Some(counters) = &self.live_counters {
                counters.record_write(completed_ops, completed_bytes);
            }
        }
        let mut packed_completed = false;
        for completion in self.live_leased.completions.drain(..) {
            if let Some((id, covers_seq, _)) = self.live_leased.flush_in_flight
                && completion.id == id
            {
                if !matches!(completion.result, Ok(LiveIoResult::Flushed)) {
                    let timed_out = after.timeouts > before.timeouts;
                    if let Some(counters) = &self.live_counters {
                        counters.record_leased_write_failure(if timed_out {
                            LiveWriteFailure::TimedOut
                        } else {
                            LiveWriteFailure::Failed
                        });
                        counters.record_unknown_write();
                    }
                    // A flush CQE reports `UnknownWrite` both for a late
                    // deadline and for a device error, so the errno decides:
                    // `EFBIG`/`EINVAL` are the filesystem's verdict and a retry
                    // is never issued. `EIO` and `ENOSPC` are a vanished
                    // controller when the probe says so (the capacity of a
                    // namespace being torn down reaches zero), and a device
                    // verdict otherwise. Only a deadline that recorded no error
                    // is the probe of 7.3.
                    return Err(match write_errno {
                        Some(errno) => resume::classify_io_error(
                            crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
                            Some(errno),
                            write_lost,
                        ),
                        None if timed_out => super::TcpError::with_kind(
                            std::io::ErrorKind::TimedOut,
                            "leased namespace flush deadline expired",
                        ),
                        None => super::TcpError::new(
                            "leased namespace flush failed: the outcome is unknown",
                        ),
                    });
                }
                if let Some(started) = self.live_leased.flush_submitted_at.take()
                    && let Some(counters) = &self.live_counters
                {
                    counters.record_leased_flush_completion(
                        completion
                            .completed_at
                            .saturating_duration_since(started)
                            .as_nanos()
                            .min(u64::MAX as u128) as u64,
                    );
                }
                self.live_leased.flushed_through_seq = covers_seq;
                self.live_leased.flush_in_flight = None;
                #[cfg(test)]
                crate::failpoints::write_model::boundary("leased_flush_completed");
                continue;
            }
            if self
                .live_leased
                .packed
                .inflight
                .iter()
                .any(|write| write.id == completion.id)
            {
                if !matches!(completion.result, Ok(LiveIoResult::Written)) {
                    if let Some(counters) = &self.live_counters {
                        let failure = if after.timeouts > before.timeouts {
                            LiveWriteFailure::TimedOut
                        } else if after.short_write_ops > before.short_write_ops {
                            LiveWriteFailure::Short
                        } else {
                            LiveWriteFailure::Failed
                        };
                        counters.record_leased_write_failure(failure);
                        counters.record_unknown_write();
                    }
                    // The page write failed: its bytes are unknown, so no
                    // frame it covers may be released. A resumed queue
                    // rewrites the retained page at the same offset, and a
                    // page-write retry holds this id until its last page
                    // finishes, so a failed CQE never frees the page early.
                    self.live_leased.packed.abort(completion.id);
                    let errno = completion.errno;
                    let lost = writer.completion_controller_lost(errno);
                    return Err(resume::classify_io_error(
                        crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
                        errno,
                        lost,
                    ));
                }
                let Some(completed) = self.live_leased.packed.complete(completion.id) else {
                    continue;
                };
                packed_completed = true;
                // The write's own page range `[start, end)` proves the bytes of
                // its pages; a frame is complete only when every byte of it is
                // covered, so a frame that crosses from a page an older write
                // still owes into this fresh page waits for both (design
                // §17.4). Completions may arrive in any order, so the sweep
                // marks every slot the completed union now covers, never only
                // the ones below this write's fill point.
                let frontier = self.live_leased.packed.written_end;
                self.live_leased.packed.trim_to(frontier);
                for slot in self.live_leased.slots.iter_mut() {
                    // A slot with no frame bytes is a skip marker: it owes its
                    // own CQE and no page write covers it.
                    if !slot.completed
                        && slot.frame_len != 0
                        && PackedPages::covers(&self.live_leased.packed, slot.start, slot.end)
                    {
                        slot.completed = true;
                        let elapsed = completion
                            .completed_at
                            .saturating_duration_since(slot.submitted_at)
                            .as_nanos()
                            .min(u64::MAX as u128) as u64;
                        self.live_leased.leased_write_span_ewma_ns = Some(leased_write_span_ewma(
                            self.live_leased.leased_write_span_ewma_ns,
                            elapsed,
                        ));
                        if let Some(counters) = &self.live_counters {
                            counters.record_timing(LiveTimingStage::LeasedWrite, elapsed, 1);
                        }
                        if let Some(timeline) = timeline {
                            timeline.live_group_event(slot.sample, Stage::LiveIoCompleted);
                        }
                    }
                }
                debug_assert!(
                    self.live_leased.packed.inflight.iter().all(|write| {
                        completed.end <= write.start || write.end <= completed.start
                    }),
                    "two packed page writes of one page overlapped: [{}, {})",
                    completed.start,
                    completed.end,
                );
                #[cfg(test)]
                crate::failpoints::write_model::boundary("leased_frame_completed");
                continue;
            }
            let Some(slot) = self.live_leased.slots.find_mut(completion.id) else {
                if let Some(counters) = &self.live_counters {
                    counters.record_leased_write_failure(LiveWriteFailure::Failed);
                    counters.record_unknown_write();
                }
                // The queue lost this frame's completion: a lost controller is
                // transient, a rejected or short write is not.
                return Err(resume::classify_io_error(
                    crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
                    write_errno,
                    write_lost,
                ));
            };
            if let Some(timeline) = timeline {
                timeline.live_group_event(slot.sample, Stage::LiveIoCompleted);
            }
            if !matches!(completion.result, Ok(LiveIoResult::Written)) {
                if let Some(counters) = &self.live_counters {
                    let failure = if after.timeouts > before.timeouts {
                        LiveWriteFailure::TimedOut
                    } else if after.short_write_ops > before.short_write_ops {
                        LiveWriteFailure::Short
                    } else {
                        LiveWriteFailure::Failed
                    };
                    counters.record_leased_write_failure(failure);
                    counters.record_unknown_write();
                }
                // Classify with this completion's own errno: a pass that
                // reaps several writes clears the queue-level record on each
                // success, so the pass value may belong to a later frame.
                let errno = completion.errno;
                let lost = writer.completion_controller_lost(errno);
                return Err(resume::classify_io_error(
                    crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
                    errno,
                    lost,
                ));
            }
            let elapsed = completion
                .completed_at
                .saturating_duration_since(slot.submitted_at)
                .as_nanos()
                .min(u64::MAX as u128) as u64;
            self.live_leased.leased_write_span_ewma_ns = Some(leased_write_span_ewma(
                self.live_leased.leased_write_span_ewma_ns,
                elapsed,
            ));
            if let Some(counters) = &self.live_counters {
                counters.record_timing(LiveTimingStage::LeasedWrite, elapsed, 1);
                if slot.sampled {
                    // The sampled put's own completion wait: the same span as
                    // `leased_write`, but restricted to the sampled cohort.
                    counters.record_timing(LiveTimingStage::LeasedPutCompletion, elapsed, 1);
                }
            }
            slot.completed = true;
            #[cfg(test)]
            crate::failpoints::write_model::boundary("leased_frame_completed");
        }
        // One post-harvest sample serves the trailing flight and flush probes.
        // Holding a flush past its deadline never releases a frame, because
        // only a successful flush advances `flushed_through_seq`.
        let harvested_at = Instant::now();
        if self
            .live_leased
            .slots
            .iter()
            .find(|slot| {
                !slot.completed
                    && slot_has_flight(self.frame_packing, &self.live_leased.packed, slot)
            })
            .is_some_and(|slot| harvested_at >= slot.deadline)
            || packed_write_deadline(&self.live_leased.packed).is_some_and(|at| harvested_at >= at)
        {
            if let Some(counters) = &self.live_counters {
                counters.record_leased_write_failure(LiveWriteFailure::TimedOut);
                counters.record_unknown_write();
            }
            return Err(super::TcpError::with_kind(
                std::io::ErrorKind::TimedOut,
                "leased write deadline expired",
            ));
        }
        if harvested && let Some(counters) = &self.live_counters {
            record_write_timing(counters, &before, &after);
        }
        if self
            .live_leased
            .flush_in_flight
            .is_some_and(|(_, _, deadline)| harvested_at >= deadline)
        {
            if let Some(counters) = &self.live_counters {
                counters.record_leased_write_failure(LiveWriteFailure::TimedOut);
                counters.record_unknown_write();
            }
            return Err(super::TcpError::with_kind(
                std::io::ErrorKind::TimedOut,
                "leased namespace flush deadline expired",
            ));
        }
        if self.live_leased.flush_in_flight.is_none()
            && self
                .live_config
                .as_ref()
                .is_some_and(|config| config.leased_sync == LeasedSync::GroupFlush)
        {
            // Capture only the contiguous completed prefix. A completion after
            // this capture is never covered, even if the physical flush sees it.
            let mut covers_seq = self.live_leased.flushed_through_seq;
            let mut covered_frames = 0;
            let mut covered_bytes = 0u64;
            for slot in self
                .live_leased
                .slots
                .iter()
                .take_while(|slot| slot.completed)
            {
                covers_seq = covers_seq.max(slot.id);
                if !slot.durable_at_completion && slot.id > self.live_leased.flushed_through_seq {
                    covered_frames += 1;
                    covered_bytes = covered_bytes.saturating_add(slot.frame_len as u64);
                }
            }
            if covered_frames != 0 {
                let timeout_ms = self
                    .live_config
                    .as_ref()
                    .ok_or_else(|| super::TcpError::new("live config missing"))?
                    .io_timeout_ms;
                let submitted_at = Instant::now();
                let deadline = submitted_at + std::time::Duration::from_millis(timeout_ms);
                let id = self
                    .live_leased
                    .next_flight_id
                    .checked_add(1)
                    .ok_or_else(|| super::TcpError::new("leased flight ID exhausted"))?;
                let submit = writer.io.submit_flush(id, deadline);
                let id = match submit {
                    Ok(id) => id,
                    Err(error) => {
                        if let Some(counters) = &self.live_counters {
                            counters.record_leased_write_failure(LiveWriteFailure::Failed);
                            counters.record_unknown_write();
                        }
                        let errno = writer.io.last_write_errno();
                        let lost = writer.pinned_controller_lost(&error);
                        return Err(resume::classify_io_error(error, errno, lost));
                    }
                };
                self.live_leased.next_flight_id = id;
                #[cfg(test)]
                if let Some(result) = self.live_leased.next_flush_result.take() {
                    writer.io.override_completion_result(id, result);
                }
                self.live_leased.flush_in_flight = Some((id, covers_seq, deadline));
                self.live_leased.flush_submitted_at = Some(submitted_at);
                if let Some(counters) = &self.live_counters {
                    counters.record_leased_flush(covered_frames, covered_bytes);
                }
            }
        }
        // I8 before I3: the witness covers the contiguous durable prefix
        // before any receipt of that prefix is released.
        Self::commit_leased_prefix(
            &mut self.live_leased,
            &mut self.live_write_failed,
            &self.live_counters,
        )?;
        loop {
            let Some(front) = self.live_leased.slots.front() else {
                break;
            };
            let durable = front.completed
                && (front.durable_at_completion
                    || front.id <= self.live_leased.flushed_through_seq);
            // `min(written, committed)`: a frame is released only when both the
            // tier proved it and a durable commit record covers it. The gate
            // selects the extent by the slot's token, so a frame of a closing
            // extent is proven by that extent's own witness.
            let committed = self
                .live_leased
                .extent(front.token)
                .is_some_and(|extent| front.prefix.end <= extent.committed.end);
            if !(durable && committed) {
                break;
            }
            let Some(slot) = self.live_leased.slots.pop_front() else {
                break;
            };
            let extent = extent_mut(
                &mut self.live_leased.current,
                &mut self.live_leased.closing,
                slot.token,
            )
            .ok_or_else(|| super::TcpError::new("released slot names no open extent"))?;
            // Prefix order within one grant: the release walk is global
            // reservation order, so a token's slots always arrive in offset
            // order. A mismatch would acknowledge a range the extent never
            // reserved.
            debug_assert_eq!(
                extent.written_end, slot.start,
                "leased release is not the extent's written prefix"
            );
            extent.written_end = slot.end;
            extent.acknowledged = slot.prefix;
            if slot.frame_len != 0 {
                if let Some(counters) = &self.live_counters {
                    counters.record_leased_frame(slot.frame_len as u64, slot.receipts.len() as u64);
                    // Packed frames carry no block-rounded tail, so they record
                    // no last-block fill; their whole-page writes are counted
                    // in the submitted `leased_page_bytes`.
                    let last_block_fill = if self.frame_packing.is_pack() {
                        None
                    } else {
                        Some((slot.encoded_len % crate::distributed::group::LIVE_BLOCK_SIZE) as u64)
                    };
                    counters.record_leased_frame_evidence(
                        slot.encoded_len as u64,
                        slot.payload_bytes,
                        slot.frame_members,
                        slot.receipts.len() as u64,
                        last_block_fill,
                    );
                }
                if let Some(timeline) = timeline {
                    timeline.live_group_event(slot.sample, Stage::LiveReceiptsValidated);
                }
                released.push((slot.id, slot.receipts));
                if !slot.members.is_empty() {
                    self.live_leased
                        .released_members
                        .push((slot.id, slot.members));
                }
                #[cfg(test)]
                crate::failpoints::write_model::boundary("leased_receipt_released");
            } else {
                Self::drop_retained_skip_in(&mut self.live_leased, slot.token);
            }
        }
        // Keep the baseline while the queue still owns a terminal completion:
        // a late CQE harvested by the drain must publish its completed write.
        if self.live_leased.slots.is_empty() && writer.io.outstanding() == 0 {
            writer.failed_accounting = None;
        }
        if packed_completed && self.live_leased.packed.can_flush(self.packed_page_inflight) {
            // A completed page write is the event that unblocks the next rewrite
            // (a frame appended into its last page, or the in-flight bound).
            // Flush now instead of waiting for another worker turn to reach a
            // flush site.
            self.flush_packed_page()?;
        }
        Ok(())
    }

    /// Advance the committed-prefix witness (I8): every frame of the
    /// contiguous prefix that is durable at the tier today becomes covered by
    /// one durable commit record, and no frame past the first non-durable one
    /// is. The release gate then admits exactly that prefix, so a completion
    /// that arrives early never acknowledges past a hole.
    ///
    /// It takes the leased writer, the failure flag and the counters by
    /// reference because the caller still holds its `live_writer` borrow while
    /// it harvests and flushes; the fields are disjoint.
    fn commit_leased_prefix(
        leased: &mut LeasedWriter,
        failed: &mut bool,
        counters: &Option<
            std::sync::Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>,
        >,
    ) -> Result<(), super::TcpError> {
        #[cfg(test)]
        if leased.recovery.is_committed_witness() && std::mem::take(&mut leased.fail_commit) {
            *failed = true;
            return Err(super::TcpError::with_kind(
                std::io::ErrorKind::Other,
                format!(
                    "live commit ledger append failed: {}",
                    std::io::Error::from_raw_os_error(libc::EIO)
                ),
            ));
        }
        // A synchronous witness record is synced by the committer; observe its
        // progress before deriving the next record, so the release gate only
        // ever advances on durable records. The record names its grant: during
        // a rollover the durable frontier can belong to the closing extent.
        if let Some(committer) = leased.committer.as_ref() {
            if let Some(error) = committer.shared().failure() {
                *failed = true;
                if let Some(counters) = counters {
                    counters.record_error();
                }
                return Err(super::TcpError::new(format!(
                    "live commit sync failed: {error}"
                )));
            }
            let epoch = leased
                .current
                .as_ref()
                .map(|current| current.lease.extent.segment.epoch);
            if let Some(record) = epoch.and_then(|epoch| committer.shared().synced(epoch))
                && let Some(extent) =
                    extent_mut(&mut leased.current, &mut leased.closing, record.token)
                && record.committed_end > extent.committed.end
            {
                extent.committed = LeasedPrefix {
                    end: record.committed_end,
                    count: record.frame_count,
                    digest: record.receipt_digest,
                };
            }
        }
        // Advance one grant per pass, in release order. The front slot names
        // the grant; only its own contiguous durable run can be witnessed,
        // because a rollover's newer grant lies above the old one and must not
        // be credited to it. Once the front grant's slots are released the next
        // pass witnesses the successor.
        let Some(token) = leased.slots.front().map(|slot| slot.token) else {
            return Ok(());
        };
        let Some(front) = leased
            .slots
            .iter()
            .take_while(|slot| {
                slot.token == token
                    && slot.completed
                    && (slot.durable_at_completion || slot.id <= leased.flushed_through_seq)
            })
            .last()
            .map(|slot| slot.prefix)
        else {
            return Ok(());
        };
        let Some(extent) = extent_mut(&mut leased.current, &mut leased.closing, token) else {
            return Ok(());
        };
        if front.end <= extent.committed.end {
            return Ok(());
        }
        if !leased.recovery.is_committed_witness() {
            // Native contract (the default): the release gate is exactly the
            // tier's own durability rule, as before the witness existed. No
            // ledger record is written and nothing waits for one. The frame
            // now released lies in the owner's contiguous CRC-valid prefix:
            // release is prefix-ordered, so every earlier frame is already
            // released and therefore on disk before it, and a later frame
            // cannot pass this one. Recovery keeps frames up to the first hole
            // and can never keep one after a hole instead of a released one.
            extent.committed = front;
            return Ok(());
        }
        if extent.contiguous {
            // No ledger record: the install record already bounds the epoch,
            // and the tier's own durability is the acknowledgement contract.
            extent.committed = front;
            return Ok(());
        }
        let epoch = extent.lease.extent.segment.epoch;
        let synchronous =
            extent.lease.tier == crate::distributed::durability::DurabilityTier::Synchronous;
        let record = CommitRecord {
            mode: commit::MODE_WITNESS,
            epoch,
            token,
            committed_end: front.end,
            frame_count: front.count,
            receipt_digest: front.digest,
        };
        if synchronous && leased.committer.is_some() {
            // One hand-off per front: a record already in flight is not
            // resent, and a full queue keeps the frame unreleased until the
            // next pass (bounded by the write window).
            if front.end > extent.sent {
                let committer = leased
                    .committer
                    .as_ref()
                    .ok_or_else(|| super::TcpError::new("commit committer missing"))?;
                match committer.try_commit(record) {
                    Ok(()) => extent.sent = front.end,
                    Err(std::sync::mpsc::TrySendError::Full(_)) => {}
                    Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                        *failed = true;
                        return Err(super::TcpError::new(
                            "commit committer stopped before accepting a record",
                        ));
                    }
                }
            }
            // The ack is released on a later pass once the committer publishes
            // this record; the worker never performs the fdatasync itself.
            return Ok(());
        }
        let commit = &mut leased.commit;
        let appended = commit.append(record);
        #[cfg(test)]
        if appended.is_ok() {
            crate::failpoints::write_model::boundary("leased_commit_written");
        }
        // The synchronous tier's contract needs the record on the device before
        // the ack; the native tier keeps today's page-cache contract and pays
        // only the append.
        let result = appended
            .and_then(|()| if synchronous { commit.sync() } else { Ok(()) })
            // Bound the ledger file: past the record budget it is rewritten
            // with the highest record of every epoch. The check is a counter
            // comparison on the hot path; the rewrite is cold.
            .and_then(|()| commit.compact_if_due(synchronous));
        if let Err(error) = result {
            // No witness, no acknowledgement: the write is unknown, not acked
            // (design §7.3). Poisons the stream so no later frame is released.
            if let Some(counters) = counters {
                counters.record_error();
            }
            *failed = true;
            return Err(super::TcpError::with_kind(
                error.kind(),
                format!("live commit ledger append failed: {error}"),
            ));
        }
        #[cfg(test)]
        crate::failpoints::write_model::boundary("leased_commit_durable");
        // Publish exactly what the ledger now holds, not what was intended: a
        // refused or lost record can never become an acknowledged prefix.
        let Some(durable) = leased.commit.durable(epoch) else {
            *failed = true;
            return Err(super::TcpError::new(
                "live commit ledger did not retain the appended record",
            ));
        };
        if durable.token != token
            || durable.committed_end != front.end
            || durable.frame_count != front.count
            || durable.receipt_digest != front.digest
        {
            *failed = true;
            return Err(super::TcpError::new(
                "live commit ledger record differs from the released prefix",
            ));
        }
        if let Some(extent) = extent_mut(&mut leased.current, &mut leased.closing, token) {
            extent.committed = LeasedPrefix {
                end: durable.committed_end,
                count: durable.frame_count,
                digest: durable.receipt_digest,
            };
        }
        Ok(())
    }

    pub(crate) fn drain_leased_flights(
        &mut self,
        released: &mut Vec<(u64, Vec<super::DurableBatch>)>,
        timeline: Option<&crate::distributed::write_timeline::WriteTimeline>,
    ) -> Result<(), super::TcpError> {
        let result = (|| {
            while !self.live_leased.slots.is_empty() || !self.live_leased.packed.inflight.is_empty()
            {
                // A packed frame waits in its page until the flush policy
                // fires. A drain is a lifecycle event, so flush the open page
                // before waiting: otherwise its slots could never complete.
                if self.live_leased.packed.can_flush(self.packed_page_inflight) {
                    self.flush_packed_page()?;
                }
                match self.wait_leased_flights(false) {
                    Ok(()) => {}
                    Err(error) => match self.break_kind(&error) {
                        // A lost queue cannot deliver the CQE the wait asks
                        // for; the resume rewrites the unadopted suffix.
                        Some(kind) => {
                            // A kept queue is a probe; its window decides
                            // whether the next break rewrites (design 7.3).
                            self.live_leased.probe_unhealed = kind == BreakKind::Session;
                            self.record_original_break(kind, "drain_flights", &error);
                            self.resume_after_break(kind)?;
                        }
                        None => return Err(error),
                    },
                }
                self.progress_leased_flights(released, timeline)?;
            }
            Ok(())
        })();
        if result.is_err() {
            self.live_write_failed = true;
        }
        result
    }

    /// Deadline of the next terminal event a wait must observe. A submitted
    /// slot or a covering flush owes a CQE; a committer release owes only its
    /// wake. `None` means nothing is outstanding.
    fn leased_wait_deadline(&self) -> Option<Instant> {
        self.live_leased
            .slots
            .iter()
            .find(|slot| {
                !slot.completed
                    && slot_has_flight(self.frame_packing, &self.live_leased.packed, slot)
            })
            .map(|slot| slot.deadline)
            .into_iter()
            .chain(packed_write_deadline(&self.live_leased.packed))
            .min()
            .or_else(|| {
                self.live_leased
                    .flush_in_flight
                    .map(|(_, _, deadline)| deadline)
            })
            // A synchronous witness release waits for the committer, not for a
            // device CQE. Park on the existing wake so the committer's
            // notification ends the wait; the clamp bounds a lost wake.
            .or_else(|| {
                self.live_leased
                    .committer
                    .is_some()
                    .then(|| Instant::now() + LEASED_WAIT_CLAMP)
            })
    }

    /// Whether a submitted flight still owes a completion. A completed slot
    /// that only waits for its committer does not: no CQE is left, so that
    /// wait may poll the work wake instead of entering the ring.
    fn leased_flight_outstanding(&self) -> bool {
        self.live_leased.flush_in_flight.is_some()
            || !self.live_leased.packed.inflight.is_empty()
            || self.live_leased.slots.iter().any(|slot| {
                !slot.completed
                    && slot_has_flight(self.frame_packing, &self.live_leased.packed, slot)
            })
    }

    /// Submit instant of the oldest flight that still owes a completion, or
    /// `None` when nothing outstanding can post a CQE.
    ///
    /// The spin predicts one completion, so it measures from the flight that
    /// will complete first: the oldest non-completed slot with a flight, or a
    /// covering flush, whichever was submitted earlier.
    fn leased_oldest_flight_submitted_at(&self) -> Option<Instant> {
        let slot = self
            .live_leased
            .slots
            .iter()
            .filter(|slot| {
                !slot.completed
                    && slot_has_flight(self.frame_packing, &self.live_leased.packed, slot)
            })
            .map(|slot| slot.submitted_at)
            .min();
        let flush = self
            .live_leased
            .flush_in_flight
            .and(self.live_leased.flush_submitted_at);
        let packed = self
            .live_leased
            .packed
            .inflight
            .iter()
            .map(|write| write.submitted_at)
            .min();
        [slot, flush, packed].into_iter().flatten().min()
    }

    /// Whether the pre-park spin can still see the next completion.
    ///
    /// The spin spends at most [`LEASED_WAIT_SPIN_BUDGET`], so it earns that
    /// time only when the oldest flight is within the budget of its predicted
    /// CQE. The prediction is the measured leased write span. With no history
    /// there is nothing to predict against, so the wait parks at once.
    fn leased_spin_expected(&self, now: Instant) -> bool {
        let Some(span_ns) = self.live_leased.leased_write_span_ewma_ns else {
            return false;
        };
        let Some(submitted_at) = self.leased_oldest_flight_submitted_at() else {
            return false;
        };
        let elapsed_ns = now
            .saturating_duration_since(submitted_at)
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        elapsed_ns.saturating_add(LEASED_WAIT_SPIN_BUDGET.as_nanos() as u64) >= span_ns
    }

    /// Wait for the next leased terminal event.
    ///
    /// A submitted flight (a slot or a covering flush) owes a CQE, so the ring
    /// enter is authoritative: one bounded spin when the measured write span
    /// says that CQE is due, then `io_uring_enter(GETEVENTS, min_complete=1)`
    /// for at most the clamp and never past the flight deadline. The ring also
    /// polls the worker wake, so a producer or committer write posts a CQE and
    /// ends the enter at once; the clamp is the outer bound if that poll is
    /// unavailable. Without the poll, a wait with no CQE due falls back to wake
    /// slices. The worker is the only thread that submits on this ring;
    /// producers enqueue on their own threads and signal `worker_wake`
    /// (`remote_db.rs:3252-3260,3332`), which the ring poll turns into a
    /// completion.
    pub(crate) fn wait_leased_flights(&mut self, worker_wake: bool) -> Result<(), super::TcpError> {
        // A wait is a pause in submission, so it is the flush point for an
        // open packed page: no frame may wait for an I/O that will not start.
        if self.live_leased.packed.can_flush(self.packed_page_inflight) {
            self.flush_packed_page()?;
        }
        let deadline = self.leased_wait_deadline();
        let Some(deadline) = deadline else {
            return Ok(());
        };
        let now = Instant::now();
        let remaining = deadline.saturating_duration_since(now);
        // One call covers at most the clamp window and never runs past the
        // flight deadline; the caller repeats it until that deadline.
        let window_end = deadline.min(now + LEASED_WAIT_CLAMP);
        let polled = self
            .live_config
            .as_ref()
            .is_some_and(|config| config.polled_writes);
        // An IOPOLL ring is already driven by short non-blocking enters, so the
        // spin below would only repeat its work.
        if !polled && !remaining.is_zero() && self.wait_spin_enabled() {
            if self.leased_spin_expected(now) {
                // The spin is dead time for a frame whose SQE the kernel has
                // not received: enter it first, so the spin cannot delay the
                // very completion it predicts. `submit_pending_write` skips
                // the enter when nothing is queued. A refused enter stays
                // recorded on the queue, and the wait below reports it with
                // its own classification.
                if let Some(writer) = self.live_writer.as_mut() {
                    let _ = writer.io.submit_pending_write();
                }
                if self.spin_leased_completion(remaining.min(LEASED_WAIT_SPIN_BUDGET)) {
                    if let Some(counters) = &self.live_counters {
                        counters.record_leased_worker_spin_hit();
                    }
                    return Ok(());
                }
            } else if let Some(counters) = &self.live_counters {
                counters.record_leased_worker_spin_skip();
            }
        }
        // A flight leaves a CQE due, so the ring is ground truth and the enter
        // below blocks for it. When the ring also polls the worker wake, a
        // producer or committer write posts its own CQE, so the same enter
        // covers a release or a new arrival without waiting for the clamp.
        // Only without that poll does the wait with no CQE to claim fall back
        // to the wake slices.
        let wake_poll = self
            .live_writer
            .as_ref()
            .is_some_and(|writer| writer.io.wake_poll_active());
        let park_fd = if !polled
            && worker_wake
            && !wake_poll
            && !self.leased_flight_outstanding()
            && self.live_leased.worker_wake_registered
        {
            self.live_leased.worker_wake
        } else {
            None
        };
        if park_fd.is_some() {
            // Only a parked wait needs the enter: it submits the queued frame
            // and re-arms the wake that the poll below waits on.
            self.submit_leased_requests();
        }
        if let Some(fd) = park_fd {
            // The kernel re-arms the registered wake on the next enter, and a
            // signal that does not arrive would cost the whole clamp. The ring
            // is therefore checked between short slices: a completion that a
            // racing progress step left posted ends the wait within one slice
            // instead of at the end of the window. One call stays inside the
            // clamp window (`LEASED_WAIT_CLAMP`) and spends at most
            // `LEASED_WAIT_POLLS` poll syscalls; the caller repeats it until
            // the deadline.
            let mut woke = false;
            let mut polls = 0u64;
            loop {
                if self.leased_completion_ready() {
                    break;
                }
                let now = Instant::now();
                if now >= window_end || polls == LEASED_WAIT_POLLS {
                    break;
                }
                let slice = window_end
                    .saturating_duration_since(now)
                    .min(LEASED_WAIT_POLL_SLICE);
                polls += 1;
                let ready = match crate::distributed::sys::wait_readable(fd, slice) {
                    Ok(ready) => ready,
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(error) => return Err(super::TcpError::component(error)),
                };
                // A timeout leaves the counter empty: a read would pay a
                // syscall for nothing, and the ring re-check above harvests
                // whatever posted.
                if ready {
                    #[cfg(test)]
                    {
                        self.live_leased.wake_pollins += 1;
                    }
                    let mut value = 0u64;
                    // SAFETY: value is writable for eight bytes and fd stays owned by the worker.
                    let result = unsafe { libc::read(fd, (&mut value as *mut u64).cast(), 8) };
                    if result < 0 {
                        let error = std::io::Error::last_os_error();
                        if !matches!(
                            error.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                        ) {
                            return Err(super::TcpError::component(error));
                        }
                    }
                    woke = true;
                    break;
                }
            }
            if let Some(counters) = &self.live_counters {
                counters.record_leased_worker_wait(!woke);
                counters.record_leased_worker_wait_polls(polls);
            }
            return Ok(());
        }
        let writer = self
            .live_writer
            .as_mut()
            .ok_or_else(|| super::TcpError::new("live queue missing"))?;
        let waited = writer.io.wait(if polled {
            std::time::Duration::ZERO
        } else {
            window_end.saturating_duration_since(Instant::now())
        });
        let completed = match waited {
            Ok(completed) => completed,
            Err(error) => {
                // A wait on a lost queue is a transient break; keep its class so
                // the caller can resume instead of failing the database.
                let errno = writer.io.last_write_errno();
                let lost = writer.pinned_controller_lost(&error);
                return Err(resume::classify_io_error(error, errno, lost));
            }
        };
        if let Some(counters) = &self.live_counters {
            counters.record_leased_worker_wait(!polled && !completed);
        }
        Ok(())
    }

    /// Enter the SQEs the submission path queued, without waiting for one.
    ///
    /// Submission queues an entry and leaves the enter to the next progress
    /// pass. A wait that polls the work wake needs that entry in the kernel
    /// now: a release that arrives cannot be acted on before the entry exists.
    ///
    /// The enter also carries `GETEVENTS`, which clears the kernel's wake
    /// latch. The kernel stops signalling a registered eventfd after one
    /// signal until a `GETEVENTS` enter re-arms it, and a plain submit does
    /// not, so a wait without this step can wait for a signal that the kernel
    /// will not send.
    ///
    /// A failed enter keeps the entry queued and records the queue's fatal
    /// submission error, which the next progress pass reports as the write's
    /// unknown outcome. This wait does not classify it, because its caller
    /// fails the writer on an error.
    fn submit_leased_requests(&mut self) {
        let Some(writer) = self.live_writer.as_mut() else {
            return;
        };
        let _ = writer.io.wait(std::time::Duration::ZERO);
    }

    /// Spin until a completion is posted or `budget` expires, without a syscall.
    ///
    /// The kernel writes a CQE into the shared completion ring without a call
    /// from this thread, so the check is one acquire load of the ring tail.
    /// This call never submits: it only decides whether a park is needed.
    fn spin_leased_completion(&mut self, budget: std::time::Duration) -> bool {
        let Some(writer) = self.live_writer.as_mut() else {
            return false;
        };
        let started = Instant::now();
        let mut spins = 0u32;
        loop {
            if writer.io.completion_ready() {
                return true;
            }
            if spins == LEASED_WAIT_SPIN_CHUNK {
                if started.elapsed() >= budget {
                    return false;
                }
                spins = 0;
            }
            spins += 1;
            std::hint::spin_loop();
        }
    }

    /// Whether the completion queue holds an entry to harvest. One acquire load
    /// of the ring tail; the poll loop's ground truth between two slices.
    fn leased_completion_ready(&mut self) -> bool {
        self.live_writer
            .as_mut()
            .is_some_and(|writer| writer.io.completion_ready())
    }

    /// Whether the pre-park spin may run at all. A test skips it to reach the
    /// poll loop with a completion already posted. Production leaves it on;
    /// [`Self::leased_spin_expected`] decides each wait.
    fn wait_spin_enabled(&self) -> bool {
        #[cfg(test)]
        {
            !self.live_leased.skip_wait_spin
        }
        #[cfg(not(test))]
        {
            true
        }
    }

    /// Write the 4 KiB tail marker of the extent that is about to stop taking
    /// frames, so the owner's scan can bridge the unused tail.
    ///
    /// The marker consumes the block at the extent's reservation front, above
    /// every frame already in flight, so it is reserved with the same cursor
    /// CAS and released in the same prefix order. It does not wait for those
    /// frames: waiting would serialize a rollover that the slot ring makes
    /// safe, and the marker cannot overtake a frame below it.
    pub(crate) fn write_leased_skip(&mut self) -> Result<(), super::TcpError> {
        let Some(current) = self.live_leased.current.as_ref() else {
            return Ok(());
        };
        if current.cursor() == current.lease.extent.end {
            return Ok(());
        }
        // Peek, do not reserve: the owner consumes the marker as a tail skip
        // beyond the written prefix (`validate_live_extent_close`), not as a
        // declared frame boundary. Advancing the reservation front past it
        // would make every `cursor()`-derived declaration cover a block the
        // owner cannot parse as a frame. No later frame can take these bytes:
        // the extent stops accepting them at the switch that follows.
        let cursor = current.cursor();
        let token = current.lease.extent.token;
        let prefix = current.reserved;
        // Packed frames may end inside a page. The marker is a whole block, so
        // it starts at the next page boundary (design §15.4); everything
        // between the written prefix and that boundary is the zero padding of
        // the last page write.
        let marker = if self.frame_packing.is_pack() {
            crate::distributed::group::packed::page_ceil(cursor)
        } else {
            cursor
        };
        if self.frame_packing.is_pack() && marker >= current.lease.extent.end {
            return Ok(());
        }
        let offset = marker % current.lease.extent.segment.bytes;
        let (id, deadline, submitted_at, durable_at_completion, _) =
            self.submit_leased_frame(offset, 4096, true, &mut FrameSeal::Skip, false, None)?;
        self.live_leased.slots.push(Slot {
            id,
            token,
            start: cursor,
            end: cursor,
            prefix,
            receipts: Vec::new(),
            members: Vec::new(),
            deadline,
            submitted_at,
            completed: false,
            durable_at_completion,
            sample: None,
            sampled: false,
            frame_len: 0,
            encoded_len: 0,
            payload_bytes: 0,
            frame_members: 0,
        })?;
        // The common rollover has no other frame in flight: reap the marker now,
        // as the pre-slot implementation did, so a failed or timed-out marker
        // poisons the submission itself and the owner reads the tail only after
        // the marker landed. The sink is safe because this is the only slot and
        // a skip carries no receipts. With frames in flight the marker takes
        // its place in the release order instead and is reaped by the worker.
        //
        // Retain the marker after the extent's frames and before any frame of
        // the next extent: a detached queue loses its write and its CQE, and
        // the resume must resend it in that order. Its end sits above the
        // written prefix so adoption cannot prune it; closing the extent
        // recycles the grant and drops it.
        if self.resume_writes {
            let retained = RetainedFrame {
                token,
                start: marker,
                end: marker.saturating_add(crate::distributed::group::LIVE_BLOCK_SIZE as u64),
                durable_at_completion,
                payload: RetainedBytes::Skip,
            };
            self.live_leased.retained_bytes = self
                .live_leased
                .retained_bytes
                .saturating_add(retained.payload.byte_len());
            self.live_leased.retained.push_back(retained);
        }
        if self.live_leased.slots.len() == 1 {
            self.drain_leased_flights(&mut Vec::new(), None)?;
        }
        if let Some(counters) = &self.live_counters {
            counters.record_leased_skip();
        }
        Ok(())
    }

    /// Write every appended packed byte the flush policy admits as whole pages,
    /// design §17.1-§17.2.
    ///
    /// The write starts strictly above the last page of every in-flight write
    /// of the extent and covers whole pages through the last appended byte.
    /// Its first page may already hold earlier frames, so their bytes are
    /// reproduced identically from the buffer (the native tier's
    /// acknowledgement needs no atomicity across the page, §16.2). A write of
    /// a fresh page above an in-flight write is legal; a write of a page an
    /// in-flight write covers is not, and the buffer keeps its bytes for the
    /// rewrite that follows that completion. The in-flight bound caps how many
    /// distinct pages overlap.
    fn flush_packed_page(&mut self) -> Result<(), super::TcpError> {
        use crate::distributed::group::packed::PACKED_PAGE_BYTES;
        if !self.leased_flush_bypass() {
            return Ok(());
        }
        // One write may not exceed the queue's owned write-buffer size. A long
        // run of frames that arrived while an earlier page write was in flight
        // is therefore split at page boundaries; the next flush continues from
        // the same page, and the frame that straddles the split is completed by
        // the later write.
        let max_write = self.leased_write_frame_bytes()? as u64;
        let Some((base, write_end)) = self
            .live_leased
            .packed
            .flush_range(self.packed_page_inflight, max_write)
        else {
            return Ok(());
        };
        debug_assert!(
            base.is_multiple_of(PACKED_PAGE_BYTES)
                && write_end.is_multiple_of(PACKED_PAGE_BYTES)
                && write_end > base,
            "packed flush is not a whole page range: [{base}, {write_end})"
        );
        let (token, segment_bytes, extent_end) = {
            let current = self
                .live_leased
                .current
                .as_ref()
                .ok_or_else(|| super::TcpError::new("leased extent missing"))?;
            (
                current.lease.extent.token,
                current.lease.extent.segment.bytes,
                current.lease.extent.end,
            )
        };
        if write_end > extent_end {
            return Err(super::TcpError::new(
                "packed page write exceeds the granted extent",
            ));
        }
        let appended = self.live_leased.packed.appended_end();
        let write_len = usize::try_from(
            crate::distributed::group::packed::flush_len(base, write_end - 1).ok_or_else(|| {
                super::TcpError::new("packed page write length is not a page range")
            })?,
        )
        .map_err(|_| super::TcpError::new("packed page write length overflow"))?;
        debug_assert_eq!(
            write_len as u64,
            write_end - base,
            "a whole page range covers exactly its own bytes"
        );
        let through = appended.min(write_end);
        // Copy only the bytes this chunk writes, not the whole buffer, which
        // still holds every byte a later rewrite of a covered page must
        // reproduce.
        let local = usize::try_from(base.saturating_sub(self.live_leased.packed.start))
            .unwrap_or(usize::MAX);
        let copied = write_len.min(self.live_leased.packed.buffer.len().saturating_sub(local));
        let mut write_buf = self.live_leased.packed.buffer[local..local + copied].to_vec();
        write_buf.resize(write_len, 0);
        let offset = base % segment_bytes;
        let (id, deadline, submitted_at, durable_at_completion, _) = self.submit_leased_frame(
            offset,
            write_len,
            true,
            &mut FrameSeal::Packed(&write_buf),
            false,
            None,
        )?;
        let overlapped = !self.live_leased.packed.inflight.is_empty();
        self.live_leased.packed.inflight.push(PackedPendingWrite {
            id,
            start: base,
            end: write_end,
            through,
            deadline,
            submitted_at,
        });
        self.live_leased.packed.flushed_through = self.live_leased.packed.submitted_frontier();
        let mut deferrals = 0u64;
        let mut deferral_ns = 0u64;
        let mut overlaps = 0u64;
        let mut overlap_ns = 0u64;
        if !self.live_leased.packed_waits.is_empty() {
            let resolved_at = Instant::now();
            let frontier = self.live_leased.packed.flushed_through;
            self.live_leased.packed_waits.retain(|wait| {
                if wait.end > frontier {
                    return true;
                }
                let ns = resolved_at
                    .saturating_duration_since(wait.started)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64;
                match wait.kind {
                    PackedWaitKind::Accumulation => {
                        deferrals = deferrals.saturating_add(1);
                        deferral_ns = deferral_ns.saturating_add(ns);
                    }
                    PackedWaitKind::Overlap => {
                        overlaps = overlaps.saturating_add(1);
                        overlap_ns = overlap_ns.saturating_add(ns);
                    }
                }
                false
            });
        }
        if let Some(counters) = &self.live_counters {
            counters.record_leased_page(write_len as u64);
            if overlapped {
                counters.record_leased_page_overlap();
            }
            if deferrals != 0 {
                counters.record_leased_packed_page_deferrals(deferrals, deferral_ns);
            }
            if overlaps != 0 {
                counters.record_leased_packed_page_overlap_waits(overlaps, overlap_ns);
            }
        }
        if self.resume_writes {
            let retained = RetainedFrame {
                token,
                start: base,
                end: through,
                durable_at_completion,
                payload: RetainedBytes::Packed {
                    start: base,
                    bytes: write_buf,
                },
            };
            self.live_leased.retained_bytes = self
                .live_leased
                .retained_bytes
                .saturating_add(retained.payload.byte_len());
            self.live_leased.retained.push_back(retained);
        }
        // No trim here: the submission's own bytes are not on disk yet, and the
        // buffer still holds the bytes a rewrite of a covered page reproduces.
        // The completion that advances the contiguous frontier trims.
        Ok(())
    }

    /// `sampled` is the stage token of the put whose batch this group carries
    /// (see `GroupCompletion::sampled`): the frame is that put's cohort, so its
    /// encode, submit and completion are recorded only when it is set.
    pub(crate) fn submit_leased_group(
        &mut self,
        epoch: u64,
        batches: Vec<super::CompleteBatch>,
        timeline: &crate::distributed::write_timeline::WriteTimeline,
        owner: u32,
        queue_empty: bool,
        sampled: bool,
    ) -> Result<LeasedSubmit, super::TcpError> {
        let result =
            self.submit_leased_group_inner(epoch, batches, timeline, owner, queue_empty, sampled);
        if result.is_err() {
            self.live_write_failed = true;
        }
        result
    }

    fn submit_leased_group_inner(
        &mut self,
        epoch: u64,
        batches: Vec<super::CompleteBatch>,
        timeline: &crate::distributed::write_timeline::WriteTimeline,
        owner: u32,
        queue_empty: bool,
        sampled: bool,
    ) -> Result<LeasedSubmit, super::TcpError> {
        use crate::distributed::group::LiveFrame;
        use crate::distributed::nvmeof::live_storage::extend_live_receipt_digest;
        use crate::distributed::write_timeline::WriteTimelineStage as Stage;
        self.ensure_leased_healthy()?;
        if self.live_writer_closing || !self.live_nvme_configured() {
            return Err(super::TcpError::new(
                "leased writer admission is closed or mode differs",
            ));
        }
        if batches.iter().any(|batch| batch.version().epoch != epoch) {
            return Err(super::TcpError::new(
                "leased batch epoch differs from stream",
            ));
        }
        // The build, encode, submit and completion of this frame are the
        // sampled put's stages when the token rode in with its batch: statistics
        // only, never a data-path decision.
        let build_started = (timeline.enabled() || sampled).then(Instant::now);
        // Keep ownership of immutable members, but encode only in the queue buffer.
        // Packed mode uses the exact length; the block layout keeps the
        // block-rounded frame it has always written.
        let group = if self.frame_packing.is_pack() {
            LiveFrame::new_exact(
                &self.shape,
                batches,
                self.expected.batch_limits,
                self.expected.group_limits,
            )
        } else {
            LiveFrame::new(
                &self.shape,
                batches,
                self.expected.batch_limits,
                self.expected.group_limits,
            )
        }
        .map_err(super::TcpError::component)?;
        let frame_len = group.len();
        let build_ns = build_started.map(super::elapsed_ns);
        let build_completed = build_started.map(|_| Instant::now());
        let config = self
            .live_config
            .as_ref()
            .ok_or_else(|| super::TcpError::new("live configuration missing"))?;
        if frame_len
            .checked_add(4095)
            .is_none_or(|n| n > config.max_inflight_bytes)
            || frame_len as u64 > self.expected.fragment_bytes
            || frame_len > 64 * 1024 * 1024
        {
            return Err(super::TcpError::new(
                "leased frame exceeds queue, fragment or live frame budget",
            ));
        }
        let retention_full = self.retention_full(frame_len);
        if self.live_leased.slots.len() == self.leased_write_window()
            || self.live_leased.slots.is_full()
            || retention_full
            || (!self.live_leased.slots.is_empty()
                && (self
                    .live_writer
                    .as_ref()
                    .is_some_and(|writer| !writer.io.has_credit(frame_len))
                    || self
                        .live_leased
                        .current
                        .as_ref()
                        .is_some_and(|current| current.prefixes.len() == 1024)))
        {
            if retention_full {
                // Retained frames free only on adoption. A legal frame that no
                // longer fits the retention budget must not wait for the
                // coalescing trigger, which a small retained prefix never
                // reaches: ask the next adoption submission to flush.
                self.live_leased.flush_requested = true;
            }
            return Ok(LeasedSubmit::Deferred(group.into_batches()));
        }
        // An accepted frame that carries a sampled put records that put's
        // encode and submit once, at this frame's successful submission.
        let frame_selected = sampled;
        // The submit stage starts where the build ended; the encode of the
        // bytes below is subtracted from it, so the two stages do not overlap.
        let submit_started = frame_selected.then(|| build_completed.unwrap_or_else(Instant::now));
        // Deferred attempts do not consume timeline membership or group capacity.
        let sample =
            timeline.live_group(owner, group.batches().iter().map(|batch| batch.version()));
        if let (Some(started), Some(completed)) = (build_started, build_completed) {
            timeline.live_group_event_at(sample, Stage::LiveGroupBuildStarted, started);
            timeline.live_group_event_at(sample, Stage::LiveGroupBuilt, completed);
        }
        if self
            .live_leased
            .current
            .as_ref()
            .is_some_and(|current| current.prefixes.len() == 1024)
        {
            self.settle_leased_extent(&mut Vec::new(), Some(timeline))?;
            if let Some(counters) = &self.live_counters {
                counters.record_adoption_history_full_settle();
            }
        }
        if let Some(current) = &self.live_leased.current
            && current.lease.extent.segment.epoch != epoch
        {
            return Err(super::TcpError::new("leased extent epoch differs"));
        }
        if self.live_leased.current.is_none() {
            if let Some(counters) = &self.live_counters {
                counters.record_metadata_request();
                counters.record_lease_exchange();
            }
            let leased = self.leased_step(BreakKind::Session, "lease_extent", |client| {
                client.lease_live_extent(epoch)
            })?;
            self.leased_step(BreakKind::Session, "install_extent", |client| {
                client.install_leased_extent(leased.clone())
            })?;
            if let Some(counters) = &self.live_counters {
                counters.record_extent_lease();
            }
        } else if self.live_leased.current.as_ref().is_some_and(|current| {
            // A decided packed rollover retires the grant even for a frame
            // that would still fit: appending it would move the settle
            // predicate while the switch waits for that predicate.
            current.rollover || frame_len as u64 > current.lease.extent.end - current.cursor()
        }) {
            // A close or a witness epoch is stated in terms of the extent's
            // written prefix, so the old grant must have no frame in flight
            // when it is retired. Wait one harvest turn instead of blocking:
            // the worker reaps and submits again, and no position is reserved
            // for a frame that then has to be withdrawn.
            let drain_required =
                !self.lease_ahead() || self.live_leased.recovery.is_committed_witness();
            let current_token = self
                .live_leased
                .current
                .as_ref()
                .map(|current| current.lease.extent.token);
            // A packed page write outlives the frame that opened it: its slot
            // stays in the ring until the CQE, and bytes appended above the
            // written frontier are not on disk yet. Retiring the grant now
            // would rebind a queue that still owns DMA, and its tail marker
            // would sit above a hole the owner cannot scan. Write the open
            // page, then wait one harvest turn until nothing is owed. This is
            // a state predicate, never a delay: every deferred turn flushes.
            if self.frame_packing.is_pack() {
                self.flush_packed_page()?;
                let writing = !self.live_leased.packed.inflight.is_empty();
                let unwritten =
                    self.live_leased.packed.appended_end() > self.live_leased.packed.written_end;
                let owed =
                    current_token.is_some_and(|token| self.live_leased.slots.has_token(token));
                if writing || unwritten || owed {
                    if let Some(current) = self.live_leased.current.as_mut() {
                        current.rollover = true;
                    }
                    if let Some(counters) = &self.live_counters {
                        counters.record_extent_switch_wait();
                    }
                    return Ok(LeasedSubmit::Deferred(group.into_batches()));
                }
            }
            if drain_required
                && current_token.is_some_and(|token| self.live_leased.slots.has_token(token))
            {
                if let Some(counters) = &self.live_counters {
                    counters.record_extent_switch_wait();
                }
                return Ok(LeasedSubmit::Deferred(group.into_batches()));
            }
            timeline.live_group_event(sample, Stage::LiveExtentSwitchStarted);
            let started = std::time::Instant::now();
            if self.lease_ahead() {
                if self.live_leased.closing.is_some() || self.live_leased.next.is_none() {
                    if let Some(counters) = &self.live_counters {
                        counters.record_extent_switch_wait();
                    }
                    // No frame is in flight, so this thread can drive the
                    // prelease or the previous close itself, exactly as the
                    // serial submit did. With slots in flight the same step
                    // would need a harvest this thread cannot do, so it defers
                    // and the worker's next turn drives the adoption.
                    if !self.live_leased.slots.is_empty() {
                        return Ok(LeasedSubmit::Deferred(group.into_batches()));
                    }
                    self.leased_step(BreakKind::Session, "wait_closing", |client| {
                        client.wait_closing_extent(true)
                    })?;
                    if self.live_leased.closing.is_some() || self.live_leased.next.is_none() {
                        return Ok(LeasedSubmit::Deferred(group.into_batches()));
                    }
                }
                let Some(next) = self.live_leased.next.take() else {
                    return Err(super::TcpError::new("preleased extent missing"));
                };
                // A successor in another namespace or file cannot share the
                // bound queue: rebinding with closing frames still owed CQEs is
                // not allowed, so wait for the release walk to empty the ring.
                if !self
                    .live_writer
                    .as_ref()
                    .is_some_and(|writer| writer.matches(&next.binding))
                    && !self.live_leased.slots.is_empty()
                {
                    self.live_leased.next = Some(next);
                    if let Some(counters) = &self.live_counters {
                        counters.record_extent_switch_wait();
                    }
                    return Ok(LeasedSubmit::Deferred(group.into_batches()));
                }
                self.leased_step(BreakKind::Session, "extent_switch_skip", |client| {
                    client.write_leased_skip()
                })?;
                let current = self
                    .live_leased
                    .current
                    .take()
                    .ok_or_else(|| super::TcpError::new("lease missing"))?;
                if next.extent.start != current.lease.extent.end {
                    return Err(super::TcpError::new("next leased extent is not contiguous"));
                }
                self.live_leased.closing = Some(current);
                if let Some(pending) = self.live_leased.pending.as_mut() {
                    // An adoption already in flight still belongs to the old
                    // extent; its proof must never touch the new prefix ring.
                    if pending.target == PendingTarget::Current {
                        pending.target = PendingTarget::Closing;
                    }
                }
                self.live_leased.install(next, &self.expected);
                self.begin_leased_extent()?;
                if let Some(counters) = &self.live_counters {
                    counters.record_extent_lease();
                }
            } else {
                // No frame with receipts can be in the ring here (the switch
                // deferred until the grant's slots were released), so the
                // marker is reaped by the skip itself.
                self.leased_step(BreakKind::Session, "extent_switch_skip", |client| {
                    client.write_leased_skip()
                })?;
                self.leased_step(BreakKind::Session, "extent_switch_adopt", |client| {
                    client.adopt_leased_sync(true, true)
                })?;
            }
            if let Some(counters) = &self.live_counters {
                counters.record_timing(
                    crate::distributed::nvmeof::live_metrics::LiveTimingStage::ExtentSwitch,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    1,
                );
            }
            timeline.live_group_event(sample, Stage::LiveExtentSwitchCompleted);
            #[cfg(test)]
            crate::failpoints::write_model::boundary("leased_extent_switched");
            // The tail marker took the last free slot of the window. The new
            // grant is installed, so the retry only needs the next harvest;
            // submitting here would exceed the queue's bound write pool.
            if self.live_leased.slots.len() >= self.leased_write_window()
                || self.live_leased.slots.is_full()
            {
                return Ok(LeasedSubmit::Deferred(group.into_batches()));
            }
        }
        // Shape evidence of this frame, taken before the copies so it describes
        // exactly the bytes and members that are sealed.
        let (frame_encoded_len, frame_payload_bytes, frame_members) =
            Self::frame_shape(&group, self.frame_packing)?;
        // Member copies leave the ordering thread here (§5.5 step 1): the lanes
        // fill their blocks while this thread computes the frame's receipts and
        // prefix below. Nothing is reserved or submitted yet (I5), so a frame
        // that is refused after this point leaves no WAL byte.
        let mut assembly = self.dispatch_leased_copy(&group);
        #[cfg(test)]
        if std::mem::take(&mut self.live_leased.hold_dispatch) {
            // The filled stage with no seal and no submission: the crash point
            // of design test 3.
            return Ok(LeasedSubmit::Deferred(group.into_batches()));
        }
        let current = self
            .live_leased
            .current
            .as_ref()
            .ok_or_else(|| super::TcpError::new("lease missing"))?;
        timeline.live_group_token(sample, current.lease.extent.token);
        let token = current.lease.extent.token;
        // Bytes before position (I5): the frame is encoded and submitted at
        // the reservation front, and only its successful submission reserves
        // the range with one CAS. A resume that runs inside the submission
        // (a lost queue open or a rebind) therefore still sees `cursor()` as
        // the written prefix, not a range whose frame is still owed.
        let cursor = current.cursor();
        if frame_len as u64 > current.lease.extent.end - cursor {
            return Err(super::TcpError::new("frame does not fit granted extent"));
        }
        let offset = cursor % current.lease.extent.segment.bytes;
        let end = cursor
            .checked_add(frame_len as u64)
            .ok_or_else(|| super::TcpError::new("leased write offset overflow"))?;
        let position = crate::WalPosition::new(cursor, frame_len as u32);
        let mut prefix = current.reserved;
        prefix.end = end;
        let mut receipts = Vec::with_capacity(group.batches().len());
        let receipt_config = self
            .live_leased
            .receipt_config
            .as_ref()
            .ok_or_else(|| super::TcpError::new("leased receipt configuration missing"))?;
        for (batch, member_offset) in group.batches().iter().zip(group.batch_offsets()) {
            let position =
                crate::distributed::storage::member_position(position, member_offset, batch);
            let appended =
                crate::distributed::storage::receipt_for(receipt_config, batch, position);
            let receipt = self.check_receipt(
                batch,
                super::Receipt {
                    id: appended.id(),
                    version: appended.version(),
                    digest: appended.digest(),
                    address: appended.address(),
                },
            )?;
            prefix.count = prefix
                .count
                .checked_add(1)
                .ok_or_else(|| super::TcpError::new("leased receipt count overflow"))?;
            prefix.digest = extend_live_receipt_digest(prefix.digest, appended);
            receipts.push(receipt);
        }
        #[cfg(test)]
        if std::mem::take(&mut self.live_leased.corrupt_next_digest) {
            prefix.digest[0] ^= 1;
        }
        if self.frame_packing.is_pack() {
            // Bind the queue before the prefix or this frame's slot exists. A
            // rebind refuses to replace a queue that still owns DMA, and the
            // slot below is a record for a page write that has not been
            // submitted yet, so it must never be the reason that check fires
            // after a switch. A definitive controller rejection here is
            // resumed before any byte of this frame is reserved or recorded.
            if let Err(error) = self.ensure_leased_queue() {
                self.resume_leased_queue_open(error, "bind_queue")?;
            }
        }
        // Record before submission: owner self-adoption may observe a complete
        // frame before the initiator has harvested its CQE.
        self.live_leased
            .current
            .as_mut()
            .ok_or_else(|| super::TcpError::new("lease missing"))?
            .prefixes
            .push_back(prefix);
        if self.frame_packing.is_pack() {
            // Packed path: the exact frame is appended at the reservation
            // front, bytes before position (I5), and the page write is
            // deferred until the flush policy says so. The frame's slot is
            // completed by that page write.
            let tier = self
                .live_leased
                .current
                .as_ref()
                .ok_or_else(|| super::TcpError::new("lease missing"))?
                .lease
                .tier;
            if tier != crate::distributed::durability::DurabilityTier::Native {
                return Err(super::TcpError::new(
                    "packed frames require the native durability tier",
                ));
            }
            let id = self
                .live_leased
                .next_flight_id
                .checked_add(1)
                .ok_or_else(|| super::TcpError::new("leased flight ID exhausted"))?;
            self.live_leased.next_flight_id = id;
            self.live_leased.packed.append(
                cursor,
                &group,
                &mut self.live_leased.lanes,
                &mut assembly,
            )?;
            // The frame's bytes are in the packed page buffer, which a resume
            // rewrites from directly, so the lane blocks are free here.
            self.live_leased.lanes.release(&mut assembly);
            let current = self
                .live_leased
                .current
                .as_mut()
                .ok_or_else(|| super::TcpError::new("lease missing"))?;
            match current.reserve(frame_len as u64) {
                Some(reserved) if reserved == cursor => {}
                _ => {
                    return Err(super::TcpError::new(
                        "leased reservation moved under a single sealer",
                    ));
                }
            }
            current.reserved = prefix;
            if let Some(queue) = self.live_leased.reservations.as_mut() {
                queue.extend(receipts.iter().map(|receipt| {
                    let appended = receipt.appended();
                    (appended.version(), appended.address())
                }));
            }
            let now = Instant::now();
            let io_timeout_ms = self
                .live_config
                .as_ref()
                .ok_or_else(|| super::TcpError::new("live config missing"))?
                .io_timeout_ms;
            let deadline = now + std::time::Duration::from_millis(io_timeout_ms);
            self.live_leased.slots.push(Slot {
                id,
                token,
                start: cursor,
                end,
                prefix,
                receipts,
                members: LeasedMembers::new(),
                deadline,
                submitted_at: now,
                completed: false,
                // The native tier acknowledges from the page cache, so a
                // completed page write is the tier's own durability proof.
                durable_at_completion: true,
                sample,
                sampled,
                frame_len,
                encoded_len: frame_encoded_len,
                payload_bytes: frame_payload_bytes,
                frame_members,
            })?;
            if let Some(counters) = &self.live_counters {
                counters.record_max_leased_in_flight(self.live_leased.slots.len() as u64);
            }
            // The trigger counts the bytes no submission covers yet: bytes
            // below an in-flight write's fill point wait for its completion,
            // and a page's worth above it starts a fresh page write at once.
            let unwritten = self.live_leased.packed.unwritten_bytes();
            let flush_due =
                queue_empty || unwritten >= crate::distributed::group::packed::PACKED_PAGE_BYTES;
            if flush_due && self.live_leased.packed.can_flush(self.packed_page_inflight) {
                self.flush_packed_page()?;
            } else {
                // The frame's page write was not issued now. Attribute the wait
                // to the gate that stopped it: the accumulation policy (W2) or
                // an in-flight page write blocking a due flush (W3). The flush
                // that submits this frame's last byte resolves it.
                let kind = if flush_due {
                    PackedWaitKind::Overlap
                } else {
                    PackedWaitKind::Accumulation
                };
                self.live_leased.packed_waits.push(PackedWait {
                    end,
                    started: now,
                    kind,
                });
            }
            if let Some(counters) = &self.live_counters {
                // The one seal-shape sample of this frame, after the page write
                // this submission may have started: the flights count includes
                // it, as the worker's post-return sample did. The members are
                // the mutation values the frame sealed, not its batch count.
                counters.record_leased_frame_shape(
                    frame_members,
                    self.leased_flights_in_flight() as u64,
                );
            }
            let _ = (build_ns, build_completed, frame_selected, submit_started);
            return Ok(LeasedSubmit::Submitted(id));
        }
        timeline.live_group_event(sample, Stage::LiveIoStarted);
        let (id, deadline, submitted_at, durable_at_completion, encode_ns) = self
            .submit_leased_frame(
                offset,
                frame_len,
                queue_empty,
                &mut FrameSeal::Group {
                    group: &group,
                    assembly: &mut assembly,
                },
                frame_selected,
                sample.map(|sample| (timeline, sample)),
            )?;
        let current = self
            .live_leased
            .current
            .as_mut()
            .ok_or_else(|| super::TcpError::new("lease missing"))?;
        timeline.owner_frame(
            owner,
            group.batches().len(),
            || {
                group
                    .batches()
                    .iter()
                    .map(|batch| {
                        batch
                            .mutations()
                            .iter()
                            .filter(|mutation| {
                                matches!(mutation, crate::distributed::codec::Mutation::Put { .. })
                            })
                            .count()
                    })
                    .sum()
            },
            durable_at_completion
                && current.lease.tier
                    == crate::distributed::durability::DurabilityTier::Synchronous,
        );
        timeline.live_group_position(
            sample,
            cursor,
            offset,
            frame_len as u32,
            cursor / current.lease.extent.segment.bytes,
            self.live_writer
                .as_ref()
                .ok_or_else(|| super::TcpError::new("live queue missing"))?
                .io
                .namespace()
                .ok_or_else(|| super::TcpError::new("live queue missing"))?
                .block_size,
        );
        // The single sealer reserved exactly where it wrote. A second sealer
        // would make the peek stale; S3 keeps one, and the CAS stays the
        // authority so that fact is checked rather than assumed.
        match current.reserve(frame_len as u64) {
            Some(reserved) if reserved == cursor => {}
            _ => {
                return Err(super::TcpError::new(
                    "leased reservation moved under a single sealer",
                ));
            }
        }
        current.reserved = prefix;
        // Publish the owner allocations only for an accepted frame, and only
        // when the hybrid index writer has enabled recording: a failed
        // submission poisons this open, and these addresses would then name
        // bytes that were never written.
        if let Some(queue) = self.live_leased.reservations.as_mut() {
            queue.extend(receipts.iter().map(|receipt| {
                let appended = receipt.appended();
                (appended.version(), appended.address())
            }));
        }
        self.live_leased.slots.push(Slot {
            id,
            token,
            start: cursor,
            end,
            prefix,
            receipts,
            // The worker attaches the caller handles immediately after the
            // submission returns, on this same thread and before any harvest.
            members: LeasedMembers::new(),
            deadline,
            submitted_at,
            completed: false,
            durable_at_completion,
            sample,
            sampled,
            frame_len,
            encoded_len: frame_encoded_len,
            payload_bytes: frame_payload_bytes,
            frame_members,
        })?;
        if let Some(counters) = &self.live_counters {
            counters.record_max_leased_in_flight(self.live_leased.slots.len() as u64);
            // The one seal-shape sample of this frame, for the block layout as
            // well: `leased_seal_samples` counts sealed frames.
            counters
                .record_leased_frame_shape(frame_members, self.leased_flights_in_flight() as u64);
        }
        // Retain the group, not a copy of its bytes: `encode_into` is
        // deterministic, so a resume regenerates the identical frame, and the
        // owner's receipt digest proves it. Bounded admission is what keeps
        // this deque from growing past `resume_retain_bytes`.
        // Only a writer whose database enabled the resume pays for retention.
        if self.resume_writes {
            self.live_leased.retained_bytes =
                self.live_leased.retained_bytes.saturating_add(frame_len);
            self.live_leased.retained.push_back(RetainedFrame {
                token,
                start: cursor,
                end,
                durable_at_completion,
                payload: RetainedBytes::Frame(group),
            });
        } else {
            // Keep the group alive for the packed branch's later use only when
            // retention is disabled; the drop below is the ordinary path.
            drop(group);
        }
        if std::mem::take(&mut self.live_leased.queue_rebound) {
            timeline.live_group_event(sample, Stage::LiveQueueRebound);
        }
        #[cfg(test)]
        if std::mem::take(&mut self.live_leased.invalidate_adoption_token)
            && let Some(current) = &mut self.live_leased.current
        {
            current.lease.extent.token[0] ^= 1;
            // The frame really was written to this grant, so its slot keeps
            // naming it: the adoption request must be the exchange that
            // disagrees with the owner, not the local release walk.
            if let Some(slot) = self.live_leased.slots.back_mut() {
                slot.token = current.lease.extent.token;
            }
        }
        if let (Some(started), Some(counters)) = (submit_started, self.live_counters.as_ref()) {
            // Encode work is the group build plus the copy of the member blocks
            // into the queue buffer; submit is everything after the build except
            // that copy.
            let encoded = encode_ns;
            counters.record_timing(
                LiveTimingStage::LeasedPutEncode,
                build_ns.unwrap_or(0).saturating_add(encoded),
                1,
            );
            counters.record_timing(
                LiveTimingStage::LeasedPutSubmit,
                super::elapsed_ns(started).saturating_sub(encoded),
                1,
            );
        }
        Ok(LeasedSubmit::Submitted(id))
    }
}

#[cfg(test)]
mod close_shutdown_tests;
#[cfg(test)]
pub(crate) mod leased_tests;
#[cfg(test)]
mod namespace_late_tests;
#[cfg(test)]
mod recovery_contract_tests;
#[cfg(test)]
mod resume_tests;
#[cfg(test)]
mod seal_policy_tests;
#[cfg(test)]
mod witness_tests;
#[cfg(test)]
mod write_marker_tests;

#[cfg(any(test, feature = "test-utils"))]
impl super::Client {
    pub(crate) fn bench_local_live_fixture(&mut self, buffered: bool) {
        self.live_write_local_fixture = true;
        // Relaxed: fixture selection precedes queue creation in serial tests.
        BENCH_LOCAL_BUFFERED.store(buffered, std::sync::atomic::Ordering::Relaxed);
    }
}
#[cfg(test)]
impl super::Client {
    /// The live configuration this client runs, so a test that must retune a
    /// deadline clones it instead of reaching the private field.
    pub(crate) fn leased_test_live_config(&self) -> Option<&LiveClientConfig> {
        self.live_config.as_ref()
    }
    pub(crate) fn leased_test_frontier(&self) -> (u64, bool, bool) {
        (
            self.live_leased
                .current
                .as_ref()
                .map_or(0, |current| current.written_end),
            self.live_leased.current.is_some(),
            self.live_leased.pending.is_some(),
        )
    }
    /// Passive byte frontiers: CQ-complete, released, and synchronous-covered.
    pub(crate) fn leased_test_completion_prefixes(&self) -> (u64, u64, Option<u64>) {
        use crate::distributed::durability::DurabilityTier;
        // Base the walk on the grant that owns the release front: while a
        // rollover's closing slots are still owed, the successor's
        // `written_end` is already at its start and not comparable with them.
        let released = match self.live_leased.slots.front() {
            Some(slot) => self
                .live_leased
                .extent(slot.token)
                .map_or(0, |extent| extent.written_end),
            None => self
                .live_leased
                .current
                .as_ref()
                .or(self.live_leased.closing.as_ref())
                .map_or(0, |extent| extent.written_end),
        };
        let mut completed = released;
        for slot in self
            .live_leased
            .slots
            .iter()
            .take_while(|slot| slot.completed)
        {
            completed = slot.end;
        }
        let durable = self.live_config.as_ref().and_then(|config| {
            (config.leased_durability == DurabilityTier::Synchronous).then(|| {
                self.live_leased
                    .slots
                    .iter()
                    .take_while(|slot| {
                        slot.completed
                            && (slot.durable_at_completion
                                || slot.id <= self.live_leased.flushed_through_seq)
                    })
                    .last()
                    .map_or(released, |slot| slot.end)
            })
        });
        (completed, released, durable)
    }
    pub(crate) fn leased_test_ahead_state(&self) -> (bool, bool) {
        (
            self.live_leased.closing.is_some(),
            self.live_leased.next.is_some(),
        )
    }
    /// Lose the next prelease reply: the owner keeps the reservation and this
    /// client never records it, as a session break before the reply does.
    pub(crate) fn leased_test_drop_next_prelease_reply(&mut self) {
        self.live_leased.drop_prelease_reply = true;
    }
    /// The prelease reply a test lost, if one was lost.
    pub(crate) fn leased_test_lost_prelease(&self) -> Option<super::LiveLeased> {
        self.live_leased.lost_prelease.clone()
    }
    pub(crate) fn leased_test_largest_close_profile(&self) -> super::AdoptProfile {
        self.live_leased.largest_close_profile
    }
    /// Fail the next durable commit record, so its frames must not be released.
    pub(crate) fn leased_test_fail_commit(&mut self) {
        self.live_leased.fail_commit = true;
    }

    /// Batched syncs the committer performed.
    pub(crate) fn leased_test_commit_syncs(&self) -> u64 {
        self.live_leased
            .committer
            .as_ref()
            .map_or(0, |committer| committer.shared().syncs())
    }

    /// Hold each commit batch before it is drained, so several records coalesce.
    pub(crate) fn leased_test_delay_commit_sync(&self, micros: u64) {
        if let Some(committer) = &self.live_leased.committer {
            committer.shared().delay_sync(micros);
        }
    }

    /// Fail the next batched sync.
    pub(crate) fn leased_test_fail_commit_sync(&self) {
        if let Some(committer) = &self.live_leased.committer {
            committer.shared().fail_sync();
        }
    }

    /// Records found by the committer's pre-park spin / its blocking receives.
    pub(crate) fn leased_test_commit_spin_hits(&self) -> u64 {
        self.live_leased
            .committer
            .as_ref()
            .map_or(0, |committer| committer.shared().spin_hits())
    }

    pub(crate) fn leased_test_commit_parks(&self) -> u64 {
        self.live_leased
            .committer
            .as_ref()
            .map_or(0, |committer| committer.shared().parks())
    }

    /// Widen the pre-park spin so a test can send a record inside it.
    pub(crate) fn leased_test_set_commit_spin(&self, micros: u64) {
        if let Some(committer) = &self.live_leased.committer {
            committer.shared().set_spin(micros);
        }
    }

    /// Records the committer received (an install record is visible here even
    /// when it does not advance the epoch).
    pub(crate) fn leased_test_commit_records(&self) -> u64 {
        self.live_leased
            .committer
            .as_ref()
            .map_or(0, |committer| committer.shared().records())
    }

    /// Hold the committer's shutdown completion for `millis` and shorten the
    /// bounded wait, so a test can prove the timeout path.
    pub(crate) fn leased_test_hold_commit_shutdown(&mut self, hold_ms: u64, wait_ms: u64) {
        if let Some(committer) = &self.live_leased.committer {
            committer.shared().hold_shutdown(hold_ms);
            committer.shared().set_shutdown_wait(wait_ms);
        }
    }

    /// Shut the committer down now and report the sticky failure it left.
    pub(crate) fn leased_test_shutdown_commit(&mut self) -> Option<String> {
        let mut committer = self.live_leased.committer.take()?;
        let shared = std::sync::Arc::clone(committer.shared());
        committer.shutdown();
        shared.failure()
    }

    /// The ledger record mode of `epoch`, for tests.
    pub(crate) fn leased_test_commit_mode(&self, epoch: u64) -> Option<u8> {
        if let Some(committer) = &self.live_leased.committer {
            return committer.shared().synced(epoch).map(|record| record.mode);
        }
        self.live_leased.commit.mode(epoch)
    }

    /// The durable committed prefix of `epoch` in this client's ledger.
    pub(crate) fn leased_test_commit(&self, epoch: u64) -> Option<(u64, u64, [u8; 32])> {
        let record = match &self.live_leased.committer {
            Some(committer) => committer.shared().synced(epoch),
            None => self.live_leased.commit.durable(epoch),
        };
        record.map(|record| {
            (
                record.committed_end,
                record.frame_count,
                record.receipt_digest,
            )
        })
    }

    pub(crate) fn leased_test_group_flush(&mut self) {
        self.live_config.as_mut().unwrap().leased_sync = LeasedSync::GroupFlush;
    }
    /// Cover every frame with a namespace flush, whatever its physical length,
    /// so a group-flush test does not depend on the FUA crossover.
    pub(crate) fn leased_test_flush_threshold(&mut self, bytes: usize) {
        self.live_config
            .as_mut()
            .unwrap()
            .leased_flush_min_frame_bytes = bytes;
    }
    /// Force the covering flush even for a lone frame on an empty queue.
    pub(crate) fn leased_test_force_group_flush(&mut self) {
        self.live_leased.force_group_flush = true;
    }
    pub(crate) fn leased_test_packed_seal_withhelds(&self) -> u64 {
        self.live_leased.packed_seal_withhelds
    }
    pub(crate) fn leased_test_fail_marker_rewrite_once(&mut self) {
        self.live_leased.fail_marker_rewrite_once = true;
    }
    pub(crate) fn leased_test_fail_declare_once(&mut self) {
        self.live_leased.fail_declare_once = true;
    }
    pub(crate) fn leased_test_next_flight_id(&self) -> u64 {
        self.live_leased.next_flight_id
    }
    pub(crate) fn leased_test_slots_len(&self) -> usize {
        self.live_leased.slots.len()
    }
    pub(crate) fn leased_test_packed_inflight_len(&self) -> usize {
        self.live_leased.packed.inflight.len()
    }
    pub(crate) fn leased_test_packed_waits_len(&self) -> usize {
        self.live_leased.packed_waits.len()
    }
    pub(crate) fn leased_test_set_window(&mut self, window: usize) {
        self.live_config.as_mut().unwrap().leased_write_window = Some(window);
        self.live_leased.completions.reserve(window);
    }
    /// Pin the periodic adoption trigger to one frame. Tests of the worker's
    /// harvest, failure and close machinery then see one request per frame, as
    /// before coalescing; the policy itself has its own test.
    pub(crate) fn leased_test_coalesce_every_frame(&mut self) {
        self.live_leased.adoption_coalesce_frames = Some(1);
    }
    pub(crate) fn leased_test_no_window(&mut self, max_inflight_requests: usize) {
        let mut config = self.live_config.clone().unwrap();
        config.leased_write_window = None;
        config.max_inflight_requests = max_inflight_requests;
        self.configure_live_nvme(
            &config,
            crate::distributed::remote_db::RemoteDatabaseConfig::MAX_OWNER_APPEND_OCCUPANCY,
        )
        .unwrap();
    }
    pub(crate) fn leased_test_single_batch_groups(&mut self) {
        self.expected.group_limits.max_batches = 1;
    }
    pub(crate) fn leased_test_restore_expected_partition(&mut self) {
        if let Some(status) = &self.connected_status {
            self.expected = status.partition.clone();
        }
    }
    pub(crate) fn leased_test_hold_next_completion(&mut self) {
        let id = self.live_leased.next_flight_id.checked_add(1).unwrap();
        self.leased_test_hold_completions(&[id]);
    }
    pub(crate) fn leased_test_hold_completions(&mut self, ids: &[u64]) {
        if self.live_leased.current.is_none() {
            let leased = self.lease_live_extent(1).unwrap();
            self.install_leased_extent(leased).unwrap();
        }
        self.ensure_leased_queue().unwrap();
        self.live_writer.as_mut().unwrap().io.hold_completions(ids);
    }
    pub(crate) fn leased_test_release_held(&mut self) {
        self.live_writer.as_mut().unwrap().io.release_held();
    }
    /// Write CQEs the queue has reaped, held ones included. Published
    /// counters advance only when a completion is delivered.
    pub(crate) fn leased_test_reaped_writes(&self) -> u64 {
        self.live_writer
            .as_ref()
            .map_or(0, |writer| writer.io.stats().completed_write_ops)
    }
    /// A negative result is the device's verdict on flight `id`, so it keeps
    /// failing the page commands of its `EIO` rewrite too; a short positive
    /// result is reported once.
    pub(crate) fn leased_test_fail_flight(&mut self, id: u64, result: i32) {
        let io = &mut self.live_writer.as_mut().unwrap().io;
        if result < 0 {
            io.fail_write_completions_forever(id, result);
        } else {
            io.override_completion_result(id, result);
        }
    }
    /// Report `result` on the next frame write's CQE. A negative result is the
    /// device's verdict, so the frame's `EIO` rewrite fails too; a short
    /// positive result is reported once.
    pub(crate) fn leased_test_fail_write(&mut self, result: i32) {
        self.live_leased.next_write_result = Some(result);
    }
    /// Report `result` on the next frame write's first CQE only, as a
    /// transient device answer: a negative result starts the rewrite.
    pub(crate) fn leased_test_fail_write_once(&mut self, result: i32) {
        self.live_leased.next_write_result_once = Some(result);
    }
    /// Make the next queue open report a controller the kernel stopped, as the
    /// namespace verify does when it reads a `deleting` state.
    pub(crate) fn leased_test_fail_next_queue_open(&mut self) {
        self.live_leased.fail_next_queue_open = true;
    }
    /// Test only: run `wait` at the write queue's namespace-open point before
    /// opening the fixture namespace.
    pub(crate) fn leased_test_late_namespace_wait(
        &mut self,
        wait: std::sync::Arc<dyn Fn(Instant) -> std::io::Result<()> + Send + Sync>,
    ) {
        self.late_namespace_wait = Some(wait);
    }
    /// Fail the next submission before any SQE, as a lost controller does.
    pub(crate) fn leased_test_fail_submit(&mut self, errno: i32) {
        self.live_leased.next_submit_result = Some(errno);
    }
    /// Fail the next sampled group's `submit_pending_write` with `errno`, as a
    /// queue whose controller was deleted reports on the submit syscall.
    pub(crate) fn leased_test_fail_pending_submit(&mut self, errno: i32) {
        self.live_writer
            .as_mut()
            .expect("a bound queue")
            .io
            .override_pending_submit_result(errno);
    }
    /// Override the controller-lost probe on the bound queue, so a local-file
    /// fixture drives the `EIO` classes without a kernel target.
    pub(crate) fn leased_test_controller_lost(&mut self, lost: bool) {
        self.live_writer.as_mut().unwrap().controller_lost = Some(lost);
    }
    /// Override the next group flush's CQE with `result`, a raw negative errno.
    pub(crate) fn leased_test_fail_flush(&mut self, result: i32) {
        self.live_leased.next_flush_result = Some(result);
    }
    /// `(flushed through sequence, flush id in flight)`.
    pub(crate) fn leased_test_flush_state(&self) -> (u64, Option<u64>) {
        (
            self.live_leased.flushed_through_seq,
            self.live_leased.flush_in_flight.map(|(id, _, _)| id),
        )
    }
    /// Whether each submitted write carried `LiveWriteSync::Data`, in order.
    pub(crate) fn leased_test_write_syncs(&self) -> Vec<bool> {
        self.live_writer
            .as_ref()
            .map(|writer| writer.io.submitted_data_sync().to_vec())
            .unwrap_or_default()
    }
    /// Enable the write resume with no reaper: a local-file queue owns no
    /// kernel controller, so the fixture path drains it inline.
    pub(crate) fn leased_test_resume(&mut self, enabled: bool) {
        self.set_resume_writes(enabled, None);
    }
    /// Shrink the retained-frame budget so one frame fills it.
    pub(crate) fn leased_test_set_resume_retention(&mut self, bytes: usize) {
        self.live_leased.resume_retain_bytes = Some(bytes);
    }
    /// Replace the window a session resume grants the outstanding work, so a
    /// test reaches the next expiry without waiting on it. `None` keeps
    /// `io_timeout_ms`.
    pub(crate) fn leased_test_set_retime_window(&mut self, window: std::time::Duration) {
        self.live_leased.retime_window = Some(window);
    }
    /// `(retained frames, retained bytes)`.
    pub(crate) fn leased_test_retained(&self) -> (usize, usize) {
        (
            self.live_leased.retained.len(),
            self.live_leased.retained_bytes,
        )
    }
    /// Extents the last resumes probed, in probe order, as `"closing"` or
    /// `"current"`.
    pub(crate) fn leased_test_resume_targets(&self) -> Vec<&'static str> {
        self.live_leased
            .resume_targets
            .iter()
            .map(|target| match target {
                PendingTarget::Closing => "closing",
                PendingTarget::Current | PendingTarget::Prelease => "current",
            })
            .collect()
    }
    /// `(grant token, absolute start, length, completion id)` of every frame a
    /// resume resent, in submission order.
    pub(crate) fn leased_test_rewrites(&self) -> Vec<([u8; 16], u64, usize, u64)> {
        self.live_leased
            .rewrites
            .iter()
            .map(|rewrite| (rewrite.token, rewrite.start, rewrite.len, rewrite.id))
            .collect()
    }
    /// Every completion id a write command used, in submission order.
    pub(crate) fn leased_test_submitted_ids(&self) -> &[u64] {
        &self.live_leased.submitted_ids
    }
    /// Steps each attempt of the last resume completed, in attempt order.
    pub(crate) fn leased_test_attempt_steps(&self) -> &[u32] {
        &self.live_leased.attempt_steps
    }
    /// The attempt and completed-step count at which the test lapse landed.
    pub(crate) fn leased_test_lapse_at(&self) -> Option<(u32, u32)> {
        self.live_leased.lapse_at
    }
    /// Rounds a resume re-probed a close the owner was still executing.
    pub(crate) fn leased_test_close_reprobes(&self) -> u32 {
        self.live_leased.close_reprobes
    }
    /// Notify this channel once per declaration close the owner reports as in
    /// progress, so a test can release a paused owner close at that moment.
    pub(crate) fn leased_test_notify_close_in_progress(
        &mut self,
        notify: std::sync::mpsc::SyncSender<()>,
    ) {
        self.live_leased.close_in_progress = Some(notify);
    }
    /// Announce the declaration step on `entered`, then wait on `release`
    /// before it runs, so a test can place the owner in a state that is
    /// otherwise a race to enter.
    pub(crate) fn leased_test_pause_before_declaration(
        &mut self,
        entered: std::sync::mpsc::SyncSender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        self.live_leased.declaration_gate = Some((entered, release));
    }
    /// Announce the first resume probe on `entered`, then wait on `release`
    /// before it runs. The session is already rebuilt, so a test can start an
    /// owner close that is still executing when the resume re-issues it.
    pub(crate) fn leased_test_pause_before_resume_probe(
        &mut self,
        entered: std::sync::mpsc::SyncSender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        if let Ok(mut gate) = self.live_leased.probe_gate.lock() {
            *gate = Some((entered, release));
        }
    }
    /// Lapse `validity` once `steps` resume steps of one resume have completed,
    /// so the test decides the step that must observe the lapse.
    pub(crate) fn leased_test_lapse_lease_after_step(
        &mut self,
        steps: u32,
        validity: std::sync::Arc<crate::distributed::remote_db::coordinator_lease::LeaseValidity>,
    ) {
        self.live_leased.lapse_lease_after = Some((steps, validity));
    }
    /// Lapse `validity` once `after` frames of one rewrite have been resent, so
    /// the test lands the lapse between two frames of the same rewrite.
    pub(crate) fn leased_test_lapse_lease_after_rewrite(
        &mut self,
        after: u32,
        validity: std::sync::Arc<crate::distributed::remote_db::coordinator_lease::LeaseValidity>,
    ) {
        self.live_leased.lapse_lease_after_rewrite = Some((after, validity));
    }
    /// `(offset, len)` of every write this queue accepted, in order.
    pub(crate) fn leased_test_write_submissions(&self) -> Vec<(u64, usize)> {
        self.live_writer
            .as_ref()
            .map(|writer| writer.io.submitted_writes().to_vec())
            .unwrap_or_default()
    }
    /// Number of recorded frame prefixes on the current extent.
    pub(crate) fn leased_test_prefix_count(&self) -> usize {
        self.live_leased
            .current
            .as_ref()
            .map_or(0, |extent| extent.prefixes.len())
    }
    /// `(extent start, cursor, written end, adopted end)` of the current extent.
    pub(crate) fn leased_test_extent_ends(&self) -> Option<(u64, u64, u64, u64)> {
        self.live_leased.current.as_ref().map(|extent| {
            (
                extent.lease.extent.start,
                extent.cursor(),
                extent.written_end,
                extent.adopted.end,
            )
        })
    }
    /// Record a final close whose reply this client never validated, as a lost
    /// reply or a transient failure leaves it.
    pub(crate) fn leased_test_mark_close_in_flight(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
    ) {
        self.live_leased.pending_close = Some(PendingClose {
            target: PendingTarget::Current,
            epoch,
            token,
            through,
            lease_next: false,
            witness: None,
        });
    }
    pub(crate) fn leased_test_mark_closing_close_in_flight(
        &mut self,
        epoch: u64,
        token: [u8; 16],
        through: u64,
    ) {
        self.live_leased.pending_close = Some(PendingClose {
            target: PendingTarget::Closing,
            epoch,
            token,
            through,
            lease_next: false,
            witness: None,
        });
    }
    pub(crate) fn leased_test_timeout_write(&mut self) {
        if let Some(config) = &mut self.live_config {
            // Not 1 ms: the deadline must still admit the submission when a
            // parallel debug test competes for the CPU. The delayed write then
            // expires it after the SQE is in the ring, which is the premise.
            config.io_timeout_ms = 50;
        }
        self.live_leased.delay_write = true;
    }
    pub(crate) fn leased_test_pause_drain(
        &mut self,
        entered: std::sync::mpsc::SyncSender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        self.live_leased.drain_pause = Some(WriteDrainPause { entered, release });
    }
    pub(crate) fn leased_test_note_flight_adoption_wait(&mut self) {
        self.live_leased.flight_adoption_waits += 1;
    }
    pub(crate) fn leased_test_flight_adoption_waits(&self) -> u64 {
        self.live_leased.flight_adoption_waits
    }
    pub(crate) fn leased_test_forget_extent_for_drain(&mut self) {
        self.live_leased.current = None;
        self.live_leased.closing = None;
        self.live_leased.next = None;
        self.live_leased.pending = None;
    }
    pub(crate) fn leased_test_corrupt_adoption(&mut self, bad_token: bool) {
        if bad_token {
            self.live_leased.invalidate_adoption_token = true;
        } else {
            self.live_leased.corrupt_next_digest = true;
        }
    }
}

#[cfg(test)]
mod leased_rollover_tests;
#[cfg(test)]
mod leased_wait_bench_tests;
#[cfg(test)]
mod leased_wait_tests;
#[cfg(test)]
mod sync_tier_tests;
#[cfg(test)]
mod test_support;
