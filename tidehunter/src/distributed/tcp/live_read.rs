//! Bounded, owner-pinned live WAL member reads. Only a dedicated lane worker
//! (or a caller owning its client) may run these blocking control and CQ waits.
//! Inline scalar reads may share one grant's ring: each submission is a short
//! section under the lane's driver lock, and one caller per grant reaps the
//! ring's CQEs for every inline flight on it.
//!
//! # Multi-flight lane
//!
//! [`LiveReadCache`] is the state of one read lane: its cached file grants and
//! its requests in flight. The lane worker drives it with four calls and never
//! waits for one request while others could progress:
//!
//! * [`LiveReadCache::submit`] admits a request and starts its I/O. It may run
//!   the blocking owner control exchange and controller connect for a file not
//!   yet granted, but never waits for a CQE.
//! * [`LiveReadCache::poll`] harvests the CQEs of every request, verifies and
//!   decodes their members, starts parked work and returns finished requests
//!   in completion order. It never blocks on I/O.
//! * [`LiveReadCache::wait`] sleeps in `poll(2)` on the grant rings and the
//!   lane's [`LiveReadWaker`] until a CQE, a wake or the timeout for interrupt
//!   rings. A polled grant ring has no poll wakeup, so it takes a bounded
//!   IOPOLL reap spin instead. It replaces a `yield_now` spin.
//! * [`LiveReadCache::shutdown`] cancels, drains and closes the lane.
//!
//! In-flight work is bounded by the lane request bound, and for each grant by
//! the `LiveIo` member slots and byte credit. A request larger than the free
//! credit of its grant is admitted in waves as credit returns. Verified member
//! values are slices of the aligned I/O blocks (no copy); a retained value keeps
//! its whole block alive, so a long-lived cache should copy before retaining.
#[cfg(test)]
use super::LiveRecordLocation;
use super::{Client, TcpError};
use crate::distributed::nvmeof::live_connect::{ControllerAdoption, LiveConnectTarget};
use crate::distributed::nvmeof::live_io::{
    LiveCompletion, LiveIo, LiveIoError, LiveIoResult, LiveIoStats, LiveSubmitOutcome,
    NamespaceSlot, ReadIoDelta,
};
use crate::distributed::nvmeof::live_metrics::{
    LiveNamespaceIdentity, LiveNvmeCounters, LiveRouteEvidence, LiveTimingStage,
};
use crate::distributed::nvmeof::live_namespace::{LiveNamespace, LiveNamespaceAccess};
use crate::distributed::nvmeof::live_pool::{
    LiveControllerLease, LiveControllerPool, LivePoolAcquisition, PoolWakeWaiter,
};
use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
use crate::distributed::remote_db::ReadTraceChild;
use crate::distributed::remote_db::pending_read::PositionHashBuilder;
use crate::distributed::tcp::live_wire::{LiveArchiveEntry, LiveArchiveShard};
use crate::distributed::types::PhysicalValueAddress;
use connect::{ConnectError, connect_budget, failed, failed_io, member_range, pool_deadline};
use minibytes::Bytes;
use smallvec::SmallVec;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tidehunter_sync_core::read::{Acquire, Release, Retire, RetireGate};

pub(crate) const LIVE_READ_CACHE_CAPACITY: usize = 32;
/// Default bound on requests one lane holds in flight.
pub(crate) const LIVE_READ_LANE_REQUESTS: usize = 32;
/// Owner pins one lane holds at once. With the read lanes of one owner below
/// the owner's 1024 live-pin cap, this covers every file of the observed
/// subsystems without a per-request resolve.
pub(crate) const LIVE_READ_PIN_TABLE: usize = 64;
/// Bounded metadata charged for one cached grant: its 1024-slot namespace
/// table plus the grant record itself.
pub(crate) const LIVE_READ_GRANT_METADATA_BYTES: usize = 8192 + 256;
/// Bounded metadata charged for one lane file pin.
pub(crate) const LIVE_READ_PIN_METADATA_BYTES: usize = 128;
/// Idle time after which a lane releases the owner pins no grant serves.
///
/// The pin survives the idle grant close so a reopened grant runs no
/// `ResolveLiveRecords` exchange; that reuse window is about one to two
/// seconds in the Sui replay. The timeout also bounds the owner's delay from a
/// poison to terminal authority, which waits for `live_pins` to drain:
/// `LANE_PIN_IDLE_RELEASE` plus one idle grant-release tick.
pub(crate) const LANE_PIN_IDLE_RELEASE: Duration = Duration::from_secs(10);
/// Longest drain in `shutdown`. `LiveIo` aborts the process at 30 s on its own.
const DRAIN_BOUND: Duration = Duration::from_secs(35);
/// At most this many submission-time read retries per request. A retry is
/// allowed only when no member of the request reached the ring, so no buffer
/// can still receive DMA; the retry must also start before the call deadline.
const MAX_READ_START_RETRIES: u8 = 2;

/// At most this many controller reconnects per read request. The request's own
/// absolute deadline bounds them; a second lost controller in one request is a
/// transient error for the caller, not a silent third attempt.
const MAX_READ_CONTROLLER_LOSSES: u8 = 1;
/// At most this many connect attempts in one read request after a definitive
/// controller rejection. The request's absolute deadline bounds them too.
const MAX_READ_CONNECT_RETRIES: u8 = 2;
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

/// Keep a live I/O deadline typed. `TcpError::component` maps every class to
/// `Other`, which erases the one class the value path must tell apart: a
/// deadline (transient, never submitted or retired) from a broken ring.
pub(super) fn live_error(error: LiveIoError) -> TcpError {
    match error {
        LiveIoError::Timeout => TcpError::with_kind(
            std::io::ErrorKind::TimedOut,
            "live read I/O deadline expired",
        ),
        other => TcpError::component(other),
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
    counters.record_read_eio(delta.read_eio_retries, delta.read_eio_exhausted);
    counters.record_read_enters(delta.enters);
    counters.record_timing(LiveTimingStage::Queue, delta.queue_ns, delta.submissions);
    counters.record_timing(LiveTimingStage::Submit, delta.submit_ns, delta.submissions);
    counters.record_timing(
        LiveTimingStage::Completion,
        delta.submit_to_cq_ns,
        delta.completions,
    );
}

/// Identifies one request in a lane; unique for the lane's lifetime.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct LiveReadToken(u64);

/// Members of one logical read, in caller order.
pub(crate) struct LiveReadRequest {
    pub(crate) positions: Vec<PhysicalValueAddress>,
    /// Absolute call deadline: no flight may start with a deadline past this
    /// and no retry may start after it. Time a member waits for grant credit
    /// is bounded by it, not by a per-I/O timer.
    pub(crate) deadline: Instant,
    pub(crate) trace: Option<ReadTraceChild>,
}

#[must_use]
pub(crate) enum LiveReadSubmitError {
    /// The lane holds its maximum requests. The request is returned unchanged;
    /// retry after a `poll` returned finished requests.
    Full(LiveReadRequest),
}

/// A finished request. On success the member frames keep the request's order.
pub(crate) struct LiveReadDone {
    pub(crate) token: LiveReadToken,
    pub(crate) result: Result<Vec<Bytes>, TcpError>,
    /// Retries of a submission that never reached the ring. Operator data;
    /// zero for the normal path.
    pub(crate) retries: u8,
    /// The one reconnect of an admission/open was spent: this typed
    /// `ConnectionAborted` is retryable and must not poison the authority.
    pub(crate) open_controller_loss: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LiveReadWait {
    /// A CQE is ready to harvest.
    Ready,
    /// A `LiveReadWaker` fired.
    Woken,
    TimedOut,
}

/// Retries of a syscall that returned EINTR before the caller sees it.
const EINTR_RETRIES: usize = 64;

/// Longest spin of a polled lane wait. The caller's next progress pass is the
/// enter that posts the CQEs, so this bounds CPU use per wait.
const LANE_POLL_SPIN: Duration = Duration::from_micros(50);

/// Wakes one lane out of `wait` from another thread, for example after the
/// sender queued a new request. Clones share one eventfd.
#[derive(Clone)]
pub(crate) struct LiveReadWaker(Arc<OwnedFd>);
impl LiveReadWaker {
    pub(crate) fn new() -> Result<Self, TcpError> {
        let fd = crate::distributed::sys::eventfd().map_err(TcpError::component)?;
        Ok(Self(Arc::new(fd)))
    }
    /// Makes the next or current `wait` return. Wakes coalesce. `Err` means the
    /// eventfd failed: the notification may be lost, so the caller must stop
    /// the lane rather than assume it will wake.
    #[must_use = "a failed wake can leave the lane asleep"]
    pub(crate) fn wake(&self) -> std::io::Result<()> {
        crate::distributed::sys::signal_eventfd(self.0.as_raw_fd())
    }
    fn drain(&self) -> std::io::Result<()> {
        drain_eventfd(self.0.as_raw_fd())
    }
}

/// Read one eventfd counter. `WouldBlock` is success: no wake is pending.
fn drain_eventfd(fd: RawFd) -> std::io::Result<()> {
    let mut count = 0u64;
    for _ in 0..EINTR_RETRIES {
        // SAFETY: the descriptor is a live non-blocking eventfd owned by the
        // caller; the buffer is eight writable bytes.
        let read = unsafe { libc::read(fd, (&raw mut count).cast(), 8) };
        if read == 8 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        match error.kind() {
            std::io::ErrorKind::Interrupted => {}
            // EAGAIN: no wake pending, for example one already drained.
            std::io::ErrorKind::WouldBlock if read < 0 => return Ok(()),
            _ if read >= 0 => return Err(std::io::Error::other("short eventfd read")),
            _ => return Err(error),
        }
    }
    Err(std::io::ErrorKind::Interrupted.into())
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

/// Blocks until a ring in `ios` has a CQE, the waker fires or `timeout` ends.
/// A lane has at most two shared rings (lane ring and polled inline ring).
///
/// An IOPOLL ring posts CQEs only inside an `io_uring_enter`, so `poll(2)` on
/// its ring fd never wakes. A polled lane therefore takes the spin branch:
/// inspect completions, poll only the lane waker, and return `TimedOut` after
/// a bounded interval. The caller's next progress pass is the enter that
/// posts the CQEs.
fn wait_ready<'a>(
    ios: impl Iterator<Item = &'a mut LiveIo>,
    waker: Option<&LiveReadWaker>,
    pool_wake: Option<RawFd>,
    pin_wake: Option<RawFd>,
    timeout: Duration,
) -> Result<LiveReadWait, TcpError> {
    let mut rings: SmallVec<[&'a mut LiveIo; 2]> = ios.take(2).collect();
    if rings.iter().any(|io| io.polled()) {
        return wait_polled_ring(&mut rings, waker, pool_wake, pin_wake, timeout);
    }
    let mut fds = [libc::pollfd {
        fd: -1,
        events: 0,
        revents: 0,
    }; 5];
    let ring_count = rings.len();
    let mut count = ring_count;
    for (index, io) in rings.iter_mut().enumerate() {
        // A CQE already queued would not wake a poll that starts after it.
        if io.completion_ready() {
            return Ok(LiveReadWait::Ready);
        }
        fds[index].fd = io.ring_fd();
        fds[index].events = libc::POLLIN;
    }
    let waker_index = count;
    if let Some(waker) = waker {
        fds[count].fd = waker.0.as_raw_fd();
        fds[count].events = libc::POLLIN;
        count += 1;
    }
    let pool_index = count;
    if let Some(pool) = pool_wake {
        fds[count].fd = pool;
        fds[count].events = libc::POLLIN;
        count += 1;
    }
    let pin_index = count;
    if let Some(pin) = pin_wake {
        fds[count].fd = pin;
        fds[count].events = libc::POLLIN;
        count += 1;
    }
    let until = Instant::now() + timeout;
    let mut remaining = timeout;
    let mut ready = 0;
    for _ in 0..EINTR_RETRIES {
        let millis = i32::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX);
        // SAFETY: `fds[..count]` are initialized pollfd entries for descriptors
        // that stay open for the call (grant rings and the waker eventfd are
        // borrowed from live owners); `count` is at most the array length.
        ready = unsafe { libc::poll(fds.as_mut_ptr(), count as libc::nfds_t, millis) };
        if ready >= 0 {
            break;
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(TcpError::component(error));
        }
        // EINTR: a signal, or io_uring task work that posts a CQE. Retry with
        // the time that is left.
        remaining = until.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(LiveReadWait::TimedOut);
        }
    }
    if ready < 0 {
        // A signal storm: let the caller poll the rings and call again.
        return Ok(LiveReadWait::Woken);
    }
    if ready == 0 {
        return Ok(LiveReadWait::TimedOut);
    }
    if fds[..ring_count].iter().any(|fd| fd.revents != 0) {
        return Ok(LiveReadWait::Ready);
    }
    // Only the waker is left, and poll reported it readable: drain exactly that
    // wake. A waker poll did not report keeps its count for the next wait.
    if let Some(waker) = waker
        && fds[waker_index].revents != 0
    {
        waker.drain().map_err(TcpError::component)?;
    }
    if let Some(pool) = pool_wake
        && fds[pool_index].revents != 0
    {
        drain_eventfd(pool).map_err(TcpError::component)?;
    }
    if let Some(pin) = pin_wake
        && fds[pin_index].revents != 0
    {
        drain_eventfd(pin).map_err(TcpError::component)?;
    }
    Ok(LiveReadWait::Woken)
}

fn wait_polled_ring(
    rings: &mut [&mut LiveIo],
    waker: Option<&LiveReadWaker>,
    pool_wake: Option<RawFd>,
    pin_wake: Option<RawFd>,
    timeout: Duration,
) -> Result<LiveReadWait, TcpError> {
    let until = Instant::now() + timeout.min(LANE_POLL_SPIN);
    let mut spins = 0u8;
    loop {
        for io in rings.iter_mut() {
            if io.completion_ready() {
                return Ok(LiveReadWait::Ready);
            }
        }
        // A wake is rare; one zero-timeout poll every 64 spins (the same
        // chunk shape as INBOX_SPIN_CHUNK) keeps the syscall cost off the
        // IOPOLL reap loop and delays a close/wake by a few microseconds.
        if spins.is_multiple_of(64) && waker_ready(waker, pool_wake, pin_wake)? {
            return Ok(LiveReadWait::Woken);
        }
        if Instant::now() >= until {
            return Ok(LiveReadWait::TimedOut);
        }
        spins = spins.wrapping_add(1);
        std::hint::spin_loop();
    }
}

/// Zero-timeout check of the lane waker and the controller pool capacity wake.
/// Each eventfd is drained only when `poll(2)` reports it readable; a failed
/// drain stops the lane.
fn waker_ready(
    waker: Option<&LiveReadWaker>,
    pool_wake: Option<RawFd>,
    pin_wake: Option<RawFd>,
) -> Result<bool, TcpError> {
    let mut fds = [libc::pollfd {
        fd: -1,
        events: libc::POLLIN,
        revents: 0,
    }; 3];
    let mut count = 0;
    if let Some(waker) = waker {
        fds[count].fd = waker.0.as_raw_fd();
        count += 1;
    }
    let pool_index = count;
    if let Some(pool) = pool_wake {
        fds[count].fd = pool;
        count += 1;
    }
    let pin_index = count;
    if let Some(pin) = pin_wake {
        fds[count].fd = pin;
        count += 1;
    }
    if count == 0 {
        return Ok(false);
    }
    for _ in 0..EINTR_RETRIES {
        // SAFETY: `fds[..count]` are initialized pollfds for live eventfds
        // owned by `waker` and the controller pool; poll retains no pointer.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), count as libc::nfds_t, 0) };
        if ready >= 0 {
            if ready == 0 {
                return Ok(false);
            }
            let mut woken = false;
            if let Some(waker) = waker
                && fds[0].revents != 0
            {
                waker.drain().map_err(TcpError::component)?;
                woken = true;
            }
            if let Some(pool) = pool_wake
                && fds[pool_index].revents != 0
            {
                drain_eventfd(pool).map_err(TcpError::component)?;
                woken = true;
            }
            if let Some(pin) = pin_wake
                && fds[pin_index].revents != 0
            {
                drain_eventfd(pin).map_err(TcpError::component)?;
                woken = true;
            }
            return Ok(woken);
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(TcpError::component(error));
        }
    }
    Ok(false)
}

/// Wait until any of `fds` is readable, the waker fires, or `timeout` passes.
/// Used by a caller driving several batched inline flights on different lanes.
pub(crate) fn inline_wait_fds(
    fds: &[RawFd],
    waker: Option<RawFd>,
    timeout: Duration,
) -> Result<(), TcpError> {
    let mut entries: SmallVec<[libc::pollfd; 8]> = SmallVec::with_capacity(fds.len() + 1);
    for &fd in fds {
        entries.push(libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        });
    }
    let waker_index = if let Some(waker) = waker {
        entries.push(libc::pollfd {
            fd: waker,
            events: libc::POLLIN,
            revents: 0,
        });
        Some(fds.len())
    } else {
        None
    };
    if entries.is_empty() {
        std::thread::sleep(timeout);
        return Ok(());
    }
    let millis = i32::try_from(timeout.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX);
    // SAFETY: entries are initialized pollfds for descriptors held open by
    // their owning rings for this call; poll retains no pointer.
    let ready = unsafe { libc::poll(entries.as_mut_ptr(), entries.len() as libc::nfds_t, millis) };
    if ready < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(TcpError::component(error));
        }
    } else if let Some(index) = waker_index
        && let Some(fd) = waker
        && entries[index].revents != 0
    {
        drain_eventfd(fd).map_err(TcpError::component)?;
    }
    Ok(())
}

/// Blocks until an inline flight's ring has a CQE, the lane waker fires or
/// `timeout` passes. The waker is drained only when `poll(2)` reports it
/// readable, so a wait that only the ring ends costs no eventfd read.
///
/// Returns `Ok(())` on readiness or timeout; `Err` only when `poll(2)` itself
/// fails, which means the ring cannot be trusted to wake.
pub(crate) fn inline_wait_ready(
    fd: RawFd,
    waker: Option<RawFd>,
    timeout: Duration,
) -> Result<(), TcpError> {
    let until = Instant::now() + timeout;
    let mut remaining = timeout;
    // A wake on the lane eventfd means the flight's role or the authority
    // changed; the caller rechecks both after this returns.
    let mut entries = [
        libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: waker.unwrap_or(-1),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    for _ in 0..EINTR_RETRIES {
        let millis = i32::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(i32::MAX);
        // SAFETY: `entries` are initialized pollfds for descriptors that stay
        // open for this call; an absent waker uses fd -1, which poll ignores.
        let ready = unsafe { libc::poll(entries.as_mut_ptr(), 2, millis) };
        if ready >= 0 {
            if entries[1].revents != 0
                && let Some(waker) = waker
            {
                drain_eventfd(waker).map_err(TcpError::component)?;
            }
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(TcpError::component(error));
        }
        remaining = until.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(());
        }
    }
    Ok(())
}

/// Victim `(generation, file)` identities of an archive grant that could not
/// be detached while the grant had I/O in flight. Detached when the grant
/// becomes idle.
#[derive(Clone, Debug, Default)]
struct PendingRetirement {
    victims: Vec<(u64, u64)>,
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
    /// Inline ring operations that still own DMA against this grant until
    /// their terminal CQE is harvested, including abandoned flights.
    inline_ops: usize,
    /// Shared-ring epoch this grant's slots belong to. A dropped ring bumps
    /// the cache epoch and clears every grant's slots, so a retiring old grant
    /// can never detach a slot index from a recreated ring.
    ring_epoch: u64,
    /// Lane clock value at the last use; the smallest is evicted first.
    last_used: u64,
    /// Its namespace failed: never submit again, retire when drained.
    broken: bool,
    /// Archive retirement victims waiting for this grant to become idle.
    retirement: Option<PendingRetirement>,
    /// Its controller was verifiably lost, so the broken grant must not poison
    /// `failed_subsystems`: the subsystem may reconnect through the pool.
    lost: bool,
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
    #[cfg(test)]
    fn has_slot(&self, generation: u64, file: u64) -> bool {
        self.slot_index(generation, file)
            .and_then(|index| self.slots.get(index))
            .is_some_and(Option::is_some)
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
    fn file_bytes(&self) -> u64 {
        self.file_bytes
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
    /// Whether retiring `generation`'s `files` reaches this grant. A pooled
    /// controller serves every namespace of one subsystem, so a grant of a
    /// victim file's subsystem must be released too: an idle sibling would
    /// otherwise keep the subsystem lease live and defer the retirement.
    ///
    /// Archive retirement revokes namespaces and detaches holders; it never
    /// evicts the archive shard controller, so an archive grant is not a
    /// retirement-eviction target.
    fn covers_retirement(&self, generation: u64, files: &[u64]) -> bool {
        if self.archive_slots.is_some() || self.generation != generation {
            return false;
        }
        files
            .iter()
            .any(|&start| start / self.file_bytes / self.files_per_subsystem == self.subsystem)
    }
    /// Whether this grant can serve bytes of `generation`'s WAL `file`. A live
    /// grant keeps that file's lane pin: releasing the pin first would let the
    /// owner retire a file this grant can still submit reads against.
    ///
    /// A file index is unique only inside one generation, so the generation is
    /// part of the identity.
    ///
    /// A subsystem grant counts only the files it attached. It is safe even
    /// though such a grant *could* attach any file of its subsystem later: one
    /// lane serves its reads in order, `open_permanent` / `open_grant` pins a
    /// file, attaches that file's slot and submits the group before the next
    /// grant is opened or evicted, and `evict_pin` never chooses the file it
    /// is ensuring. A file whose slot is detached therefore has no read in
    /// flight or admitted through this grant, and a later read pins it again
    /// before attaching.
    fn slot(&self, position: &PhysicalValueAddress) -> Option<NamespaceSlot> {
        let file = position.offset / self.file_bytes;
        self.slot_index(position.segment_generation, file)
            .and_then(|index| self.slots.get(index).copied().flatten())
    }
}

impl Grant {
    fn outstanding(&self) -> usize {
        self.active
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Slot {
    Pending,
    InFlight,
    Done,
}

/// A member's resolved grant and namespace slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ResolvedMember {
    grant_id: u64,
    grant_index: usize,
    slot_index: usize,
}

/// One member's submission state and its cached grant resolution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct MemberState {
    slot: Slot,
    /// Reused while the grant id and attached slot still match; re-resolved
    /// after a grant reopen, retirement, fence or slot detach.
    resolved: Option<ResolvedMember>,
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

struct Flight {
    token: LiveReadToken,
    grant: u64,
    positions: SmallVec<[usize; 1]>,
}

struct InFlightRequest {
    positions: Vec<PhysicalValueAddress>,
    /// Absolute deadline of the caller's read. Every flight starts with
    /// `min(io_timeout, deadline - now)`, so no observed I/O outlives it.
    deadline: Instant,
    /// Submission-time retries already spent; the bound is
    /// [`MAX_READ_START_RETRIES`].
    retries: u8,
    /// Controller reconnects already spent; the bound is
    /// [`MAX_READ_CONTROLLER_LOSSES`].
    controller_losses: u8,
    /// Deadline of the latest submitted flight; `None` while no flight is
    /// outstanding.
    io_deadline: Option<Instant>,
    trace: Option<ReadTraceChild>,
    /// Per-member submission state and cached grant resolution.
    members: Vec<MemberState>,
    output: Vec<Option<Bytes>>,
    /// Members not yet submitted.
    pending: usize,
    /// Index below which no member is `Pending`.
    first_pending: usize,
    /// Flights submitted and not yet harvested.
    flights: usize,
    error: Option<TcpError>,
    submitted_at: Option<Instant>,
    last_cqe: Option<Instant>,
    /// The controller pool was full; the lane's wait polls the pool's
    /// capacity wake instead of waking on a retry timer.
    waiting_pool: bool,
    /// The owner pin set was full and a lane release wake is awaited.
    waiting_pins: bool,
    /// The exhausted retryable admission/open error (lost controller or
    /// definitive connect rejection): keep the typed error without poisoning.
    open_controller_loss: bool,
    /// Connect attempts already spent on a definitive controller rejection.
    connect_retries: u8,
    connect_since: Option<Instant>,
}
impl InFlightRequest {
    fn fail(&mut self, error: TcpError) {
        if self.error.is_none() {
            self.error = Some(error);
        }
    }
    /// Time left before the caller's absolute deadline. Zero means no new
    /// flight and no retry may start.
    fn remaining(&self, now: Instant) -> Duration {
        self.deadline.saturating_duration_since(now)
    }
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
            retries: 0,
            controller_losses: 0,
            io_deadline: None,
            trace: None,
            members: vec![MemberState {
                slot: Slot::Pending,
                resolved: None,
            }],
            output: vec![None],
            pending: 1,
            first_pending: 0,
            flights: 0,
            error: None,
            submitted_at: None,
            last_cqe: None,
            waiting_pool: false,
            waiting_pins: false,
            open_controller_loss: false,
            connect_retries: 0,
            connect_since: None,
        }
    }
}
enum Group {
    Submitted,
    /// The grant has no credit now; retry after one of its flights completes.
    Blocked,
}

/// The grant to evict: the least recently used one that is idle and healthy.
/// Items are `(index, evictable, last_used)`.
fn lru_victim(grants: impl Iterator<Item = (usize, bool, u64)>) -> Option<usize> {
    grants
        .filter(|&(_, evictable, _)| evictable)
        .min_by_key(|&(_, _, last_used)| last_used)
        .map(|(index, _, _)| index)
}

fn record_io_delta(
    counters: Option<&LiveNvmeCounters>,
    delta: crate::distributed::nvmeof::live_io::ReadIoDelta,
) {
    if let Some(counters) = counters {
        record_read_io_delta(counters, delta, false);
    }
}

/// The operations a ring still owes its owner.
///
/// A test hook can hold a harvested completion before it is delivered; the
/// read path then treats it as outstanding, exactly like the CQE a real ring
/// still holds. Production counts the ring's operations only.
#[cfg(test)]
fn ring_outstanding(io: &LiveIo) -> usize {
    io.outstanding_with_held()
}

#[cfg(not(test))]
fn ring_outstanding(io: &LiveIo) -> usize {
    io.outstanding()
}

/// Drain one ring and return the ids of the completions it harvested.
///
/// A caller that keeps unharvested inline ids removes the returned ids: their
/// CQEs no longer exist, so the ids must not stay reserved.
fn drain_failed_io(io: &mut LiveIo, label: &str) -> SmallVec<[u64; 8]> {
    let mut drained = SmallVec::new();
    if let Ok(completions) = io.shutdown() {
        drained.extend(completions.into_iter().map(|completion| completion.id));
    }
    // Namespace pins may retire only after all terminal CQEs. A failed drain
    // with outstanding DMA cannot return safely; match LiveIo's fail-stop rule.
    if ring_outstanding(io) != 0 {
        eprintln!(
            "live read: {label} still owns {} operations after its drain",
            ring_outstanding(io)
        );
        std::process::abort();
    }
    drained
}

/// Whether a grant's pinned controller is verifiably gone.
///
/// One oracle for the stale-grant check, the completion requeue and the inline
/// decline. A local-file fixture reports live; tests override it per grant.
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

/// Verdict for one failed live read, with the bounded second probe a short
/// read needs.
///
/// A short read races the kernel's controller teardown: the CQE can retire
/// before sysfs reflects the deletion, so the first probe can still see a live
/// controller and the loss would poison the authority. For the short-read
/// class only, one second probe runs after [`super::CONTROLLER_LOSS_REPROBE`]
/// when the request deadline still allows it. The lane worker may block for that
/// single millisecond on this error path; the probe never loops.
fn read_controller_lost(
    error: &std::io::Error,
    deadline: Instant,
    probe: impl Fn() -> bool,
) -> bool {
    use crate::distributed::nvmeof::live_namespace::retryable_lost_read;
    if retryable_lost_read(error, probe()) {
        return true;
    }
    if error.kind() != std::io::ErrorKind::UnexpectedEof {
        return false;
    }
    let now = Instant::now();
    if now >= deadline {
        return false;
    }
    std::thread::sleep(super::CONTROLLER_LOSS_REPROBE.min(deadline - now));
    retryable_lost_read(error, probe())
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

/// One lane's long driver hold: a control exchange that can keep the lane
/// driver for the whole controller teardown bound (a lost-controller eviction,
/// an idle grant close or the final drain). A caller of the same owner on
/// another lane observes it and declines the inline route, instead of queueing
/// on that driver — and on its own owner's flight registry — for the hold.
///
/// A lane has at most one holder: the driver lock serializes every worker and
/// inline leader that enters a control turn.
#[derive(Clone, Default)]
pub(crate) struct ControlTurn {
    /// Release when a holder enters, Acquire by a caller deciding to wait.
    flag: Arc<AtomicBool>,
    /// Test-only rendezvous inside the hold, after the flag is published but
    /// before the long exchange starts.
    #[cfg(test)]
    pause: ControlTurnPause,
}

/// A test's hold on the next control turn: the notice the holder sends and the
/// release handle it waits on.
#[cfg(test)]
type ControlTurnPause = Arc<
    std::sync::Mutex<
        Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
>;

#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl ControlTurn {
    /// Whether a control turn is in progress. Acquire: pairs with the Release
    /// store in [`Self::enter`], so a caller that observes this hold sees the
    /// lane state the holder published before starting it.
    pub(crate) fn held(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    /// Publish the hold for as long as the returned guard lives. The guard
    /// clears the flag on every exit path, including a panic.
    pub(crate) fn enter(&self) -> ControlTurnGuard<'_> {
        self.flag.store(true, Ordering::Release);
        let guard = ControlTurnGuard(&self.flag);
        // Take the rendezvous out from under its lock before parking, so a
        // concurrent `pause` neither blocks on this thread nor is consumed.
        #[cfg(test)]
        let paused = self.pause.lock().unwrap().take();
        #[cfg(test)]
        if let Some((entered, resume)) = paused {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
        guard
    }

    /// Test-only: pause the next control turn after it publishes its hold.
    /// Returns the notice it sends and the release handle.
    #[cfg(test)]
    pub(crate) fn pause(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered, parked) = std::sync::mpsc::sync_channel(1);
        let (resume, released) = std::sync::mpsc::sync_channel(1);
        *self.pause.lock().unwrap() = Some((entered, released));
        (parked, resume)
    }
}

/// Clears a [`ControlTurn`] on drop, so no exit path leaves the hold published.
pub(crate) struct ControlTurnGuard<'a>(&'a AtomicBool);

impl Drop for ControlTurnGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Lane state: file grants, requests in flight and unreleased owner pins.
///
/// Owner: the lane's driver lock. The worker borrows it for a whole turn; an
/// inline caller borrows it only for a submission or a CQE drain.
/// Bounds: `max_requests` requests, `LIVE_READ_CACHE_CAPACITY` grants and each
/// grant's `LiveIo` credit. A full lane returns the request to the caller.
pub(crate) struct LiveReadCache {
    grants: Vec<Grant>,
    /// Direct-read file slots keyed by `(grant id, slot index)`. The lane
    /// path also fills this map so one attach path serves both routes.
    files: HashMap<(u64, usize), Arc<FileSlot>>,
    /// File slots whose retirement was deferred while a reader held them.
    pending_retire: Vec<Arc<FileSlot>>,
    /// True for the owner-wide control cache: it never creates a shared ring
    /// or attaches a namespace to a ring.
    control_only: bool,
    /// The lane's one read ring and one in-flight buffer budget, shared by
    /// every subsystem grant of this `(lane, owner)` pair. One progress owner
    /// (the lane worker, or a caller holding the cache borrow) drives all
    /// attached namespace slots, the SPDK poll-group pattern.
    ring: Option<LiveIo>,
    /// Polled lanes keep a second shared ring for inline flights so an inline
    /// caller never drives the lane worker's polled ring; interrupt lanes
    /// share `ring` between lane and inline work.
    inline_ring: Option<LiveIo>,
    /// Ring mode chosen by the first namespace; a second namespace with a
    /// different io_poll capability is refused rather than silently changing
    /// the shared ring's completion mode.
    ring_polled: Option<bool>,
    /// Bumped whenever a shared ring is dropped or replaced.
    ring_epoch: u64,
    /// Statistics already folded into the lane counters, per shared ring.
    ring_recorded: LiveIoStats,
    inline_ring_recorded: LiveIoStats,
    /// Configurable grant capacity per `(lane, owner)`; LRU beyond it.
    grant_capacity: usize,
    /// Direct index of the live grants by `(generation, partition, subsystem)`.
    /// Kept in step by every cache mutation; a miss falls back to a bounded
    /// scan so test fixtures that push grants directly stay valid.
    grant_lookup: HashMap<GrantKey, usize>,
    /// Archive snapshot index: `(generation, file_index) -> (shard, slot)`.
    /// Populated from the immutable open snapshot so an old-generation address
    /// resolves its archive shard grant and namespace slot in one lookup.
    archive_lookup: HashMap<(u64, u64), ArchiveSlot>,
    /// WAL file size of this lane's owner, for address-to-grant-key lookup.
    wal_file_bytes: u64,
    // At most one entry per failed subsystem of an authority epoch.
    // New authority drops old entries; database reopen creates a new lane.
    failed_subsystems: HashSet<(u64, u64)>,
    /// The owner-wide pin set shared with every lane of this owner. Grants
    /// hold references while their namespace slots are attached; the hot inline
    /// path only reads its own grant slot.
    owner_pins: Arc<OwnerPins>,
    /// This lane's identity in the owner's pin-release callback table.
    owner_lane: Option<usize>,
    /// Instant of the last admitted read, inline ones included. The idle
    /// worker releases the pins no grant serves once this is older than
    /// [`LANE_PIN_IDLE_RELEASE`]. A cache stamp, not a worker-local clock: an
    /// inline read never wakes the worker, so only the cache sees it.
    last_read: Instant,
    /// Test-only: override the idle bound after which unserved pins are
    /// released; a test cannot wait `LANE_PIN_IDLE_RELEASE`.
    #[cfg(test)]
    pin_idle_release: Option<Duration>,
    /// In submission order, which is the order parked work gets credit.
    requests: BTreeMap<LiveReadToken, InFlightRequest>,
    flights: HashMap<u64, Flight>,
    /// Requests with at least one flight outstanding.
    active_requests: usize,
    /// Inline flights per cached grant (A3), keyed by grant id. Reached only
    /// under the lane's driver lock, so no separate lock guards the map.
    inline_grants: HashMap<u64, inline::InlineGrant, PositionHashBuilder>,
    /// Inline request ids that may still produce a CQE after their owner
    /// returned. A later progress call discards those completions instead of
    /// treating them as an unknown lane flight.
    inline_pending_ids: HashSet<u64, PositionHashBuilder>,
    /// The grant ids each pending inline request still owns. `inline_ops` on a
    /// grant counts these entries until the terminal CQE retires the id.
    inline_pending_grants: HashMap<u64, SmallVec<[u64; 4]>, PositionHashBuilder>,
    /// Read counters of this lane's client, captured so an inline submission
    /// never takes the client lock.
    lane_counters: Option<Arc<LiveNvmeCounters>>,
    /// This lane's transport I/O timeout.
    lane_io_timeout: Option<Duration>,
    /// This lane's controller pool, for evicting a verifiably lost lease.
    lane_pool: Option<Arc<LiveControllerPool>>,
    /// This lane's private pool-capacity eventfd, written by the releasing side.
    pool_wake: Option<PoolWakeWaiter>,
    /// This lane's connect timeout, for the lost-controller teardown bound.
    lane_connect_timeout_ms: u64,
    /// The authority generation this read service serves, fixed when it is
    /// built from the open epoch and shared by every lane. A member of this
    /// generation is read through the permanent per-owner export; every older
    /// member resolves a pinned grant. Both routes hold an owner pin, so a
    /// serving-stream retirement of the generation answers `Busy`. A newer
    /// authority arrives only through a new open, which builds a new service.
    /// Lanes load it with `Acquire` before classifying.
    authority: Arc<std::sync::atomic::AtomicU64>,
    /// The client control session the cached grants belong to. Updated from the
    /// client before every admission; a newer session never reuses old grants.
    client_session: u64,
    /// This lane's control hold, shared with the worker and every inline
    /// caller of the lane. Setup once at lane build; never under the lock.
    control_turn: ControlTurn,
    /// Test-only override of the follower wake slice. A large value makes a
    /// missed handoff sleep until the read deadline, so a test sees the
    /// timeout the bug produces instead of a short delay.
    #[cfg(test)]
    inline_wake_slice: Option<Duration>,
    max_requests: usize,
    /// The lane worker is queueing a batch: planned reads only enqueue SQEs
    /// until `poll` flushes the whole batch once.
    defer_submissions: bool,
    next_token: u64,
    next_flight: u64,
    next_grant: u64,
    clock: u64,
    waker: Option<LiveReadWaker>,
    scratch: Vec<LiveReadToken>,
    #[cfg(test)]
    inline_submitted_pause: Option<(
        std::sync::mpsc::SyncSender<()>,
        std::sync::mpsc::Receiver<()>,
    )>,
    /// Fail the next member submission with a typed `TimedOut` before it
    /// reaches the ring. Test-only: it models the one retry-safe timeout (no
    /// SQE and no buffer owned), so a retry can be proved.
    #[cfg(test)]
    fail_next_read_submission: bool,
    /// Fail the next namespace open with the typed lost-controller error.
    /// Test-only: it models a verify that sees a dead controller before any
    /// EIO exists.
    #[cfg(test)]
    fail_next_open: bool,
    /// Complete the next opened grant's read short, with the probe verdict
    /// given. Test-only: it models the short CQE of a controller the kernel
    /// deleted (`Some(true)`) or of a media fault on a live one (`Some(false)`).
    #[cfg(test)]
    short_read_after_open: Option<bool>,
}
impl Default for LiveReadCache {
    fn default() -> Self {
        Self::with_max_requests(LIVE_READ_LANE_REQUESTS)
    }
}

#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl LiveReadCache {
    /// Resolve this grant's descriptor, not the controller pool's original
    /// binding: a shared controller may now serve a different namespace.
    /// Resolve while the caller exclusively owns the cache, before an inline
    /// borrower can retire a grant and allow its descriptor number to be reused.
    #[cfg(test)]
    pub(crate) fn namespace_device(&self) -> Option<std::io::Result<std::path::PathBuf>> {
        let namespace = self.ring.as_ref()?.first_namespace()?;
        let path = format!("/proc/self/fd/{}", namespace.file.as_raw_fd());
        Some(std::fs::canonicalize(&path).map_err(|error| {
            std::io::Error::new(error.kind(), format!("resolve namespace {path}: {error}"))
        }))
    }

    /// Fold both shared rings' read statistics into the lane counters.
    fn fold_stats(&mut self, counters: Option<&LiveNvmeCounters>) {
        if let Some(ring) = &self.ring {
            let delta = ring.fold_read_stats(&mut self.ring_recorded);
            record_io_delta(counters, delta);
        }
        if let Some(ring) = &self.inline_ring {
            let delta = ring.fold_read_stats(&mut self.inline_ring_recorded);
            record_io_delta(counters, delta);
        }
    }

    /// Drain and drop the lane's shared rings after a ring-level failure.
    fn shutdown_rings(&mut self) -> SmallVec<[u64; 8]> {
        let mut drained = SmallVec::new();
        if let Some(io) = &mut self.ring {
            drained.extend(drain_failed_io(io, "lane ring"));
        }
        if let Some(io) = &mut self.inline_ring {
            drained.extend(drain_failed_io(io, "inline ring"));
        }
        self.ring = None;
        self.inline_ring = None;
        self.ring_polled = None;
        self.ring_epoch = self.ring_epoch.wrapping_add(1);
        // Remove each FileSlot and detach its pin exactly once; the grant
        // stays for a ring failure, with no attached slots left behind.
        let mut grants = std::mem::take(&mut self.grants);
        for grant in &mut grants {
            self.release_grant_pin_refs(grant);
            grant.scope.slots.fill(None);
        }
        self.grants = grants;
        self.ring_recorded = LiveIoStats::default();
        self.inline_ring_recorded = LiveIoStats::default();
        drained
    }

    /// Queue planned reads instead of flushing each one, so the lane worker
    /// posts one ring enter for its waiting batch.
    pub(crate) fn set_defer_submissions(&mut self, defer: bool) {
        self.defer_submissions = defer;
    }

    pub(crate) fn with_max_requests(max_requests: usize) -> Self {
        Self {
            grants: Vec::with_capacity(LIVE_READ_CACHE_CAPACITY),
            files: HashMap::new(),
            pending_retire: Vec::new(),
            control_only: false,
            ring: None,
            inline_ring: None,
            ring_polled: None,
            ring_epoch: 0,
            ring_recorded: LiveIoStats::default(),
            inline_ring_recorded: LiveIoStats::default(),
            grant_capacity: LIVE_READ_CACHE_CAPACITY,
            grant_lookup: HashMap::new(),
            archive_lookup: HashMap::new(),
            wal_file_bytes: 0,
            failed_subsystems: HashSet::new(),
            owner_pins: Arc::new(OwnerPins::new_without_waker(OWNER_PIN_CAPACITY)),
            owner_lane: None,
            last_read: Instant::now(),
            #[cfg(test)]
            pin_idle_release: None,
            requests: BTreeMap::new(),
            flights: HashMap::new(),
            active_requests: 0,
            inline_grants: HashMap::with_hasher(PositionHashBuilder),
            inline_pending_ids: HashSet::with_hasher(PositionHashBuilder),
            inline_pending_grants: HashMap::with_hasher(PositionHashBuilder),
            lane_counters: None,
            lane_io_timeout: None,
            lane_pool: None,
            pool_wake: None,
            lane_connect_timeout_ms: 0,
            authority: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            client_session: 0,
            control_turn: ControlTurn::default(),
            #[cfg(test)]
            inline_wake_slice: None,
            max_requests,
            defer_submissions: false,
            next_token: 1,
            next_flight: 1,
            next_grant: 1,
            clock: 0,
            waker: None,
            scratch: Vec::with_capacity(max_requests),
            #[cfg(test)]
            inline_submitted_pause: None,
            #[cfg(test)]
            fail_next_read_submission: false,
            #[cfg(test)]
            fail_next_open: false,
            #[cfg(test)]
            short_read_after_open: None,
        }
    }

    /// Arm one submission-time timeout on the next member group. Test-only.
    #[cfg(test)]
    pub(crate) fn fail_next_read_submission(&mut self) {
        self.fail_next_read_submission = true;
    }

    /// Share the database's serving authority generation across all lanes.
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

    pub(crate) fn set_owner_lane(&mut self, lane: usize) {
        self.owner_lane = Some(lane);
    }

    /// Build the owner-wide control cache for direct reads. It publishes
    /// immutable grant snapshots and never creates a lane ring.
    pub(crate) fn for_control() -> Self {
        let mut cache = Self::with_max_requests(1);
        cache.control_only = true;
        cache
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

    pub(crate) fn owner_pins(&self) -> &Arc<OwnerPins> {
        &self.owner_pins
    }

    fn sync_wal_layout(&mut self, client: &Client) {
        self.wal_file_bytes = client.expected.wal_file_bytes;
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

    /// The authority generation this lane currently serves.
    fn authority(&self) -> u64 {
        self.authority.load(Ordering::Acquire)
    }

    /// Adopt the client's current control session before an admission. Grants
    /// and pins of a closed session are dead: the owner released that
    /// session's pins when it closed, so the lane drops their entries without a
    /// release exchange. A session advance therefore never reuses a token, and
    /// no token of a closed session can be handed out again.
    fn sync_client_session(&mut self, client: &Client) {
        let session = client.read_session();
        if session == self.client_session {
            return;
        }
        self.client_session = session;
        self.owner_pins.drop_session_if_shared(session);
    }

    /// A unit fixture that fakes the owner's permanent export has no live
    /// target to grant a pin, so it skips the resolve and holds no token.
    /// Test-only; production always resolves.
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

    /// The authority for an operation, seeding the shared value from `epoch`
    /// on the first use of a cache built without [`Self::set_authority_handle`]
    /// (unit tests).
    fn ensure_authority(&self, epoch: u64) -> u64 {
        if self.authority() == 0 {
            let _ = self
                .authority
                .compare_exchange(0, epoch, Ordering::AcqRel, Ordering::Acquire);
        }
        self.authority()
    }

    /// Test only: complete the next opened grant's read short, with `lost` as
    /// the controller probe's verdict.
    #[cfg(test)]
    pub(crate) fn arm_short_read_after_open(&mut self, lost: bool) {
        self.short_read_after_open = Some(lost);
    }

    /// Test only: the next namespace open reports a controller the kernel
    /// stopped, exactly as `verify_transport` does for a deleting controller.
    #[cfg(test)]
    pub(crate) fn fail_next_open_lost_controller(&mut self) {
        self.fail_next_open = true;
    }

    /// Requests admitted and not yet returned by `poll`.
    pub(crate) fn in_flight(&self) -> usize {
        self.requests.len()
    }

    /// The lane's waker. Create it once; every clone wakes `wait`.
    pub(crate) fn waker(&mut self) -> Result<LiveReadWaker, TcpError> {
        if let Some(waker) = &self.waker {
            return Ok(waker.clone());
        }
        let waker = LiveReadWaker::new()?;
        self.waker = Some(waker.clone());
        Ok(waker)
    }

    /// Admits `request` and starts its I/O for every member whose grant has
    /// credit. Remaining members start from `poll` as credit returns. A request
    /// that fails admission is returned by `poll` with its error.
    pub(crate) fn submit(
        &mut self,
        client: &mut Client,
        epoch: u64,
        request: LiveReadRequest,
    ) -> Result<LiveReadToken, LiveReadSubmitError> {
        if self.requests.len() >= self.max_requests {
            return Err(LiveReadSubmitError::Full(request));
        }
        self.start_pin_window();
        let epoch = self.ensure_authority(epoch);
        if self.owner_pins.has_unreleased() {
            self.owner_pins.flush_unreleased(client);
        }
        let session_lost = self.owner_pins.session_lost();
        // The block above may have replaced the control session, whose owner
        // pins are gone: adopt the new session before any grant can be reused.
        self.sync_client_session(client);
        self.sync_wal_layout(client);
        let token = LiveReadToken(self.next_token);
        self.next_token += 1;
        let members = request.positions.len();
        let mut state = InFlightRequest {
            positions: request.positions,
            deadline: request.deadline,
            retries: 0,
            controller_losses: 0,
            io_deadline: None,
            trace: request.trace,
            members: vec![
                MemberState {
                    slot: Slot::Pending,
                    resolved: None,
                };
                members
            ],
            output: (0..members).map(|_| None).collect(),
            pending: members,
            first_pending: 0,
            flights: 0,
            error: None,
            submitted_at: None,
            last_cqe: None,
            waiting_pool: false,
            waiting_pins: false,
            open_controller_loss: false,
            connect_retries: 0,
            connect_since: None,
        };
        if session_lost {
            state.fail(self.owner_pins.session_lost_error());
        } else {
            self.advance(client, epoch, token, &mut state);
        }
        self.requests.insert(token, state);
        Ok(token)
    }

    /// Harvests every ready CQE, starts parked work and appends finished
    /// requests to `done`. `Err` means the lane state is inconsistent: stop it.
    pub(crate) fn poll(
        &mut self,
        client: &mut Client,
        epoch: u64,
        done: &mut Vec<LiveReadDone>,
    ) -> Result<(), TcpError> {
        if self.requests.is_empty() && self.inline_pending_ids.is_empty() {
            return Ok(());
        }
        let epoch = self.ensure_authority(epoch);
        self.sync_client_session(client);
        self.sync_wal_layout(client);
        // Inline reads whose owner already returned own no result slot here;
        // their CQEs only release the ring's buffers.
        self.reap_inline_residue(client.live_counters.as_deref());
        let ring_result = self
            .ring
            .as_mut()
            .filter(|ring| ring_outstanding(ring) > 0)
            .map(LiveIo::progress);
        match ring_result {
            Some(Ok(completions)) => {
                self.fold_stats(client.live_counters.as_deref());
                for completion in completions {
                    if self.inline_pending_ids.contains(&completion.id) {
                        self.release_inline_pending(completion.id);
                        continue;
                    }
                    self.complete_flight(client, completion)?;
                }
            }
            Some(Err(error)) => self.fail_ring(client, &error),
            None => {}
        }
        self.retire_broken(client);
        let mut tokens = std::mem::take(&mut self.scratch);
        tokens.clear();
        tokens.extend(self.requests.keys().copied());
        let session_lost = self.owner_pins.session_lost();
        for &token in &tokens {
            let Some(mut state) = self.requests.remove(&token) else {
                continue;
            };
            if session_lost && state.error.is_none() {
                state.fail(self.owner_pins.session_lost_error());
            }
            self.advance(client, epoch, token, &mut state);
            if state.flights == 0 && (state.error.is_some() || state.pending == 0) {
                done.push(Self::finish(client, token, state));
            } else {
                self.requests.insert(token, state);
            }
        }
        self.scratch = tokens;
        Ok(())
    }

    /// Blocks until a CQE is ready, a waker fires, controller pool capacity
    /// wakes, or `max` passes, whichever is first. An interrupt ring sleeps in
    /// `poll(2)`; a polled ring spins for a bounded interval because its CQEs
    /// post only inside an `io_uring_enter`. There is no per-request retry
    /// timer: a request waiting for pool capacity polls the pool's wake
    /// eventfd, written by the side that releases a controller slot. Pass a
    /// `max` of at most a second: `LiveIo` expires overdue operations from its
    /// progress calls.
    /// EINTR is retried; any other `poll(2)` or eventfd failure is returned and
    /// means the lane cannot be trusted to wake: stop it.
    pub(crate) fn wait(&mut self, max: Duration) -> Result<LiveReadWait, TcpError> {
        let waiting_pool = self
            .requests
            .values()
            .any(|state| state.error.is_none() && state.pending > 0 && state.waiting_pool);
        let pool_wake = if waiting_pool {
            self.pool_wake.as_ref().map(PoolWakeWaiter::wake_fd)
        } else {
            None
        };
        let waiting_pins = self
            .requests
            .values()
            .any(|state| state.error.is_none() && state.pending > 0 && state.waiting_pins);
        let pin_wake = if waiting_pins {
            self.owner_pins.wake_fd()
        } else {
            None
        };
        let mut rings: SmallVec<[&mut LiveIo; 2]> = SmallVec::new();
        if let Some(ring) = &mut self.ring
            && ring_outstanding(ring) > 0
        {
            rings.push(ring);
        }
        if let Some(ring) = &mut self.inline_ring
            && ring_outstanding(ring) > 0
        {
            rings.push(ring);
        }
        wait_ready(
            rings.into_iter(),
            self.waker.as_ref(),
            pool_wake,
            pin_wake,
            max,
        )
    }

    /// Cancels every request and waits until all their I/O retired. The failed
    /// requests are appended to `done`. The lane stays usable afterwards.
    pub(crate) fn drain(
        &mut self,
        client: &mut Client,
        epoch: u64,
        done: &mut Vec<LiveReadDone>,
    ) -> Result<(), TcpError> {
        if self.inline_grants.values().any(|grant| !grant.is_empty()) {
            return Err(TcpError::new("live read lane has inline reads in flight"));
        }
        let tokens: Vec<LiveReadToken> = self.requests.keys().copied().collect();
        for token in tokens {
            if let Some(state) = self.requests.get_mut(&token) {
                state.fail(TcpError::new("live read lane is closing"));
            }
            self.cancel_flights(token);
        }
        let bound = Instant::now() + DRAIN_BOUND;
        // Abandoned inline ids own a ring operation with no result slot; the
        // drain retires them too so no queue keeps a DMA buffer after close.
        while !self.requests.is_empty() || !self.inline_pending_ids.is_empty() {
            self.poll(client, epoch, done)?;
            if self.requests.is_empty() && self.inline_pending_ids.is_empty() {
                break;
            }
            if Instant::now() >= bound {
                return Err(TcpError::new("live read lane drain timed out"));
            }
            self.wait(Duration::from_millis(100))?;
        }
        Ok(())
    }

    /// `drain`, then `close`, then release the lane's owner pins.
    pub(crate) fn shutdown(
        &mut self,
        client: &mut Client,
        epoch: u64,
        done: &mut Vec<LiveReadDone>,
    ) -> Result<(), TcpError> {
        self.drain(client, epoch, done)?;
        self.close(client)?;
        self.release_pins(client)
    }

    /// Closes every grant. The lane's owner pins stay: a reopened grant of the
    /// same file reuses them and runs no owner exchange. Requires an idle lane.
    pub(crate) fn close(&mut self, client: &mut Client) -> Result<(), TcpError> {
        self.sync_client_session(client);
        if !self.requests.is_empty() {
            return Err(TcpError::new("live read lane has requests in flight"));
        }
        // An inline flight keeps the cache in the driver. A close that races
        // its admission defers the grant release instead of failing the lane;
        // the worker retries after its idle interval.
        if self.inline_grants.values().any(|grant| !grant.is_empty()) {
            return Ok(());
        }
        self.reap_inline_residue(client.live_counters.as_deref());
        if !self.inline_pending_ids.is_empty() {
            // An abandoned inline CQE still owns a namespace slot and DMA
            // buffer. Keep the grants and pins until its residue is retired.
            return Ok(());
        }
        self.inline_grants.clear();
        self.inline_pending_ids.clear();
        self.inline_pending_grants.clear();
        self.fold_stats(client.live_counters.as_deref());
        let _ = self.shutdown_rings();
        self.grants.clear();
        self.grant_lookup.clear();
        if let Some(pool) = &client.live_pool {
            pool.wake_waiters();
        }
        self.release_pending(client)
    }

    /// Retire idle grants of the retired files' subsystems and release the
    /// lane pins of those files. A pooled controller serves every namespace of
    /// one subsystem, so an idle cached grant of a sibling file would otherwise
    /// keep the subsystem lease live and defer the retirement indefinitely.
    /// In-flight grants keep their pins and the owner can defer the retirement
    /// with `Busy`; each finished read returns credit, and the next pass (or
    /// the idle close in `live_lane`) retires the grant and releases its pins,
    /// so `victims_pinned` clears.
    pub(crate) fn evict_retirement_files(
        &mut self,
        client: &mut Client,
        generation: u64,
        files: &WalFileOffsets,
    ) -> Result<bool, TcpError> {
        self.sync_client_session(client);
        let mut all_detached = true;
        let mut index = 0;
        while index < self.grants.len() {
            if self.grants[index].scope.archive_slots.is_some() {
                if !self.detach_archive_retirement_slots(client, index, generation, files)? {
                    all_detached = false;
                }
                index += 1;
            } else if self.grants[index]
                .scope
                .covers_retirement(generation, files.as_slice())
            {
                if self.grant_idle(index) {
                    self.retire(client, index)?;
                } else {
                    all_detached = false;
                    index += 1;
                }
            } else {
                index += 1;
            }
        }
        // Release the owner pins of retired files that no lane still holds
        // by an attached namespace slot.
        let bytes = client.expected.wal_file_bytes;
        let pins_released =
            self.owner_pins
                .release_retired_files(client, generation, bytes, files.as_slice())?;
        self.release_pending(client)?;
        Ok(all_detached && pins_released)
    }

    /// Detach the victim `(generation, file)` slots of one archive grant once
    /// the grant has no I/O in flight. The grant stays for other generations'
    /// files; only the victim slots and their owner pin references are
    /// released. Returns `false` when the grant still has I/O in flight.
    fn detach_archive_retirement_slots(
        &mut self,
        _client: &mut Client,
        index: usize,
        generation: u64,
        files: &WalFileOffsets,
    ) -> Result<bool, TcpError> {
        {
            let grant = &mut self.grants[index];
            let pending = grant
                .retirement
                .get_or_insert_with(PendingRetirement::default);
            for &offset in files.as_slice() {
                let file = offset / grant.scope.file_bytes;
                let victim = (generation, file);
                if !pending.victims.contains(&victim) {
                    pending.victims.push(victim);
                }
            }
        }
        if !self.grant_idle(index) {
            return Ok(false);
        }
        self.detach_pending_retirement(index);
        Ok(true)
    }

    /// Detach the victim slots of a grant whose pending retirement is now
    /// idle, release their owner pins, and wake the retirement waiter.
    fn detach_pending_retirement(&mut self, index: usize) {
        let Some(pending) = self.grants[index].retirement.take() else {
            return;
        };
        let grant = &mut self.grants[index];
        let Some(map) = &grant.scope.archive_slots else {
            return;
        };
        let mut victims = Vec::new();
        for &(generation, file) in &pending.victims {
            if let Some(&slot) = map.get(&(generation, file)) {
                let slot_index = slot as usize;
                if grant
                    .scope
                    .slots
                    .get(slot_index)
                    .is_some_and(Option::is_some)
                {
                    victims.push((generation, file, slot_index));
                }
            }
        }
        for (generation, file, slot_index) in victims {
            if let Some(slot) = grant.scope.slots[slot_index].take() {
                if let Some(ring) = &mut self.ring {
                    ring.detach(slot);
                }
                if let Some(ring) = &mut self.inline_ring {
                    ring.detach(slot);
                }
                self.owner_pins
                    .detach((grant.authority, grant.scope.partition, generation, file));
            }
        }
        self.owner_pins.wake_retirement_waiter();
    }

    /// Releases every lane pin no grant can serve any more, through the owning
    /// session. `shutdown` calls it after `close` dropped the grants, and an
    /// idle lane calls it after [`LANE_PIN_IDLE_RELEASE`].
    pub(crate) fn release_pins(&mut self, client: &mut Client) -> Result<(), TcpError> {
        self.owner_pins.release_unreferenced(client)
    }

    pub(crate) fn take_unreleased(&mut self) -> Vec<UnreleasedPin> {
        // Shared pins belong to the owner pin client; its session owns the
        // tokens, so a lane never parks its own client for a shared release.
        Vec::new()
    }

    /// Start a new idle-pin window: a read was admitted, or the idle worker
    /// released the pins no grant serves.
    pub(crate) fn start_pin_window(&mut self) {
        self.last_read = Instant::now();
    }

    /// Whether no read was admitted for [`LANE_PIN_IDLE_RELEASE`], so the idle
    /// worker must release the pins no grant serves.
    pub(crate) fn pin_idle_due(&self) -> bool {
        Instant::now().saturating_duration_since(self.last_read) >= self.pin_idle_release_bound()
    }

    /// Idle interval after which the lane releases the pins no grant serves.
    fn pin_idle_release_bound(&self) -> Duration {
        #[cfg(test)]
        if let Some(bound) = self.pin_idle_release {
            return bound;
        }
        LANE_PIN_IDLE_RELEASE
    }

    /// Test-only: override [`LANE_PIN_IDLE_RELEASE`] for one lane.
    #[cfg(test)]
    pub(crate) fn set_pin_idle_release(&mut self, bound: Option<Duration>) {
        self.pin_idle_release = bound;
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
        let inline_uses = self.inline_grants.values().any(|state| {
            state
                .flights()
                .iter()
                .any(|flight| flight.grants().contains(&grant.id))
        });
        let direct_busy = self.direct_grant_busy(index);
        grant.outstanding() == 0 && grant.inline_ops == 0 && !inline_uses && !direct_busy
    }

    /// Detach every namespace slot a grant filled in the shared rings.
    fn detach_grant_slots(&mut self, scope: &GrantScope) {
        for slot in scope.slots.iter().flatten() {
            if let Some(ring) = &mut self.ring {
                ring.detach(*slot);
            }
            if let Some(ring) = &mut self.inline_ring {
                ring.detach(*slot);
            }
        }
    }

    fn retire(&mut self, client: &mut Client, index: usize) -> Result<(), TcpError> {
        if !self.grant_idle(index) {
            return Err(TcpError::new("live read grant has I/O in flight"));
        }
        let grant_id = self.grants[index].id;
        let grant = self.grants.remove(index);
        self.inline_grants.remove(&grant_id);
        // A broken grant's subsystem quarantine was recorded by the path that
        // diagnosed the failure; ring-level failure grants are retired without
        // quarantining a healthy subsystem.
        // No operation remains on this grant: its namespaces can leave the
        // shared ring while other grants keep their namespaces attached. A
        // grant whose ring epoch was invalidated has no valid slots to detach.
        if grant.ring_epoch == self.ring_epoch {
            self.detach_grant_slots(&grant.scope);
        }
        self.release_grant_pin_refs(&grant);
        self.fold_stats(client.live_counters.as_deref());
        drop(grant);
        self.rebuild_grant_lookup();
        if let Some(pool) = &client.live_pool {
            pool.wake_waiters();
        }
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
            client,
            authority,
            partition,
            generation,
            file,
            address,
            self.owner_lane,
            deadline,
        )? {
            PinAcquire::Ready { location, lease } => Ok(PinReady::Ready { location, lease }),
            PinAcquire::Wait => {
                if Instant::now() >= deadline {
                    return Err(TcpError::with_kind(
                        std::io::ErrorKind::TimedOut,
                        "live owner pin set is full at the read deadline",
                    ));
                }
                // The requester cannot process its own lane release command
                // while blocked in admission: release its own least-recently
                // used idle slot locally first. A local release consumes the
                // current episode so the next loop pass does not detach a
                // second slot for the same request.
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

    /// Detach exactly one namespace slot from an idle grant, leaving the grant
    /// and its other namespace slots intact. This is the lane-local half of
    /// owner pin-set fullness: a full set wakes every lane to release one slot
    /// with zero in-flight operations, never retiring a whole subsystem grant.
    pub(crate) fn release_one_idle_slot(&mut self, keep: Option<PinKey>) -> bool {
        let mut victim: Option<(u64, usize, usize)> = None;
        for (index, grant) in self.grants.iter().enumerate() {
            if !self.grant_idle(index) || grant.ring_epoch != self.ring_epoch {
                continue;
            }
            for slot_index in 0..grant.scope.slots.len() {
                if !self.slot_attached(index, slot_index) {
                    continue;
                }
                if let Some(file_slot) = self.direct_file_at(index, slot_index)
                    && (file_slot.active() > 0 || file_slot.is_retiring())
                {
                    continue;
                }
                let Some((generation, file)) = grant.scope.slot_identity(slot_index) else {
                    continue;
                };
                let key = (grant.authority, grant.scope.partition, generation, file);
                if keep == Some(key) {
                    continue;
                }
                if victim.is_none_or(|(used, _, _)| grant.last_used < used) {
                    victim = Some((grant.last_used, index, slot_index));
                }
            }
        }
        let Some((_, index, slot_index)) = victim else {
            return false;
        };
        let slot = self.grants[index].scope.slots[slot_index].take();
        if let Some(slot) = slot {
            if let Some(ring) = &mut self.ring {
                ring.detach(slot);
            }
            if let Some(ring) = &mut self.inline_ring {
                ring.detach(slot);
            }
        }
        let grant = &self.grants[index];
        let grant_id = grant.id;
        let Some((generation, file)) = grant.scope.slot_identity(slot_index) else {
            return false;
        };
        let key = (grant.authority, grant.scope.partition, generation, file);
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
            let Some(index) = self.grants.iter().position(|grant| grant.id == grant_id) else {
                continue;
            };
            if let Some(slot) = self.grants[index].scope.slots[slot_index].take() {
                if let Some(ring) = &mut self.ring {
                    ring.detach(slot);
                }
                if let Some(ring) = &mut self.inline_ring {
                    ring.detach(slot);
                }
            }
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
    fn cached_resolution(
        &self,
        state: &InFlightRequest,
        position: usize,
    ) -> Option<(usize, usize)> {
        let resolved = state.members[position].resolved?;
        let grant = self.grants.get(resolved.grant_index)?;
        if grant.id != resolved.grant_id
            || !self.grant_usable(grant, self.authority(), self.client_session)
            || !self.slot_attached(resolved.grant_index, resolved.slot_index)
        {
            return None;
        }
        Some((resolved.grant_index, resolved.slot_index))
    }

    /// Resolve one pending member to its `(grant index, slot index)`, reusing
    /// the cached resolution while its grant and slot are unchanged. A grant
    /// reopen, retirement, fence or slot detach invalidates the cache and
    /// re-resolves the member.
    fn resolve_member(
        &self,
        state: &mut InFlightRequest,
        position: usize,
    ) -> Option<(usize, usize)> {
        if let Some(resolved) = self.cached_resolution(state, position) {
            return Some(resolved);
        }
        let Some((grant_index, slot_index)) = self.find_grant(&state.positions[position]) else {
            state.members[position].resolved = None;
            return None;
        };
        let grant = &self.grants[grant_index];
        state.members[position].resolved = Some(ResolvedMember {
            grant_id: grant.id,
            grant_index,
            slot_index,
        });
        Some((grant_index, slot_index))
    }

    /// The cached grant for one `(generation, partition, subsystem)` under the
    /// current authority and session, attached namespace or not.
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

    /// Starts as many of the request's pending members as credit allows. A
    /// failure is recorded on the request and its flights are cancelled.
    ///
    /// One class is retried: a `TimedOut` submission that left
    /// `state.flights == 0`, so no SQE reached the ring and no buffer can
    /// still receive DMA, bounded by [`MAX_READ_START_RETRIES`] before the
    /// absolute call deadline. A definitive controller connect rejection
    /// (`is_connect_rejected`) is retried within the same deadline, bounded by
    /// [`MAX_READ_CONNECT_RETRIES`], and an exhausted open retry keeps its
    /// typed error without poisoning. Every other failure is final; a
    /// deadline that passes with I/O outstanding is never retried here.
    fn advance(
        &mut self,
        client: &mut Client,
        epoch: u64,
        token: LiveReadToken,
        state: &mut InFlightRequest,
    ) {
        if state.error.is_some() || state.pending == 0 {
            return;
        }
        state.waiting_pool = false;
        state.waiting_pins = false;
        // Parked members never expire: each flight's deadline starts at its
        // submission (`submit_group`), as a native read waits for the disk.
        loop {
            let failure = self.admit(client, epoch, token, state).err();
            let Some(error) = failure else {
                return;
            };
            // A verified lost controller during a namespace open is the same
            // resumable class as one during a completion: the grant is already
            // evicted and marked lost, so one reconnect is allowed.
            let lost_retry = error.kind() == std::io::ErrorKind::ConnectionAborted
                && state.controller_losses < MAX_READ_CONTROLLER_LOSSES
                && Instant::now() < state.deadline;
            if lost_retry {
                state.controller_losses += 1;
                if let Some(counters) = &client.live_counters {
                    counters.record_read_controller_resume();
                }
                if let Some(trace) = &state.trace {
                    trace.event("live_member_requeued_lost_controller");
                }
                continue;
            }
            if error.kind() == std::io::ErrorKind::ConnectionAborted {
                // The one reconnect for a namespace open is spent. Keep the
                // typed transient class and mark it non-poisoning: it is a
                // retryable open failure, not a corrupt authority.
                state.open_controller_loss = true;
                state.fail(error);
                self.cancel_flights(token);
                return;
            }
            if error.is_connect_rejected() {
                if state.connect_retries < MAX_READ_CONNECT_RETRIES
                    && Instant::now() < state.deadline
                {
                    state.connect_retries += 1;
                    if let Some(trace) = &state.trace {
                        trace.event("live_member_retried_controller_connect");
                    }
                    continue;
                }
                state.open_controller_loss = true;
                state.fail(error);
                self.cancel_flights(token);
                return;
            }
            let retry_safe = error.kind() == std::io::ErrorKind::TimedOut
                && state.flights == 0
                && state.pending > 0
                && state.retries < MAX_READ_START_RETRIES
                && Instant::now() < state.deadline;
            if !retry_safe {
                state.fail(error);
                self.cancel_flights(token);
                return;
            }
            state.retries += 1;
        }
    }

    fn admit(
        &mut self,
        client: &mut Client,
        epoch: u64,
        token: LiveReadToken,
        state: &mut InFlightRequest,
    ) -> Result<(), TcpError> {
        let (io_timeout, connect_timeout) = match &client.live_config {
            Some(config) => (
                Duration::from_millis(config.io_timeout_ms),
                Duration::from_millis(config.connect_timeout_ms),
            ),
            None => return Err(TcpError::new("live NVMe is not configured")),
        };
        if state.remaining(Instant::now()).is_zero() {
            // No time left for a flight or a connect. Typed, so the caller
            // does not mistake a spent budget for a broken lane.
            return Err(TcpError::with_kind(
                std::io::ErrorKind::TimedOut,
                "live read deadline expired before admission",
            ));
        }
        // The lane aborts its session when a control exchange fails; a later
        // read replaces it here, before its first control RPC, inside its own
        // deadline. A healthy client is unchanged.
        client.replace_read_session(state.deadline)?;
        // A replacement starts a new control session: the owner released the
        // old session's pins, so its grants are not reused.
        self.sync_client_session(client);
        let mut blocked: Vec<u64> = Vec::new();
        let mut no_new_grant = false;
        // Each pass starts members, blocks one grant, or stops new grants.
        for _ in 0..state.positions.len() + self.grant_capacity + 2 {
            let Some((position, found)) = self.next_group(state, &blocked, no_new_grant) else {
                return Ok(());
            };
            let index = if let Some(index) = found {
                if let Some(counters) = &client.live_counters {
                    counters.record_grant_hit();
                }
                index
            } else {
                match self.open_grant(client, epoch, state, position, connect_timeout)? {
                    Opened::Grant(index) => {
                        #[cfg(test)]
                        if let Some(lost) = self.short_read_after_open.take() {
                            if let Some(ring) = &mut self.ring {
                                ring.override_next_completion_result(0);
                            }
                            if let Some(ring) = &mut self.inline_ring {
                                ring.override_next_completion_result(0);
                            }
                            if lost && let Some(lease) = self.grants[index].lease.clone() {
                                lease.force_controller_lost(true);
                                self.grants[index].controller_lost = Some(true);
                            }
                        }
                        if state.controller_losses > 0
                            && let Some(trace) = &state.trace
                        {
                            trace.event("live_member_reconnected");
                        }
                        index
                    }
                    Opened::NoCapacity => {
                        no_new_grant = true;
                        continue;
                    }
                    Opened::Retry => return Ok(()),
                }
            };
            match self.submit_group(client, state, token, index, io_timeout)? {
                Group::Submitted => {}
                Group::Blocked => blocked.push(self.grants[index].id),
            }
        }
        Err(TcpError::new("live read admission did not converge"))
    }

    /// The first pending member whose group can be tried: its grant, if any, is
    /// not blocked, and a new grant is allowed when it has none.
    fn next_group(
        &self,
        state: &mut InFlightRequest,
        blocked: &[u64],
        no_new_grant: bool,
    ) -> Option<(usize, Option<usize>)> {
        for position in state.first_pending..state.members.len() {
            if state.members[position].slot != Slot::Pending {
                continue;
            }
            match self.resolve_member(state, position) {
                Some((index, _)) if !blocked.contains(&self.grants[index].id) => {
                    return Some((position, Some(index)));
                }
                None if !no_new_grant => return Some((position, None)),
                _ => {}
            }
        }
        None
    }

    /// Resolves the owner grant for `position`, connects its controller and
    /// caches it. One subsystem grant covers every WAL file of its
    /// `(generation, partition, subsystem)`; a member of another file of an
    /// already cached subsystem attaches that namespace lazily. An idle least
    /// recently used grant makes room when full.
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
            if self
                .failed_subsystems
                .contains(&(grant_generation, subsystem))
            {
                return Err(TcpError::new("live subsystem failed; reopen the database"));
            }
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
                            grant.lost = true;
                        } else if error.kind() != std::io::ErrorKind::TimedOut {
                            self.fail_grant(client, index, &error);
                        }
                        let _ = self.release_pending(client);
                        return Err(error);
                    }
                }
            }
            // The grant was retired while its pin was being ensured: the lease
            // drops and the fresh grant path below re-resolves the same hit.
        }
        if self
            .failed_subsystems
            .contains(&(grant_generation, subsystem))
        {
            return Err(TcpError::new("live subsystem failed; reopen the database"));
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
                    ConnectError::BudgetExhausted(error) => {
                        // The pool's RDMA resource bound is a capacity
                        // condition, not a broken subsystem: report it without
                        // poisoning the subsystem.
                        Err(TcpError::with_kind(error.kind(), error.to_string()))
                    }
                    ConnectError::Failed(error) => {
                        if !matches!(
                            error.kind(),
                            std::io::ErrorKind::TimedOut | std::io::ErrorKind::ConnectionAborted
                        ) && !error.is_connect_rejected()
                        {
                            self.failed_subsystems.insert((grant_generation, subsystem));
                        }
                        Err(error)
                    }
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
        self.sync_client_session(client);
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

    /// Retire every direct file slot whose grant is marked broken by a failed
    /// read, or whose lease a lost-controller verdict evicted. The caller has
    /// already released its active references for these files; a slot with a
    /// concurrent reader stays in `pending_retire` until its last release
    /// notifies the control actor. Lost-controller failures evict the lease
    /// first so a fresh grant reconnects instead of reusing the dead one.
    pub(crate) fn retire_direct_failure(
        &mut self,
        client: &mut Client,
        files: &[Arc<FileSlot>],
        lost: bool,
    ) -> Result<(), TcpError> {
        self.sync_client_session(client);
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
        if lost {
            for lease in &target_leases {
                if let Some(pool) = client.live_pool.as_ref() {
                    let teardown =
                        super::controller_teardown_deadline(self.lane_connect_timeout_ms);
                    if let Err(error) = pool.evict_lost(&lease.binding().nqn, teardown) {
                        return Err(TcpError::with_kind(
                            error.kind(),
                            format!("live read cannot evict the lost controller: {error}"),
                        ));
                    }
                }
            }
            if !target_leases.is_empty()
                && let Some(counters) = self.lane_counters.as_ref()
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
                    grant.lost = true;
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
            target_grant_ids = ids;
        } else {
            for grant in &mut self.grants {
                if target_grant_ids.contains(&grant.id) {
                    grant.broken = true;
                    self.failed_subsystems
                        .insert((grant.scope.generation, grant.scope.subsystem));
                }
            }
        }
        for grant_id in target_grant_ids {
            self.retire_direct_grant_slots(grant_id);
        }
        self.retire_broken(client);
        if self.finish_pending_retire() {
            let _ = self.release_pins(client);
        }
        Ok(())
    }

    /// Start retirement of every direct file slot of one grant and wake a
    /// retirement waiter once a deferred slot may have released.
    fn retire_direct_grant_slots(&mut self, grant_id: u64) {
        let Some(index) = self.grants.iter().position(|grant| grant.id == grant_id) else {
            return;
        };
        let slot_count = self.grants[index].scope.slots.len();
        for slot_index in 0..slot_count {
            let ring_slot = self.grants[index].scope.slots[slot_index].take();
            if let Some(slot) = ring_slot {
                if let Some(ring) = &mut self.ring {
                    ring.detach(slot);
                }
                if let Some(ring) = &mut self.inline_ring {
                    ring.detach(slot);
                }
            }
            if let Some(file_slot) = self.files.remove(&(grant_id, slot_index)) {
                if file_slot.begin_retire() {
                    self.owner_pins.detach(file_slot.pin_key());
                } else {
                    self.pending_retire.push(file_slot);
                }
            }
        }
        self.owner_pins.wake_retirement_waiter();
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
        let mut ring_slot = None;
        if let Some(ring) = &mut self.ring {
            let slot = ring.attach(handle.clone()).map_err(TcpError::component)?;
            let inline_slot = if let Some(inline) = &mut self.inline_ring {
                match inline.attach(handle.clone()) {
                    Ok(inline_slot) => Some(inline_slot),
                    Err(error) => {
                        ring.detach(slot);
                        return Err(TcpError::component(error));
                    }
                }
            } else {
                None
            };
            if let Some(inline_slot) = inline_slot
                && inline_slot != slot
            {
                ring.detach(slot);
                if let Some(inline) = &mut self.inline_ring {
                    inline.detach(inline_slot);
                }
                return Err(TcpError::new("inline queue slot differs"));
            }
            ring_slot = Some(slot);
        }
        let file_slot = Arc::new(FileSlot::new(handle, key, self.grants[index].lease.clone()));
        self.files.insert((grant_id, slot_index), file_slot);
        if let Some(slot) = ring_slot {
            self.grants[index].scope.slots[slot_index] = Some(slot);
        }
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
        #[cfg(test)]
        if std::mem::take(&mut self.fail_next_open) {
            return Err(super::namespace_open_error(
                crate::distributed::nvmeof::live_namespace::controller_lost_error(),
            ));
        }
        let address = state.positions[position];
        let file_bytes = client.expected.wal_file_bytes;
        let file = address.offset / file_bytes;
        let files = FILES_PER_SUBSYSTEM;
        self.failed_subsystems
            .retain(|(current, _)| *current == authority);
        if self.failed_subsystems.contains(&(authority, file / files)) {
            return Err(TcpError::new("live subsystem failed; reopen the database"));
        }
        let covered = client
            .live_exports
            .as_ref()
            .is_some_and(|(current, _, count)| *current == authority && file < *count);
        if !covered && let Err(error) = client.open_live_exports(authority) {
            // A control timeout or a missing session says nothing about the
            // subsystem and is not cached; the next attempt asks the owner
            // again after it replaced the session.
            if !matches!(
                error.kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::NotConnected
            ) {
                self.failed_subsystems.insert((authority, file / files));
            }
            return Err(error);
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
                self.grants[index].lost = true;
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
                    // stop using the grant without poisoning the subsystem:
                    // the request retries and the next admission reconnects.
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
                    grant.lost = true;
                } else if error.kind() != std::io::ErrorKind::TimedOut {
                    self.fail_grant(client, index, &error);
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
                    ConnectError::BudgetExhausted(error) => {
                        // The pool's RDMA resource bound is a capacity
                        // condition, not a broken subsystem: report it without
                        // poisoning the subsystem.
                        Err(TcpError::with_kind(error.kind(), error.to_string()))
                    }
                    ConnectError::Failed(error) => {
                        // A connect that hit its deadline is retried inside the
                        // call; caching it would fail-stop the authority on the
                        // retry. A verifiably lost controller or a definitive
                        // controller rejection is the same: the request retries
                        // and reconnects through a new lease.
                        if !matches!(
                            error.kind(),
                            std::io::ErrorKind::TimedOut | std::io::ErrorKind::ConnectionAborted
                        ) && !error.is_connect_rejected()
                        {
                            self.failed_subsystems.insert((authority, name.subsystem));
                        }
                        Err(error)
                    }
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
        deadline: Instant,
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
                    deadline,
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
                deadline,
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
        deadline: Instant,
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
                deadline,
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
                            deadline,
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
        mut scope: GrantScope,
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
        if self.control_only {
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
        } else if self.ring_polled.is_some_and(|polled| polled != lane_polled) {
            return Err(failed(
                "live lane namespace io_poll mode differs from the shared ring",
            ));
        }
        if !self.control_only && self.ring.is_none() {
            let ring = LiveIo::new_shared(
                namespace.block_size,
                config.max_inflight_requests,
                config.max_inflight_bytes,
                lane_polled,
            )
            .map_err(|error| {
                if lane_polled {
                    failed(format!(
                        "polled lane ring refused for controller {} namespace {} (nr_poll_queues={}): {error}",
                        lease.binding().nqn,
                        opened.namespace_path.display(),
                        geometry.poll_queues
                    ))
                } else {
                    failed(error)
                }
            })?;
            if poll_unsupported {
                if let Some(counters) = &client.live_counters {
                    counters.record_lane_poll_unsupported_grant();
                }
                static LOGGED: std::sync::Once = std::sync::Once::new();
                LOGGED.call_once(|| {
                    eprintln!(
                        "live read lane: block device {} has queue/io_poll!=1; the lane uses the interrupt ring",
                        opened.namespace_path.display()
                    );
                });
            }
            if lane_polled && !ring.stats().ring_iopoll {
                return Err(failed(format!(
                    "polled lane ring did not negotiate IOPOLL for controller {} namespace {} (nr_poll_queues={})",
                    lease.binding().nqn,
                    opened.namespace_path.display(),
                    geometry.poll_queues
                )));
            }
            self.ring = Some(ring);
            self.ring_polled = Some(lane_polled);
            if lane_polled {
                // The inline ring is the polled one. A kernel or namespace
                // that refuses polled I/O fails here: name the controller and
                // the option, and never fall back to the interrupt ring.
                let poll_queues = geometry.poll_queues;
                let inline = match LiveIo::new_shared(
                    namespace.block_size,
                    config.max_inflight_requests,
                    config.max_inflight_bytes,
                    true,
                ) {
                    Ok(inline) => inline,
                    Err(error) => {
                        self.ring = None;
                        self.ring_polled = None;
                        return Err(failed(format!(
                            "polled inline ring refused for controller {} namespace {} \
                             (nr_poll_queues={poll_queues}): {error}",
                            lease.binding().nqn,
                            opened.namespace_path.display()
                        )));
                    }
                };
                self.inline_ring = Some(inline);
            }
        }
        if attach {
            let slot_index = (target.nsid - 1) as usize;
            let key = scope
                .slot_identity(slot_index)
                .map(|(generation, file)| (authority_epoch, scope.partition, generation, file))
                .ok_or_else(|| failed("live namespace slot mapping missing"))?;
            let mut ring_slot = None;
            if let Some(ring) = &mut self.ring {
                let slot = ring.attach(namespace.clone()).map_err(failed)?;
                let inline_slot = if let Some(inline) = &mut self.inline_ring {
                    match inline.attach(namespace.clone()) {
                        Ok(inline_slot) => Some(inline_slot),
                        Err(error) => {
                            ring.detach(slot);
                            return Err(failed(error));
                        }
                    }
                } else {
                    None
                };
                if let Some(inline_slot) = inline_slot
                    && inline_slot != slot
                {
                    ring.detach(slot);
                    if let Some(inline) = &mut self.inline_ring {
                        inline.detach(inline_slot);
                    }
                    return Err(failed("inline queue slot differs"));
                }
                ring_slot = Some(slot);
            }
            let lease = lease.clone();
            self.files.insert(
                (id, slot_index),
                Arc::new(FileSlot::new(namespace, key, Some(lease))),
            );
            if let Some(slot) = ring_slot {
                scope.slots[slot_index] = Some(slot);
            }
        }
        Ok(Grant {
            id,
            scope,
            authority: authority_epoch,
            session: client.read_session(),
            active: 0,
            inline_ops: 0,
            ring_epoch: self.ring_epoch,
            last_used: 0,
            broken: false,
            retirement: None,
            lost: false,
            #[cfg(test)]
            controller_lost: None,
            lease: Some(lease),
        })
    }

    /// Selects the pending members of one subsystem grant that fit its free
    /// credit and submits them as one flight. Members of different WAL files
    /// of the grant share one read plan and one `io_uring_enter`.
    fn submit_group(
        &mut self,
        client: &Client,
        state: &mut InFlightRequest,
        token: LiveReadToken,
        index: usize,
        io_timeout: Duration,
    ) -> Result<Group, TcpError> {
        #[cfg(test)]
        if self.fail_next_read_submission {
            self.fail_next_read_submission = false;
            return Err(TcpError::with_kind(
                std::io::ErrorKind::TimedOut,
                "forced submission-time read timeout",
            ));
        }
        self.clock += 1;
        self.grants[index].last_used = self.clock;
        let grant_id = self.grants[index].id;
        let (free_slots, free_bytes) = self.ring.as_ref().map_or((0, 0), LiveIo::credit);
        if free_slots == 0 {
            return Ok(Group::Blocked);
        }
        let (slot_capacity, byte_capacity) = self.ring.as_ref().map_or((0, 0), LiveIo::capacity);
        let mut selected = SmallVec::<[usize; 1]>::new();
        let mut ranges = SmallVec::<[(usize, u64, usize); 1]>::new();
        {
            let _validation =
                LiveReadTiming::start(&client.live_counters, LiveTimingStage::Validation);
            let scope = &self.grants[index].scope;
            for position in state.first_pending..state.members.len() {
                if state.members[position].slot != Slot::Pending {
                    continue;
                }
                let Some((grant_index, slot_index)) = self.resolve_member(state, position) else {
                    continue;
                };
                if grant_index != index {
                    continue;
                }
                let member = &state.positions[position];
                let slot = scope
                    .slots
                    .get(slot_index)
                    .copied()
                    .flatten()
                    .ok_or_else(|| TcpError::new("live member namespace is not attached"))?;
                let (offset, len) = member_range(scope, member)?;
                if selected.len() == 32 {
                    break;
                }
                selected.push(position);
                ranges.push((slot.0 as usize + 1, offset, len));
            }
        }
        if selected.is_empty() {
            return Ok(Group::Blocked);
        }
        // Usually the full group fits and needs one plan. Under pressure,
        // shorten at most 32 times. Do not binary-search: a later bridging
        // range can reduce the SQE count of an earlier prefix.
        let mut planned = None;
        let ring = self
            .ring
            .as_ref()
            .ok_or_else(|| TcpError::new("shared lane ring unavailable"))?;
        for _ in 0..ranges.len() {
            let plan = ring
                .plan_read_request_files(&ranges)
                .map_err(TcpError::component)?;
            if plan.slots() <= free_slots && plan.bytes() <= free_bytes {
                planned = Some(plan);
                break;
            }
            ranges.pop();
            selected.pop();
        }
        let Some(plan) = planned else {
            if free_slots == slot_capacity && free_bytes == byte_capacity {
                return Err(TcpError::new("live record exceeds queue capacity"));
            }
            return Ok(Group::Blocked);
        };
        // The flight deadline never outlives the caller's absolute deadline:
        // a retry or a first submission can only consume what is left.
        let remaining = state.remaining(Instant::now());
        if remaining.is_zero() {
            return Err(TcpError::with_kind(
                std::io::ErrorKind::TimedOut,
                "live read deadline expired before submission",
            ));
        }
        let flight = self.next_flight;
        let deadline = Instant::now() + io_timeout.min(remaining);
        let defer = self.defer_submissions;
        let submitted = self
            .ring
            .as_mut()
            .ok_or_else(|| TcpError::new("shared lane ring unavailable"))?
            .submit_planned_reads_traced_or_deferred(
                flight,
                plan,
                deadline,
                state.trace.as_ref(),
                defer,
            );
        // `submit_reads_*` reports only a request that never reached the ring
        // (closed queue, spent deadline, no credit) or a full ring. A submit
        // syscall failure is discarded there; `mark_submission_error` records it
        // on the request without a raw errno, so no path can classify it as a
        // controller loss. Such a failure stays fatal.
        match submitted.map_err(live_error)? {
            LiveSubmitOutcome::Submitted => {}
            LiveSubmitOutcome::Full => return Ok(Group::Blocked),
        }
        self.next_flight += 1;
        self.grants[index].active += 1;
        self.fold_stats(client.live_counters.as_deref());
        for &position in &selected {
            state.members[position].slot = Slot::InFlight;
        }
        state.pending -= selected.len();
        while state.first_pending < state.members.len()
            && state.members[state.first_pending].slot != Slot::Pending
        {
            state.first_pending += 1;
        }
        if state.flights == 0 {
            self.active_requests += 1;
        }
        state.flights += 1;
        state.submitted_at.get_or_insert_with(Instant::now);
        state.io_deadline = Some(deadline);
        self.flights.insert(
            flight,
            Flight {
                token,
                grant: grant_id,
                positions: selected,
            },
        );
        if let Some(counters) = &client.live_counters {
            let operations = self.ring.as_ref().map_or(0, ring_outstanding)
                + self.inline_ring.as_ref().map_or(0, ring_outstanding);
            counters.record_lane_inflight(self.active_requests as u64, operations as u64);
        }
        Ok(Group::Submitted)
    }

    /// Cancels the outstanding flights of `token`. Each still returns its CQE
    /// through `poll`; cancellation never frees a buffer early.
    fn cancel_flights(&mut self, token: LiveReadToken) {
        let flights: SmallVec<[u64; 4]> = self
            .flights
            .iter()
            .filter(|(_, entry)| entry.token == token)
            .map(|(&flight, _)| flight)
            .collect();
        if let Some(ring) = &mut self.ring {
            for flight in flights {
                ring.cancel(flight);
            }
        }
    }

    /// Books the end of one flight of `token`; `None` if the request is gone.
    fn release_flight(&mut self, token: LiveReadToken) -> Option<&mut InFlightRequest> {
        let state = self.requests.get_mut(&token)?;
        state.flights -= 1;
        if state.flights == 0 {
            self.active_requests -= 1;
            state.io_deadline = None;
        }
        Some(state)
    }

    /// Deadline of the latest flight `token` has outstanding; `None` while
    /// none is outstanding or the request is gone.
    pub(crate) fn io_deadline(&self, token: LiveReadToken) -> Option<Instant> {
        self.requests.get(&token)?.io_deadline
    }

    fn complete_flight(
        &mut self,
        client: &mut Client,
        completion: LiveCompletion,
    ) -> Result<(), TcpError> {
        let Some(flight) = self.flights.remove(&completion.id) else {
            return Err(TcpError::new("unexpected live read completion"));
        };
        if let Some(index) = self
            .grants
            .iter()
            .position(|grant| grant.id == flight.grant)
        {
            self.grants[index].active = self.grants[index].active.saturating_sub(1);
            if self.grant_idle(index) && self.grants[index].retirement.is_some() {
                self.detach_pending_retirement(index);
            }
        }
        if self.release_flight(flight.token).is_none() {
            return Err(TcpError::new("live read completion without a request"));
        }
        let mut cancel = false;
        let mut io_failed = false;
        let Some(state) = self.requests.get_mut(&flight.token) else {
            return Err(TcpError::new("live read completion without a request"));
        };
        state.last_cqe = Some(completion.completed_at);
        match completion.result {
            Ok(LiveIoResult::Reads(records)) => {
                if state.error.is_none()
                    && let Err(error) = Self::deliver_members(state, &flight.positions, records)
                {
                    state.fail(error);
                    cancel = true;
                }
            }
            Ok(LiveIoResult::Written | LiveIoResult::Flushed) => {
                state.fail(TcpError::new("unexpected live write completion"));
                cancel = true;
            }
            Err(error) => {
                // A lost controller resumes an idempotent read: the members
                // return to pending, the dead lease is evicted and the next
                // admission reconnects. Every other class (EIO from a live
                // controller, EREMOTEIO, a broken ring) stays fatal.
                if self.requeue_lost_controller_read(client, &flight, &error)? {
                    return Ok(());
                }
                let Some(state) = self.requests.get_mut(&flight.token) else {
                    return Err(TcpError::new("live read completion without a request"));
                };
                io_failed = matches!(
                    error,
                    crate::distributed::nvmeof::live_io::LiveIoError::Io(_)
                );
                cancel = state.error.is_none();
                // Keep the deadline class: the caller and the counters must
                // tell a transient timeout from a broken ring.
                state.fail(live_error(error));
            }
        }
        if cancel {
            self.cancel_flights(flight.token);
        }
        if io_failed
            && let Some(grant) = self
                .grants
                .iter_mut()
                .find(|grant| grant.id == flight.grant)
        {
            // Other CQEs can already be in this poll's completion list. Keep
            // their flight records until that list and the ring are drained.
            grant.broken = true;
            self.failed_subsystems
                .insert((grant.scope.generation, grant.scope.subsystem));
        }
        Ok(())
    }

    /// Requeue a read whose grant's controller was verifiably deleted.
    ///
    /// The resumable classes are the short namespace read, `EIO`/`EBADF` and
    /// the typed `ControllerLost`, and only with the error-path probe's verdict
    /// that the pinned controller is gone: the same predicate the recovery page
    /// read uses. Returns `true` when the failure was handled here: the failed
    /// members are pending again, the dead lease was evicted and the broken
    /// grant will not poison `failed_subsystems`, so the next admission connects
    /// a new controller. Returns `false` for every other class (a media verdict
    /// on a live controller, an owner verdict, a broken ring), which keeps
    /// today's fatal verdict. A request that already spent its one reconnect,
    /// or whose absolute deadline passed, fails with a transient kind so the
    /// caller can retry the idempotent read instead of losing the authority.
    fn requeue_lost_controller_read(
        &mut self,
        client: &mut Client,
        flight: &Flight,
        error: &LiveIoError,
    ) -> Result<bool, TcpError> {
        let LiveIoError::Io(error) = error else {
            return Ok(false);
        };
        let Some(state) = self.requests.get(&flight.token) else {
            return Ok(false);
        };
        let deadline = state.deadline;
        let Some(grant) = self.grants.iter().find(|grant| grant.id == flight.grant) else {
            return Ok(false);
        };
        // The resumable loss classes: a short namespace read, `EIO`/`EBADF`,
        // or the typed cause, each only with the error-path probe's verdict
        // that the pinned controller is gone. A live controller keeps every
        // one of them fatal; an owner verdict never matches.
        if !read_controller_lost(error, deadline, || grant_controller_lost(grant)) {
            return Ok(false);
        }
        let Some(lease) = grant.lease.as_ref() else {
            return Ok(false);
        };
        // A flight that fails after this grant was already marked lost belongs
        // to the same loss: the first pass spent the one reconnect, so this one
        // requeues without spending another or evicting again.
        let already_lost = grant.lost;
        // One String and no Arc clone: only the lost-controller error path.
        let nqn = lease.binding().nqn.clone();
        let Some(state) = self.requests.get(&flight.token) else {
            return Ok(false);
        };
        let deadline = state.deadline;
        let retry = state.error.is_none()
            && (already_lost
                || (state.controller_losses < MAX_READ_CONTROLLER_LOSSES
                    && Instant::now() < deadline));
        if !retry {
            if let Some(state) = self.requests.get_mut(&flight.token) {
                state.fail(TcpError::with_kind(
                    std::io::ErrorKind::ConnectionAborted,
                    "live read lost its controller again within one request",
                ));
            }
            return Ok(true);
        }
        if !already_lost {
            // Retire the dead controller before the retry, so the next
            // admission connects a new one instead of the dead lease. The
            // teardown gets its own connect window, not the read's budget.
            let Some(pool) = client.live_pool.as_ref() else {
                return Ok(false);
            };
            let teardown = super::controller_teardown_deadline(
                client
                    .live_config
                    .as_ref()
                    .map_or(0, |config| config.connect_timeout_ms),
            );
            if let Err(error) = pool.evict_lost(&nqn, teardown) {
                if let Some(state) = self.requests.get_mut(&flight.token) {
                    state.fail(TcpError::with_kind(
                        std::io::ErrorKind::ConnectionAborted,
                        format!("live read cannot evict the lost controller: {error}"),
                    ));
                }
                return Ok(true);
            }
        }
        let Some(state) = self.requests.get_mut(&flight.token) else {
            return Ok(false);
        };
        if !already_lost {
            state.controller_losses += 1;
            if let Some(counters) = &client.live_counters {
                counters.record_read_controller_resume();
            }
        }
        if let Some(trace) = &state.trace {
            trace.event("live_member_requeued_lost_controller");
        }
        for &position in &flight.positions {
            state.members[position].slot = Slot::Pending;
        }
        state.pending += flight.positions.len();
        if let Some(first) = flight.positions.iter().min() {
            state.first_pending = state.first_pending.min(*first);
        }
        // Every grant of that subsystem shares the pooled lease, so all of them
        // are dead: mark them lost (never a subsystem failure) so no admission
        // reuses one while the reconnect runs.
        let dead = Arc::clone(lease);
        for grant in &mut self.grants {
            if grant
                .lease
                .as_ref()
                .is_some_and(|other| Arc::ptr_eq(other, &dead))
            {
                grant.broken = true;
                grant.lost = true;
            }
        }
        Ok(true)
    }

    /// Hand the member frames of one harvested flight to their request slots.
    ///
    /// No keyspace, key or descriptor is available here by design: the lane
    /// transfers exactly the bytes the position names, and the caller verifies
    /// the position's CRC and decodes the native entry.
    fn deliver_members(
        state: &mut InFlightRequest,
        slots: &[usize],
        records: Vec<minibytes::Bytes>,
    ) -> Result<(), TcpError> {
        if records.len() != slots.len() {
            return Err(TcpError::new("live read count mismatch"));
        }
        for (&position, bytes) in slots.iter().zip(records) {
            state.output[position] = Some(bytes);
            state.members[position].slot = Slot::Done;
        }
        if let Some(trace) = &state.trace {
            trace.event("live_members_delivered");
        }
        Ok(())
    }

    /// A ring error on the shared lane ring: drain and drop the ring, stop
    /// every grant that used it, and fail every lane flight still waiting on
    /// it. A later request opens a fresh shared ring.
    fn fail_ring(&mut self, client: &Client, error: &impl std::fmt::Display) {
        let message = error.to_string();
        self.fold_stats(client.live_counters.as_deref());
        let drained = self.shutdown_rings();
        for id in drained {
            self.release_inline_pending(id);
        }
        self.clear_inline_pending();
        for grant in &mut self.grants {
            grant.broken = true;
            grant.inline_ops = 0;
        }
        self.inline_grants.clear();
        let failed: Vec<u64> = self.flights.keys().copied().collect();
        for flight in failed {
            let Some(entry) = self.flights.remove(&flight) else {
                continue;
            };
            if let Some(index) = self.grants.iter().position(|grant| grant.id == entry.grant) {
                self.grants[index].active = self.grants[index].active.saturating_sub(1);
                if self.grant_idle(index) && self.grants[index].retirement.is_some() {
                    self.detach_pending_retirement(index);
                }
            }
            if let Some(state) = self.release_flight(entry.token) {
                state.fail(TcpError::new(message.clone()));
            }
        }
        // A grant with only inline operations has no flight in `failed`; it
        // became idle when `inline_ops` and `inline_grants` were cleared.
        for index in 0..self.grants.len() {
            if self.grant_idle(index) && self.grants[index].retirement.is_some() {
                self.detach_pending_retirement(index);
            }
        }
    }

    /// A namespace setup error for one grant: stop using that grant for new
    /// submissions and cancel the flights it owns on the shared ring, without
    /// disturbing other grants' namespaces or operations.
    fn fail_grant(&mut self, _client: &Client, index: usize, _error: &impl std::fmt::Display) {
        let grant = &mut self.grants[index];
        grant.broken = true;
        let key = (grant.scope.generation, grant.scope.subsystem);
        let id = grant.id;
        self.failed_subsystems.insert(key);
        let failed: Vec<u64> = self
            .flights
            .iter()
            .filter(|(_, flight)| flight.grant == id)
            .map(|(&flight, _)| flight)
            .collect();
        if failed.is_empty() {
            return;
        }
        if let Some(ring) = &mut self.ring {
            for flight in failed {
                ring.cancel(flight);
            }
        }
    }

    /// Retires drained broken grants so the next request resolves a fresh one.
    /// A failed pin release stays in `unreleased` for the next attempt.
    fn retire_broken(&mut self, client: &mut Client) {
        for index in (0..self.grants.len()).rev() {
            let grant = &self.grants[index];
            if grant.broken && grant.outstanding() == 0 {
                let _ = self.retire(client, index);
            }
        }
    }

    fn finish(client: &Client, token: LiveReadToken, state: InFlightRequest) -> LiveReadDone {
        let now = Instant::now();
        let counters = client.live_counters.as_deref();
        if let Some(counters) = counters {
            let ns = |d: Duration| d.as_nanos().min(u128::from(u64::MAX)) as u64;
            if let Some(started) = state.submitted_at {
                counters.record_timing(
                    LiveTimingStage::ReadIo,
                    ns(now.saturating_duration_since(started)),
                    1,
                );
            }
            if let Some(cqe) = state.last_cqe {
                counters.record_timing(
                    LiveTimingStage::Delivery,
                    ns(now.saturating_duration_since(cqe)),
                    1,
                );
            }
        }
        let result = match state.error {
            Some(error) => Err(error),
            None => state
                .output
                .into_iter()
                .map(|value| value.ok_or_else(|| TcpError::new("missing live read result")))
                .collect(),
        };
        if result.is_err()
            && let Some(counters) = counters
        {
            counters.record_error();
        }
        LiveReadDone {
            token,
            result,
            retries: state.retries,
            open_controller_loss: state.open_controller_loss,
        }
    }
}

impl Client {
    pub(crate) fn read_lane_pin_counters(&self) -> Option<Arc<LiveNvmeCounters>> {
        self.live_counters.clone()
    }
    #[cfg(test)]
    /// Blocking read of `positions` through `cache`. For callers that own a
    /// lane exclusively and keep one request at a time; lane workers use the
    /// multi-flight calls of [`LiveReadCache`] instead.
    pub(crate) fn live_read_records(
        &mut self,
        cache: &mut LiveReadCache,
        epoch: u64,
        positions: &[PhysicalValueAddress],
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Vec<Bytes>, TcpError> {
        let request = LiveReadRequest {
            positions: positions.to_vec(),
            deadline,
            trace: trace.cloned(),
        };
        let token = match cache.submit(self, epoch, request) {
            Ok(token) => token,
            Err(LiveReadSubmitError::Full(_)) => {
                return Err(TcpError::new("live read lane is full"));
            }
        };
        let give_up = deadline + DRAIN_BOUND;
        let mut done = Vec::new();
        while Instant::now() < give_up {
            cache.poll(self, epoch, &mut done)?;
            if let Some(position) = done.iter().position(|d| d.token == token) {
                return done.swap_remove(position).result;
            }
            cache.wait(Duration::from_millis(100))?;
        }
        Err(TcpError::new("live read did not finish"))
    }
}

mod connect;
mod inline;
mod pins;
pub(crate) use inline::{
    InlineBeginError, InlineFlight, InlineHandle, InlineProgressError, InlineReapRole,
};
pub(crate) use pins::{OWNER_PIN_CAPACITY, OwnerPins, PinAcquire, PinKey, PinLease, PinLocation};

#[cfg(test)]
pub(crate) mod tests;
