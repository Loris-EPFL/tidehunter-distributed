//! Bounded coordinator-owned reads use one actor per owner endpoint. Each lane
//! has one progress owner at a time: its actor or an idle caller. Owner-local
//! progress follows eRPC's per-core ownership principle, not its wire protocol.
//! Position-keyed fill sharing adapts native DecompressCache::FillCell and
//! CacheLib's fill-context waiters, not its mutable-key tombstone protocol:
//! <https://github.com/facebook/CacheLib/blob/a24370092f0bd6fa7145b2f01c3e50e63edd6a6e/cachelib/allocator/nvmcache/NvmCache.h#L767-L848>.
//! Fixed weak slots and a position index are reserved from the pending byte
//! allowance. Every caller owns bounded result/slot credits; only new storage
//! work owns a request credit. A flight coalesces callers that want the same
//! immutable position; no index pin, cut or reference descriptor crosses it.
use super::*;
use crate::distributed::nvmeof::live_metrics::LiveNvmeCounters;
use crate::distributed::tcp::live_read::{
    ControlTurn, InlineFlight, InlineHandle, InlineProgressError, LiveReadCache,
};
use crate::distributed::types::PhysicalValueAddress;
use crate::lock_metrics::{self, LockClass};
use arc_swap::ArcSwapWeak;
use smallvec::SmallVec;
use std::hash::BuildHasher;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{OnceLock, Weak};
/// One member of a batch: its result slot, its immutable position and its plan.
struct PlannedMember {
    slot: usize,
    position: PhysicalValueAddress,
    plan: MemberPlan,
}
mod admission;
mod direct;
// `Credit` is held by flights, requests and batches alike; `Admission` owns
// the one global budget.
use self::admission::Admission;
use self::admission::Credit;
use self::admission::ReserveRefusal;
mod live_inline;
mod live_lane;
mod read_trace;
use tidehunter_sync_core::slots::{FingerprintTable, PROBES, SlotCredit};

/// One member's admission facts, computed once per request or batch: pending
/// bytes to charge.
#[derive(Clone, Copy)]
struct MemberPlan {
    charge: usize,
}
/// Plans made once for one request or batch.
#[derive(Clone, Copy)]
struct PlannedMembers<'a> {
    members: &'a [MemberPlan],
}
use read_trace::ReadTrace;
pub use read_trace::ReadTraceSnapshot;
pub(crate) use read_trace::{ReadTraceCallGuard, ReadTraceChild};

/// A claimed flight slot that is released on every refusal path until the
/// published [`ReadFlight`] takes ownership of it.
struct FlightSlotClaim<'a> {
    state: &'a State,
    node: usize,
    slot: usize,
    published: bool,
}

impl<'a> FlightSlotClaim<'a> {
    fn new(state: &'a State, node: usize, slot: usize) -> Self {
        Self {
            state,
            node,
            slot,
            published: false,
        }
    }

    /// The flight now owns the slot; its `Drop` releases it.
    fn publish(&mut self) {
        self.published = true;
    }
}

impl Drop for FlightSlotClaim<'_> {
    fn drop(&mut self) {
        if !self.published {
            self.state.release_flight_slot(self.node, self.slot);
        }
    }
}

/// One owner's flight slots and their position-fingerprint index.
///
/// Design order: lock-free at a proven hot spot. The read path never blocks
/// here:
///
/// * **credit** is a free-slot bitmap, claimed by a bounded compare-and-swap
///   loop with a rotating word hint and released exactly once by
///   [`ReadFlight::drop`], when the last strong owner goes away. A claim skips
///   a slot whose [`FlightSignal`] has not retired, so a slot is never reused
///   under a waiter.
/// * **coalescing** is a slot-keyed fingerprint table. `keys[slot]` is the
///   hash of the flight's first position (0 = no key); `flights[slot]` is a
///   weak reference read only after the key matched. A lookup probes a bounded
///   window, upgrades the weak and compares the exact position, so a reused
///   slot whose new key collides is rejected by the position compare.
///
/// Stale entries need no sweep: [`ReadFlight::drop`] clears the weak, then the
/// key, then the credit bit, so a claim that observes the free bit is ordered
/// after both clears. No mutex remains in the registry.
struct FlightRegistry {
    base: usize,
    /// Free-slot credit; see [`SlotCredit`].
    credit: SlotCredit,
    /// Slot-keyed position fingerprints; see [`FingerprintTable`].
    index: FingerprintTable,
    /// Slot-keyed weak flight, read only after the slot's key matched.
    flights: Box<[ArcSwapWeak<ReadFlight>]>,
    hasher: PositionHashBuilder,
    /// Test-only: members deduplicated by the pre-insert scan or hash map, so
    /// a test can prove which side of the threshold ran.
    #[cfg(test)]
    indexed_coalesced: AtomicU64,
    /// Lookups whose probe window held no matching position.
    probe_misses: AtomicU64,
    /// Lookups that joined an existing flight.
    coalesced: AtomicU64,
}

/// Builder of the deterministic position hash.
///
/// The index keys are engine-derived positions, never caller text, so a
/// random seed buys no collision resistance: `RandomState` costs one OS
/// entropy source per owner at open and SipHash on every member of the
/// admission path. The builder is stateless, so every registry hashes the same
/// position to the same probe window.
#[derive(Clone, Copy, Default)]
pub(crate) struct PositionHashBuilder;

/// Deterministic multiplicative hash of a position and its owner.
///
/// Each written word is rotate-xor-multiplied into the state: the rotation
/// moves the low bits of a small field (an operation index, a node) into the
/// high bits that the window keeps, and the Fibonacci multiply spreads
/// the rest. One multiply per field, no table and no seed.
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
        // The window start keeps the low bits, and a multiply leaves them
        // weakly mixed: fold the well-mixed high half down before the index
        // takes them. One shift and one exclusive-or.
        self.0 ^ (self.0 >> 32)
    }

    /// Byte fallback for a key this index never uses. It stays deterministic
    /// and consistent with the word writes.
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

#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl FlightRegistry {
    /// Per-slot bytes outside [`ReadService::FLIGHT_SLOT_BYTES`]: the key, the
    /// weak slot and the credit bit.
    const SLOT_BYTES: usize =
        std::mem::size_of::<AtomicU64>() + std::mem::size_of::<ArcSwapWeak<ReadFlight>>() + 1;

    /// Members at or below which duplicate coalescing scans the distinct
    /// prefix. The scan is cheaper than a hash map for a short request, and a
    /// request holds at most [`MAX_REQUEST_MEMBERS`].
    const SMALL_REQUEST_MEMBERS: usize = 32;

    fn new(base: usize, slots: usize) -> Self {
        let slots = slots.max(1);
        Self {
            base,
            credit: SlotCredit::new(slots),
            index: FingerprintTable::new(slots),
            flights: (0..slots).map(|_| ArcSwapWeak::new(Weak::new())).collect(),
            hasher: PositionHashBuilder,
            #[cfg(test)]
            indexed_coalesced: AtomicU64::new(0),
            probe_misses: AtomicU64::new(0),
            coalesced: AtomicU64::new(0),
        }
    }

    /// Turn a global slot index into this owner's local index.
    fn local(&self, slot: usize) -> Option<usize> {
        slot.checked_sub(self.base)
            .filter(|local| *local < self.credit.slots())
    }

    /// Nonzero fingerprint of `(node, position)`; zero is the table's "no key".
    fn fingerprint(&self, node: usize, position: &PhysicalValueAddress) -> u64 {
        let hash = self.hasher.hash_one((node, position));
        if hash == 0 { 1 } else { hash }
    }

    fn claim_slot(
        &self,
        node: usize,
        position: &PhysicalValueAddress,
        ready: &[FlightSignal],
    ) -> Option<usize> {
        // Keep the exported lock counters meaningful: one acquisition is one
        // claim attempt, `contended` is a failed compare-and-swap round, and
        // `wait_ns` is the claim duration (there is no park).
        let started = std::time::Instant::now();
        lock_metrics::acquisition(LockClass::ReadFlights);
        let fingerprint = self.fingerprint(node, position);
        let slot_count = self.credit.slots();
        let start = self.index.window_start(fingerprint);
        let preferred =
            (0..PROBES.min(slot_count)).map(move |offset| (start + offset) % slot_count);
        let outcome = self
            .credit
            .claim(preferred, |local| ready[self.base + local].is_ready());
        if outcome.contended {
            lock_metrics::contended(LockClass::ReadFlights);
            lock_metrics::waited(LockClass::ReadFlights, started.elapsed());
        }
        outcome.slot.map(|local| self.base + local)
    }

    /// Release one claimed slot. A published flight reaches this through
    /// [`ReadFlight::drop`]; an admission refusal calls it directly.
    fn release(&self, slot: usize) {
        let Some(local) = self.local(slot) else {
            return;
        };
        // Publish both index clears before the credit bit that a claimant
        // acquires.
        self.flights[local].store(Weak::new());
        self.index.clear(local);
        self.credit.release(local);
    }

    /// Find a live flight covering `position`; `lane_only` skips inline
    /// flights a lane retry cannot answer. Returns the flight and the member
    /// index of `position` inside it.
    fn find(
        &self,
        node: usize,
        position: &PhysicalValueAddress,
        lane_only: bool,
    ) -> Option<(Arc<ReadFlight>, usize)> {
        let fingerprint = self.fingerprint(node, position);
        // The core publishes a key with Release only after the slot's weak
        // flight; this Acquire read therefore upgrades a live pointer or a
        // dead one, which the position compare rejects.
        let outcome = self.index.find(fingerprint, |local| {
            let flight = self.flights[local].load().upgrade()?;
            if flight.node != node || (lane_only && flight.inline.load(Ordering::Acquire)) {
                return None;
            }
            let member = flight
                .positions
                .iter()
                .position(|known| known == position)?;
            Some((flight, member))
        });
        if outcome.value.is_some() {
            // Relaxed: cumulative coverage evidence, no data published.
            self.coalesced.fetch_add(1, Ordering::Relaxed);
        }
        // Relaxed: cumulative coverage evidence, no data published.
        self.probe_misses
            .fetch_add(outcome.misses, Ordering::Relaxed);
        outcome.value
    }

    /// Index a new flight by the fingerprint of its first position when its
    /// slot lies in that fingerprint's probe window.
    fn insert(&self, flight: &Arc<ReadFlight>) {
        let Some(local) = self.local(flight.slot) else {
            return;
        };
        let Some(position) = flight.positions.first() else {
            return;
        };
        let fingerprint = self.fingerprint(flight.node, position);
        if !self.index.in_window(fingerprint, local) {
            return;
        }
        // Publish the weak before the key: a reader that observes the key with
        // Acquire is ordered after this store.
        self.flights[local].store(Arc::downgrade(flight));
        self.index.publish(local, fingerprint);
    }

    /// Test-only: one member deduplicated by the pre-insert scan or hash map.
    #[cfg(test)]
    fn note_deduped_member(&self) {
        // Relaxed: test-visible counter.
        self.indexed_coalesced.fetch_add(1, Ordering::Relaxed);
    }

    /// Test-only: the deduplicated-member count the old hash index exposed.
    #[cfg(test)]
    fn indexed_coalesced(&self) -> u64 {
        // Relaxed: test-visible counter.
        self.indexed_coalesced.load(Ordering::Relaxed)
    }

    /// Fingerprint lookups that probed their window without a match.
    pub(super) fn probe_misses(&self) -> u64 {
        // Relaxed: cumulative coverage evidence, no data published.
        self.probe_misses.load(Ordering::Relaxed)
    }

    /// Fingerprint lookups that joined an existing flight.
    pub(super) fn coalesced(&self) -> u64 {
        // Relaxed: cumulative coverage evidence, no data published.
        self.coalesced.load(Ordering::Relaxed)
    }
}

/// Most members one owner request may carry. A page is split into waves of at
/// most this many members.
const MAX_REQUEST_MEMBERS: usize = 256;

const BACKPRESSURE: &str = "remote read admission is full";
/// Lane work refused because a peer's inline flight holds the lane. Distinct
/// from [`BACKPRESSURE`] because the wait that clears it is the lane's own
/// inline-retirement signal, not the admission generation: an inline flight
/// retires (and releases the lane) before its credit is dropped, and the
/// generation moves only with the credit.
const LANE_INLINE: &str = "remote read lane is serving an inline flight";
const BYTE_BUDGET: &str = "request exceeds pending read byte budget";
const MIN_MEMBER_BYTES: usize = 3 * 256
    + 3 * std::mem::size_of::<PhysicalValueAddress>()
    + 64
    + 3 * (std::mem::size_of::<(PhysicalValueAddress, usize)>() + 1)
    + 4 * (std::mem::size_of::<Weak<BatchSignal>>() + std::mem::size_of::<usize>())
    + std::mem::size_of::<BatchSignal>()
    + 2 * std::mem::size_of::<usize>();

fn member_charge(position: &PhysicalValueAddress) -> Result<usize, LocalDbError> {
    let wire = (position.len as usize)
        .checked_add(256)
        .filter(|n| *n <= super::super::tcp::HARD_FRAME_LIMIT - 32)
        .ok_or_else(|| LocalDbError::new("member exceeds read frame bound"))?;
    // Three buckets per member cover HashMap's power-of-two growth and
    // control bytes even immediately after a resize.
    Ok(wire * 3
        + 3 * std::mem::size_of::<PhysicalValueAddress>()
        + 64
        + 3 * (std::mem::size_of::<(PhysicalValueAddress, usize)>() + 1)
        // Cover geometric growth and the minimum allocation of both vectors.
        + 4 * (std::mem::size_of::<Weak<BatchSignal>>() + std::mem::size_of::<usize>())
        // Every admitted batch has at least one member; this covers its Arc.
        + std::mem::size_of::<BatchSignal>() + 2 * std::mem::size_of::<usize>())
}

/// True when a member read failed because the owner no longer names its address.
///
/// Exactly one `NotFound` is recoverable by a re-resolve: it is the retired-file
/// symptom, and it must neither poison the read service nor be retried more than
/// once. Every other failure — corruption, poison, timeouts — is fatal or fails
/// fast with its own error. This is the single predicate for both decisions.
pub(crate) fn member_read_is_retired(error: &LocalDbError) -> bool {
    error.kind() == std::io::ErrorKind::NotFound
}

/// Whether a failed read poisons the authority. Only deadlines, the one
/// retryable retired-member error, inline handback and an allowed controller
/// loss are non-poisoning; every other refusal (including a fenced or stale
/// control authority) stops the read service.
pub(super) fn read_error_poisons(
    error: &LocalDbError,
    allow_controller_loss: bool,
    inline_handback: bool,
) -> bool {
    let kind = error.kind();
    if kind == std::io::ErrorKind::TimedOut || member_read_is_retired(error) {
        return false;
    }
    if inline_handback && kind == std::io::ErrorKind::ConnectionAborted {
        return false;
    }
    let controller_loss = matches!(
        kind,
        std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::ConnectionReset
    );
    !(allow_controller_loss && controller_loss)
}

/// Map a transport error to a database error **without losing its kind**.
///
/// The wire carries the owner's `io::ErrorKind` code, so a retired address
/// arrives as `NotFound` and a deadline as `TimedOut`. `LocalDbError::component`
/// would flatten both to `Other`, which the value path needs to tell apart: it
/// retries exactly one `NotFound` (the member's file is gone) and must fail fast
/// on everything else.
pub(crate) fn transport_error(error: crate::distributed::tcp::TcpError) -> LocalDbError {
    LocalDbError::with_kind(error.kind(), error.to_string())
}

pub(crate) fn admission_error(error: &LocalDbError) -> bool {
    matches!(error.message(), BACKPRESSURE | BYTE_BUDGET | LANE_INLINE)
}

/// True when lane work was refused only because a peer's inline flight holds
/// the lane. The lane publishes that flight's retirement on its own condition;
/// parking on the admission generation instead waits for the credit release,
/// which follows the retirement and can outlast the caller's read budget.
pub(crate) fn lane_inline_refusal(error: &LocalDbError) -> bool {
    error.message() == LANE_INLINE
}

struct ReadContext {
    trace: Option<ReadTraceChild>,
}

/// One completed owner read: the raw member frames in request order.
///
/// The lane returns exactly the bytes the owner's address names; the CRC and
/// native entry decode happen in the caller (`hybrid::read::ValueReader`), so a
/// lane never needs a keyspace, a key or a descriptor.
type ReadCompletion = Result<Vec<Bytes>, LocalDbError>;

/// A caller-bounded collection, submitted as the largest fitting shard groups.
/// Only its admitted requests own transport/result credits; completed member
/// frames move into the caller's collection before another wave is admitted.
pub(crate) struct ReadBatch {
    pub(crate) values: Vec<Option<Bytes>>,
    pub(crate) reads: VecDeque<(Vec<usize>, ReadRequest)>,
    groups: VecDeque<(usize, VecDeque<PlannedMember>)>,
    signal: Option<Arc<BatchSignal>>,
    /// Reused wave scratch: the positions and plans of the wave being
    /// admitted. A page of several waves then allocates them once, not once
    /// per wave.
    wave_positions: Vec<PhysicalValueAddress>,
    wave_plans: SmallVec<[MemberPlan; 32]>,
    /// One absolute deadline for every wave and admission retry of this call.
    deadline: Instant,
    /// The owner whose lane refused the last dispatch because an inline flight
    /// holds it. That refusal is not admission pressure: nothing it did
    /// publishes progress, so the wave waits on the lane's retirement instead.
    lane_inline_refused: Option<usize>,
    /// Owner waves this caller admitted and drives inline on the shared lane
    /// rings. Each has a corresponding `ReadRequest` in `reads`; driving
    /// harvests its CQEs and publishes its flight completion.
    inline_waves: Vec<InlineBatchWave>,
}

#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl ReadBatch {
    pub(crate) fn new(
        service: &ReadService,
        values: Vec<Option<Bytes>>,
        groups: Vec<Vec<(usize, PhysicalValueAddress)>>,
        deadline: Instant,
    ) -> Result<Self, LocalDbError> {
        // Plan every member once: dispatch and every admission retry reuse
        // these plans.
        let mut planned = VecDeque::with_capacity(groups.len());
        for (node, group) in groups.into_iter().enumerate() {
            if group.is_empty() {
                continue;
            }
            let mut members = VecDeque::with_capacity(group.len());
            for (slot, position) in group {
                let plan = service.plan_member(&position)?;
                // Reject an impossible member before issuing any of this batch's RPCs.
                if plan.charge > service.max_bytes().saturating_sub(512) {
                    return Err(LocalDbError::new(BYTE_BUDGET));
                }
                members.push_back(PlannedMember {
                    slot,
                    position,
                    plan,
                });
            }
            planned.push_back((node, members));
        }
        // A page with no member to fetch (all cache hits or all absent) costs
        // no owner read; only a page with work counts toward waves per page.
        if !planned.is_empty() {
            service
                .state
                .diagnostics
                .batch_pages
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(Self {
            values,
            reads: VecDeque::new(),
            signal: None,
            groups: planned,
            wave_positions: Vec::new(),
            wave_plans: SmallVec::new(),
            deadline,
            lane_inline_refused: None,
            inline_waves: Vec::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn has_unsubmitted(&self) -> bool {
        !self.groups.is_empty()
    }

    /// The one absolute deadline shared by every wave of this call.
    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Read the whole page on the caller's private ring. A wave above 256
    /// members or the pending byte budget splits at member boundaries under
    /// the same absolute deadline; duplicate positions inside a wave read
    /// once.
    pub(crate) fn read_direct(&mut self, service: &ReadService) -> Result<(), LocalDbError> {
        if self.groups.is_empty() {
            return Ok(());
        }
        let mut members = Vec::new();
        let mut slots = Vec::new();
        for (node, group) in self.groups.drain(..) {
            for member in group {
                members.push((node, member.position));
                slots.push(member.slot);
            }
        }
        let mut index = 0;
        while index < members.len() {
            let end = (index + MAX_REQUEST_MEMBERS).min(members.len());
            read_direct_wave(
                service,
                &members[index..end],
                &slots[index..end],
                self.deadline,
                &mut self.values,
            )?;
            index = end;
        }
        Ok(())
    }

    pub(crate) fn complete(&self) -> bool {
        self.groups.is_empty() && self.reads.is_empty() && self.inline_waves.is_empty()
    }

    /// True when every admitted request finished and only unadmitted work is
    /// left; the caller then parks on admission progress.
    pub(crate) fn is_idle(&self) -> bool {
        self.reads.is_empty()
    }

    /// The owner whose lane refused the last dispatch because an inline flight
    /// held it. The caller waits on that lane's retirement and retries the
    /// wave; parking on admission progress would wait for the flight's credit
    /// release, which follows the retirement and can outlast the page budget.
    pub(crate) fn take_lane_inline_refusal(&mut self) -> Option<usize> {
        self.lane_inline_refused.take()
    }

    pub(crate) fn dispatch(&mut self, service: &ReadService) -> Result<(), LocalDbError> {
        self.dispatch_traced(service, None, 0)
    }

    #[allow(
        clippy::expect_used,
        reason = "the loop bound proves the group deque is nonempty"
    )]
    fn dispatch_traced(
        &mut self,
        service: &ReadService,
        trace: Option<&ReadTraceCallGuard>,
        offset: usize,
    ) -> Result<(), LocalDbError> {
        let Self {
            groups,
            reads,
            signal,
            wave_positions,
            wave_plans,
            deadline,
            lane_inline_refused,
            inline_waves,
            ..
        } = self;
        // The flag describes the dispatch that is running now.
        *lane_inline_refused = None;
        let mut skipped = 0;
        while skipped < groups.len() {
            let (node, group) = groups.front_mut().expect("nonempty groups");
            // The owner's remaining share, or the whole global remainder when
            // it retains nothing. A snapshot only: `submit_until_planned`
            // reserves the real pair and may still refuse this wave.
            let available = service.available_wave_bytes(*node);
            let mut bytes = 512usize;
            let mut count = 0;
            for member in group.iter().take(MAX_REQUEST_MEMBERS) {
                let charge = member.plan.charge;
                if charge > available.saturating_sub(bytes) {
                    break;
                }
                bytes += charge;
                count += 1;
            }
            if count == 0 {
                groups.rotate_left(1);
                skipped += 1;
                continue;
            }
            // Other callers can reserve credits after the snapshot above.
            // Retain every source slot until this request is actually admitted.
            // The positions and plans reuse this batch's scratch: only the
            // slot list outlives the wave.
            let mut slots = Vec::with_capacity(count);
            wave_positions.clear();
            wave_plans.clear();
            for member in group.iter().take(count) {
                slots.push(member.slot);
                wave_positions.push(member.position);
                wave_plans.push(member.plan);
            }
            let child = trace.and_then(|trace| {
                trace.child(*node, slots.iter().map(|slot| slot + offset).collect())
            });
            if let Some((request, wave)) = try_submit_inline_batch(
                service,
                *node,
                wave_positions.as_slice(),
                wave_plans.as_slice(),
                child.clone(),
                *deadline,
            )? {
                let signal = signal.get_or_insert_with(|| Arc::new(BatchSignal::new()));
                let mut request = request;
                request.subscribe(signal);
                drop(group.drain(..count));
                skipped = 0;
                service
                    .state
                    .diagnostics
                    .batch_waves
                    .fetch_add(1, Ordering::Relaxed);
                reads.push_back((slots, request));
                inline_waves.push(wave);
                if group.is_empty() {
                    groups.pop_front();
                }
                continue;
            }
            let mut request = match service.submit_until_planned(
                *node,
                wave_positions.as_slice(),
                0,
                ReadContext {
                    trace: child.clone(),
                },
                Some(PlannedMembers {
                    members: wave_plans.as_slice(),
                }),
                *deadline,
            ) {
                Ok(request) => request,
                Err(error) if lane_inline_refusal(&error) => {
                    if let Some(trace) = &child {
                        trace.event("admission_lane_inline");
                    }
                    // Lane work is exclusive with the inline flight that held
                    // this lane. That flight publishes its retirement before
                    // its credit, so the wave waits on the lane, not on
                    // admission progress.
                    *lane_inline_refused = Some(*node);
                    groups.rotate_left(1);
                    skipped += 1;
                    continue;
                }
                Err(error) if admission_error(&error) => {
                    if let Some(trace) = &child {
                        trace.event("admission_backpressured");
                    }
                    groups.rotate_left(1);
                    skipped += 1;
                    continue;
                }
                Err(error) => {
                    if let Some(trace) = &child {
                        trace.event("admission_error");
                    }
                    return Err(error);
                }
            };
            let signal = signal.get_or_insert_with(|| Arc::new(BatchSignal::new()));
            request.subscribe(signal);
            drop(group.drain(..count));
            skipped = 0;
            // One admitted owner request is one wave of the page.
            service
                .state
                .diagnostics
                .batch_waves
                .fetch_add(1, Ordering::Relaxed);
            reads.push_back((slots, request));
            if group.is_empty() {
                groups.pop_front();
            }
        }
        Ok(())
    }

    fn drive_inline_waves(&mut self) {
        for wave in &mut self.inline_waves {
            wave.drive();
        }
        self.inline_waves.retain(InlineBatchWave::is_active);
    }

    #[allow(
        clippy::expect_used,
        reason = "an admitted batch owns its signal, and the ready loop picked an existing request"
    )]
    pub(crate) fn finish_one(&mut self) -> Result<(), LocalDbError> {
        let (state, timeout) = {
            let request = &self
                .reads
                .front()
                .ok_or_else(|| LocalDbError::new(BACKPRESSURE))?
                .1;
            (Arc::clone(&request.credit.state), request.timeout)
        };
        let signal = Arc::clone(self.signal.as_ref().expect("admitted batch has a signal"));
        // No lock: readiness is the `flight_ready` atomics. The Acquire load of
        // `progress` is the handshake with `BatchSignal::notify`; park/unpark
        // token semantics make a notify that lands between the check and the
        // park return from the park immediately (see `BatchSignal`).
        let ready = loop {
            self.drive_inline_waves();
            // Acquire: observe readiness stores published before a notify.
            let _progress = signal.progress.load(Ordering::Acquire);
            if let Some(index) = self.reads.iter().position(|(_, request)| {
                request
                    .parts
                    .iter()
                    .all(|(flight, _)| state.flight_ready[flight.slot].is_ready())
            }) {
                break index;
            }
            if state.failed.load(Ordering::Acquire) || state.stopped.load(Ordering::Acquire) {
                return Err(LocalDbError::new("read authority is poisoned or closed"));
            }
            // Time queued for a lane or device credit is load, not a failed read.
            let now = Instant::now();
            let io_deadline = self
                .reads
                .iter()
                .filter_map(|(_, request)| {
                    let deadline = request.io_deadline()?;
                    let node = request.parts.first()?.0.node;
                    Some((deadline, node))
                })
                .min_by_key(|(deadline, _)| *deadline);
            if let Some((deadline, node)) = io_deadline
                && now >= deadline
            {
                state.note_read_timeout(node);
                // Not a poison: the flight keeps its slot and buffer until its
                // terminal CQE, and no retry may start on that position.
                return Err(deadline_error("remote read I/O deadline expired"));
            }
            if now >= self.deadline {
                if let Some(node) = self
                    .reads
                    .front()
                    .and_then(|(_, request)| request.parts.first())
                    .map(|(flight, _)| flight.node)
                {
                    state.note_read_timeout(node);
                }
                return Err(deadline_error("remote read deadline expired"));
            }
            // Also recheck health and deadlines set by later submissions.
            let wake = io_deadline
                .map_or(now + timeout, |(deadline, _)| deadline.min(now + timeout))
                .min(self.deadline);
            let wait = wake.saturating_duration_since(Instant::now());
            if self.inline_waves.iter().any(InlineBatchWave::is_active) {
                // This caller is the progress owner of its inline waves: park
                // on their ring descriptors, never on a completion signal that
                // only this thread can publish.
                let mut fds = SmallVec::<[RawFd; 4]>::new();
                let mut waker = None;
                for wave in &self.inline_waves {
                    if let Some(fd) = wave.fd {
                        fds.push(fd);
                    }
                    waker = waker.or(wave.waker);
                }
                if fds.is_empty() {
                    std::thread::yield_now();
                } else {
                    let bounded = wait.min(Duration::from_millis(10));
                    let _ =
                        crate::distributed::tcp::live_read::inline_wait_fds(&fds, waker, bounded);
                }
                continue;
            }
            // Idempotent: the signal was created on this same thread.
            let _ = signal.waiter.set(std::thread::current());
            #[cfg(test)]
            signal.waiters.fetch_add(1, Ordering::Release);
            std::thread::park_timeout(wake.saturating_duration_since(Instant::now()));
            #[cfg(test)]
            signal.waiters.fetch_sub(1, Ordering::Release);
        };
        let (slots, request) = self.reads.remove(ready).expect("ready request exists");
        if self.reads.is_empty() {
            // The removed request still owns its subscription and credit until
            // finish returns; no idle batch retains an uncharged signal.
            self.signal = None;
        }
        let values = request.finish()?;
        if slots.len() != values.len() {
            return Err(LocalDbError::new("remote read count mismatch"));
        }
        for (slot, value) in slots.into_iter().zip(values) {
            self.values[slot] = Some(value);
        }
        Ok(())
    }
}

/// Read one direct wave, splitting in half when its admission charge exceeds
/// the pending byte budget. A single member that still exceeds the budget
/// returns the byte-budget error unchanged.
fn read_direct_wave(
    service: &ReadService,
    members: &[(usize, PhysicalValueAddress)],
    slots: &[usize],
    deadline: Instant,
    values: &mut [Option<Bytes>],
) -> Result<(), LocalDbError> {
    match service.read_members_before(members, deadline, None) {
        Ok(frames) => {
            if frames.len() != slots.len() {
                return Err(LocalDbError::new("remote read count mismatch"));
            }
            for (slot, frame) in slots.iter().zip(frames) {
                let cell = values
                    .get_mut(*slot)
                    .ok_or_else(|| LocalDbError::new("remote read result slot out of range"))?;
                *cell = Some(frame);
            }
            Ok(())
        }
        Err(error) if error.message() == BYTE_BUDGET && members.len() > 1 => {
            // Members arrive grouped by owner. Split at the first owner
            // boundary so each owner's batch stays one submission; only a
            // single-owner wave splits by position.
            let split = members
                .iter()
                .position(|(node, _)| *node != members[0].0)
                .filter(|split| *split > 0 && *split < members.len())
                .unwrap_or(members.len() / 2);
            read_direct_wave(
                service,
                &members[..split],
                &slots[..split],
                deadline,
                values,
            )?;
            read_direct_wave(
                service,
                &members[split..],
                &slots[split..],
                deadline,
                values,
            )
        }
        Err(error) => Err(error),
    }
}

/// One owner wave admitted on a caller-driven inline batch. The corresponding
/// `ReadRequest` lives in `ReadBatch::reads`; this driver harvests the shared
/// lane ring while the batch waits, then publishes that request's completion.
struct InlineBatchWave {
    lane: Lane,
    state: Arc<State>,
    handle: Option<InlineHandle>,
    request: Option<Request>,
    fd: Option<RawFd>,
    waker: Option<RawFd>,
    counters: Option<Arc<LiveNvmeCounters>>,
    /// Set when a handed-back request could not enter a full lane inbox and
    /// must be retried without completing its flight.
    handback_pending: bool,
}

impl InlineBatchWave {
    fn is_active(&self) -> bool {
        self.request.is_some()
    }

    fn drive(&mut self) {
        if self.handback_pending {
            if let Some(request) = self.request.take() {
                self.offer_handback(request);
            }
            return;
        }
        let Some(handle) = self.handle.as_ref() else {
            return;
        };
        if self.request.is_none() {
            return;
        }
        let Some(mut owner) = CacheOwner::try_acquire(&self.lane) else {
            return;
        };
        let Some(cache) = owner.cache() else {
            return;
        };
        let progress = cache.inline_progress(handle, self.counters.as_deref());
        if let Err(InlineProgressError::Ring(error)) = progress {
            let _ = cache.fail_inline_grant(handle, error);
        }
        if !handle.flight.is_done() {
            return;
        }
        let (result, _handed) = cache.finish_inline(handle);
        drop(owner);
        self.handle = None;
        let Some(request) = self.request.take() else {
            return;
        };
        match result {
            Some(Ok(records)) => request.complete_nvme(Ok(records)),
            Some(Err(error)) => {
                let mapped = transport_error(error);
                if mapped.kind() == std::io::ErrorKind::ConnectionAborted
                    || member_read_is_retired(&mapped)
                {
                    self.hand_back_to_lane(request);
                } else {
                    request.complete_nvme(Err(mapped));
                }
            }
            None => request.complete_nvme(Err(LocalDbError::with_kind(
                std::io::ErrorKind::TimedOut,
                "remote read I/O deadline expired",
            ))),
        }
    }

    /// The inline grant lost its controller (or named a retired member): give
    /// the already-admitted wave to the lane actor so it reconnects/resolves
    /// and serves the same flight instead of poisoning the read authority.
    fn hand_back_to_lane(&mut self, mut request: Request) {
        let Some(scheduling) = request._lane_credit.work.as_ref() else {
            Self::complete_handback_error(request, "inline batch fallback has no lane admission");
            return;
        };
        // One CAS converts this inline reservation into lane-work admission.
        // Releasing inline first and admitting lane work second left a window
        // in which a peer inline flight could refuse the handback.
        if !scheduling.swap_inline_for_lane_work() {
            Self::complete_handback_error(request, "read lane closed during inline batch fallback");
            return;
        }
        request._lane_credit.inline = false;
        request.io_deadline = None;
        request.flight.io_deadline.store(None);
        // The flight now belongs to the lane route: lane callers may coalesce
        // onto it, and its completion no longer gets the inline decline
        // exemption.
        request.flight.inline.store(false, Ordering::Release);
        request
            .flight
            .inline_handback
            .store(false, Ordering::Release);
        self.offer_handback(request);
    }

    fn offer_handback(&mut self, request: Request) {
        let node = request.flight.node;
        match self.lane.inbox.offer_handback(request, &self.state, node) {
            HandbackOffer::Sent => {
                self.handback_pending = false;
                self.fd = None;
                self.waker = None;
            }
            HandbackOffer::Full(request) => {
                // The inbox is transiently full. Keep the lane-work credit
                // and retry from `drive` without completing the flight.
                self.request = Some(request);
                self.handback_pending = true;
                self.fd = None;
                self.waker = None;
            }
            HandbackOffer::Closed(request) => {
                self.handback_pending = false;
                self.fd = None;
                self.waker = None;
                Self::complete_handback_error(
                    request,
                    "live read lane closed during inline batch fallback",
                );
            }
            HandbackOffer::Disconnected(request) => {
                self.handback_pending = false;
                self.fd = None;
                self.waker = None;
                Self::complete_handback_error(
                    request,
                    "live read worker stopped during inline batch fallback",
                );
            }
        }
    }

    fn complete_handback_error(request: Request, message: &'static str) {
        // A decline that never enters the lane keeps the inline route's
        // non-poisoning ConnectionAborted contract.
        request
            .flight
            .inline_handback
            .store(true, Ordering::Release);
        request.complete_nvme(Err(LocalDbError::with_kind(
            std::io::ErrorKind::ConnectionAborted,
            message,
        )));
    }
}

impl Drop for InlineBatchWave {
    fn drop(&mut self) {
        let stored = if let Some(handle) = self.handle.take() {
            let finished = if let Some(mut owner) = CacheOwner::try_acquire(&self.lane) {
                owner.cache().map(|cache| cache.finish_inline(&handle))
            } else {
                let mut owner = CacheOwner::acquire(&self.lane);
                owner.cache().map(|cache| cache.finish_inline(&handle))
            };
            finished.map(|(result, _)| result)
        } else {
            None
        };
        let Some(request) = self.request.take() else {
            return;
        };
        let completion = match stored.flatten() {
            Some(Ok(records)) => Ok(records),
            Some(Err(error)) => {
                let mapped = transport_error(error);
                if mapped.kind() == std::io::ErrorKind::ConnectionAborted {
                    request
                        .flight
                        .inline_handback
                        .store(true, Ordering::Release);
                }
                Err(mapped)
            }
            None => Err(LocalDbError::with_kind(
                std::io::ErrorKind::TimedOut,
                "remote read I/O deadline expired",
            )),
        };
        request.complete_nvme(completion);
    }
}

/// Try to submit one wave as a caller-driven inline batch. Every position must
/// hit an attached cached grant on a free lane; any refusal declines with no
/// wait so the caller hands the wave to the lane inbox instead.
fn try_submit_inline_batch(
    service: &ReadService,
    node: usize,
    positions: &[PhysicalValueAddress],
    plans: &[MemberPlan],
    trace: Option<ReadTraceChild>,
    deadline: Instant,
) -> Result<Option<(ReadRequest, InlineBatchWave)>, LocalDbError> {
    if positions.is_empty() || !service.live_inline_reads() {
        return Ok(None);
    }
    if service.failed() || service.state.stopped.load(Ordering::Acquire) {
        return Ok(None);
    }
    let Some(registry) = service.state.flights.get(node) else {
        return Err(LocalDbError::new("read reactor stopped"));
    };
    if positions
        .iter()
        .any(|position| registry.find(node, position, false).is_some())
    {
        return Ok(None);
    }
    let bytes = plans.iter().try_fold(512usize, |bytes, plan| {
        bytes
            .checked_add(plan.charge)
            .ok_or_else(|| LocalDbError::new("read budget overflow"))
    })?;
    if bytes > service.max_bytes() {
        return Ok(None);
    }
    let Some(lane_set) = service.lanes.get(node) else {
        return Err(LocalDbError::new("read reactor stopped"));
    };
    let limit = service.state.max_inline_reads_per_lane;
    let lane_count = {
        let lanes = lock_metrics::rwlock_read(LockClass::ReadLanes, lane_set);
        if lanes.is_empty() || owner_routes_lane(&lanes, limit, service.state.lane_work.get(node)) {
            return Ok(None);
        }
        lanes.len()
    };
    // Relaxed: fairness hint, as in lane selection.
    let start = service.next[node].load(Ordering::Relaxed);
    for offset in 0..lane_count {
        let lane = {
            let guard = lock_metrics::rwlock_read(LockClass::ReadLanes, lane_set);
            guard[(start.wrapping_add(offset)) % guard.len()].clone()
        };
        if lane.control_turn.held() {
            continue;
        }
        let Some(inline_count) = lane.scheduling.try_admit_inline(limit) else {
            continue;
        };
        // AcqRel: publish inline ownership before the reservation is released.
        lane.outstanding.fetch_add(1, Ordering::AcqRel);
        let lane_credit = LaneCredit {
            outstanding: lane.outstanding.clone(),
            work: Some(lane.scheduling.clone()),
            inline: true,
        };
        let Some(mut owner) = CacheOwner::try_acquire(&lane) else {
            drop(lane_credit);
            continue;
        };
        let Some(cache) = owner.cache() else {
            drop(owner);
            drop(lane_credit);
            continue;
        };
        let reservation = match service.state.reserve_for_owner(
            node,
            1,
            bytes,
            service.max_requests,
            service.max_bytes(),
        ) {
            Ok(reservation) => reservation,
            Err(_) => {
                drop(owner);
                drop(lane_credit);
                return Ok(None);
            }
        };
        if service.state.admission_paused.load(Ordering::SeqCst)
            || service.failed()
            || service.state.stopped.load(Ordering::Acquire)
        {
            drop(reservation);
            drop(owner);
            drop(lane_credit);
            return Ok(None);
        }
        let Some(slot) = registry.claim_slot(node, &positions[0], &service.state.flight_ready)
        else {
            drop(reservation);
            drop(owner);
            drop(lane_credit);
            return Ok(None);
        };
        let mut claimed = FlightSlotClaim::new(&service.state, node, slot);
        let now = Instant::now();
        let io_deadline = cache
            .lane_io_timeout()
            .map_or(deadline, |io_timeout| deadline.min(now + io_timeout));
        let begun = cache.begin_inline_batch(positions, io_deadline, trace.as_ref());
        let handle = match begun {
            Ok(handle) => handle,
            Err(_) => {
                drop(claimed);
                drop(reservation);
                drop(owner);
                drop(lane_credit);
                continue;
            }
        };
        let fd = if cache.inline_grant_polled(&handle) {
            None
        } else {
            cache.inline_grant_fd(&handle)
        };
        let waker = cache.inline_waker_fd();
        let counters = cache.lane_counters().cloned();
        let credit = reservation.into_credit();
        service.state.flight_ready[slot].begin();
        let flight = Arc::new(ReadFlight {
            node,
            positions: SmallVec::from_slice(positions),
            slot,
            inline: AtomicBool::new(true),
            inline_handback: AtomicBool::new(false),
            completion: FlightCompletion::new(),
            io_deadline: IoDeadline::with(Some(io_deadline)),
            _credit: credit.clone(),
        });
        registry.insert(&flight);
        claimed.publish();
        let inline_request = Request {
            lane: lane.index,
            positions: positions.to_vec(),
            deadline,
            io_deadline: Some(io_deadline),
            submitted: now,
            sampled: false,
            trace: trace.clone(),
            flight: flight.clone(),
            _credit: credit.clone(),
            _lane_credit: lane_credit,
        };
        let mut parts = SmallVec::with_capacity(positions.len());
        for index in 0..positions.len() {
            parts.push((flight.clone(), index));
        }
        let read_request = ReadRequest {
            parts,
            credit,
            timeout: service.timeout(),
            deadline,
            trace,
            subscription: None,
        };
        drop(owner);
        let inline_count = inline_count as u64;
        for diagnostics in [
            &service.state.diagnostics,
            &service.state.owner_diagnostics[node].1,
        ] {
            if diagnostics.live_inline_max_per_lane.load(Ordering::Relaxed) < inline_count {
                diagnostics
                    .live_inline_max_per_lane
                    .fetch_max(inline_count, Ordering::Relaxed);
            }
        }
        service
            .state
            .live_read_submissions
            .fetch_add(1, Ordering::Relaxed);
        service
            .state
            .diagnostics
            .live_inline
            .fetch_add(1, Ordering::Relaxed);
        service.state.owner_diagnostics[node]
            .1
            .live_inline
            .fetch_add(1, Ordering::Relaxed);
        if let Some(trace) = inline_request.trace.as_ref() {
            trace.lane(lane.index, slot);
            trace.event("live_inline_admitted");
        }
        service.next[node].fetch_add(1, Ordering::Relaxed);
        let wave = InlineBatchWave {
            lane,
            state: Arc::clone(&service.state),
            handle: Some(handle),
            request: Some(inline_request),
            fd,
            waker,
            counters,
            handback_pending: false,
        };
        return Ok(Some((read_request, wave)));
    }
    Ok(None)
}

mod diagnostics;
use self::diagnostics::ReadDiagnostics;
pub(crate) use self::diagnostics::deadline_error;
pub use diagnostics::ReadProfileMonitor;

/// Readiness wake-up for one `get_many` batch.
///
/// A batch is dispatched and waited on by one thread, so its waiter is a
/// single `Thread` published at creation. Producers publish readiness through
/// the `flight_ready` atomics and then call [`Self::notify`], which adds one to
/// `progress` and unparks the waiter. There is no mutex on either side.
///
/// No lost wake-up: the waiter's Acquire load of `progress` precedes its
/// readiness checks. If a producer's Release increment is ordered before that
/// load, the Acquire pairs with it and the readiness store (program order
/// before the increment) is visible; if it is ordered after, the producer's
/// `unpark` either wakes the parked waiter or leaves the token that
/// `park_timeout` consumes immediately. A spurious or timed-out return only
/// rechecks the predicates.
struct BatchSignal {
    /// Completed-flight wake-ups observed. Release by the producer, Acquire by
    /// the waiter; it carries no data beyond the ordering in the comment above.
    progress: AtomicU64,
    /// The one thread that waits on this batch. Set at creation and never
    /// replaced; `OnceLock` keeps the producer's `get` lock-free.
    waiter: std::sync::OnceLock<std::thread::Thread>,
    #[cfg(test)]
    waiters: AtomicUsize,
    #[cfg(test)]
    notifications: AtomicUsize,
}
impl BatchSignal {
    fn new() -> Self {
        let waiter = std::sync::OnceLock::new();
        let _ = waiter.set(std::thread::current());
        Self {
            progress: AtomicU64::new(0),
            waiter,
            #[cfg(test)]
            waiters: AtomicUsize::new(0),
            #[cfg(test)]
            notifications: AtomicUsize::new(0),
        }
    }
    fn notify(&self) {
        // Release: the readiness publication (and every produced result)
        // happens before this increment; see the lost-wake argument above.
        self.progress.fetch_add(1, Ordering::Release);
        #[cfg(test)]
        self.notifications.fetch_add(1, Ordering::Relaxed);
        if let Some(waiter) = self.waiter.get() {
            waiter.unpark();
        }
    }
}

struct FlightSignal {
    ready: AtomicBool,
    wait_lock: Mutex<SmallVec<[Weak<BatchSignal>; 1]>>,
    changed: parking_lot::Condvar,
    #[cfg(test)]
    waiters: AtomicUsize,
    #[cfg(test)]
    retiring: AtomicUsize,
}
impl FlightSignal {
    fn new() -> Self {
        Self {
            ready: AtomicBool::new(true),
            wait_lock: Mutex::new(SmallVec::new()),
            changed: parking_lot::Condvar::new(),
            #[cfg(test)]
            waiters: AtomicUsize::new(0),
            #[cfg(test)]
            retiring: AtomicUsize::new(0),
        }
    }
    fn begin(&self) {
        self.ready.store(false, Ordering::Release);
    }
    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }
    /// Publish retirement to this flight's direct waiters and collect its
    /// batch subscribers for one batched wake.
    ///
    /// Publish retirement only while holding the subscription lock. A reused
    /// slot may begin immediately after ready becomes visible, but its
    /// subscriber cannot enter this generation's drain. A signal already in
    /// `signals` is not collected twice: several flights of one completed
    /// batch share it, and the batch wakes it once.
    fn retire_into(&self, signals: &mut SmallVec<[Arc<BatchSignal>; 2]>) {
        #[cfg(test)]
        self.retiring.fetch_add(1, Ordering::Release);
        let mut subscribers =
            lock_metrics::mutex_lock(LockClass::ReadFlightSignal, &self.wait_lock);
        #[cfg(test)]
        self.retiring.fetch_sub(1, Ordering::Release);
        self.ready.store(true, Ordering::Release);
        self.changed.notify_all();
        for subscriber in std::mem::take(&mut *subscribers) {
            let Some(signal) = subscriber.upgrade() else {
                continue;
            };
            if !signals.iter().any(|known| Arc::ptr_eq(known, &signal)) {
                signals.push(signal);
            }
        }
    }
    /// Wait for retirement until `deadline`; false means the deadline expired.
    ///
    /// Retirement publishes `ready` only while holding `wait_lock`, so the
    /// re-check under that lock is the no-lost-wake point: a completion
    /// published before the lock is taken is seen, and one published after
    /// blocks the retirer on the same lock and wakes this wait instead.
    fn wait_until(&self, deadline: Instant) -> bool {
        let mut wait_lock =
            lock_metrics::mutex_lock_parking(LockClass::ReadFlightSignal, &self.wait_lock);
        while !self.is_ready() {
            if Instant::now() >= deadline {
                return false;
            }
            #[cfg(test)]
            self.waiters.fetch_add(1, Ordering::Release);
            let _ = self.changed.wait_until(&mut wait_lock, deadline);
            #[cfg(test)]
            self.waiters.fetch_sub(1, Ordering::Release);
        }
        true
    }
    fn subscribe(&self, signal: &Arc<BatchSignal>) -> bool {
        let mut subscribers =
            lock_metrics::mutex_lock(LockClass::ReadFlightSignal, &self.wait_lock);
        if self.is_ready() {
            return false;
        }
        subscribers.push(Arc::downgrade(signal));
        true
    }
    fn unsubscribe(&self, signal: &Arc<BatchSignal>) {
        let mut subscribers =
            lock_metrics::mutex_lock(LockClass::ReadFlightSignal, &self.wait_lock);
        if let Some(index) = subscribers
            .iter()
            .position(|entry| entry.as_ptr() == Arc::as_ptr(signal))
        {
            subscribers.swap_remove(index);
            if subscribers.is_empty() {
                *subscribers = SmallVec::new();
            } else if subscribers.capacity() > 2 * subscribers.len() {
                subscribers.shrink_to_fit();
            }
        }
    }
    fn notify_batches(&self) {
        let subscribers = lock_metrics::mutex_lock(LockClass::ReadFlightSignal, &self.wait_lock);
        for subscriber in subscribers.iter() {
            if let Some(signal) = subscriber.upgrade() {
                signal.notify();
            }
        }
    }
}

#[cfg(test)]
type ReactorPause = Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>;

type UnreleasedLiveGrant = (
    Arc<Mutex<Client>>,
    Vec<crate::distributed::tcp::live_read::UnreleasedPin>,
);

/// Test pause at the admission wait: reports the observed credit count and
/// generation, then waits for the resume signal.
#[cfg(test)]
type AdmissionWaitPause = (mpsc::SyncSender<(usize, u64)>, mpsc::Receiver<()>);

struct State {
    failed: AtomicBool,
    first_failure: Arc<std::sync::OnceLock<super::FirstFailure>>,
    live_inline_reads: bool,
    /// Inline flights one lane admits at the same time.
    max_inline_reads_per_lane: usize,
    /// Read lanes per owner, the stride of the global completion shards.
    read_lanes: usize,
    pin_read_lanes: bool,
    /// Per-lane hardware-queue CPU resolved once at open after the controller
    /// leases exist, indexed by the global lane index. `None` means the lane
    /// has no readable queue CPU list.
    lane_pin_cpus: Box<[OnceLock<Option<usize>>]>,
    /// The authority generation this read service serves, fixed when it is
    /// built from the open epoch. Every read lane shares it; a permanent export
    /// is used only for a member of this generation (and the read holds an
    /// owner pin), and every older member resolves a pinned grant. A newer
    /// authority is a new open, which builds a new read service.
    serving_generation: Arc<AtomicU64>,
    /// Drain commands accepted by live workers and not yet completed.
    live_drains: AtomicUsize,
    live_unreleased: Mutex<Vec<UnreleasedLiveGrant>>,
    /// The controller pool this read service leases from, used to disconnect
    /// every idle controller when a poisoned authority stops before exit.
    live_pool: Mutex<Option<Arc<super::super::nvmeof::live_pool::LiveControllerPool>>>,
    stopped: AtomicBool,
    admission: Admission,
    admission_paused: AtomicBool,
    /// Ring pool of the direct read path, closed when the authority poisons or
    /// stops so every parked ring checkout wakes.
    direct_pool: Mutex<Option<Arc<tidehunter_sync_core::read::RingPool>>>,
    /// Test-only one-shot pause at the admission wait, reporting the credit
    /// count and generation the waiter observed under the park lock.
    #[cfg(test)]
    admission_wait_pause: Mutex<Option<AdmissionWaitPause>>,
    // Fixed flight signals, weak slots and exact-reference index are reserved from pending bytes.
    flight_ready: Box<[FlightSignal]>,
    /// One weak slot per flight slot, owned by an inline flight while it runs.
    /// Poison wakes every registered flight: a fixed-size fan-out.
    inline_wakers: Box<[Mutex<Weak<InlineFlight>>]>,
    live_read_submissions: AtomicU64,
    diagnostics: ReadDiagnostics,
    trace: Arc<ReadTrace>,
    owner_diagnostics: Box<[(u32, ReadDiagnostics)]>,
    /// One registry per owner. A position names one owner, so claim and index
    /// work never share an owner's slots across owners. The registry is
    /// lock-free: see [`FlightRegistry`].
    flights: Box<[FlightRegistry]>,
    /// One lane-work wait state per owner, shared by all its lanes.
    lane_work: Box<[Arc<LaneWorkWait>]>,
    /// Lanes per owner the biased high-load route concentrates on, so the
    /// fleet's active lane workers stay proportional to the global pending
    /// window instead of multiplying with the owner count.
    lane_bias_limit: usize,
    coalesced_members: AtomicU64,
    flight_metadata_bytes: usize,
    #[cfg(test)]
    inline_leader_pause: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    #[cfg(test)]
    inline_follower_pause: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    /// Set by a stopping lane worker while it keeps its cache reachable for
    /// inline callers; one flag per owner.
    #[cfg(test)]
    worker_shutdown_waiting: Box<[AtomicBool]>,
    #[cfg(test)]
    inline_retirement_pause: ReactorPause,
    #[cfg(test)]
    inline_pause: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    #[cfg(test)]
    completion_pause: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    #[cfg(test)]
    reactor_pause: Box<[ReactorPause]>,
    /// Per-lane entries into the idle lane wait; see `test_support`.
    #[cfg(test)]
    idle_wait_enters: test_support::IdleWaitEnters,
    /// Commands received during the inbox pre-park spin, and waits that had
    /// to park after it. Test-visible evidence for the spin policy.
    #[cfg(test)]
    idle_spin_hits: AtomicU64,
    #[cfg(test)]
    idle_parks: AtomicU64,
}

impl State {
    fn poison(&self) {
        self.failed.store(true, Ordering::Release);
        self.notify_batches();
        self.wake_inline_flights();
        self.wake_all_admission_waiters();
        self.wake_lane_work();
        if let Some(pool) = self.direct_pool.lock().as_ref() {
            pool.close();
        }
    }
    /// Wake lane-work waiters with the poison/stop predicate changed.
    fn wake_lane_work(&self) {
        for wait in &self.lane_work {
            let _gate = wait.gate.lock();
            wait.changed.notify_all();
        }
    }
    /// Wake every registered inline flight. Bounded by the fixed slot array.
    fn wake_inline_flights(&self) {
        for slot in &self.inline_wakers {
            let slot = lock_metrics::mutex_lock(LockClass::ReadInlineWaker, slot);
            if let Some(flight) = slot.upgrade() {
                flight.wake();
            }
        }
    }
    fn notify_batches(&self) {
        for flight in &self.flight_ready {
            flight.notify_batches();
        }
    }
    /// Return one claimed flight slot to the owner's credit bitmap. Called
    /// exactly once, from [`ReadFlight::drop`] or an admission refusal that
    /// never published a flight.
    fn release_flight_slot(&self, node: usize, slot: usize) {
        if let Some(registry) = self.flights.get(node) {
            registry.release(slot);
        }
    }
    /// Retire a completed flight's signal into `signals` without waking yet.
    fn retire_flight(&self, slot: usize, signals: &mut SmallVec<[Arc<BatchSignal>; 2]>) {
        self.flight_ready[slot].retire_into(signals);
    }
    /// One completion batch: one wake per distinct caller collection, one
    /// admission wake, and one counter update for both. Never delays a
    /// deadline, because every result was published before this call.
    fn notify_completion_batch(&self, signals: SmallVec<[Arc<BatchSignal>; 2]>) {
        let mut wakes = 0u64;
        for signal in &signals {
            signal.notify();
            wakes += 1;
        }
        let admission_woke = self.note_admission_progress();
        wakes += u64::from(admission_woke);
        // Relaxed: cumulative diagnostics; no data is published through them.
        self.diagnostics
            .completion_batches
            .fetch_add(1, Ordering::Relaxed);
        self.diagnostics
            .completion_wakes
            .fetch_add(wakes, Ordering::Relaxed);
    }
    /// Retire and notify one completed flight.
    fn retire_flight_and_notify(&self, slot: usize) {
        let mut signals = SmallVec::new();
        self.retire_flight(slot, &mut signals);
        self.notify_completion_batch(signals);
    }
}
struct PoisonOnPanic<'a>(&'a State);
impl Drop for PoisonOnPanic<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.poison();
        }
    }
}
#[cfg(test)]
pub(super) struct AdmissionPause(Arc<State>);
#[cfg(test)]
impl Drop for AdmissionPause {
    fn drop(&mut self) {
        if !self.0.failed.load(Ordering::Acquire) && !self.0.stopped.load(Ordering::Acquire) {
            // SeqCst: the reverse of the admission handshake in `try_reserve`.
            self.0.admission_paused.store(false, Ordering::SeqCst);
            self.0.wake_all_admission_waiters();
        }
    }
}

/// Outcome of one lane-work admission attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LaneWork {
    /// The lane admitted the request.
    Admitted,
    /// An inline flight held the lane at the admission decision. That flight's
    /// retirement clears the refusal; its credit release comes later.
    Inline,
    /// The lane refused for another reason (closed, or a bounded
    /// compare-exchange round lost to churn): generic admission pressure.
    Refused,
}

/// One owner's lane-work wait state shared by every lane of that owner.
///
/// The condition wakes when a lane's last inline flight retires or a lane
/// closes; the predicate is checked under the condition's mutex.
struct LaneWorkWait {
    gate: parking_lot::Mutex<()>,
    changed: parking_lot::Condvar,
    /// High occupancy switched this owner's reads to the batched lane route.
    /// It enters at three quarters inline capacity and clears only once the
    /// owner has no inline load and its lane-routed outstanding count falls
    /// below the release threshold.
    lane_bias: AtomicBool,
}
impl LaneWorkWait {
    fn new() -> Self {
        Self {
            gate: parking_lot::Mutex::new(()),
            changed: parking_lot::Condvar::new(),
            lane_bias: AtomicBool::new(false),
        }
    }

    fn wait_until_ready(&self, lane: &LaneScheduling, state: &State, deadline: Instant) -> bool {
        let mut gate = self.gate.lock();
        loop {
            // SeqCst loads pair with the inline admission's SeqCst fetch_add
            // and priority-counter load: either the admission observes the
            // waiter or this predicate observes the inline flight.
            if state.failed.load(Ordering::Acquire) || state.stopped.load(Ordering::Acquire) {
                return true;
            }
            if !lane.is_open() || !lane.has_inline_ordered() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            let _ = self.changed.wait_until(&mut gate, deadline);
        }
    }
}

/// Whether this owner's current inline occupancy routes new admissions to the
/// batched lane route. The route enters at three quarters inline capacity and
/// leaves only when lane-routed outstanding work falls below this threshold
/// (with no inline load or lane work remaining), so a busy owner does not
/// oscillate between the inline and lane routes on every retirement.
const LANE_BIAS_RELEASE_OUTSTANDING: usize = 1;

fn owner_routes_lane(
    lanes: &[Lane],
    max_inline_reads_per_lane: usize,
    work: Option<&Arc<LaneWorkWait>>,
) -> bool {
    if lanes.is_empty() {
        return false;
    }
    let max_inline = lanes.len().saturating_mul(max_inline_reads_per_lane);
    if max_inline == 0 {
        return false;
    }
    let inline_load: usize = lanes
        .iter()
        .map(|lane| lane.scheduling.inline_count())
        .sum();
    let lane_work_active = lanes.iter().any(|lane| lane.scheduling.has_lane_work());
    let lane_routed_outstanding: usize = lanes
        .iter()
        .map(|lane| lane.outstanding.load(Ordering::Acquire))
        .sum::<usize>()
        .saturating_sub(inline_load);
    let high = inline_load.saturating_mul(4) >= max_inline.saturating_mul(3);
    let Some(work) = work else {
        return false;
    };
    if high {
        work.lane_bias.store(true, Ordering::Release);
    } else if work.lane_bias.load(Ordering::Acquire)
        && !lane_work_active
        && inline_load == 0
        && lane_routed_outstanding < LANE_BIAS_RELEASE_OUTSTANDING
    {
        work.lane_bias.store(false, Ordering::Release);
    }
    work.lane_bias.load(Ordering::Acquire) && (high || lane_work_active)
}

/// Priority held by a lane-work caller while it waits for inline flights to
/// retire on one lane. Other lanes continue admitting inline reads.
pub(crate) struct LaneWorkPriority {
    scheduling: Arc<LaneScheduling>,
}
impl LaneWorkPriority {
    fn new(scheduling: Arc<LaneScheduling>) -> Self {
        // SeqCst: pairs with inline admission's SeqCst state fetch_add and
        // priority-counter load (Dekker).
        scheduling.priority_waiters.fetch_add(1, Ordering::SeqCst);
        Self { scheduling }
    }

    fn retarget(&mut self, scheduling: Arc<LaneScheduling>) {
        self.scheduling
            .priority_waiters
            .fetch_sub(1, Ordering::SeqCst);
        scheduling.priority_waiters.fetch_add(1, Ordering::SeqCst);
        self.scheduling = scheduling;
    }
}
impl Drop for LaneWorkPriority {
    fn drop(&mut self) {
        self.scheduling
            .priority_waiters
            .fetch_sub(1, Ordering::SeqCst);
    }
}

/// One lane's admission gate: lane-worker requests and inline flights are
/// mutually exclusive, and inline flights are bounded by the configured
/// per-lane limit. Both counts live in one atomic so an admission of either
/// kind is one wait-free add plus a rollback when the state refuses it: a
/// lane-worker request cannot land while an inline flight runs, and an inline
/// flight cannot land while lane work is admitted.
///
/// The low half counts inline flights; the high half counts admitted
/// lane-worker requests. Every admission is wait-free `fetch_add`/`fetch_sub`;
/// no bounded compare-exchange loop can turn contention into a refusal.
struct LaneScheduling {
    state: AtomicUsize,
    /// Serializes the inline-retirement check with its wakeup, so a caller
    /// that cannot admit lane work parks until the lane's last inline flight
    /// retires instead of retrying the admission progress counter.
    inline_gate: parking_lot::Mutex<()>,
    /// Signals that the last inline flight of this lane retired.
    inline_retired: parking_lot::Condvar,
    /// Shared owner lane-work wakeup.
    lane_work: Arc<LaneWorkWait>,
    /// Lane-work callers waiting for this lane's inline flights to retire.
    priority_waiters: AtomicUsize,
}
#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl LaneScheduling {
    const WORK_STEP: usize = 1 << (usize::BITS / 2);
    const INLINE_MASK: usize = Self::WORK_STEP - 1;
    /// Set when the lane worker stops. It refuses every new admission, so no
    /// inline flight can start after the worker decides to take the cache for
    /// its final drain.
    const CLOSED: usize = 1 << (usize::BITS - 2);

    #[cfg(test)]
    fn new() -> Self {
        Self::new_shared(Arc::new(LaneWorkWait::new()))
    }

    fn new_shared(lane_work: Arc<LaneWorkWait>) -> Self {
        Self {
            state: AtomicUsize::new(0),
            inline_gate: parking_lot::Mutex::new(()),
            inline_retired: parking_lot::Condvar::new(),
            lane_work,
            priority_waiters: AtomicUsize::new(0),
        }
    }

    /// Admit one inline flight when no lane work is admitted, fewer than
    /// `limit` flights are running, and no lane-work caller is waiting for
    /// priority. Returns the new inline count.
    fn try_admit_inline(&self, limit: usize) -> Option<usize> {
        // SeqCst: pairs with the lane-work waiter's priority increment and
        // inline check (Dekker), so a new inline flight cannot slip past a
        // waiter that has already published its priority.
        let previous = self.state.fetch_add(1, Ordering::SeqCst);
        let inline = previous & Self::INLINE_MASK;
        let refused = previous >= Self::WORK_STEP
            || inline >= limit
            || self.priority_waiters.load(Ordering::SeqCst) != 0;
        if refused {
            // Roll back the inline count. A transient 0 -> 1 -> 0 must wake
            // any waiter that observed the temporary inline flight.
            self.release_inline();
            return None;
        }
        Some(inline + 1)
    }

    fn release_inline(&self) {
        // Release: pair with the Acquire load of the next admission.
        let previous = self.state.fetch_sub(1, Ordering::Release);
        if previous & Self::INLINE_MASK == 1 {
            let _gate = self.inline_gate.lock();
            self.inline_retired.notify_all();
            let _owner_gate = self.lane_work.gate.lock();
            self.lane_work.changed.notify_all();
        }
    }

    /// Park, bounded, while an inline flight holds this lane.
    ///
    /// Lane work is refused while one runs. The admission progress counter
    /// changes on every credit release, so a caller that only waits on it
    /// returns at once and spins; this waits on the condition that actually
    /// gates the lane.
    #[cfg(test)]
    fn wait_inline_retired(&self, timeout: Duration) {
        let mut gate = self.inline_gate.lock();
        let deadline = Instant::now() + timeout;
        while self.has_inline() {
            if Instant::now() >= deadline {
                break;
            }
            let _ = self.inline_retired.wait_until(&mut gate, deadline);
        }
    }

    /// Admit one lane-worker request when no inline flight is running.
    ///
    /// The refusal names the state that produced it, so a caller knows which
    /// signal clears it. Reading that state again after the refusal would race
    /// the inline flight's retirement: the later read can miss the flight and
    /// leave the caller parked on admission progress that no refusal moved.
    fn try_admit_lane_work(&self) -> LaneWork {
        // SeqCst: publish lane work and observe the previous inline count.
        let previous = self.state.fetch_add(Self::WORK_STEP, Ordering::SeqCst);
        if previous & Self::CLOSED != 0 {
            self.release_lane_work();
            return LaneWork::Refused;
        }
        if previous & Self::INLINE_MASK != 0 {
            self.release_lane_work();
            return LaneWork::Inline;
        }
        LaneWork::Admitted
    }

    /// Atomically convert this caller's admitted inline flight into lane-work
    /// admission. The wait-free add publishes the lane-work reservation first,
    /// so a concurrent inline admission cannot turn a handback into a refusal;
    /// the inline count is then released, and events are ordered as the swap's
    /// single compare-exchange did before.
    fn swap_inline_for_lane_work(&self) -> bool {
        // SeqCst: observe close and earlier admissions before swapping.
        let previous = self.state.fetch_add(Self::WORK_STEP, Ordering::SeqCst);
        let closed = previous & Self::CLOSED != 0;
        let inline = previous & Self::INLINE_MASK;
        if closed || inline == 0 {
            self.release_lane_work();
            return false;
        }
        self.release_inline();
        true
    }

    fn release_lane_work(&self) {
        // Release: pair with the Acquire load of the next admission.
        self.state.fetch_sub(Self::WORK_STEP, Ordering::Release);
    }

    /// Refuse every new admission on this lane. The worker sets this before
    /// its final drain; `has_inline` still reports the flights that were
    /// admitted before the close.
    pub(super) fn close_inline(&self) {
        // AcqRel: publish the refusal and observe earlier admissions.
        self.state.fetch_or(Self::CLOSED, Ordering::AcqRel);
        let _gate = self.lane_work.gate.lock();
        self.lane_work.changed.notify_all();
    }

    /// Whether an inline flight holds this lane. The lane worker must not take
    /// the cache out of the driver while one does.
    pub(super) fn has_inline(&self) -> bool {
        // Acquire: observe a flight published before the worker decides.
        self.state.load(Ordering::Acquire) & Self::INLINE_MASK != 0
    }

    /// Whether this lane still admits lane work (not closed).
    fn is_open(&self) -> bool {
        self.state.load(Ordering::Acquire) & Self::CLOSED == 0
    }

    /// SeqCst variant used by the lane-work wait predicate handshake.
    fn has_inline_ordered(&self) -> bool {
        self.state.load(Ordering::SeqCst) & Self::INLINE_MASK != 0
    }

    /// Whether a lane-worker request currently owns this lane's admission.
    fn has_lane_work(&self) -> bool {
        self.state.load(Ordering::Acquire) & !(Self::INLINE_MASK | Self::CLOSED) != 0
    }

    /// Inline flights currently admitted on this lane, including the caller's
    /// own reservation when it calls this.
    pub(super) fn inline_count(&self) -> usize {
        // Acquire: observe admissions published before this check.
        self.state.load(Ordering::Acquire) & Self::INLINE_MASK
    }
}
struct InlineLaneReservation(Arc<LaneScheduling>);
impl Drop for InlineLaneReservation {
    fn drop(&mut self) {
        self.0.release_inline();
    }
}

struct LaneCredit {
    outstanding: Arc<AtomicUsize>,
    /// Present for a lane-worker request or inline batch: releases the lane's
    /// work admission or inline reservation.
    work: Option<Arc<LaneScheduling>>,
    inline: bool,
}
impl Drop for LaneCredit {
    fn drop(&mut self) {
        self.outstanding.fetch_sub(1, Ordering::Release);
        if let Some(work) = &self.work {
            if self.inline {
                work.release_inline();
            } else {
                work.release_lane_work();
            }
        }
    }
}

/// One selected lane and the outstanding count that releases it.
///
/// The pair is built together so a refusal after lane selection cannot leak a
/// lane credit: dropping the pair releases it.
struct LaneAdmission {
    lane: Lane,
    credit: LaneCredit,
}
struct Request {
    lane: usize,
    positions: Vec<PhysicalValueAddress>,
    /// Absolute deadline of the caller's read. The lane clamps every flight to
    /// `min(io_timeout, deadline - now)`, so no flight outlives it.
    deadline: Instant,
    /// Deadline of this request's outstanding transport I/O; `None` while
    /// it is queued or parked for device credit. Mirrored in its flight.
    io_deadline: Option<Instant>,
    /// Admission time of this owner request. Every request carries it, so the
    /// completion histogram times each completed request without a second
    /// clock read at completion.
    submitted: Instant,
    sampled: bool,
    trace: Option<ReadTraceChild>,
    flight: Arc<ReadFlight>,
    _credit: Arc<Credit>,
    _lane_credit: LaneCredit,
}
enum ReadCommand {
    Request(Request),
    #[cfg(test)]
    DrainLive(mpsc::SyncSender<Result<(), String>>),
    EvictRetirement(Arc<RetirementEviction>),
}

enum LiveLaneCommand {
    Request(Request),
    /// Interrupt an idle worker so it observes the authority state again.
    /// `stop_actor` sends one per lane, so a stop never waits for the worker's
    /// grant-release timeout. It carries no request.
    Wake,
    /// The owner pin set is full: detach one idle namespace slot locally.
    ReleasePin,
    #[cfg(test)]
    Drain(mpsc::SyncSender<Result<(), String>>),
    EvictRetirement(Arc<RetirementEviction>),
}

/// One bounded retirement request shared by the lanes of an owner.
struct RetirementEviction {
    generation: u64,
    files: super::super::tcp::live_read::WalFileOffsets,
    reply: mpsc::SyncSender<bool>,
}

impl Request {
    /// Publish the deadline of outstanding device I/O, or `None` when parked.
    /// Only a change reaches the flight: every member of one submission
    /// publishes the same value once.
    fn set_io_deadline(&mut self, deadline: Option<Instant>) {
        if self.io_deadline != deadline {
            self.io_deadline = deadline;
            self.flight.io_deadline.store(deadline);
        }
    }

    /// Publish one terminal result and return its flight slot for a batched
    /// retirement. The caller retires and wakes the whole batch once.
    fn publish_completion(self, result: ReadCompletion, allow_controller_loss: bool) -> usize {
        let duration = elapsed(self.submitted);
        let state = &self._credit.state;
        // The histogram records every completed owner request, sampled or
        // not: the max-of-5 tail of a batched call needs the whole
        // distribution, not a bounded sample. One relaxed counter add.
        state
            .diagnostics
            .note_owner_request(self.flight.node * state.read_lanes + self.lane, duration);
        if self.sampled {
            let failed = result.is_err();
            state.diagnostics.nvme_complete(
                self.flight.node * state.read_lanes + self.lane,
                Some(duration),
                failed,
            );
            state.owner_diagnostics[self.flight.node].1.nvme_complete(
                self.lane,
                Some(duration),
                failed,
            );
        }
        if let Some(trace) = &self.trace {
            trace.event(if result.is_err() {
                "flight_error"
            } else {
                "flight_completed"
            });
        }
        // A `TimedOut` result is a deadline, not a broken authority: the flight
        // already retired (its CQE returned the buffer), so keep it usable and
        // let each consumer report the typed error. `read_timeouts` counts a
        // caller-visible timeout where a consumer observes it, not here.
        if let Err(error) = &result
            && read_error_poisons(
                error,
                allow_controller_loss,
                self.flight.inline_handback.load(Ordering::Acquire),
            )
        {
            // A retired member is the one retryable read class: the value path
            // re-resolves it once (`hybrid::read::retry_once`). It must reach
            // the caller as a typed `NotFound`, not poison the authority. A
            // device error is never `NotFound`, so no media failure is hidden.

            let partition = self
                .flight
                .positions
                .first()
                .map(|position| position.partition);
            super::record_first_failure(
                &self._credit.state.first_failure,
                partition,
                None,
                "read_completion",
                error,
            );
            self._credit.state.poison();
        }
        // Transport has relinquished this request's application buffers. The
        // endpoint separately owns any fixed registered slots still in DMA.
        let flight_slot = self.flight.slot;
        let credit = self._credit.clone();
        *self.flight.completion.result.lock() = Some(result);
        #[cfg(test)]
        if let Some((entered, resume)) = self._credit.state.completion_pause.lock().take() {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
        // Keep pending bytes charged until this notifier no longer owns the
        // completed payload; live flights keep their own charge for consumers.
        drop(self);
        drop(credit);
        flight_slot
    }

    /// Publish and wake one completion as a batch of one.
    fn complete_nvme(self, result: ReadCompletion) {
        let state = self._credit.state.clone();
        let flight_slot = self.publish_completion(result, false);
        state.retire_flight_and_notify(flight_slot);
    }
}

/// One authenticated storage operation; position matching happens before
/// admission, under the finite registry lock. Results/credits outlive transport
/// until every caller has consumed or dropped its part. Every caller of the
/// same position joins one flight and one owner read.
struct ReadFlight {
    node: usize,
    /// One position for a point read, several for a coalesced wave. Inline, so
    /// the common one-member flight allocates nothing for its positions.
    positions: SmallVec<[PhysicalValueAddress; 1]>,
    slot: usize,
    /// Set for a flight the caller runs on its own borrowed lane until an
    /// inline-batch handback transfers the flight to lane work. Lane work
    /// must never coalesce onto one while it remains caller-driven.
    inline: AtomicBool,
    /// Set only when an inline handback is completed without entering the
    /// lane: its `ConnectionAborted` is the inline decline contract, not a
    /// lane-route failure that poisons the authority.
    inline_handback: AtomicBool,
    completion: FlightCompletion,
    /// Deadline of the outstanding transport I/O, set by the transport at
    /// submission; `None` before submission. Waiting callers time out only
    /// against it, never against time spent queued.
    io_deadline: IoDeadline,
    // Keep retained-result credit while any caller can consume the flight.
    _credit: Arc<Credit>,
}
impl ReadFlight {
    fn io_deadline(&self) -> Option<Instant> {
        self.io_deadline.load()
    }
}

impl Drop for ReadFlight {
    fn drop(&mut self) {
        // Exactly one release per claimed slot, when the last strong owner
        // goes away: the `Credit` still holds `Arc<State>`, so the registry is
        // alive here. `flight_ready` may have retired before this point (a
        // consumer can leave early); a claimant checks that signal.
        self._credit.state.release_flight_slot(self.node, self.slot);
    }
}

/// The transport deadline of a flight's outstanding I/O, published by the
/// transport when it submits and read by waiters without a lock.
///
/// `Instant` cannot be stored atomically, so the cell keeps monotonic
/// nanoseconds since a process anchor; [`NO_IO_DEADLINE`] means "not submitted
/// yet". The value is a wake bound, never data: a stale read only makes a
/// waiter recheck on its own next wake (bounded by the request's recheck
/// interval), and every caller also checks its own absolute deadline, which
/// this cell cannot extend. `Relaxed` is therefore sufficient for both sides;
/// ordering the submission path through this hint would buy nothing.
struct IoDeadline(AtomicU64);

/// Marker for "no transport I/O is outstanding".
const NO_IO_DEADLINE: u64 = u64::MAX;

/// Monotonic anchor for [`IoDeadline`]. A deadline is stored as its distance
/// from this instant, so the cell cannot wrap with the wall clock, and a
/// deadline that predates the anchor saturates to it: still in the past for
/// every later `Instant::now`.
static IO_DEADLINE_ANCHOR: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);

impl IoDeadline {
    /// No transport I/O submitted yet.
    fn new() -> Self {
        Self(AtomicU64::new(NO_IO_DEADLINE))
    }
    fn with(deadline: Option<Instant>) -> Self {
        let cell = Self::new();
        cell.store(deadline);
        cell
    }
    fn store(&self, deadline: Option<Instant>) {
        self.0.store(
            deadline.map_or(NO_IO_DEADLINE, |at| {
                let ticks = at.saturating_duration_since(*IO_DEADLINE_ANCHOR).as_nanos();
                u64::try_from(ticks)
                    .unwrap_or(NO_IO_DEADLINE - 1)
                    .min(NO_IO_DEADLINE - 1)
            }),
            // Relaxed: a wake bound with no data dependency; see `IoDeadline`.
            Ordering::Relaxed,
        );
    }
    fn load(&self) -> Option<Instant> {
        // Relaxed: a stale read only defers a deadline recheck to the next
        // wake, which the caller's own deadline already bounds.
        match self.0.load(Ordering::Relaxed) {
            NO_IO_DEADLINE => None,
            ticks => Some(*IO_DEADLINE_ANCHOR + Duration::from_nanos(ticks)),
        }
    }
}

struct FlightCompletion {
    result: Mutex<Option<ReadCompletion>>,
}
impl FlightCompletion {
    fn new() -> Self {
        Self {
            result: Mutex::new(None),
        }
    }
}

/// Copy a stored result for one consumer, keeping its error kind.
fn copied_read_error(error: &LocalDbError) -> LocalDbError {
    let mut copy = LocalDbError::with_kind(error.kind(), error.to_string());
    copy.uncertain_version = error.uncertain_version;
    copy
}

#[derive(Clone)]
struct Lane {
    index: usize,
    client: Arc<Mutex<Client>>,
    outstanding: Arc<AtomicUsize>,
    scheduling: Arc<LaneScheduling>,
    driver: Arc<Mutex<ReactorLane>>,
    /// Signals that a [`CacheOwner`] returned the live read cache to the
    /// driver slot. The lane worker parks on it while an inline turn owns the
    /// cache, and an inline caller parks on it (bounded) while a peer's inline
    /// turn owns the cache.
    driver_changed: Arc<parking_lot::Condvar>,
    /// Callers parked on `driver_changed`. A non-inline owner that takes a
    /// returned cache wakes them so they can decline instead of waiting for a
    /// token it will keep.
    driver_waiters: Arc<AtomicUsize>,
    /// Test-only count of entries into the driver-token park. A decline on a
    /// foreign owner must never increment this.
    #[cfg(test)]
    driver_park_count: Arc<AtomicUsize>,
    /// True while an inline caller owns the ring token. Inline waiters park
    /// while a peer inline turn holds it; a worker or control owner makes them
    /// decline at once.
    inline_owner: Arc<AtomicBool>,
    /// Long driver holds of this lane (worker close or drain, inline leader
    /// eviction). Read by a caller outside the lane before it waits on the
    /// driver; shared with the lane's cache so an inline leader publishes its
    /// eviction too.
    control_turn: ControlTurn,
    /// This lane worker's bounded inbox. A caller offers a request here
    /// directly, so the owner reactor is not in the admission path; the
    /// reactor receives only what this inbox refused.
    inbox: Arc<LaneInbox>,
}
/// One lane worker's bounded inbox, shared by the caller's direct offer and
/// the owner reactor.
///
/// Owner: the lane worker (`live_lane::run`). Capacity: the owner's flight
/// slot count; every queued entry holds the flight, request and lane credits
/// of its read, so the count bounds the queue. Full-queue policy: `offer`
/// returns the request to its producer, which sends it to the owner reactor;
/// the reactor parks it and retries until the lane takes it, so no producer
/// blocks. Shutdown: the worker sets `live_lane::LANE_CLOSED` in `depth`
/// before its final drain; from then on `offer` fails each request here
/// instead of sending it.
///
/// Order: one caller has at most one request outstanding, so its own order
/// cannot change, and concurrent callers were never ordered by the reactor.
/// The one order that does change is across callers while an inbox is full: a
/// request the reactor parked can be overtaken by a later direct offer that
/// finds the freed slot first. No result depends on it, because each request
/// carries its own flight, deadline and result.
struct LaneInbox {
    sender: mpsc::SyncSender<LiveLaneCommand>,
    /// Requests offered and not yet taken in by the worker, plus
    /// `live_lane::LANE_CLOSED`. See `LiveLane` for the accounting bounds.
    depth: Arc<AtomicUsize>,
    waker: live_lane::LaneWaker,
}

/// Outcome of a handback offer. Closed, disconnected and full inboxes return
/// the request without completing it, so the handback caller chooses a
/// non-poisoning completion or retries instead of letting `offer` publish a
/// poison-class failure.
enum HandbackOffer {
    Sent,
    Full(Request),
    Closed(Request),
    Disconnected(Request),
}
impl LaneInbox {
    /// Hand `request` to the lane without blocking. Returns the request when
    /// the inbox is full; returns nothing when the lane took it or failed it
    /// here (closed worker). An exiting worker completes every request it
    /// took, so its producer always observes a terminal result.
    fn offer(&self, request: Request, state: &State, node: usize) -> Option<Request> {
        // Count before sending so the worker's decrement cannot underflow.
        // Relaxed: the count and the worker's close are read-modify-writes of
        // one atomic, so their modification order alone decides who completes
        // a racing request (see `live_lane::LANE_CLOSED`); the channel
        // publishes the request itself.
        let previous = self.depth.fetch_add(1, Ordering::Relaxed);
        if previous & live_lane::LANE_CLOSED != 0 {
            // The worker is exiting and takes nothing more: fail it here.
            self.depth.fetch_sub(1, Ordering::Relaxed);
            request.complete_nvme(Err(LocalDbError::new("read authority is poisoned")));
            return None;
        }
        let depth = previous + 1;
        match self.sender.try_send(LiveLaneCommand::Request(request)) {
            Ok(()) => {
                // Interrupt a worker sleeping on its CQ so it admits this at once.
                if let Some(waker) = self.waker.get()
                    && let Err(error) = waker.wake()
                {
                    // A lost wake could strand this request behind a sleeping
                    // worker: fail closed instead of waiting for its timeout.
                    super::record_first_failure(
                        &state.first_failure,
                        None,
                        None,
                        "live_lane_wake",
                        &error,
                    );
                    state.poison();
                }
                state
                    .diagnostics
                    .live_lane_depth_max
                    .fetch_max(depth as u64, Ordering::Relaxed);
                state.owner_diagnostics[node]
                    .1
                    .live_lane_depth_max
                    .fetch_max(depth as u64, Ordering::Relaxed);
                None
            }
            Err(mpsc::TrySendError::Full(LiveLaneCommand::Request(request))) => {
                self.depth.fetch_sub(1, Ordering::Relaxed);
                state
                    .diagnostics
                    .live_lane_full
                    .fetch_add(1, Ordering::Relaxed);
                state.owner_diagnostics[node]
                    .1
                    .live_lane_full
                    .fetch_add(1, Ordering::Relaxed);
                Some(request)
            }
            Err(mpsc::TrySendError::Disconnected(LiveLaneCommand::Request(request))) => {
                self.depth.fetch_sub(1, Ordering::Relaxed);
                request.complete_nvme(Err(LocalDbError::new("live read worker stopped")));
                None
            }
            // `offer` sends only `Request`. The stop `Wake`, the test-only
            // `Drain` and the reactor's own `EvictRetirement` never pass
            // through it.
            Err(_) => None,
        }
    }

    /// Hand a request back from an inline batch without the poison-class
    /// failure `offer` publishes for a closed or disconnected worker. The
    /// caller re-offers `Full` and completes `Closed`/`Disconnected` with its
    /// non-poisoning decline contract.
    fn offer_handback(&self, request: Request, state: &State, node: usize) -> HandbackOffer {
        let previous = self.depth.fetch_add(1, Ordering::Relaxed);
        if previous & live_lane::LANE_CLOSED != 0 {
            self.depth.fetch_sub(1, Ordering::Relaxed);
            return HandbackOffer::Closed(request);
        }
        let depth = previous + 1;
        match self.sender.try_send(LiveLaneCommand::Request(request)) {
            Ok(()) => {
                if let Some(waker) = self.waker.get()
                    && let Err(error) = waker.wake()
                {
                    super::record_first_failure(
                        &state.first_failure,
                        None,
                        None,
                        "live_lane_wake",
                        &error,
                    );
                    state.poison();
                }
                state
                    .diagnostics
                    .live_lane_depth_max
                    .fetch_max(depth as u64, Ordering::Relaxed);
                state.owner_diagnostics[node]
                    .1
                    .live_lane_depth_max
                    .fetch_max(depth as u64, Ordering::Relaxed);
                HandbackOffer::Sent
            }
            Err(mpsc::TrySendError::Full(LiveLaneCommand::Request(request))) => {
                self.depth.fetch_sub(1, Ordering::Relaxed);
                state
                    .diagnostics
                    .live_lane_full
                    .fetch_add(1, Ordering::Relaxed);
                state.owner_diagnostics[node]
                    .1
                    .live_lane_full
                    .fetch_add(1, Ordering::Relaxed);
                HandbackOffer::Full(request)
            }
            Err(mpsc::TrySendError::Disconnected(LiveLaneCommand::Request(request))) => {
                self.depth.fetch_sub(1, Ordering::Relaxed);
                HandbackOffer::Disconnected(request)
            }
            Err(_) => unreachable!("offer_handback sends only Request commands"),
        }
    }
}
// Live processing takes `driver` before `client`. Callers try both locks;
// the live endpoint actor uses neither, so one inline I/O cannot stall it.
struct ReactorLane {
    /// Endpoint whose reactor drives this lane; tests pause that reactor.
    #[cfg(test)]
    node: usize,
    live_cache: Option<super::super::tcp::live_read::LiveReadCache>,
}
/// Exclusive ownership of one lane's live read cache: the lane's ring-owner
/// token.
///
/// The lane's `driver` mutex is a short lending slot, not a state lock. While
/// nobody owns the cache the slot holds it; taking it out makes this caller the
/// sole owner of the rings and releases the slot. No driver lock is held across
/// an `io_uring_enter`: only this ownership turn is, and its duration is
/// charged to [`LockClass::ReadRing`].
///
/// Inline callers only [`Self::try_acquire`] and fall back to the lane inbox
/// when another thread owns the cache. The lane worker [`Self::acquire`]s and
/// parks on the slot's condition while an inline turn returns it.
///
/// `ReadService::from_clients` builds the lane's one cache and runs the lane's
/// startup turn before it publishes the lane, so every owner after that takes
/// the same cache from the slot and two owners cannot coexist.
struct CacheOwner<'a> {
    lane: &'a Lane,
    cache: Option<LiveReadCache>,
    /// Armed `ReadRing` hold: the token is held for the whole ownership turn,
    /// including every kernel entry in it.
    _hold: lock_metrics::LockHold,
}

#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl<'a> CacheOwner<'a> {
    /// Whether the lane's ring token is currently free without taking it.
    /// A selection hint only: the real acquisition still owns the cache.
    fn token_available(lane: &Lane) -> bool {
        lane.driver
            .try_lock()
            .is_some_and(|slot| slot.live_cache.is_some())
    }

    fn wake_inline_waiters(lane: &Lane) {
        if lane.driver_waiters.load(Ordering::Acquire) != 0 {
            lane.driver_changed.notify_all();
        }
    }

    /// Take the cache without blocking. `None` means another thread owns it
    /// or the lane has not built one yet. This acquisition is unmarked: a
    /// waiter treats it as a non-inline owner and declines rather than
    /// parking behind it.
    fn try_acquire(lane: &'a Lane) -> Option<Self> {
        let acquisitions = lock_metrics::acquisition(LockClass::ReadRing);
        let mut slot = match lock_metrics::try_mutex_lock(LockClass::ReadDriver, &lane.driver) {
            Some(slot) => slot,
            None => {
                // The lending slot is busy: the token is unavailable, and an
                // inline caller must fall back rather than park.
                lock_metrics::contended(LockClass::ReadRing);
                return None;
            }
        };
        let Some(cache) = slot.live_cache.take() else {
            lock_metrics::contended(LockClass::ReadRing);
            return None;
        };
        lane.inline_owner.store(false, Ordering::Release);
        drop(slot);
        Self::wake_inline_waiters(lane);
        Some(Self {
            lane,
            cache: Some(cache),
            _hold: lock_metrics::sampled_hold(LockClass::ReadRing, acquisitions),
        })
    }

    /// Take the cache for an inline turn without blocking, marking the turn
    /// as inline so a waiting inline caller may park for its return.
    fn try_acquire_inline(lane: &'a Lane) -> Option<Self> {
        let acquisitions = lock_metrics::acquisition(LockClass::ReadRing);
        let mut slot = match lock_metrics::try_mutex_lock(LockClass::ReadDriver, &lane.driver) {
            Some(slot) => slot,
            None => {
                lock_metrics::contended(LockClass::ReadRing);
                return None;
            }
        };
        let Some(cache) = slot.live_cache.take() else {
            lock_metrics::contended(LockClass::ReadRing);
            return None;
        };
        lane.inline_owner.store(true, Ordering::Release);
        drop(slot);
        Some(Self {
            lane,
            cache: Some(cache),
            _hold: lock_metrics::sampled_hold(LockClass::ReadRing, acquisitions),
        })
    }

    /// Take the cache for a new inline turn, parking on the driver condition
    /// while a peer inline turn owns it or the deadline passes. A cache owned
    /// by a non-inline turn makes the inline caller decline at once.
    fn acquire_inline_until(lane: &'a Lane, deadline: Instant) -> Option<Self> {
        Self::acquire_until_kind(lane, deadline, true, true)
    }

    /// Take the cache for an admitted inline flight's reap/finish turn: it
    /// parks while any owner holds the cache until the turn returns or the
    /// deadline passes, and marks the turn inline on acquisition.
    fn acquire_inline_wait_until(lane: &'a Lane, deadline: Instant) -> Option<Self> {
        Self::acquire_until_kind(lane, deadline, true, false)
    }

    /// Take the cache, parking on the driver condition until a peer returns
    /// it or `deadline` passes. The predicate (`slot.live_cache.is_some()`) is
    /// checked under the driver mutex; [`Self::drop`] returns the cache under
    /// that same mutex before it notifies, so a wake cannot be lost.
    #[cfg(test)]
    fn acquire_until(lane: &'a Lane, deadline: Instant) -> Option<Self> {
        Self::acquire_until_kind(lane, deadline, false, false)
    }

    fn acquire_until_kind(
        lane: &'a Lane,
        deadline: Instant,
        inline: bool,
        decline_on_foreign: bool,
    ) -> Option<Self> {
        let acquisitions = lock_metrics::acquisition(LockClass::ReadRing);
        let started = Instant::now();
        let mut slot = lock_metrics::mutex_lock_parking(LockClass::ReadDriver, &lane.driver);
        let mut waited = false;
        let cache = loop {
            if Instant::now() >= deadline {
                let pass_wake = slot.live_cache.is_some();
                drop(slot);
                if pass_wake {
                    lane.driver_changed.notify_one();
                }
                return None;
            }
            if let Some(cache) = slot.live_cache.take() {
                lane.inline_owner.store(inline, Ordering::Release);
                break cache;
            }
            if decline_on_foreign && !lane.inline_owner.load(Ordering::Acquire) {
                // The token owner is not an inline turn: decline immediately
                // instead of parking behind a worker or control hold.
                return None;
            }
            if !waited {
                lock_metrics::contended(LockClass::ReadRing);
                waited = true;
            }
            #[cfg(test)]
            lane.driver_park_count.fetch_add(1, Ordering::Relaxed);
            lane.driver_waiters.fetch_add(1, Ordering::SeqCst);
            let _ = lane.driver_changed.wait_until(&mut slot, deadline);
            lane.driver_waiters.fetch_sub(1, Ordering::SeqCst);
        };
        drop(slot);
        if !inline {
            Self::wake_inline_waiters(lane);
        }
        if waited {
            lock_metrics::waited(LockClass::ReadRing, started.elapsed());
        }
        Some(Self {
            lane,
            cache: Some(cache),
            _hold: lock_metrics::sampled_hold(LockClass::ReadRing, acquisitions),
        })
    }

    /// Take the cache for the lane worker or a non-inline caller, parking
    /// while an inline turn owns it. The driver slot is released while parked;
    /// the waiting time is charged to the ring token's `wait_ns`.
    fn acquire(lane: &'a Lane) -> Self {
        Self::acquire_as(lane, false)
    }

    /// Blocking inline acquisition for the flight's final finish fail-safe.
    fn acquire_inline(lane: &'a Lane) -> Self {
        Self::acquire_as(lane, true)
    }

    fn acquire_as(lane: &'a Lane, inline: bool) -> Self {
        let acquisitions = lock_metrics::acquisition(LockClass::ReadRing);
        let started = Instant::now();
        let mut slot = lock_metrics::mutex_lock_parking(LockClass::ReadDriver, &lane.driver);
        let mut waited = false;
        let cache = loop {
            if let Some(cache) = slot.live_cache.take() {
                lane.inline_owner.store(inline, Ordering::Release);
                break cache;
            }
            if !waited {
                lock_metrics::contended(LockClass::ReadRing);
                waited = true;
            }
            lane.driver_changed.wait(&mut slot);
        };
        drop(slot);
        if !inline {
            Self::wake_inline_waiters(lane);
        }
        if waited {
            lock_metrics::waited(LockClass::ReadRing, started.elapsed());
        }
        Self {
            lane,
            cache: Some(cache),
            _hold: lock_metrics::sampled_hold(LockClass::ReadRing, acquisitions),
        }
    }

    fn cache(&mut self) -> Option<&mut LiveReadCache> {
        self.cache.as_mut()
    }
}

impl Drop for CacheOwner<'_> {
    fn drop(&mut self) {
        let Some(cache) = self.cache.take() else {
            return;
        };
        let mut slot = lock_metrics::mutex_lock(LockClass::ReadDriver, &self.lane.driver);
        if slot.live_cache.is_some() {
            // Unreachable: `ReadService::from_clients` builds the lane's one
            // cache before it publishes the lane, and every later owner takes
            // that cache from this slot, so two owners cannot coexist. A
            // resident cache here means a second one was built. Dropping
            // either can free a ring whose DMA is still in flight, and this
            // runs while unwinding after a panic, so fail stop instead of
            // overwriting the resident cache.
            eprintln!("live read lane: second cache returned to the lending slot");
            std::process::abort();
        }
        self.lane.inline_owner.store(false, Ordering::Release);
        slot.live_cache = Some(cache);
        drop(slot);
        self.lane.driver_changed.notify_one();
    }
}

struct ReadLanePlacement {
    cpu: Option<usize>,
    counters: Option<Arc<super::super::nvmeof::live_metrics::LiveNvmeCounters>>,
}
/// Affinity is a best-effort placement hint, never part of read correctness.
fn pin_live_read_lane(placement: Option<ReadLanePlacement>) {
    let Some(ReadLanePlacement { cpu, counters }) = placement else {
        return;
    };
    let result = match cpu {
        Some(cpu) => super::super::nvmeof::live_connect::pin_current_thread(cpu),
        None => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "read lane queue CPU list unavailable",
        )),
    };
    if result.is_err()
        && let Some(counters) = counters
    {
        counters.record_read_lane_pin_failure();
    }
}

// Live control and CQ waits must not occupy the shared multi-lane reactor.
// Global flight credits bound all channel entries, including these lane queues.
fn drive_live_reads(
    state: Arc<State>,
    receiver: mpsc::Receiver<ReadCommand>,
    // Each lane with its inbox receiver. The inbox sender lives in `Lane`,
    // so callers offer into the lane without this reactor.
    lanes: Vec<(Lane, mpsc::Receiver<LiveLaneCommand>)>,
    node: usize,
    base: usize,
    epoch: u64,
    max_requests: usize,
) {
    /// One lane as seen by the reactor: the inbox the caller offers into
    /// directly, plus the requests that inbox refused, oldest first.
    ///
    /// `pending` holds requests the full inbox did not accept; it is bounded
    /// by `max_requests` because every request holds a global flight credit.
    ///
    /// `depth` (in the inbox) counts requests offered and not yet taken in by
    /// the worker. It is a diagnostic upper bound on inbox occupancy, not the
    /// occupancy. A producer counts before `try_send` and the worker uncounts
    /// after its receive, so a recorded depth may include the request the
    /// worker has received but not yet uncounted, and the request it receives
    /// between the producer's count and its send. The recorded maximum can
    /// therefore exceed `max_requests` by up to two while the worker is
    /// receiving. An exiting worker sets `live_lane::LANE_CLOSED` in `depth`;
    /// from then on a producer fails each request itself instead of sending
    /// it.
    struct LiveLane {
        inbox: Arc<LaneInbox>,
        pending: VecDeque<(Instant, Request)>,
    }
    /// Move pending requests into their inboxes, oldest first, until one is full.
    fn flush(lanes: &mut [LiveLane], state: &State, node: usize) {
        for lane in lanes {
            while let Some((queued, request)) = lane.pending.pop_front() {
                // Time queued here is not I/O time: the lane worker starts
                // the I/O deadline when it submits the request's I/O.
                match lane.inbox.offer(request, state, node) {
                    None => {
                        let waited = elapsed(queued);
                        state
                            .diagnostics
                            .live_pending_wait_ns
                            .fetch_add(waited, Ordering::Relaxed);
                        state.owner_diagnostics[node]
                            .1
                            .live_pending_wait_ns
                            .fetch_add(waited, Ordering::Relaxed);
                    }
                    Some(request) => {
                        lane.pending.push_front((queued, request));
                        break;
                    }
                }
            }
        }
    }
    let _poison = PoisonOnPanic(&state);
    let mut inboxes = Vec::with_capacity(lanes.len());
    let mut workers = Vec::with_capacity(lanes.len());
    for (lane, lane_receiver) in lanes {
        // The inbox exists before this thread starts, so a caller can offer
        // into it without the reactor.
        let worker_inbox = Arc::clone(&lane.inbox);
        let worker_state = state.clone();
        let worker_depth = Arc::clone(&worker_inbox.depth);
        let worker = thread::Builder::new()
            .name(format!("wal-live-read-{}", lane.index))
            .spawn(move || {
                live_lane::run(
                    worker_state,
                    lane,
                    lane_receiver,
                    worker_depth,
                    epoch,
                    max_requests,
                );
            });
        // Keep the inbox in its lane position whether or not a worker runs:
        // the reactor addresses lanes by index, and a lane whose receiver is
        // gone fails its own offers as disconnected.
        inboxes.push(LiveLane {
            inbox: worker_inbox,
            pending: VecDeque::new(),
        });
        match worker {
            Ok(worker) => workers.push(worker),
            Err(_) => state.poison(),
        }
    }
    let mut disconnected = false;
    loop {
        flush(&mut inboxes, &state, node);
        let queued = inboxes.iter().map(|lane| lane.pending.len()).sum::<usize>();
        if queued != 0 {
            let queued = queued as u64;
            state
                .diagnostics
                .live_lane_pending_max
                .fetch_max(queued, Ordering::Relaxed);
            state.owner_diagnostics[node]
                .1
                .live_lane_pending_max
                .fetch_max(queued, Ordering::Relaxed);
        }
        let command = if disconnected {
            if queued == 0 {
                break;
            }
            // Closing: only the pending requests remain; wait for lane room.
            thread::sleep(Duration::from_micros(100));
            continue;
        } else if queued == 0 {
            // Nothing to retry: block until the next command.
            match receiver.recv() {
                Ok(command) => command,
                Err(_) => {
                    disconnected = true;
                    continue;
                }
            }
        } else {
            match receiver.recv_timeout(Duration::from_micros(100)) {
                Ok(command) => command,
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    disconnected = true;
                    continue;
                }
            }
        };
        match command {
            ReadCommand::Request(request) => {
                if let Some(trace) = &request.trace {
                    trace.event("actor_dequeued");
                }
                let index = request.lane.checked_sub(base);
                let Some(lane) = index.and_then(|index| inboxes.get_mut(index)) else {
                    request.complete_nvme(Err(LocalDbError::new("live read worker unavailable")));
                    continue;
                };
                // Keep lane FIFO: never pass requests already waiting.
                if lane.pending.is_empty() {
                    if let Some(request) = lane.inbox.offer(request, &state, node) {
                        lane.pending.push_back((Instant::now(), request));
                    }
                } else {
                    lane.pending.push_back((Instant::now(), request));
                }
            }
            #[cfg(test)]
            ReadCommand::DrainLive(reply) => {
                for lane in &inboxes {
                    // Release: publish the drain before the worker can receive it.
                    state.live_drains.fetch_add(1, Ordering::Release);
                    if lane
                        .inbox
                        .sender
                        .try_send(LiveLaneCommand::Drain(reply.clone()))
                        .is_err()
                    {
                        // Release: this lane did not accept the published drain.
                        state.live_drains.fetch_sub(1, Ordering::Release);
                        let _ = reply.send(Err("live read lane drain admission failed".into()));
                    }
                }
            }
            ReadCommand::EvictRetirement(request) => {
                for lane in &inboxes {
                    if lane
                        .inbox
                        .sender
                        .try_send(LiveLaneCommand::EvictRetirement(Arc::clone(&request)))
                        .is_err()
                    {
                        let _ = request.reply.try_send(false);
                        continue;
                    }
                    if let Some(waker) = lane.inbox.waker.get()
                        && waker.wake().is_err()
                    {
                        let _ = request.reply.try_send(false);
                    }
                }
            }
        }
    }
    drop(inboxes);
    for worker in workers {
        if worker.join().is_err() {
            state.poison();
        }
    }
}

/// One owner's reactor submission handle.
///
/// The read path does not use it: a caller offers straight into its lane's
/// inbox. Only control work (a lane drain or a retirement eviction) and the
/// fallback for a full lane inbox clone a sender here, so the lock is never on
/// the per-read path. A cleared handle is a stale service: a submission fails
/// with the same error as before a reactor existed.
struct ReactorHandle(Mutex<Option<mpsc::SyncSender<ReadCommand>>>);
impl ReactorHandle {
    fn new(sender: mpsc::SyncSender<ReadCommand>) -> Self {
        Self(Mutex::new(Some(sender)))
    }
    /// Clone this owner's sender. The clone keeps the channel open after the
    /// lock is dropped, so a sender holds no handle lock across the send.
    fn sender(&self) -> Option<mpsc::SyncSender<ReadCommand>> {
        self.0.lock().clone()
    }
    fn clear(&self) {
        *self.0.lock() = None;
    }
}

pub(crate) struct ReadService {
    state: Arc<State>,
    /// Direct per-thread ring read path.
    direct: Option<Arc<direct::DirectReads>>,
    /// One lane set per owner, so admission of different owners never shares
    /// this lock.
    lanes: Box<[RwLock<Vec<Lane>>]>,
    /// One submission handle per owner.
    reactors: Box<[ReactorHandle]>,
    /// One owner pin set per owner, shared by that owner's lanes. The
    /// retirement eviction waits on its release notification.
    owner_pins: Vec<Arc<super::super::tcp::live_read::OwnerPins>>,
    thread: Mutex<Vec<JoinHandle<()>>>,
    next: Vec<AtomicUsize>,
    max_requests: usize,
    max_bytes: usize,
    timeout: Duration,
    /// Test-only override of `max_bytes`; `usize::MAX` means none. Relaxed:
    /// a knob read on admission, set by the test thread between operations.
    #[cfg(test)]
    test_max_bytes: AtomicUsize,
    /// Test-only override of `timeout` in nanoseconds; `u64::MAX` means none.
    #[cfg(test)]
    test_timeout_ns: AtomicU64,
    /// Test-only override of `live_inline_reads`: 0 none, 1 off, 2 on.
    #[cfg(test)]
    test_inline_reads: std::sync::atomic::AtomicU8,
}
#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl ReadService {
    #[cfg(test)]
    pub(crate) fn live_pool_for_test(
        &self,
    ) -> Option<Arc<super::super::nvmeof::live_pool::LiveControllerPool>> {
        self.state.live_pool.lock().clone()
    }
    #[cfg(test)]
    pub(crate) fn live_archive_for_test(
        &self,
        epoch: u64,
    ) -> Option<crate::distributed::tcp::ClientLiveArchive> {
        let lanes = self.lanes.first()?.read();
        let lane = lanes.first()?;
        let client = lane.client.lock();
        client.live_archive(epoch).cloned()
    }
    #[cfg(test)]
    pub(crate) fn lane_pin_cpus_for_test(&self) -> Vec<Option<usize>> {
        self.state
            .lane_pin_cpus
            .iter()
            .map(|slot| slot.get().copied().flatten())
            .collect()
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
    #[cfg(not(test))]
    fn timeout(&self) -> Duration {
        self.timeout
    }
    #[cfg(test)]
    fn timeout(&self) -> Duration {
        match self.test_timeout_ns.load(Ordering::Relaxed) {
            u64::MAX => self.timeout,
            nanos => Duration::from_nanos(nanos),
        }
    }
    #[cfg(not(test))]
    fn live_inline_reads(&self) -> bool {
        self.state.live_inline_reads
    }
    #[cfg(test)]
    fn live_inline_reads(&self) -> bool {
        match self.test_inline_reads.load(Ordering::Relaxed) {
            0 => self.state.live_inline_reads,
            value => value == 2,
        }
    }
    /// Switch the immutable live inline-read policy for later reads, in place
    /// on the same lanes and dataset (tests only).
    #[cfg(test)]
    pub(super) fn set_inline_reads_for_test(&self, inline_reads: bool) {
        self.test_inline_reads
            .store(if inline_reads { 2 } else { 1 }, Ordering::Relaxed);
    }
    /// Replace the immutable read limits for later admissions (tests only).
    #[cfg(test)]
    pub(super) fn set_limits_for_test(&self, max_bytes: Option<usize>, timeout: Option<Duration>) {
        if let Some(bytes) = max_bytes {
            assert_ne!(bytes, usize::MAX);
            self.test_max_bytes.store(bytes, Ordering::Relaxed);
        }
        if let Some(timeout) = timeout {
            let nanos = u64::try_from(timeout.as_nanos()).unwrap();
            assert_ne!(nanos, u64::MAX);
            self.test_timeout_ns.store(nanos, Ordering::Relaxed);
        }
    }
}
struct BatchSubscription {
    signal: Arc<BatchSignal>,
    slots: SmallVec<[usize; 1]>,
}
pub(crate) struct ReadRequest {
    parts: SmallVec<[(Arc<ReadFlight>, usize); 1]>,
    credit: Arc<Credit>,
    /// Longest wait between health and deadline rechecks.
    timeout: Duration,
    /// Absolute deadline of the caller's read. It bounds every flight and this
    /// wait, so layered stages cannot stack their timeouts.
    deadline: Instant,
    trace: Option<ReadTraceChild>,
    subscription: Option<BatchSubscription>,
}
impl ReadRequest {
    /// The earliest deadline of this request's outstanding transport I/O;
    /// `None` while none of its incomplete flights is submitted.
    fn io_deadline(&self) -> Option<Instant> {
        self.parts
            .iter()
            .filter(|(flight, _)| !flight._credit.state.flight_ready[flight.slot].is_ready())
            .filter_map(|(flight, _)| flight.io_deadline())
            .min()
    }
    fn subscribe(&mut self, signal: &Arc<BatchSignal>) {
        let mut slots = SmallVec::new();
        for (index, (flight, _)) in self.parts.iter().enumerate() {
            if self.parts[..index]
                .iter()
                .any(|(previous, _)| previous.slot == flight.slot)
            {
                continue;
            }
            if self.credit.state.flight_ready[flight.slot].subscribe(signal) {
                slots.push(flight.slot);
            }
        }
        self.subscription = Some(BatchSubscription {
            signal: signal.clone(),
            slots,
        });
    }
    fn failure(&self, message: &str) -> LocalDbError {
        self.credit.state.poison();
        LocalDbError::new(message)
    }
    /// The caller's deadline ended a wait whose I/O may still be outstanding.
    /// Returned without poisoning: the flight keeps its slot and its DMA
    /// buffer owned until its terminal CQE retires, and no retry may start on
    /// that position. A later call starts a new flight; this one retires on its
    /// own (`LiveIo` keeps the deadline claim until the CQE arrives).
    fn deadline_expired(&self, flight: &ReadFlight) -> LocalDbError {
        self.credit.state.note_read_timeout(flight.node);
        deadline_error("remote read I/O deadline expired")
    }
    pub(crate) fn try_result(&self) -> Result<Option<Vec<Bytes>>, LocalDbError> {
        // Do not allocate a result vector until all constituent operations have
        // completed. The original slot order (including duplicates) is retained.
        for (flight, _) in &self.parts {
            if !flight._credit.state.flight_ready[flight.slot].is_ready() {
                return Ok(None);
            }
            let result = flight.completion.result.lock();
            match result.as_ref() {
                None => return Ok(None),
                Some(Err(error)) => {
                    if error.kind() == std::io::ErrorKind::TimedOut {
                        // One caller-visible timeout, counted once, here.
                        self.credit.state.note_read_timeout(flight.node);
                    }
                    return Err(copied_read_error(error));
                }
                Some(Ok(_)) => {}
            }
        }
        let mut values = Vec::with_capacity(self.parts.len());
        for (flight, slot) in &self.parts {
            let result = flight.completion.result.lock();
            let Some(Ok(members)) = result.as_ref() else {
                unreachable!("a completed flight cannot change");
            };
            let Some(member) = members.get(*slot) else {
                return Err(self.failure("remote read count mismatch"));
            };
            values.push(member.clone());
        }
        // Acquire pairs with begin_poison even if every flight was already
        // complete when publication failed.
        if self.credit.state.failed.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned"));
        }
        Ok(Some(values))
    }

    pub(crate) fn finish(self) -> ReadCompletion {
        for (flight, _) in &self.parts {
            let state = &flight._credit.state;
            // As in native, load never fails the read: only the caller's
            // deadline or a failed or stopped authority ends this wait. The
            // alarm rechecks health and the deadline; a flight that is still
            // outstanding at its deadline returns TimedOut and keeps its
            // buffer until the terminal CQE.
            loop {
                if state.failed.load(Ordering::Acquire) || state.stopped.load(Ordering::Acquire) {
                    return Err(LocalDbError::new("read authority is poisoned or closed"));
                }
                // A published completion is success: the payload is in hand.
                if state.flight_ready[flight.slot].is_ready() {
                    break;
                }
                let now = Instant::now();
                if now >= self.deadline {
                    return Err(self.deadline_expired(flight));
                }
                let wake = flight
                    .io_deadline()
                    .map_or(now + self.timeout, |deadline| {
                        deadline.min(now + self.timeout)
                    })
                    .min(self.deadline);
                if state.flight_ready[flight.slot].wait_until(wake) {
                    break;
                }
                if flight
                    .io_deadline()
                    .is_some_and(|deadline| Instant::now() >= deadline)
                {
                    return Err(self.deadline_expired(flight));
                }
            }
        }
        let result = self
            .try_result()?
            .ok_or_else(|| self.failure("remote read did not complete"))?;
        if let Some(trace) = &self.trace {
            trace.event("request_result_delivered");
        }
        if self.credit.state.failed.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned"));
        }
        Ok(result)
    }
}
impl Drop for ReadRequest {
    fn drop(&mut self) {
        // All flight Arcs in parts remain live until this Drop returns, so
        // slots cannot be reused before their subscriptions are removed.
        if let Some(subscription) = self.subscription.take() {
            for slot in subscription.slots {
                self.credit.state.flight_ready[slot].unsubscribe(&subscription.signal);
            }
        }
    }
}
#[cfg_attr(
    test,
    allow(dead_code, reason = "lane-only test hooks until lane removal")
)]
impl ReadService {
    /// Number of owner endpoints this service reads from.
    pub(crate) fn owner_count(&self) -> usize {
        // Built from `config.endpoints.len()` at construction; the node index
        // `ReadBatch` groups by is exactly this vector's index.
        self.next.len()
    }

    /// Charge of one member; callers keep the result.
    fn plan_member(&self, position: &PhysicalValueAddress) -> Result<MemberPlan, LocalDbError> {
        Ok(MemberPlan {
            charge: member_charge(position)?,
        })
    }

    /// True while the finite read profile still selects reads.
    ///
    /// One relaxed load and no read-modify-write: a spent sample disarms every
    /// per-read timer that gates on it.
    pub(crate) fn profile_timing(&self) -> bool {
        self.state.diagnostics.timing()
    }

    /// Backpressure error that records why admission was refused.
    fn backpressure(&self, cause: &AtomicU64) -> LocalDbError {
        cause.fetch_add(1, Ordering::Relaxed);
        LocalDbError::new(BACKPRESSURE)
    }

    /// Backpressure from a lane whose inline flight holds it. The caller must
    /// wait on that lane's retirement, not on the admission generation; see
    /// [`LANE_INLINE`].
    fn lane_inline_backpressure(&self, cause: &AtomicU64) -> LocalDbError {
        cause.fetch_add(1, Ordering::Relaxed);
        LocalDbError::new(LANE_INLINE)
    }

    /// Backpressure from the per-owner byte share, counted on the owner whose
    /// retained bytes split the wave.
    fn owner_backpressure(&self, node: usize) -> LocalDbError {
        self.state
            .diagnostics
            .admission_retry_owner_bytes
            .fetch_add(1, Ordering::Relaxed);
        if let Some((_, owner)) = self.state.owner_diagnostics.get(node) {
            owner
                .admission_retry_owner_bytes
                .fetch_add(1, Ordering::Relaxed);
        }
        LocalDbError::new(BACKPRESSURE)
    }

    /// Byte charge this owner may take in one wave now.
    ///
    /// An owner that retains nothing may use the whole global remainder, so a
    /// page wider than the share still goes in one wave. Otherwise the wave is
    /// bounded by the owner's remaining share and by the global remainder.
    fn available_wave_bytes(&self, node: usize) -> usize {
        let max_bytes = self.max_bytes();
        let global = max_bytes.saturating_sub(self.state.retained_bytes());
        let owner = self.state.retained_owner_bytes(node);
        if owner == 0 {
            global
        } else {
            self.state
                .owner_byte_share(max_bytes)
                .saturating_sub(owner)
                .min(global)
        }
    }

    /// One batched page decoded by the fixed decode pool.
    pub(crate) fn note_decode_pool_batch(&self) {
        self.state
            .diagnostics
            .decode_pool_batches
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One batched page decoded inline on the caller.
    pub(crate) fn note_decode_inline_batch(&self) {
        self.state
            .diagnostics
            .decode_inline_batches
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Queue wait of one pooled batch, summed over its chunks.
    pub(crate) fn note_decode_pool_wait(&self, nanos: u64) {
        self.state
            .diagnostics
            .decode_pool_queue_wait_ns
            .fetch_add(nanos, Ordering::Relaxed);
    }

    /// One flight's fixed metadata: its signal, its slot's weak reference and
    /// the completion cell. The registry's own key/weak/bit arrays are charged
    /// separately through [`FlightRegistry::SLOT_BYTES`].
    const FLIGHT_SLOT_BYTES: usize = std::mem::size_of::<ReadFlight>()
        + std::mem::size_of::<FlightCompletion>()
        + std::mem::size_of::<FlightSignal>()
        + 3 * std::mem::size_of::<usize>();
    /// Smallest pending byte budget that can serve one direct member crossing
    /// a block boundary: fixed overhead, one member's metadata and the
    /// aligned read plus its 4095-byte plan slack.
    pub(super) const MIN_FLIGHT_BYTES: usize = 512 + MIN_MEMBER_BYTES + 3 * 256 + 12_287;

    /// Per-owner flight slots are capped only by the global request and byte
    /// budget, never divided by the owner count: a skewed read load must use
    /// the global pending budget instead of refusing one owner while another
    /// owner's slots are idle.
    fn flight_slot_layout(
        max_pending_reads: usize,
        max_pending_read_bytes: usize,
        owners: usize,
    ) -> Result<(usize, usize, usize), LocalDbError> {
        let owners = owners.max(1);
        let registry_bytes = owners * std::mem::size_of::<FlightRegistry>();
        let per_slot = Self::FLIGHT_SLOT_BYTES + FlightRegistry::SLOT_BYTES + 512;
        let metadata_budget = max_pending_read_bytes
            .saturating_sub(registry_bytes)
            .saturating_sub(MIN_MEMBER_BYTES)
            .saturating_sub(3 * 256);
        let owner_flight_slots = max_pending_reads
            .min(metadata_budget / owners.saturating_mul(per_slot))
            .max(1);
        let flight_slots = owner_flight_slots.saturating_mul(owners);
        let flight_metadata_bytes = flight_slots
            .saturating_mul(per_slot)
            .saturating_add(registry_bytes);
        if flight_metadata_bytes >= max_pending_read_bytes {
            // Per-owner registries make this reachable at the configured
            // minimum budget with many owners. Fail the open by name instead
            // of opening an authority whose every read is refused.
            return Err(LocalDbError::new(
                "read flight metadata exceeds the pending read byte budget",
            ));
        }
        Ok((owner_flight_slots, flight_slots, flight_metadata_bytes))
    }

    #[allow(
        clippy::expect_used,
        reason = "the client list is sized to endpoints times read lanes before this loop"
    )]
    pub(super) fn from_clients(
        config: &RemoteDatabaseConfig,
        epoch: u64,
        clients: Vec<Client>,
        recovery_stats: &mut RecoveryStats,
        first_failure: Arc<std::sync::OnceLock<super::FirstFailure>>,
    ) -> Result<Self, LocalDbError> {
        let owners = config.endpoints.len().max(1);
        // Each owner may use up to the configured global request bound of
        // flight slots, so a skewed owner is limited only by the admission
        // budget, not by an equal split of slots. The global request and byte
        // limits stay the plateau. Admission also keeps one byte counter per
        // owner as a fairness reservation inside the global byte cap, so one
        // page wave is not split by another owner's charge.
        let (owner_flight_slots, flight_slots, flight_metadata_bytes) = Self::flight_slot_layout(
            config.max_pending_reads,
            config.max_pending_read_bytes,
            owners,
        )?;
        let read_lanes = config.effective_read_lanes();
        let fleet_lanes = config
            .max_pending_reads
            .div_ceil(crate::distributed::tcp::live_read::LIVE_READ_LANE_REQUESTS)
            .max(1);
        let lane_bias_limit = fleet_lanes.div_ceil(owners).clamp(1, read_lanes);
        let state = Arc::new(State {
            failed: AtomicBool::new(false),
            first_failure,
            pin_read_lanes: config.pin_read_lanes,
            lane_pin_cpus: (0..owners * read_lanes)
                .map(|_| OnceLock::new())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            live_inline_reads: config.live_nvme.inline_reads,
            max_inline_reads_per_lane: config.max_inline_reads_per_lane,
            read_lanes,
            serving_generation: Arc::new(AtomicU64::new(epoch)),
            live_drains: AtomicUsize::new(0),
            live_unreleased: Mutex::new(Vec::new()),
            live_pool: Mutex::new(None),
            stopped: AtomicBool::new(false),
            admission: Admission::new(owners),
            admission_paused: AtomicBool::new(false),
            direct_pool: Mutex::new(None),
            #[cfg(test)]
            admission_wait_pause: Mutex::new(None),
            flight_ready: (0..flight_slots)
                .map(|_| FlightSignal::new())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            inline_wakers: (0..flight_slots)
                .map(|_| Mutex::new(Weak::new()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            live_read_submissions: AtomicU64::new(0),
            // One completion shard per owner lane: the global set covers every
            // lane of every owner, an owner's set covers that owner's lanes.
            diagnostics: ReadDiagnostics::with_lanes(owners * read_lanes),
            trace: Arc::new(ReadTrace::default()),
            owner_diagnostics: config
                .endpoints
                .iter()
                .map(|endpoint| (endpoint.partition, ReadDiagnostics::with_lanes(read_lanes)))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            flights: (0..owners)
                .map(|node| FlightRegistry::new(node * owner_flight_slots, owner_flight_slots))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            lane_work: (0..owners)
                .map(|_| Arc::new(LaneWorkWait::new()))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            lane_bias_limit,
            coalesced_members: AtomicU64::new(0),
            flight_metadata_bytes,
            #[cfg(test)]
            inline_leader_pause: Mutex::new(None),
            #[cfg(test)]
            inline_follower_pause: Mutex::new(None),
            #[cfg(test)]
            worker_shutdown_waiting: (0..owners)
                .map(|_| AtomicBool::new(false))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            #[cfg(test)]
            inline_retirement_pause: Mutex::new(None),
            #[cfg(test)]
            inline_pause: Mutex::new(None),
            #[cfg(test)]
            completion_pause: Mutex::new(None),
            #[cfg(test)]
            reactor_pause: (0..owners * read_lanes)
                .map(|_| Mutex::new(None))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            #[cfg(test)]
            idle_wait_enters: test_support::IdleWaitEnters::new(owners * read_lanes),
            #[cfg(test)]
            idle_spin_hits: AtomicU64::new(0),
            #[cfg(test)]
            idle_parks: AtomicU64::new(0),
        });
        let mut service = Self {
            state,
            direct: None,
            lanes: Vec::new().into_boxed_slice(),
            reactors: Vec::new().into_boxed_slice(),
            owner_pins: Vec::with_capacity(owners),
            thread: Mutex::new(Vec::new()),
            next: (0..owners).map(|_| AtomicUsize::new(0)).collect(),
            max_requests: config.max_pending_reads,
            max_bytes: config
                .max_pending_read_bytes
                .saturating_sub(flight_metadata_bytes),
            timeout: config.timeout,
            #[cfg(test)]
            test_max_bytes: AtomicUsize::new(usize::MAX),
            #[cfg(test)]
            test_timeout_ns: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            test_inline_reads: std::sync::atomic::AtomicU8::new(0),
        };
        let mut clients = clients.into_iter();
        let mut lanes_by_owner = Vec::with_capacity(owners);
        let mut reactors = Vec::with_capacity(owners);
        let mut direct_startups = Vec::with_capacity(owners);
        for node in 0..owners {
            let base = node * read_lanes;
            let mut lanes = Vec::with_capacity(read_lanes);
            let mut lane_inboxes = Vec::with_capacity(read_lanes);
            let pin_client = clients.next().expect("sized client list");
            recovery_stats.add_connection(pin_client.connect_profile());
            if let Some(pool) = pin_client.read_lane_context().2 {
                *service.state.live_pool.lock() = Some(pool);
            }
            let owner_pins = Arc::new(
                super::super::tcp::live_read::OwnerPins::new(
                    super::super::tcp::live_read::OWNER_PIN_CAPACITY,
                    Some(pin_client),
                )
                .map_err(transport_error)?,
            );
            service.owner_pins.push(Arc::clone(&owner_pins));
            for _ in 0..read_lanes {
                let client = clients.next().expect("sized client list");
                recovery_stats.add_connection(client.connect_profile());
                let (counters, io_timeout, pool, connect_timeout_ms) = client.read_lane_context();
                let wal_file_bytes = config.storage.wal_file_bytes;
                let client = Arc::new(Mutex::new(client));
                let index = base + lanes.len();
                let scheduling = Arc::new(LaneScheduling::new_shared(Arc::clone(
                    &service.state.lane_work[node],
                )));
                let control_turn = ControlTurn::default();
                let mut live_cache = super::super::tcp::live_read::LiveReadCache::default();
                live_cache
                    .set_lane_context(counters, io_timeout, pool, connect_timeout_ms)
                    .map_err(transport_error)?;
                live_cache.set_wal_file_bytes(wal_file_bytes);
                live_cache.set_grant_capacity(config.read_grants_per_lane);
                live_cache.set_owner_pins(Arc::clone(&owner_pins));
                live_cache.set_owner_lane(index);
                live_cache.set_authority_handle(Arc::clone(&service.state.serving_generation));
                live_cache.set_control_turn(control_turn.clone());
                let driver = Arc::new(Mutex::new(ReactorLane {
                    #[cfg(test)]
                    node,
                    live_cache: Some(live_cache),
                }));
                let driver_changed = Arc::new(parking_lot::Condvar::new());
                // The lane's bounded inbox exists before its worker, so a
                // caller offers into the lane directly and the owner reactor
                // is left out of the admission path.
                let (sender, lane_receiver) =
                    mpsc::sync_channel::<LiveLaneCommand>(owner_flight_slots);
                let inbox = Arc::new(LaneInbox {
                    sender,
                    depth: Arc::new(AtomicUsize::new(0)),
                    waker: live_lane::LaneWaker::default(),
                });
                let lane = Lane {
                    index,
                    client,
                    outstanding: Arc::new(AtomicUsize::new(0)),
                    scheduling,
                    driver,
                    driver_changed,
                    driver_waiters: Arc::new(AtomicUsize::new(0)),
                    #[cfg(test)]
                    driver_park_count: Arc::new(AtomicUsize::new(0)),
                    inline_owner: Arc::new(AtomicBool::new(false)),
                    control_turn,
                    inbox,
                };
                let release_sender = lane.inbox.sender.clone();
                let release_waker = lane.inbox.waker.clone();
                owner_pins.register_lane(
                    index,
                    Arc::new(move || {
                        let _ = release_sender.try_send(LiveLaneCommand::ReleasePin);
                        if let Some(waker) = release_waker.get() {
                            let _ = waker.wake();
                        }
                    }),
                );
                lane_inboxes.push((lane.clone(), lane_receiver));
                // Startup owns the lending slot once, before any caller can
                // reach the lane: it builds the cache's waker and returns the
                // same cache. Running it here, instead of inside the lane
                // worker, keeps the first inline probe from racing a startup
                // turn for the token.
                if let Err(error) = live_lane::start(&lane) {
                    super::record_first_failure(
                        &service.state.first_failure,
                        None,
                        None,
                        "live_read_waker",
                        &error,
                    );
                    return Err(transport_error(error));
                }
                if let Err(error) =
                    live_lane::prefetch_live_exports(&lane, epoch, service.state.as_ref())
                {
                    super::record_first_failure(
                        &service.state.first_failure,
                        None,
                        None,
                        "live_archive_open",
                        &error,
                    );
                    return Err(transport_error(error));
                }
                lanes.push(lane);
            }
            let pin_queues = {
                let client = lock_metrics::mutex_lock(LockClass::ReadClient, &lanes[0].client);
                client.lane_pin_queues()
            };
            let owner_pin_cpus = match pin_queues {
                Some(queues) => {
                    super::super::tcp::live_archive::log_lane_map(
                        read_lanes,
                        queues.archive.as_deref(),
                        queues.current.as_deref(),
                    );
                    super::super::tcp::live_archive::lane_pin_cpus(
                        read_lanes,
                        queues.archive.as_deref(),
                        queues.current.as_deref(),
                    )
                }
                None => {
                    super::super::tcp::live_archive::log_lane_map(read_lanes, None, None);
                    vec![None; read_lanes]
                }
            };
            for (lane, cpu) in owner_pin_cpus.into_iter().enumerate() {
                let _ = service.state.lane_pin_cpus[base + lane].set(cpu);
            }
            // At most owners * (owner_flight_slots + 1) fixed reactor slots.
            // The global request credit bounds aggregate occupancy; one owner
            // can use only its own share of the fixed slots.
            let (sender, receiver) = mpsc::sync_channel(owner_flight_slots + 1);
            let state = service.state.clone();
            let thread = thread::Builder::new()
                .name(format!("wal-read-reactor-{node}"))
                .spawn(move || {
                    drive_live_reads(
                        state,
                        receiver,
                        lane_inboxes,
                        node,
                        base,
                        epoch,
                        owner_flight_slots,
                    );
                });
            match thread {
                Ok(thread) => {
                    service.thread.get_mut().push(thread);
                    direct_startups.push(direct::OwnerStartup {
                        client: Arc::clone(&lanes[0].client),
                        owner_pins: Arc::clone(&owner_pins),
                    });
                    lanes_by_owner.push(RwLock::new(lanes));
                    reactors.push(ReactorHandle::new(sender));
                }
                Err(error) => return Err(LocalDbError::component(error)),
            }
        }
        service.lanes = lanes_by_owner.into_boxed_slice();
        service.reactors = reactors.into_boxed_slice();
        let polled = config.live_nvme.queue_geometry.poll_queues > 0;
        let direct = direct::DirectReads::new(
            Arc::clone(&service.state),
            epoch,
            config.storage.wal_file_bytes,
            config.max_pending_reads,
            config.max_pending_read_bytes,
            polled,
            config.read_grants_per_lane,
            config.timeout,
            direct_startups,
        )?;
        service.direct = Some(Arc::new(direct));
        Ok(service)
    }
    #[cfg(test)]
    fn pause_idle_nvmeof(&self, allow_failed: bool) -> Result<AdmissionPause, LocalDbError> {
        if (!allow_failed && self.failed()) || self.state.stopped.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        // SeqCst: the pause handshake compares these counters in a total order
        // with `admission_paused`; the second read closes the window in which a
        // reservation lands after the flag is set.
        if self.state.retained_counts_seqcst() != (0, 0) {
            return Err(LocalDbError::new(
                "finish or drop outstanding reads before changing NVMe-oF",
            ));
        }
        // SeqCst: an admission reserves with SeqCst and rechecks this flag
        // with SeqCst, so one side of the handshake always observes the other.
        if self.state.admission_paused.swap(true, Ordering::SeqCst) {
            return Err(LocalDbError::new(
                "finish or drop outstanding reads before changing NVMe-oF",
            ));
        }
        if self.state.retained_counts_seqcst() != (0, 0) {
            // SeqCst: same handshake; this caller owns the flag it just set.
            self.state.admission_paused.store(false, Ordering::SeqCst);
            // Admissions refused by the transient pause refunded silently, so
            // they did not wake anyone. Wake waiters now that the pause ended.
            self.state.wake_all_admission_waiters();
            return Err(LocalDbError::new(
                "finish or drop outstanding reads before changing NVMe-oF",
            ));
        }
        Ok(AdmissionPause(self.state.clone()))
    }

    /// Ask one owner's bounded lane actors to release idle victim grants.
    /// Full, closed, failed or timed-out lanes defer this retirement pass.
    /// When a victim is still pinned, wait on the owner pin set's release
    /// notification and retry; no spin loop or sleep.
    pub(super) fn evict_retirement_grants(
        &self,
        node: usize,
        generation: u64,
        files: &super::super::tcp::live_read::WalFileOffsets,
    ) -> bool {
        let direct_ok = self
            .direct
            .as_ref()
            .is_none_or(|direct| direct.evict_retirement_grants(node, generation, files));
        let lanes_ok = self.evict_retirement_grants_legacy(node, generation, files);
        direct_ok && lanes_ok
    }

    /// Evict one owner's victim grants from the legacy lane caches. Removed
    /// with the lane path.
    fn evict_retirement_grants_legacy(
        &self,
        node: usize,
        generation: u64,
        files: &super::super::tcp::live_read::WalFileOffsets,
    ) -> bool {
        let lanes = self.lanes.get(node).map_or(0, |lanes| lanes.read().len());
        let sender = self.reactors.get(node).and_then(ReactorHandle::sender);
        let Some(sender) = sender.filter(|_| lanes != 0) else {
            return false;
        };
        let deadline = Instant::now() + self.timeout();
        loop {
            let (reply, responses) = mpsc::sync_channel(lanes);
            let request = Arc::new(RetirementEviction {
                generation,
                files: files.clone(),
                reply,
            });
            if sender
                .try_send(ReadCommand::EvictRetirement(request))
                .is_err()
            {
                return false;
            }
            let mut all_released = true;
            for _ in 0..lanes {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() || !matches!(responses.recv_timeout(remaining), Ok(true)) {
                    all_released = false;
                    break;
                }
            }
            if all_released {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            let Some(pins) = self.owner_pins.get(node) else {
                return false;
            };
            let Some(fd) = pins.retirement_wake_fd() else {
                return false;
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !Self::wait_fd_readable(fd, remaining) {
                return false;
            }
            pins.drain_retirement_wake();
        }
    }

    /// Wait until `fd` is readable or `timeout` elapses. The owner pin set
    /// wakes this eventfd when a pin reference drops to zero.
    fn wait_fd_readable(fd: std::os::unix::io::RawFd, timeout: Duration) -> bool {
        let mut pollfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let millis = timeout.as_millis().min(i32::MAX as u128) as i32;
        loop {
            // SAFETY: `pollfd` is a valid stack value and `fd` is a live
            // eventfd owned by the owner pin set for the duration of this call.
            let result = unsafe { libc::poll(&mut pollfd, 1, millis) };
            if result < 0 {
                let error = std::io::Error::last_os_error();
                if error.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return false;
            }
            return result > 0 && (pollfd.revents & libc::POLLIN) != 0;
        }
    }

    /// Pause new admissions and retire every lane's cached live file grants.
    /// Outstanding callers receive an explicit retryable error instead of
    /// relinquishing their read/cut pins on their behalf.
    #[cfg(test)]
    pub(super) fn pause_live_for_retirement(&self) -> Result<AdmissionPause, LocalDbError> {
        let pause = self.pause_idle_nvmeof(false)?;
        if let Some(direct) = &self.direct {
            direct.quiesce()?;
        }
        let lanes = self
            .lanes
            .iter()
            .map(|lanes| lanes.read().len())
            .sum::<usize>();
        let senders = self
            .reactors
            .iter()
            .filter_map(ReactorHandle::sender)
            .collect::<Vec<_>>();
        if lanes == 0 || senders.is_empty() {
            return Err(LocalDbError::new(
                "live read lanes unavailable for retirement",
            ));
        }
        let (reply, responses) = mpsc::sync_channel(lanes);
        for sender in senders {
            match sender.try_send(ReadCommand::DrainLive(reply.clone())) {
                Ok(()) => {}
                Err(mpsc::TrySendError::Full(_)) => {
                    return Err(LocalDbError::new(
                        "live read grant drain is busy; retry retirement",
                    ));
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    self.state.poison();
                    return Err(LocalDbError::new(
                        "live read reactor stopped during grant drain",
                    ));
                }
            }
        }
        drop(reply);
        let deadline = Instant::now() + self.timeout();
        for _ in 0..lanes {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(LocalDbError::new(
                    "live read grant drain timed out; retry retirement",
                ));
            }
            match responses.recv_timeout(remaining) {
                Ok(result) => result.map_err(LocalDbError::new)?,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(LocalDbError::new(
                        "live read grant drain timed out; retry retirement",
                    ));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.state.poison();
                    return Err(LocalDbError::new("live read grant drain lost a lane"));
                }
            }
        }
        Ok(pause)
    }

    pub(super) fn ensure_idle(&self) -> Result<(), LocalDbError> {
        if self.state.retained_requests() != 0 {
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
    ///
    /// A poisoned engine carries its own cause; the value path calls this before
    /// any retry so that cause is returned as itself instead of being retried and
    /// relabelled.
    pub(crate) fn ensure_healthy(&self) -> Result<(), LocalDbError> {
        if self.failed() || self.state.stopped.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        Ok(())
    }
    #[cfg(test)]
    pub(super) fn lane_client(&self, node: usize, lane: usize) -> Arc<Mutex<Client>> {
        self.lanes[node].read()[lane].client.clone()
    }
    /// Live read submissions so far, inline and lane alike.
    #[cfg(test)]
    pub(super) fn live_read_submissions_for_test(&self) -> u64 {
        self.state.live_read_submissions.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn direct_rings_created_for_test(&self) -> usize {
        self.direct
            .as_ref()
            .map_or(0, |direct| direct.rings_created_for_test())
    }
    /// Park the next admission wait before it blocks. Returns (entered,
    /// resume): the waiter reports the credit count and generation it observed
    /// under the park lock, then blocks until `resume` is sent. One shot.
    #[cfg(test)]
    pub(super) fn pause_admission_wait(
        &self,
    ) -> (mpsc::Receiver<(usize, u64)>, mpsc::SyncSender<()>) {
        let (entered, parked) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.state.admission_wait_pause.lock() = Some((entered, released));
        (parked, resume)
    }
    pub(super) fn profiles(
        &self,
        enabled: bool,
        reset: bool,
    ) -> Result<Vec<super::super::tcp::ConnectionProfile>, LocalDbError> {
        self.lanes
            .iter()
            .map(|lanes| {
                let mut profile = super::super::tcp::ConnectionProfile::default();
                for lane in lanes.read().iter() {
                    profile.add(
                        lane.client
                            .lock()
                            .connection_profile(enabled, reset)
                            .map_err(LocalDbError::component)?,
                    );
                }
                Ok(profile)
            })
            .collect()
    }
    pub(super) fn stop(&self) -> Result<(), LocalDbError> {
        let direct_result = match &self.direct {
            Some(direct) => direct.stop(),
            None => Ok(()),
        };
        self.stop_actor();
        for lanes in &self.lanes {
            lanes.write().clear();
        }
        // A lane that could not release its owner pins parked its client here.
        // The client owns the control session, so it must drop for the owner to
        // release those pins (`release_session_pins`); nothing else drains this
        // list before the whole service does.
        self.state.live_unreleased.lock().clear();
        if self.state.failed.load(Ordering::Acquire) {
            let pool = self.state.live_pool.lock().clone();
            if let Some(pool) = pool {
                // The read service is stopped and every lane cache is gone;
                // disconnect idle controllers before a poisoned process exits.
                let _ = pool.shutdown_each(self.timeout);
            }
        }
        direct_result
    }
    fn stop_actor(&self) {
        self.state.stopped.store(true, Ordering::Release);
        self.state.notify_batches();
        self.state.wake_inline_flights();
        self.notify_admission();
        self.state.wake_lane_work();
        // A lane keeps its inbox sender alive (the worker holds its lane), so
        // its channel never disconnects. One wake per lane makes an idle
        // worker recheck `stopped` at once instead of after its grant-release
        // timeout. A full inbox means the worker has queued work and will see
        // `stopped` at its next loop; no wake is needed or lost.
        for lanes in &self.lanes {
            for lane in lanes.read().iter() {
                if lane.inbox.sender.try_send(LiveLaneCommand::Wake).is_ok() {
                    #[cfg(test)]
                    self.state.idle_wait_enters.stop_wake(lane.index);
                }
            }
        }
        for reactor in &self.reactors {
            reactor.clear();
        }
        // Serialize all shutdown callers through the join, so a second caller
        // returns only after the reactor's terminal completions.
        let mut thread_guard = self.thread.lock();
        for thread in thread_guard.drain(..) {
            if thread.join().is_err() {
                self.poison();
            }
        }
        // Join any caller-owned lane before the authority directory lock drops.
        for lanes in &self.lanes {
            for lane in lanes.read().iter() {
                drop(lane.client.lock());
            }
        }
    }

    /// Stop value delivery without taking read-side notification locks.
    /// Failure finalization performs the existing wakeups after publication
    /// locks have been dropped.
    pub(super) fn begin_poison(&self) {
        self.state.failed.store(true, Ordering::Release);
    }

    pub(super) fn poison(&self) {
        self.state.poison();
    }

    /// Close must wake every waiter, registered or not yet parked.
    fn notify_admission(&self) {
        self.state.wake_all_admission_waiters();
    }

    pub(crate) fn admission_generation(&self) -> u64 {
        self.state.admission_generation()
    }

    /// Start a read-trace call record; `state` is private to this module, so the
    /// concurrent facade reaches the trace through here.
    pub(in crate::distributed::remote_db) fn begin_trace(
        &self,
        caller_id: u64,
        members: usize,
    ) -> Option<ReadTraceCallGuard> {
        self.state.trace.begin(caller_id, members)
    }

    /// Wait until read credit changes after `observed`. `None` waits without
    /// a load deadline, as a native read never fails because of load: every
    /// held credit is released by its read's completion, failure or per-I/O
    /// timeout, and every release, poison, stop and unpause bumps the
    /// generation before notifying, so no wakeup is lost.
    pub(crate) fn wait_admission(
        &self,
        observed: u64,
        deadline: Option<Instant>,
    ) -> Result<(), LocalDbError> {
        self.state.wait_admission(observed, deadline)
    }
    /// Mark one lane of this owner as waiting for lane work: new inline
    /// admissions on that lane are refused until the returned guard drops.
    /// Other lanes of the owner keep admitting inline reads. The guard is held
    /// across the lane-work retry so a new inline flight cannot take the lane
    /// the waiter just drained.
    pub(crate) fn lane_work_priority(&self, node: usize) -> Option<LaneWorkPriority> {
        let lanes = self.lanes.get(node)?;
        let lanes = lock_metrics::rwlock_read(LockClass::ReadLanes, lanes);
        if lanes.is_empty() {
            return None;
        }
        let biased = self
            .state
            .lane_work
            .get(node)
            .is_some_and(|work| work.lane_bias.load(Ordering::Acquire));
        let limit = if biased {
            self.state.lane_bias_limit.min(lanes.len())
        } else {
            lanes.len()
        };
        // Relaxed: round robin is only a fairness hint, not ownership.
        let index = self.next[node].load(Ordering::Relaxed) % limit;
        Some(LaneWorkPriority::new(Arc::clone(&lanes[index].scheduling)))
    }

    /// Wait event-driven, bounded only by the request deadline, until the
    /// priority lane can admit lane work or the authority stops. If the lane
    /// closed, retarget the priority to another open lane of `node`.
    pub(crate) fn wait_lane_work_ready(
        &self,
        node: usize,
        priority: &mut LaneWorkPriority,
        deadline: Instant,
    ) -> bool {
        let Some(lanes) = self.lanes.get(node) else {
            return false;
        };
        let Some(wait) = self.state.lane_work.get(node) else {
            return false;
        };
        if !priority.scheduling.is_open() {
            let replacement = {
                let lanes = lock_metrics::rwlock_read(LockClass::ReadLanes, lanes);
                let biased = self
                    .state
                    .lane_work
                    .get(node)
                    .is_some_and(|work| work.lane_bias.load(Ordering::Acquire));
                let limit = if biased {
                    self.state.lane_bias_limit.min(lanes.len())
                } else {
                    lanes.len()
                };
                lanes[..limit]
                    .iter()
                    .find(|lane| lane.scheduling.is_open())
                    .map(|lane| Arc::clone(&lane.scheduling))
            };
            let Some(replacement) = replacement else {
                return false;
            };
            priority.retarget(replacement);
        }
        wait.wait_until_ready(&priority.scheduling, &self.state, deadline)
    }
    /// A blocking scalar caller can own an idle lane directly. Deferred reads
    /// retain the reactor path; no active lane or outstanding credit is stolen.
    #[cfg(test)]
    pub(crate) fn read_inline(
        &self,
        node: usize,
        position: &PhysicalValueAddress,
        extra_bytes: usize,
    ) -> Result<Option<Vec<Bytes>>, LocalDbError> {
        let deadline = Instant::now() + self.timeout();
        self.read_inline_before(node, position, extra_bytes, deadline)
    }

    /// Own an idle lane for one member read under the caller's absolute
    /// deadline. The lane clamps its flight to `min(io_timeout, remaining)`.
    pub(crate) fn read_inline_before(
        &self,
        node: usize,
        position: &PhysicalValueAddress,
        extra_bytes: usize,
        deadline: Instant,
    ) -> Result<Option<Vec<Bytes>>, LocalDbError> {
        self.read_inline_traced(node, position, extra_bytes, deadline, None)
    }

    /// Whether this service serves reads through the direct per-thread ring
    /// path instead of the legacy lane path.
    pub(crate) fn has_direct_reads(&self) -> bool {
        self.direct.is_some()
    }

    /// Read one member on a private ring owned by this calling thread.
    pub(crate) fn read_member_before(
        &self,
        node: usize,
        position: &PhysicalValueAddress,
        extra_bytes: usize,
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Vec<Bytes>, LocalDbError> {
        let direct = self
            .direct
            .as_ref()
            .ok_or_else(|| LocalDbError::new("direct read service unavailable"))?;
        direct.read_members(
            &[(node, *position)],
            extra_bytes,
            deadline,
            trace,
            self.max_requests,
            self.max_bytes(),
        )
    }

    /// Read several members of one page on a private ring owned by this
    /// calling thread. Members are `(owner node, address)` in input order.
    pub(crate) fn read_members_before(
        &self,
        members: &[(usize, PhysicalValueAddress)],
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Vec<Bytes>, LocalDbError> {
        let direct = self
            .direct
            .as_ref()
            .ok_or_else(|| LocalDbError::new("direct read service unavailable"))?;
        direct.read_members(
            members,
            0,
            deadline,
            trace,
            self.max_requests,
            self.max_bytes(),
        )
    }

    fn read_inline_traced(
        &self,
        node: usize,
        position: &PhysicalValueAddress,
        extra_bytes: usize,
        deadline: Instant,
        trace: Option<&ReadTraceChild>,
    ) -> Result<Option<Vec<Bytes>>, LocalDbError> {
        if self.failed() || self.state.stopped.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        if self.live_inline_reads() {
            return self.read_live_inline(node, position, extra_bytes, deadline, trace);
        }
        Ok(None)
    }
    /// Test helpers that submit one position under the service timeout.
    #[cfg(test)]
    pub(crate) fn submit_positions(
        &self,
        node: usize,
        positions: &[PhysicalValueAddress],
        trace: Option<ReadTraceChild>,
    ) -> Result<ReadRequest, LocalDbError> {
        let deadline = Instant::now() + self.timeout();
        self.submit_positions_before(node, positions, trace, deadline)
    }
    /// Submit under the caller's absolute deadline, so every flight and every
    /// admission retry is charged to one budget instead of a fresh timeout.
    pub(crate) fn submit_positions_before(
        &self,
        node: usize,
        positions: &[PhysicalValueAddress],
        trace: Option<ReadTraceChild>,
        deadline: Instant,
    ) -> Result<ReadRequest, LocalDbError> {
        self.submit_until(node, positions, 0, ReadContext { trace }, deadline)
    }
    fn submit_until(
        &self,
        node: usize,
        positions: &[PhysicalValueAddress],
        extra_bytes: usize,
        context: ReadContext,
        deadline: Instant,
    ) -> Result<ReadRequest, LocalDbError> {
        self.submit_until_planned(node, positions, extra_bytes, context, None, deadline)
    }
    #[allow(
        clippy::expect_used,
        clippy::too_many_arguments,
        reason = "each admission input is distinct and the flight slot is reserved before planning"
    )]
    fn submit_until_planned(
        &self,
        node: usize,
        positions: &[PhysicalValueAddress],
        extra_bytes: usize,
        context: ReadContext,
        planned: Option<PlannedMembers<'_>>,
        deadline: Instant,
    ) -> Result<ReadRequest, LocalDbError> {
        let timeout = self.timeout();
        let ReadContext { trace } = context;
        if let Some(trace) = &trace {
            trace.event("admission_started");
        }
        if self.failed() || self.state.stopped.load(Ordering::Acquire) {
            return Err(LocalDbError::new("read authority is poisoned or closed"));
        }
        if positions.is_empty() || positions.len() > MAX_REQUEST_MEMBERS {
            return Err(LocalDbError::new("read request count exceeds bound"));
        }
        // Each member's charge is computed once here, or by the batch that
        // owns the plans, and reused by the charge sum and every retry.
        let mut computed = SmallVec::<[MemberPlan; 32]>::new();
        let plans: &[MemberPlan] = if let Some(planned) = planned {
            planned.members
        } else {
            for position in positions {
                computed.push(self.plan_member(position)?);
            }
            &computed
        };
        if plans.len() != positions.len() {
            return Err(LocalDbError::new("read plan does not match request"));
        }
        let bytes = plans.iter().try_fold(extra_bytes + 512, |bytes, plan| {
            bytes
                .checked_add(plan.charge)
                .ok_or_else(|| LocalDbError::new("read budget overflow"))
        })?;
        if bytes > self.max_bytes() {
            return Err(LocalDbError::new(BYTE_BUDGET));
        }
        let Some(registry) = self.state.flights.get(node) else {
            return Err(LocalDbError::new("read reactor stopped"));
        };
        let mut missing = Vec::new();
        let mut parts: SmallVec<[(Option<Arc<ReadFlight>>, usize); 1]> =
            SmallVec::with_capacity(positions.len());
        // Duplicate positions of one request coalesce onto one flight member,
        // so the owner reads the position once and every slot answers from that
        // frame. A short request scans its distinct prefix, which stops at the
        // first differing field. A long request hashes instead: the scan is
        // quadratic, 32,640 comparisons for a full 256-member wave, while the
        // index stays linear. The index is preallocated to this wave's member
        // count with the registry's hasher, so it never grows inside the
        // admission; it is not retained past the wave, because the pending byte
        // budget reserves only fixed metadata at open and the per-member charge
        // already counts three hash buckets per member.
        let mut dedupe: Option<HashMap<PhysicalValueAddress, usize, PositionHashBuilder>> =
            (positions.len() > FlightRegistry::SMALL_REQUEST_MEMBERS)
                .then(|| HashMap::with_capacity_and_hasher(positions.len(), registry.hasher));
        for position in positions {
            if let Some((flight, slot)) = registry.find(node, position, true) {
                if let Some(trace) = &trace {
                    trace.event_io("coalesced_flight_slot", 0, flight.slot as u64);
                }
                parts.push((Some(flight), slot));
                continue;
            }
            let member = match dedupe.as_mut() {
                Some(index) => {
                    let member = missing.len();
                    let member = *index.entry(*position).or_insert_with(|| {
                        missing.push(*position);
                        member
                    });
                    #[cfg(test)]
                    registry.note_deduped_member();
                    member
                }
                None => {
                    let known = missing.iter().position(|known| known == position);
                    if let Some(member) = known {
                        member
                    } else {
                        missing.push(*position);
                        missing.len() - 1
                    }
                }
            };
            parts.push((None, member));
        }
        if let Some(trace) = &trace {
            trace.classify_members(
                parts
                    .iter()
                    .enumerate()
                    .filter_map(|(position, (flight, _))| flight.as_ref().map(|_| position)),
            );
        }
        let coalesced_members = positions.len() - missing.len();
        let new_request = usize::from(!missing.is_empty());
        let flight_slot = if new_request != 0 {
            // Prefer a claim in the first member's fingerprint window so the
            // flight is indexable; any free slot is used otherwise. The guard
            // releases the credit on every refusal below until the flight
            // exists.
            let slot = registry
                .claim_slot(node, &missing[0], &self.state.flight_ready)
                .ok_or_else(|| self.backpressure(&self.state.diagnostics.admission_retry_flight))?;
            Some(FlightSlotClaim::new(&self.state, node, slot))
        } else {
            None
        };
        let (reservation, lane) = {
            if self.state.admission_paused.load(Ordering::SeqCst) {
                return Err(self.backpressure(&self.state.diagnostics.admission_retry_paused));
            }
            let Some(lane_set) = self.lanes.get(node) else {
                return Err(LocalDbError::new("read reactor stopped"));
            };
            let lane_guard = lock_metrics::rwlock_read(LockClass::ReadLanes, lane_set);
            // Prefer an idle lane. Busy grouped reservations accept joined
            // work but ask their caller to hand progress back to the actor.
            // Relaxed: round robin is only a fairness hint, not ownership.
            let next = self.next[node].fetch_add(1, Ordering::Relaxed);
            let biased = self
                .state
                .lane_work
                .get(node)
                .is_some_and(|work| work.lane_bias.load(Ordering::Acquire));
            let lane_count = if biased {
                self.state.lane_bias_limit.min(lane_guard.len())
            } else {
                lane_guard.len()
            };
            let lane = if new_request == 0 {
                None
            } else {
                // The atomic admission keeps lane work and inline flights
                // exclusive. The refusal itself names the lane's inline flight,
                // so the caller waits on that flight's retirement; a lane that
                // refused for another reason keeps the generic backpressure.
                let mut inline_held = false;
                let mut admitted = None;
                for idle_only in [true, false] {
                    for offset in 0..lane_count {
                        let lane = &lane_guard[next.wrapping_add(offset) % lane_count];
                        if idle_only && lane.outstanding.load(Ordering::Acquire) != 0 {
                            continue;
                        }
                        match lane.scheduling.try_admit_lane_work() {
                            LaneWork::Admitted => {
                                // AcqRel: publish lane occupancy before the
                                // scheduling admission is relied on.
                                lane.outstanding.fetch_add(1, Ordering::AcqRel);
                                admitted = Some(lane.clone());
                                break;
                            }
                            LaneWork::Inline => inline_held = true,
                            LaneWork::Refused => {}
                        }
                    }
                    if admitted.is_some() {
                        break;
                    }
                }
                let lane = admitted.ok_or_else(|| {
                    if inline_held {
                        self.lane_inline_backpressure(&self.state.diagnostics.admission_retry_lane)
                    } else {
                        self.backpressure(&self.state.diagnostics.admission_retry_lane)
                    }
                })?;
                // The credit exists before any refusal can return, so every
                // early exit below releases the lane's outstanding count.
                Some(LaneAdmission {
                    credit: LaneCredit {
                        outstanding: lane.outstanding.clone(),
                        work: Some(lane.scheduling.clone()),
                        inline: false,
                    },
                    lane,
                })
            };
            drop(lane_guard);
            // Any refusal below refunds this reservation silently, so it does
            // not signal progress to the caller that is retrying. The owner
            // share is charged with the global pair in one step, so a page
            // wave is not split by another owner's retained bytes.
            let reservation = match self.state.reserve_for_owner(
                node,
                new_request,
                bytes,
                self.max_requests,
                self.max_bytes(),
            ) {
                Ok(reservation) => reservation,
                Err(ReserveRefusal::Owner) => {
                    return Err(self.owner_backpressure(node));
                }
                Err(ReserveRefusal::Global) => {
                    return Err(self.backpressure(&self.state.diagnostics.admission_retry_credit));
                }
            };
            // SeqCst: the pause sets its flag and then reads both counters, so
            // one side of this handshake always observes the other.
            if self.state.admission_paused.load(Ordering::SeqCst) {
                return Err(self.backpressure(&self.state.diagnostics.admission_retry_paused));
            }
            if self.failed() {
                return Err(LocalDbError::new("read authority is poisoned"));
            }
            if self.state.stopped.load(Ordering::Acquire) {
                return Err(LocalDbError::new("read authority is closed"));
            }
            (reservation, lane)
        };
        let credit = reservation.into_credit();
        if let Some(trace) = &trace {
            if let Some(lane) = &lane {
                trace.lane(
                    lane.lane.index,
                    flight_slot
                        .as_ref()
                        .expect("new request reserved its slot")
                        .slot,
                );
                trace.event("admitted");
            } else {
                trace.event("coalesced_existing_flight");
            }
        }
        let sampled = new_request != 0 && self.state.diagnostics.select();
        let flight = if let Some(lane) = lane {
            let mut claimed = flight_slot.expect("a new request reserves a flight slot");
            let slot = claimed.slot;
            self.state.flight_ready[slot].begin();
            let flight = Arc::new(ReadFlight {
                node,
                positions: SmallVec::from_slice(&missing),
                slot,
                inline: AtomicBool::new(false),
                inline_handback: AtomicBool::new(false),
                completion: FlightCompletion::new(),
                io_deadline: IoDeadline::new(),
                _credit: credit.clone(),
            });
            registry.insert(&flight);
            // The published flight owns the credit now; its Drop releases it.
            claimed.publish();
            let request = Request {
                lane: lane.lane.index,
                positions: missing,
                deadline,
                io_deadline: None,
                submitted: Instant::now(),
                sampled,
                trace: trace.clone(),
                flight: flight.clone(),
                _credit: credit.clone(),
                _lane_credit: lane.credit,
            };
            // The caller offers straight into this lane's bounded inbox, so
            // the owner reactor is not in the admission path: one channel and
            // one park-to-wake per read. Only an inbox that is full falls back
            // to the reactor, which parks the request and retries until the
            // lane takes it. Neither path blocks.
            let sent = match lane.lane.inbox.offer(request, &self.state, node) {
                None => Ok(()),
                Some(request) => {
                    let Some(sender) = self.reactors.get(node).and_then(ReactorHandle::sender)
                    else {
                        let error = LocalDbError::new("read reactor stopped");
                        request.complete_nvme(Err(copied_read_error(&error)));
                        return Err(error);
                    };
                    sender.try_send(ReadCommand::Request(request))
                }
            };
            if let Err(error) = sent {
                if sampled {
                    self.state
                        .diagnostics
                        .admission_failed(node * self.state.read_lanes + lane.lane.index);
                }
                // The flight is visible to coalescing readers here, so the
                // refusal is published to it: a joined reader must see a typed
                // error, not wait for a completion that will never come.
                let (error, disconnected) = match error {
                    mpsc::TrySendError::Full(command) => {
                        let error = self.backpressure(&self.state.diagnostics.admission_retry_lane);
                        if let ReadCommand::Request(request) = command {
                            request.complete_nvme(Err(copied_read_error(&error)));
                        }
                        (error, false)
                    }
                    mpsc::TrySendError::Disconnected(command) => {
                        let error = LocalDbError::new("read reactor stopped unexpectedly");
                        if let ReadCommand::Request(request) = command {
                            request.complete_nvme(Err(copied_read_error(&error)));
                        }
                        (error, true)
                    }
                };
                if disconnected {
                    self.state.poison();
                }
                return Err(error);
            }
            // One remote value request handed to the live lane worker. Relaxed:
            // a diagnostic count; no data is published through it.
            self.state
                .live_read_submissions
                .fetch_add(1, Ordering::Relaxed);
            Some(flight)
        } else {
            None
        };
        self.state
            .coalesced_members
            .fetch_add(coalesced_members as u64, Ordering::Relaxed);
        let parts = parts
            .into_iter()
            .map(|(existing, slot)| {
                (
                    existing.unwrap_or_else(|| flight.as_ref().expect("planned flight").clone()),
                    slot,
                )
            })
            .collect();
        Ok(ReadRequest {
            parts,
            credit,
            timeout,
            deadline,
            trace,
            subscription: None,
        })
    }
}
impl Drop for ReadService {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

mod concurrent;

#[cfg(test)]
mod admission_tests;
#[cfg(test)]
mod direct_tests;
#[cfg(test)]
mod flight_wait_tests;
#[cfg(test)]
mod lane_offer_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;
