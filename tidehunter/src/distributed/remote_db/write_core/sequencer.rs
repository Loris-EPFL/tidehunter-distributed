use super::super::{CompleteBatch, MutationVersion, NativePublicationRouting};
use super::Dependency;
use super::core::PendingExtent;
use crate::distributed::storage::{DurableBatch, LocalDbError};
use crate::distributed::types::{BatchId, BatchVersion, PayloadDigest};
use crate::lock_metrics::{CacheLine, LockClass, ProbedMutex};
use parking_lot::Condvar;
use smallvec::SmallVec;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

const SHIFT: u32 = 5;
const RESOLUTION: u64 = 7;
const RELEASED: u64 = 8;
const FINALIZED: u64 = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u64)]
pub(super) enum Resolution {
    Allocated = 1,
    Ready = 2,
    Durable = 3,
    Published = 4,
    Unknown = 5,
    /// Parallel publication only: a harvester has claimed this durable
    /// generation (`Durable -> Inserting` bounded CAS) and is inserting its
    /// index row. Not a resolved state: the tracker cursor and `resolved()`
    /// skip it until the `Inserting -> Published` Release CAS lands. Absent
    /// from default-mode publication, which never claims.
    Inserting = 6,
}

/// Prepared before READY, with no publication state held. The owner worker receives
/// its own batch handle; this payload stays with the logical generation until its
/// authenticated native-index publication.
pub(super) struct SlotPublication {
    pub(super) batch: CompleteBatch,
    pub(super) routing: NativePublicationRouting,
    pub(super) last_mutation: MutationVersion,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TerminalTag {
    Published,
    Unknown,
}

/// Admission charge copied out of a slot under its guard when the generation
/// reaches a terminal state. Its owner returns it after releasing the guard.
#[derive(Clone, Copy, Debug)]
pub(super) struct TerminalCharge {
    pub(super) partition: Option<usize>,
    pub(super) batches: usize,
    pub(super) records: usize,
    pub(super) unfinished: usize,
    pub(super) terminal: TerminalTag,
}

pub(super) struct SlotData {
    pub(super) id: BatchId,
    pub(super) digest: Option<PayloadDigest>,
    pub(super) predecessors: Vec<u64>,
    /// Parallel publication only: sequences that parked on this generation
    /// (same-key order). One edge per dependent, even though both the owner
    /// thread and the tracker may reach the gate for it before the claim
    /// arbitrates: the gate checks membership under this slot's guard. This
    /// generation's publisher takes the list under the same guard when it
    /// resolves, so each dependent is woken exactly once. Empty in default
    /// mode, which tracks dependents in the publication state under the
    /// publication lock.
    pub(super) dependents: Vec<u64>,
    /// Parallel publication only: the extent this generation recorded at its
    /// insert, written by the harvester under the slot guard before its
    /// `Inserting -> Published` Release CAS and consumed by the tracker's
    /// cursor crossing. The crossing is the only reader: the slot cannot be
    /// reused before the tracker's `complete_resolve` sets FINALIZED at the
    /// crossing, so the payload cannot be reset under the tracker. `None` in
    /// default mode, which keeps pending extents in the publication state's
    /// map.
    pub(super) pending: Option<PendingExtent>,
    pub(super) keys: SmallVec<[Dependency; 2]>,
    pub(super) receipt: Option<DurableBatch>,
    pub(super) publication: Option<SlotPublication>,
    pub(super) last_mutation: Option<MutationVersion>,
    /// The caller-visible outcome, installed exactly once and read under the
    /// same `slot.data` guard.
    ///
    /// Shape invariant: an outcome is either `Ok` or a **possibly-landed
    /// failure** with `uncertain_version` set. An allocated version is never
    /// cancelled, so no definite-error outcome exists; every install site
    /// asserts the uncertain version at the point of writing.
    pub(super) outcome: Option<Result<BatchVersion, LocalDbError>>,
    /// Caller-apply handoff state, guarded by `slot.data`.
    pub(super) caller_applies: bool,
    pub(super) waiting: bool,
    pub(super) handoff: bool,
    /// Set when the owning caller won the claim; distinguishes its orphan
    /// `Inserting` slot from an inline worker claim.
    pub(super) caller_claimed: bool,
    pub(super) terminal_done: bool,
    /// Admission partition charge reserved for this allocated generation.
    pub(super) partition: Option<usize>,
    pub(super) batches: usize,
    pub(super) records: usize,
    /// Unfinished-work charge in batches: set at allocation, returned only at
    /// the terminal state, through `WriteCore::return_unfinished`.
    pub(super) unfinished: usize,
}

impl SlotData {
    pub(super) fn capture_terminal(&mut self, terminal: TerminalTag) -> Option<TerminalCharge> {
        if self.terminal_done {
            return None;
        }
        self.terminal_done = true;
        Some(TerminalCharge {
            partition: self.partition,
            batches: self.batches,
            records: self.records,
            unfinished: self.unfinished,
            terminal,
        })
    }
}

impl Slot {
    /// Publishes that this generation's caller-visible outcome is installed.
    /// Every install site calls it immediately after writing `data.outcome`,
    /// under the slot guard, so a spun caller that sees it takes the guard and
    /// finds the outcome. `Release` publishes the outcome write.
    pub(super) fn mark_outcome_installed(&self) {
        self.outcome_ready.store(true, Ordering::Release);
    }
}

pub(super) struct Slot {
    state: AtomicU64,
    /// Set (Release) once `data.outcome` is installed, cleared when the slot is
    /// allocated again. A caller's opt-in acknowledgement spin reads it without
    /// the data guard; the guard is still taken to read the outcome, so this is
    /// a wake-up hint and never the authority for what the outcome is.
    pub(super) outcome_ready: AtomicBool,
    /// Hint set when a waiting caller receives its turn to apply. Hints are
    /// only read without the guard; the guarded `handoff` bit is authoritative.
    pub(super) turn_ready: AtomicBool,
    /// The generation payload and its caller-visible outcome. Two to three
    /// acquisitions per put, so its class times every hold; a section that
    /// parks on `done` takes it through `lock_parking`.
    pub(super) data: ProbedMutex<SlotData>,
    pub(super) done: Condvar,
}

/// Admission covers reserved as well as allocated generations. Only a resolved,
/// caller-released AND resolver-finalized generation can return its slot credit.
/// `reuse_next` is exclusive: the first sequence not yet retired, including 0.
pub(super) struct Sequencer {
    /// Written by every allocating caller.
    next: CacheLine<AtomicU64>,
    slots: Box<[Slot]>,
    /// Written by the retiring resolvers.
    reuse_next: CacheLine<AtomicU64>,
}

impl Sequencer {
    pub(super) fn new(capacity: usize) -> Self {
        Self::with_next(capacity, 0)
    }

    pub(super) fn with_next(capacity: usize, next: u64) -> Self {
        assert!(capacity != 0, "validated nonzero pending capacity");
        assert!(next < u64::MAX >> SHIFT, "valid initial sequence",);
        Self {
            next: CacheLine(AtomicU64::new(next)),
            slots: (0..capacity)
                .map(|_| Slot {
                    state: AtomicU64::new(0),
                    outcome_ready: AtomicBool::new(false),
                    turn_ready: AtomicBool::new(false),
                    data: ProbedMutex::new(
                        SlotData {
                            id: BatchId {
                                database: [0; 16],
                                operation: [0; 16],
                            },
                            digest: None,
                            predecessors: Vec::new(),
                            dependents: Vec::new(),
                            keys: SmallVec::new(),
                            receipt: None,
                            outcome: None,
                            publication: None,
                            pending: None,
                            last_mutation: None,
                            caller_applies: false,
                            waiting: false,
                            handoff: false,
                            caller_claimed: false,
                            terminal_done: false,
                            partition: None,
                            batches: 0,
                            records: 0,
                            unfinished: 0,
                        },
                        LockClass::SequencerSlot,
                    ),
                    done: Condvar::new(),
                })
                .collect(),
            reuse_next: CacheLine(AtomicU64::new(next)),
        }
    }

    pub(super) fn allocate(&self, id: BatchId) -> u64 {
        // Capacity 2: H reserves early; G retires seq1; X reserves its returned
        // credit and allocates seq2; H then allocates seq3 and reuses seq1's slot.
        // G reset -> credit return (Release) -> X reservation (Acquire) ->
        // X fetch_add (Release) -> H fetch_add (Acquire) -> H reuse. Allocation
        // therefore relays retirement even for an old held reservation.
        let sequence = self.next.fetch_add(1, Ordering::AcqRel);
        assert!(
            sequence < u64::MAX >> SHIFT,
            "sequence generation exhausted"
        );
        let slot = self.slot(sequence);
        let mut data = slot.data.lock();
        data.id = id;
        data.digest = None;
        data.predecessors.clear();
        data.dependents.clear();
        data.pending = None;
        data.keys.clear();
        data.receipt = None;
        data.outcome = None;
        data.publication = None;
        data.last_mutation = None;
        data.caller_applies = false;
        data.waiting = false;
        data.handoff = false;
        data.caller_claimed = false;
        data.terminal_done = false;
        data.partition = None;
        data.batches = 0;
        data.records = 0;
        data.unfinished = 0;
        // Release publishes the matching generation only after clearing all old
        // metadata. Admission plus AcqRel allocation orders the previous reuse.
        slot.outcome_ready.store(false, Ordering::Relaxed);
        slot.turn_ready.store(false, Ordering::Relaxed);
        slot.state.store(
            (sequence << SHIFT) | Resolution::Allocated as u64,
            Ordering::Release,
        );
        sequence
    }

    pub(super) fn slot(&self, sequence: u64) -> &Slot {
        &self.slots[sequence as usize % self.slots.len()]
    }

    pub(super) fn next(&self) -> u64 {
        // Acquire observes allocation before control operations take a cut.
        self.next.load(Ordering::Acquire)
    }

    pub(super) fn reuse_next(&self) -> u64 {
        // Acquire observes the retiring resolver's metadata completion.
        self.reuse_next.load(Ordering::Acquire)
    }

    pub(super) fn capacity(&self) -> usize {
        self.slots.len()
    }

    pub(super) fn generation(&self, sequence: u64) -> Option<u64> {
        // Empty state 0 is not sequence 0 ALLOCATED (which is 1). Inspect the
        // full atomic word before extracting a generation, including at wrap.
        let state = self.slot(sequence).state.load(Ordering::Acquire);
        (state != 0).then_some(state >> SHIFT)
    }

    pub(super) fn resolution(&self, sequence: u64) -> Option<Resolution> {
        // The generation and resolution must be sampled from one atomic word.
        let state = self.slot(sequence).state.load(Ordering::Acquire);
        if state >> SHIFT != sequence {
            return None;
        }
        match state & RESOLUTION {
            1 => Some(Resolution::Allocated),
            2 => Some(Resolution::Ready),
            3 => Some(Resolution::Durable),
            4 => Some(Resolution::Published),
            5 => Some(Resolution::Unknown),
            6 => Some(Resolution::Inserting),
            _ => None,
        }
    }

    pub(super) fn resolved(&self, sequence: u64) -> bool {
        // Acquire pairs with the publisher's resolution transition. A newer
        // generation proves this sequence resolved before returning its credit.
        let state = self.slot(sequence).state.load(Ordering::Acquire);
        state >> SHIFT > sequence || (state >> SHIFT == sequence && resolved(state))
    }

    pub(super) fn transition(
        &self,
        sequence: u64,
        expected: Resolution,
        resolution: Resolution,
    ) -> Result<(), LocalDbError> {
        let slot = self.slot(sequence);
        // SeqCst participates in the two-completer Dekker protocol below, while
        // CAS preserves a caller release that raced with resolution. An old
        // generation or an unexpected prior resolution must never be overwritten.
        for _ in 0..3 {
            let state = slot.state.load(Ordering::SeqCst);
            if state >> SHIFT != sequence || state & RESOLUTION != expected as u64 {
                return Err(LocalDbError::new("unexpected write slot resolution"));
            }
            if slot
                .state
                .compare_exchange(
                    state,
                    (state & !RESOLUTION) | resolution as u64,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                return Ok(());
            }
        }
        Err(LocalDbError::new(
            "write slot resolution changed repeatedly",
        ))
    }

    /// Parallel publication: a bounded claim of one durable generation.
    /// CAS `Durable -> Inserting`. `Ok(true)` is the winner, which owns the
    /// index insert and the `Inserting -> Published` release; `Ok(false)`
    /// means this generation is no longer `Durable` (already claimed,
    /// resolved, or reused), and the caller does nothing — each sequence is
    /// published exactly once. The retry count is bounded, so the CAS loop is
    /// finite.
    ///
    /// SeqCst matches [`Self::transition`]: the word carries the generation
    /// tag and the RELEASED/FINALIZED bits the retirement protocol reads, and
    /// the CAS changes only the resolution bits, preserving those bits.
    pub(super) fn claim(&self, sequence: u64) -> Result<bool, LocalDbError> {
        let slot = self.slot(sequence);
        for _ in 0..3 {
            let state = slot.state.load(Ordering::SeqCst);
            if state >> SHIFT != sequence || state & RESOLUTION != Resolution::Durable as u64 {
                // Not a durable generation of this sequence: the loser does nothing.
                return Ok(false);
            }
            if slot
                .state
                .compare_exchange(
                    state,
                    (state & !RESOLUTION) | Resolution::Inserting as u64,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                return Ok(true);
            }
        }
        Err(LocalDbError::new("write slot claim changed repeatedly"))
    }

    pub(super) fn complete_release(&self, sequence: u64) -> usize {
        // The caller touches no slot data after this SeqCst release. Resolution
        // alone cannot reclaim: the resolver must finish the outcome and keys.
        self.slot(sequence)
            .state
            .fetch_or(RELEASED, Ordering::SeqCst);
        self.advance()
    }

    pub(super) fn complete_resolve(&self, sequence: u64) -> usize {
        // Called only after outcome write, notify_all, key removal and dropping
        // writer/publisher. FINALIZED prevents another publisher from reclaiming
        // a released-early slot while its original resolver still uses its data.
        self.slot(sequence)
            .state
            .fetch_or(FINALIZED, Ordering::SeqCst);
        self.advance()
    }

    fn advance(&self) -> usize {
        let mut retired = 0;
        for _ in 0..self.slots.len() {
            // Dekker: the last of caller RELEASED and resolver FINALIZED either
            // sees the other bit or the other completer sees its prefix change.
            // SeqCst on both store->load pairs prevents a stranded ready prefix;
            // Release/Acquire alone permits both completers to miss each other.
            // The exclusive bound represents the empty prefix even at seq 0.
            let sequence = self.reuse_next.load(Ordering::SeqCst);
            let state = self.slot(sequence).state.load(Ordering::SeqCst);
            if state >> SHIFT != sequence
                || !resolved(state)
                || state & (RELEASED | FINALIZED) != RELEASED | FINALIZED
            {
                break;
            }
            // Exactly the CAS winner returns this generation's credit. The
            // generation tag prevents ABA across arbitrary ring wraps.
            if self
                .reuse_next
                .compare_exchange(sequence, sequence + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                retired += 1;
            }
        }
        retired
    }

    /// [`Self::wait`], but first spins up to `spin` for the outcome flag.
    ///
    /// The spin pays off when the outcome lands in the next few microseconds;
    /// it costs CPU otherwise, so the budget comes from configuration and is
    /// zero by default. A hit still reads the outcome under the slot guard:
    /// the flag only tells the caller that parking is unnecessary.
    #[cfg(test)]
    pub(super) fn wait_spinning(
        &self,
        version: BatchVersion,
        deadline: Instant,
        spin: std::time::Duration,
        counters: Option<&crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>,
    ) -> Result<BatchVersion, LocalDbError> {
        if !spin.is_zero() {
            const CLOCK_STRIDE: u32 = 256;
            let until = Instant::now() + spin;
            let slot = self.slot(version.sequence);
            let mut hit = false;
            // The budget bounds the spin; the clock is sampled every
            // `CLOCK_STRIDE` iterations so the loop is mostly loads and pauses.
            let mut iteration = 0u32;
            loop {
                // Acquire pairs with the install site's Release, so a hit makes
                // the guarded outcome read observe the installed outcome.
                if slot.outcome_ready.load(Ordering::Acquire) {
                    hit = true;
                    break;
                }
                if iteration.is_multiple_of(CLOCK_STRIDE) && Instant::now() >= until {
                    break;
                }
                iteration = iteration.saturating_add(1);
                std::hint::spin_loop();
            }
            if let Some(counters) = counters {
                if hit {
                    counters.record_leased_ack_spin_hit();
                } else {
                    counters.record_leased_ack_spin_skip();
                }
            }
        }
        self.wait(version, deadline)
    }

    pub(super) fn wait(
        &self,
        version: BatchVersion,
        deadline: Instant,
    ) -> Result<BatchVersion, LocalDbError> {
        let slot = self.slot(version.sequence);
        let mut data = slot.data.lock_parking();
        loop {
            // The caller's unreleased credit pins this generation during every
            // predicate check and condvar wait; the mutex orders outcome writes.
            let state = slot.state.load(Ordering::Acquire);
            if state == 0 || state >> SHIFT != version.sequence {
                return Err(LocalDbError::unknown(
                    version,
                    "write slot generation changed",
                ));
            }
            if let Some(outcome) = &data.outcome {
                return match outcome {
                    Ok(version) => Ok(*version),
                    Err(error) => {
                        let mut copy = LocalDbError::new(error.message());
                        copy.uncertain_version = error.uncertain_version;
                        Err(copy)
                    }
                };
            }
            if slot.done.wait_until(&mut data, deadline).timed_out() && data.outcome.is_none() {
                return Err(LocalDbError::unknown(
                    version,
                    "write outcome not resolved before deadline",
                ));
            }
        }
    }
}

fn resolved(state: u64) -> bool {
    matches!(state & RESOLUTION, n if n == Resolution::Published as u64)
}

#[cfg(test)]
mod tests;
