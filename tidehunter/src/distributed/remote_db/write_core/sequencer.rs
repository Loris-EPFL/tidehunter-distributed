use super::super::{CompleteBatch, MutationVersion};
use super::core::PendingExtent;
use crate::distributed::hybrid::position::{MAX_SEQUENCE, SEQUENCE_LIMIT};
use crate::distributed::remote_db::concurrent::WriteGrant;
use crate::distributed::storage::{DurableBatch, LocalDbError};
use crate::distributed::types::{BatchId, BatchVersion};
use parking_lot::{Condvar, Mutex};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;
use tidehunter_sync_core::CacheLine;

const SHIFT: u32 = 5;
const RESOLUTION: u64 = 7;
const RELEASED: u64 = 8;
const FINALIZED: u64 = 16;
/// The draw that warns, once, that the open nears [`SEQUENCE_LIMIT`].
const SEQUENCE_WARN: u64 = SEQUENCE_LIMIT / 10 * 9;
const _: () = assert!(MAX_SEQUENCE < u64::MAX >> SHIFT);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u64)]
pub(super) enum Resolution {
    Allocated = 1,
    Ready = 2,
    Durable = 3,
    Published = 4,
    Unknown = 5,
    /// A publisher has claimed this durable
    /// generation (`Durable -> Inserting` bounded CAS) and is inserting its
    /// index row. Not a resolved state: the tracker cursor and `resolved()`
    /// skip it until the `Inserting -> Published` Release CAS lands.
    Inserting = 6,
}

/// Prepared before READY, with no publication state held. The owner worker receives
/// its own batch handle; this payload stays with the logical generation until its
/// authenticated native-index publication.
pub(super) struct SlotPublication {
    /// Shared with the owner queue and the frame that carries it.
    pub(super) batch: Arc<CompleteBatch>,
    pub(super) last_mutation: MutationVersion,
}

pub(super) struct SlotData {
    pub(super) id: BatchId,
    /// The extent this generation recorded at its
    /// insert, written by the harvester under the slot guard before its
    /// `Inserting -> Published` Release CAS and consumed by the tracker's
    /// cursor crossing. The crossing is the only reader: the slot cannot be
    /// reused before the tracker's `complete_resolve` sets FINALIZED at the
    /// crossing, so the payload cannot be reset under the tracker.
    pub(super) pending: Option<PendingExtent>,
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
    /// Admission charge of this generation, returned at its terminal state.
    pub(super) charge: WriteGrant,
}

impl SlotData {
    /// A copy of the installed outcome, with its message and uncertain version.
    pub(super) fn outcome_copy(&self) -> Option<Result<BatchVersion, LocalDbError>> {
        self.outcome.as_ref().map(|outcome| match outcome {
            Ok(version) => Ok(*version),
            Err(error) => Err(super::write::copy_error(error)),
        })
    }

    /// The charge, once: whoever reaches the terminal state returns it after
    /// releasing the slot guard.
    pub(super) fn capture_terminal(&mut self) -> Option<WriteGrant> {
        if self.terminal_done {
            return None;
        }
        self.terminal_done = true;
        Some(self.charge)
    }
}

pub(super) struct Slot {
    state: AtomicU64,
    /// Hint set when a waiting caller receives its turn to apply. It is read
    /// without the guard; the guarded `handoff` bit is authoritative.
    pub(super) turn_ready: AtomicBool,
    /// The generation payload and its caller-visible outcome. Two to three
    /// acquisitions per put.
    pub(super) data: Mutex<SlotData>,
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
    /// Set once [`SEQUENCE_LIMIT`] is drawn; admission then refuses.
    exhausted: AtomicBool,
}

impl Sequencer {
    pub(super) fn with_next(capacity: usize, next: u64) -> Self {
        assert!(capacity != 0, "validated nonzero pending capacity");
        assert!(next <= MAX_SEQUENCE, "valid initial sequence");
        Self {
            next: CacheLine(AtomicU64::new(next)),
            slots: (0..capacity)
                .map(|_| Slot {
                    state: AtomicU64::new(0),
                    turn_ready: AtomicBool::new(false),
                    data: Mutex::new(SlotData {
                        id: BatchId {
                            database: [0; 16],
                            operation: [0; 16],
                        },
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
                        charge: WriteGrant::default(),
                    }),
                    done: Condvar::new(),
                })
                .collect(),
            reuse_next: CacheLine(AtomicU64::new(next)),
            exhausted: AtomicBool::new(next >= SEQUENCE_LIMIT),
        }
    }

    /// Draws the next sequence. Its drawer must [initialise](Self::initialise)
    /// its slot; until then the slot reads as an older generation.
    pub(super) fn draw(&self) -> u64 {
        // Capacity 2: H reserves early; G retires seq1; X reserves its returned
        // credit and allocates seq2; H then allocates seq3 and reuses seq1's slot.
        // G reset -> credit return (Release) -> X reservation (Acquire) ->
        // X fetch_add (Release) -> H fetch_add (Acquire) -> H reuse. Allocation
        // therefore relays retirement even for an old held reservation. SeqCst
        // includes AcqRel and orders the draw against the fail-stop sweep, see
        // `WriteCore::ensure_healthy`.
        let sequence = self.next.fetch_add(1, Ordering::SeqCst);
        if sequence >= SEQUENCE_WARN {
            self.near_limit(sequence);
        }
        sequence
    }

    #[cold]
    fn near_limit(&self, sequence: u64) {
        // Admission stops at the limit, so only writes admitted before it draw
        // above it; the pending bounds keep them far below the position cap.
        assert!(sequence <= MAX_SEQUENCE, "batch sequences exhausted");
        if sequence == SEQUENCE_WARN {
            eprintln!(
                "warning: this open used 90 percent of its {SEQUENCE_LIMIT} batch sequences; \
                 close and open the database again before it uses them all"
            );
        }
        if sequence + 1 >= SEQUENCE_LIMIT {
            // Relaxed: the flag publishes no other data, and a writer that
            // reads it late draws one of the sequences above the limit.
            self.exhausted.store(true, Ordering::Relaxed);
        }
    }

    /// Whether the open used all its sequences and takes no new batch.
    pub(super) fn exhausted(&self) -> bool {
        self.exhausted.load(Ordering::Relaxed)
    }

    /// Initialises the slot of a drawn `sequence`, with the admission charge
    /// its terminal state returns. A fail-stop sweep that ran before this finds
    /// the older generation and skips it: the drawer checks the engine's
    /// health after this and fail-stops, which sweeps again.
    pub(super) fn initialise(
        &self,
        sequence: u64,
        database: [u8; 16],
        epoch: u64,
        charge: WriteGrant,
    ) {
        let slot = self.slot(sequence);
        let mut data = slot.data.lock();
        data.id = BatchId::of_version(database, BatchVersion { epoch, sequence });
        data.pending = None;
        data.receipt = None;
        data.outcome = None;
        data.publication = None;
        data.last_mutation = None;
        data.caller_applies = false;
        data.waiting = false;
        data.handoff = false;
        data.caller_claimed = false;
        data.terminal_done = false;
        data.charge = charge;
        // Release publishes the matching generation only after clearing all old
        // metadata. Admission plus AcqRel allocation orders the previous reuse.
        slot.turn_ready.store(false, Ordering::Relaxed);
        slot.state.store(
            (sequence << SHIFT) | Resolution::Allocated as u64,
            Ordering::Release,
        );
    }

    pub(super) fn slot(&self, sequence: u64) -> &Slot {
        &self.slots[sequence as usize % self.slots.len()]
    }

    pub(super) fn next(&self) -> u64 {
        // Observes allocation before control operations take a cut; SeqCst for
        // the fail-stop sweep, see `WriteCore::ensure_healthy`.
        self.next.load(Ordering::SeqCst)
    }

    pub(super) fn reuse_next(&self) -> u64 {
        // Acquire observes the retiring resolver's metadata completion.
        self.reuse_next.load(Ordering::Acquire)
    }

    /// Drawn sequences whose slot has not returned to the ring, at some moment
    /// during the call: never less than the live count at the second load, and
    /// more than it by what retired in between.
    pub(super) fn retained(&self) -> u64 {
        self.retained_with(|| {})
    }

    /// [`Self::retained`] with a test's step between its two loads.
    #[inline]
    fn retained_with(&self, between: impl FnOnce()) -> u64 {
        // `reuse_next` first: the retiring CAS saw the slot initialised for its
        // generation, so this Acquire load makes that draw visible and the
        // later load of `next` cannot read below it. The other order can, and
        // the difference underflows.
        let reuse_next = self.reuse_next();
        between();
        self.next() - reuse_next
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

    /// A bounded claim of one durable generation.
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
        // alone cannot reclaim: the resolver must finish the outcome.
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

    pub(super) fn wait(
        &self,
        version: BatchVersion,
        deadline: Instant,
    ) -> Result<BatchVersion, LocalDbError> {
        let slot = self.slot(version.sequence);
        let mut data = slot.data.lock();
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
            if let Some(outcome) = data.outcome_copy() {
                return outcome;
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
mod test_access;
#[cfg(test)]
mod tests;
