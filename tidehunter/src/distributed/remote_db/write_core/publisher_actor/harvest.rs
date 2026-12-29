//! Publication on the harvesting thread: validate the receipt, claim the
//! sequence, insert its index rows, release the slot with its outcome, wake
//! the tracker and warm the read cache.

use super::super::super::{
    CompleteBatch, DurableBatch, LocalDbError, Mutation, MutationVersion, stream_positions,
};
use super::super::core::{PendingExtent, WriteCore};
use super::super::range::{Deferred, overflow_error};
use super::super::sequencer::{Resolution, SlotData, SlotPublication};
use super::guards::{
    ApplyGuard, ChargeToken, HarvesterGuard, PUBLISH_SAMPLE_STRIDE, PublishOneTimer,
};
use super::{
    HarvestContext, PARK_STATE_INDEFINITELY, PARK_STATE_LINGERING, PublishOutcome, PublisherHandle,
};
use crate::distributed::native_publication;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use smallvec::SmallVec;
use std::sync::Arc;
use std::sync::atomic::Ordering;

impl PublisherHandle {
    /// Publishes one harvested frame on the calling thread (parallel mode):
    /// the design's harvester, steps 1-9 per sequence. Each receipt is
    /// validated (Ready->Durable), fencing admission runs against the cold
    /// ArcSwap snapshot, a bounded CAS claims the generation
    /// (Durable->Inserting), the row inserts, a second CAS releases it
    /// (Inserting->Published), and the outcome installs and wakes under the
    /// slot guard. Each sequence publishes exactly once: the claim CAS has one
    /// winner and the losers do nothing.
    ///
    /// Lock order: the caller may hold its `Client` mutex and the sealer
    /// token; this takes only leaf locks — the sequencer slot guard and the row
    /// shards — and never the owner `Client`. The off-path tracker advances the
    /// global prefix, floor and cut on its own
    /// thread.
    pub(in crate::distributed::remote_db) fn publish_one(
        &self,
        core: &WriteCore,
        ctx: HarvestContext,
    ) -> PublishOutcome {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.publish_one_inner(core, ctx)
        }));
        match result {
            Ok(outcome) => outcome,
            Err(_) => {
                let error = LocalDbError::new(
                    "publication callback panicked; unresolved write outcomes require recovery",
                );
                core.begin_failure(&error);
                core.finish_failure();
                PublishOutcome::Discarded
            }
        }
    }

    fn publish_one_inner(&self, core: &WriteCore, ctx: HarvestContext) -> PublishOutcome {
        // RAII in-flight count: inc before any claim, dec on every exit
        // path (early returns and errors included), so `drain_and_stop`'s
        // bounded quiescence wait never observes zero mid-publish.
        // Relaxed: the counter is quiescence evidence; the guard's Release
        // decrement pairs with the tracker's Acquire wait.
        self.shared
            .harvesters_in_flight
            .fetch_add(1, Ordering::Relaxed);
        let _in_flight = HarvesterGuard(&self.shared.harvesters_in_flight);
        if self.stopped() || self.exited() || self.shared.fail_requested.load(Ordering::Acquire) {
            return PublishOutcome::Discarded;
        }
        if core.ensure_healthy().is_err() {
            return PublishOutcome::Discarded;
        }
        let HarvestContext {
            owner, receipts, ..
        } = ctx;
        if !core.partition_indexes.contains_key(&owner) {
            let error = LocalDbError::new("receipt names an unregistered owner");
            core.begin_failure(&error);
            core.finish_failure();
            return PublishOutcome::Discarded;
        }
        let mut worker_applied = false;
        // The frame's terminal charges return together.
        let mut returns = ChargeToken::new(core);
        for (sequence, durable) in receipts {
            match self.publish_receipt(core, owner, sequence, durable, &mut returns) {
                Ok(applied) => worker_applied |= applied,
                Err(error) => {
                    core.begin_failure(&error);
                    core.finish_failure();
                    return PublishOutcome::Discarded;
                }
            }
        }
        if worker_applied && let Some(counters) = &self.shared.counters {
            counters.record_inline_install();
        }
        PublishOutcome::Published
    }

    /// Accepts one receipt of `owner`'s frame and publishes its batch. While no
    /// range drop is unresolved, the receipt check and the claim share one slot
    /// hold. `Ok` as in [`Self::publish_sequence`].
    fn publish_receipt(
        &self,
        core: &WriteCore,
        owner: u32,
        sequence: u64,
        durable: DurableBatch,
        returns: &mut ChargeToken<'_>,
    ) -> Result<bool, LocalDbError> {
        let receipt = durable.appended();
        let version = receipt.version();
        if version
            != (BatchVersion {
                epoch: core.epoch,
                sequence,
            })
            || receipt.address().partition != owner
            || sequence >= core.sequencer.next()
            || sequence < core.sequencer.reuse_next()
        {
            return Err(LocalDbError::unknown(
                version,
                "receipt outside active admission window",
            ));
        }
        let slot = core.sequencer.slot(sequence);
        // Read before the claim: a range drop below `sequence` raised its flag
        // before `sequence` was drawn. Behind a range, the barrier decides
        // after the receipt is in the slot, so the tracker finds it there.
        if self.shared.range.sequence().is_some() || core.test_hooks.publication_held(sequence) {
            self.accept_receipt(core, sequence, durable, &mut slot.data.lock())?;
            return self.publish_sequence(core, sequence, false, returns);
        }
        // Declared before the slot lock: see `claim_payload`.
        let mut apply_guard = None;
        let payload = {
            let mut data = slot.data.lock();
            self.accept_receipt(core, sequence, durable, &mut data)?;
            self.claim_or_hand_off(core, sequence, &mut data, &mut apply_guard)
        };
        self.apply_payload(core, sequence, payload?, apply_guard, returns)
    }

    /// Stores a receipt in its generation's slot: the slot identity must match,
    /// then Ready->Durable and the receipt is stored for the insert.
    fn accept_receipt(
        &self,
        core: &WriteCore,
        sequence: u64,
        durable: DurableBatch,
        data: &mut SlotData,
    ) -> Result<(), LocalDbError> {
        let receipt = durable.appended();
        let version = receipt.version();
        if core.sequencer.generation(sequence) != Some(sequence)
            || data.id != receipt.id()
            || data.publication.is_none()
            || data.receipt.is_some()
        {
            return Err(LocalDbError::unknown(
                version,
                "receipt differs from its admitted generation",
            ));
        }
        core.sequencer
            .transition(sequence, Resolution::Ready, Resolution::Durable)?;
        data.receipt = Some(durable);
        Ok(())
    }

    /// Whether `sequence` must wait behind the unresolved range: its batch has
    /// a row in a cell the range removes. Such a row applied early would lie in
    /// a removed cell; every other batch publishes beside the range, as native
    /// runs writes beside `drop_cells_in_range` (`db.rs`).
    fn waits_for_range(&self, core: &WriteCore, sequence: u64) -> bool {
        let Some(scope) = self.shared.range.scope() else {
            return true;
        };
        // Cloned out of the slot: the cell mapping of a large batch runs under
        // no lock. A slot with no payload has nothing left to publish.
        let batch = core
            .sequencer
            .slot(sequence)
            .data
            .lock()
            .publication
            .as_ref()
            .map(|publication| Arc::clone(&publication.batch));
        batch.is_some_and(|batch| {
            core.table
                .touches_cells(batch.mutations(), scope.keyspace, &scope.first, &scope.last)
        })
    }

    /// Publishes one durable sequence: `DropCells` barrier check, fencing
    /// admission, claim, insert, release CAS, outcome install and wake. A
    /// waiting caller receives a handoff and applies it itself. `Ok(false)`
    /// covers "handed off",
    /// "deferred behind the barrier", "held back for the tracker's range
    /// re-arm" and "lost the claim" alike.
    ///
    /// Parallel publication does not finalize the generation here: the
    /// tracker's cursor calls `complete_resolve` at its crossing, so the
    /// FINALIZED bit — and with it ring-slot reuse — stays behind the cursor
    /// (advisory 2026-12-08).
    ///
    /// `at_barrier` is true only for the tracker's re-arm of a fresh
    /// `DropCells` barrier's own sequence: the contiguous prefix has reached
    /// it, so the hold below does not apply. Harvesters always pass `false`.
    pub(super) fn publish_sequence(
        &self,
        core: &WriteCore,
        sequence: u64,
        at_barrier: bool,
        returns: &mut ChargeToken<'_>,
    ) -> Result<bool, LocalDbError> {
        // (1) `DropCells` barrier, read as `publish_pass` reads it: a
        // sequence above a fresh range is deferred to the tracker, which
        // releases it when the prefix crosses the range and re-runs the
        // deferred suffix. The range's own sequence publishes only when the
        // contiguous prefix reaches it — a lower-version insert landing
        // after the clear would resurrect what the range dropped — so the
        // harvester holds it back and wakes the tracker; the tracker
        // re-arms it (`at_barrier`) at the crossing.
        if let Some(range) = self.shared.range.sequence() {
            if sequence > range && self.waits_for_range(core, sequence) {
                match self.shared.range.defer(sequence) {
                    Deferred::Accepted => return Ok(false),
                    Deferred::NoBarrier => {}
                    Deferred::Overflow => return Err(overflow_error()),
                }
            } else if sequence == range && !at_barrier {
                self.wake();
                return Ok(false);
            }
        }
        if core.test_hooks.publication_held(sequence) {
            return Ok(false);
        }
        // Declared before the slot lock: see `claim_payload`.
        let mut apply_guard = None;
        let payload = {
            let mut data = core.sequencer.slot(sequence).data.lock();
            self.claim_or_hand_off(core, sequence, &mut data, &mut apply_guard)
        };
        self.apply_payload(core, sequence, payload?, apply_guard, returns)
    }

    /// Claims a durable generation for this thread, or hands it to its waiting
    /// caller. `None`: nothing for this thread to apply.
    fn claim_or_hand_off<'a>(
        &self,
        core: &'a WriteCore,
        sequence: u64,
        data: &mut SlotData,
        apply_guard: &mut Option<ApplyGuard<'a>>,
    ) -> Result<Option<(DurableBatch, SlotPublication)>, LocalDbError> {
        if core.sequencer.generation(sequence) != Some(sequence)
            || core.sequencer.resolution(sequence) != Some(Resolution::Durable)
        {
            Ok(None)
        } else if data.caller_applies && data.waiting {
            if !data.handoff {
                let slot = core.sequencer.slot(sequence);
                data.handoff = true;
                self.shared.handoff_in_flight.fetch_add(1, Ordering::AcqRel);
                slot.turn_ready.store(true, Ordering::Release);
                slot.done.notify_all();
            }
            Ok(None)
        } else if data.handoff {
            Ok(None)
        } else {
            self.claim_payload(core, sequence, data, apply_guard)
        }
    }

    /// Applies what [`Self::claim_or_hand_off`] claimed, outside the slot lock.
    fn apply_payload(
        &self,
        core: &WriteCore,
        sequence: u64,
        payload: Option<(DurableBatch, SlotPublication)>,
        apply_guard: Option<ApplyGuard<'_>>,
        returns: &mut ChargeToken<'_>,
    ) -> Result<bool, LocalDbError> {
        let Some((durable, publication)) = payload else {
            return Ok(false);
        };
        let Some(apply_guard) = apply_guard else {
            return Err(LocalDbError::new(
                "claimed publication lost its apply guard",
            ));
        };
        self.apply_claimed(
            core,
            sequence,
            (durable, publication),
            &[],
            apply_guard,
            returns,
        )?;
        Ok(true)
    }

    /// Claims a durable slot under its `slot.data` hold and takes its
    /// publication payload. The apply guard is armed in the caller's frame,
    /// declared before the slot guard, so an unwind drops the lock first:
    /// `finish_failure` locks every slot. `None`: another applier won.
    pub(super) fn claim_payload<'a>(
        &self,
        core: &'a WriteCore,
        sequence: u64,
        data: &mut SlotData,
        apply_guard: &mut Option<ApplyGuard<'a>>,
    ) -> Result<Option<(DurableBatch, SlotPublication)>, LocalDbError> {
        let guard = apply_guard.insert(ApplyGuard::new(core, sequence));
        let payload = match core.sequencer.claim(sequence) {
            Err(error) => Err(error),
            Ok(false) => {
                if let Some(counters) = &self.shared.counters {
                    counters.record_claim_contention();
                }
                Ok(None)
            }
            Ok(true) => {
                core.test_hooks.claim_won(sequence);
                match (data.receipt, data.publication.take()) {
                    (Some(durable), Some(publication))
                        if data.last_mutation == Some(publication.last_mutation) =>
                    {
                        Ok(Some((durable, publication)))
                    }
                    _ => Err(LocalDbError::new(
                        "durable slot lost its publication payload",
                    )),
                }
            }
        };
        if !matches!(payload, Ok(Some(_))) {
            guard.disarm();
        }
        payload
    }

    /// Applies one generation whose claim this thread won. The armed guard is
    /// released only after the outcome and cache warm finish;
    /// any error releases the slot guard first and fail-stops.
    pub(super) fn apply_claimed(
        &self,
        core: &WriteCore,
        sequence: u64,
        (durable, publication): (DurableBatch, SlotPublication),
        source: &[Mutation],
        mut guard: ApplyGuard<'_>,
        returns: &mut ChargeToken<'_>,
    ) -> Result<BatchVersion, LocalDbError> {
        let version = BatchVersion {
            epoch: core.epoch,
            sequence,
        };
        core.test_hooks.before_apply();
        match self.apply_claimed_inner(core, sequence, durable, publication, source, returns) {
            Ok(version) => {
                guard.disarm();
                Ok(version)
            }
            Err(error) => {
                let failure = LocalDbError::unknown(version, error);
                let installed = self.installed_outcome(core, sequence);
                guard.fail(&failure);
                match installed {
                    Some(Ok(version)) => Ok(version),
                    Some(Err(error)) => Err(error),
                    None => Err(failure),
                }
            }
        }
    }

    /// The caller-visible outcome currently installed in `sequence`'s slot.
    pub(super) fn installed_outcome(
        &self,
        core: &WriteCore,
        sequence: u64,
    ) -> Option<Result<BatchVersion, LocalDbError>> {
        let slot = core.sequencer.slot(sequence);
        let data = slot.data.lock();
        if core.sequencer.generation(sequence) != Some(sequence) {
            return None;
        }
        data.outcome.as_ref().map(|outcome| match outcome {
            Ok(version) => Ok(*version),
            Err(error) => Err(super::super::write::copy_error(error)),
        })
    }

    fn apply_claimed_inner(
        &self,
        core: &WriteCore,
        sequence: u64,
        durable: DurableBatch,
        SlotPublication { batch, .. }: SlotPublication,
        source: &[Mutation],
        returns: &mut ChargeToken<'_>,
    ) -> Result<BatchVersion, LocalDbError> {
        let _timer = self
            .shared
            .counters
            .as_deref()
            .filter(|_| sequence.is_multiple_of(PUBLISH_SAMPLE_STRIDE))
            .map(PublishOneTimer::new);
        core.ensure_healthy()?;
        let address = durable.appended().address();
        let snapshot = self.shared.epochs.load();
        stream_positions::admit_stream(
            &snapshot.positions,
            &snapshot.retained_epochs,
            &core.partition_indexes,
            address.partition,
            address.segment_generation,
        )?;
        core.test_hooks.publication_starts(sequence)?;
        // (5) Insert. `DurableBatch` is `Copy`, so `durable` stays usable.
        native_publication::publish(&batch, durable, &core.table, source)
            .map_err(LocalDbError::component)?;
        core.test_hooks.publication_inserted();
        let slot = core.sequencer.slot(sequence);
        let version = batch.version();
        let (charge, published) = {
            let mut data = slot.data.lock();
            if core.sequencer.generation(sequence) != Some(sequence) || data.outcome.is_some() {
                return Err(LocalDbError::new(
                    "publication slot changed during the index insert",
                ));
            }
            core.test_hooks.before_published_check();
            core.ensure_healthy()?;
            if core.sequencer.resolution(sequence) != Some(Resolution::Inserting) {
                return Err(LocalDbError::new(
                    "publication slot left Inserting during the index insert",
                ));
            }
            data.pending = Some(PendingExtent {
                address,
                encoded_len: batch.encoded().len(),
            });
            core.sequencer
                .transition(sequence, Resolution::Inserting, Resolution::Published)?;
            core.test_hooks.published_transition(sequence);
            core.stats.published_batches.fetch_add(1, Ordering::Relaxed);
            data.outcome = Some(Ok(version));
            debug_assert!(
                data.outcome.as_ref().is_some_and(|outcome| outcome.is_ok()
                    || outcome
                        .as_ref()
                        .is_err_and(|error| error.uncertain_version.is_some())),
                "a published outcome is Ok or carries an uncertain version",
            );
            let charge = data.capture_terminal();
            let published = self.shared.published_seq.fetch_add(1, Ordering::SeqCst) + 1;
            slot.done.notify_all();
            (charge, published)
        };
        if let Some(charge) = charge {
            returns.add(charge);
        }
        core.test_hooks.terminal_captured(sequence);
        let suppress_wakes = core.test_hooks.suppress_backlog_wakes();
        // Above an unpublished head the cursor cannot move, so neither a
        // backlog nor a parked tracker is a reason to wake it there; the head's
        // own publication wakes it.
        let head_published =
            || core.sequencer.resolution(self.shared.floor.value()) == Some(Resolution::Published);
        let cold_waiter = || self.shared.cold_waiters.load(Ordering::Acquire) > 0;
        // The second wake reads `park_state` before the head: seeing the park
        // (SeqCst) makes the floor read after it the one the tracker parked on.
        if !suppress_wakes
            // Relaxed: the backlog only picks when to wake; a stale `crossed`
            // wakes early, a newer one means the tracker is already passing.
            && ((published.saturating_sub(self.shared.crossed.load(Ordering::Relaxed))
                >= self.shared.cursor_wake_k as u64
                && head_published())
                || cold_waiter())
        {
            self.wake();
        }
        if !suppress_wakes
            && self.shared.park_state.load(Ordering::SeqCst) == PARK_STATE_INDEFINITELY
            && (head_published() || cold_waiter())
            && self
                .shared
                .park_state
                .compare_exchange(
                    PARK_STATE_INDEFINITELY,
                    PARK_STATE_LINGERING,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
        {
            self.wake();
        }
        warm_published(core, Published { batch, address })?;
        Ok(version)
    }
}

struct Published {
    batch: Arc<CompleteBatch>,
    address: PhysicalValueAddress,
}

/// The read-cache warm for one published batch: the DropCells eviction, or the
/// per-put prepared insertion. The cache is derivative: the native index is
/// authoritative and resolves reads to positions, so a cache hit is never
/// authoritative.
fn warm_published(core: &WriteCore, entry: Published) -> Result<(), LocalDbError> {
    let Published { batch, address, .. } = entry;
    core.test_hooks.warm(batch.version().sequence)?;
    if core.config.read_cache_bytes != 0 {
        if let Some((keyspace, _, _)) = batch.drop_cells() {
            core.read_cache.evict_dropped(keyspace, batch.version());
        } else if !batch.is_relocated() {
            let mut fills = SmallVec::<[_; 1]>::with_capacity(batch.mutations().len());
            for (operation, mutation) in batch.mutations().iter().enumerate() {
                let Mutation::Put {
                    keyspace, value, ..
                } = mutation
                else {
                    continue;
                };
                let descriptor = batch
                    .record_reference(address, operation)
                    .map_err(LocalDbError::component)?
                    .descriptor;
                let identity = MutationVersion {
                    batch: batch.version(),
                    operation_index: descriptor.operation_index,
                };
                fills.push(
                    core.read_cache
                        .prepare_post_publish(identity, keyspace.0, value),
                );
            }
            core.read_cache.insert_batch(fills);
        }
    }
    core.test_hooks.warmed();
    Ok(())
}
