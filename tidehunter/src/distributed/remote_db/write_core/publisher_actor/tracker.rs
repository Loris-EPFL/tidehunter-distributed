//! The tracker's pass over the resolved prefix.

use super::super::super::{LocalDbError, MutationVersion, stream_positions};
use super::super::core::{PendingExtent, PublisherState, WriteCore};
use super::super::sequencer::Resolution;
use super::{ChargeToken, PublisherShared};
use std::sync::atomic::{AtomicU64, Ordering};

/// Applies one crossed prefix entry from a caller-supplied pending extent:
/// the checkpoint-visible state and the extent record, then advances
/// `published_next`. Parallel publication feeds it the extent taken from the
/// slot's `pending` field at the cursor crossing; the default pass feeds it
/// the map entry. The two callers differ only in where the extent lived.
fn apply_crossed_extent(
    state: &mut PublisherState,
    sequence: u64,
    last: MutationVersion,
    pending: PendingExtent,
) -> Result<(), LocalDbError> {
    let view = state.checkpoint_state();
    *view.latest = Some(last);
    *view.live_latest = Some(view.live_latest.map_or(last, |previous| previous.max(last)));
    *view.checkpoint_tail_batches += 1;
    *view.checkpoint_tail_bytes += pending.encoded_len;
    // The relocation scan and file retirement read these: the stream's durable
    // end only grows, and only at a crossing.
    stream_positions::record_extent(
        view.positions,
        pending.address.partition,
        pending.address.segment_generation,
        pending.address.offset,
        pending.address.len,
    );
    state.published_next = sequence + 1;
    Ok(())
}

/// The off-path tracker's pass over the resolved prefix (parallel
/// publication). Scans from `published_next`,
/// bounded by the sequencer capacity: a `Published` sequence is crossed under
/// its slot guard — the harvester installed its outcome and wrote `pending`
/// before the Release CAS, and the guard
/// hand-off orders the crossing after all of it — then the generation is
/// finalized with `complete_resolve`, whose returned credits go to `credits`
/// for the caller's `return_slots`. The scan stops at the first unresolved
/// sequence; `Inserting` and holes wait for their harvesters.
///
/// Finalizing here — and only here, in parallel mode — is what gates ring
/// reuse behind the cursor (advisory 2026-12-08, Option 1): `advance()`
/// reclaims a slot only once RELEASED and FINALIZED are both set, and the
/// tracker sets FINALIZED only after it consumed the crossing, so a
/// producer can never wrap past the tracker. No credits strand: the
/// `complete_resolve` call that sets FINALIZED is the call that retires and
/// returns the credit. Ordering rationale: rustguides #ed2df6 (The
/// Rustonomicon, atomic Release/Acquire hand-offs).
pub(super) fn advance_cursor(
    core: &WriteCore,
    state: &mut PublisherState,
    credits: &mut usize,
    crossed: &AtomicU64,
) -> Result<(), LocalDbError> {
    for _ in 0..core.sequencer.capacity() {
        // Fail-stop freeze: once a failure has begun the tracker stops
        // crossing here, so the floor, the durable cut and the checkpoint
        // freeze at the failure point exactly as the single-writer actor's
        // failed publication call returns before advancing the floor; a
        // sequence published inside a failing call is not installed into the
        // floor. Checked before every crossing so a failure observed
        // mid-pass halts the next one.
        if core.concurrent_failure.load(Ordering::Acquire) {
            break;
        }
        let sequence = state.published_next;
        match core.sequencer.resolution(sequence) {
            Some(Resolution::Published) => {
                let (last, pending) = {
                    let mut data = core.sequencer.slot(sequence).data.lock();
                    let last = data.last_mutation.ok_or_else(|| {
                        LocalDbError::new("published slot lost its last mutation")
                    })?;
                    let pending = data.pending.take().ok_or_else(|| {
                        LocalDbError::new("published slot lost its pending extent")
                    })?;
                    (last, pending)
                };
                state.upper = Some(state.upper.map_or(last, |upper| upper.max(last)));
                apply_crossed_extent(state, sequence, last, pending)?;
                *credits += core.sequencer.complete_resolve(sequence);
                // Relaxed: advisory, see `PublisherShared::crossed`.
                crossed.fetch_add(1, Ordering::Relaxed);
            }
            _ => break,
        }
    }
    Ok(())
}

/// What one tracker pass owes its caller: the pass result and the slot
/// credits (`return_slots`).
pub(super) struct TrackerOutcome {
    pub(super) result: Result<(), LocalDbError>,
    pub(super) credits: usize,
}

/// One off-path tracker pass: advance the cursor
/// over the resolved prefix and honor the `DropCells` barrier (release and
/// publish the deferred suffix, re-arm of the range's own sequence). Bounded:
/// at most three barrier passes, each bounded by the sequencer capacity.
pub(super) fn tracker_pass(
    shared: &PublisherShared,
    core: &WriteCore,
    state: &mut PublisherState,
) -> TrackerOutcome {
    let mut credits = 0usize;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        for _pass in 0..3 {
            advance_cursor(core, state, &mut credits, &shared.crossed)?;
            // Publishing the range does not cross it: the cursor must advance
            // past the range on one more pass to release the deferred suffix.
            // Force that pass so a suffix cannot strand behind the armed range
            // with no wake source left.
            match shared.range.sequence() {
                // The range published: release it and publish its suffix.
                Some(range) if state.published_next > range => {
                    let deferred = shared.range.release().unwrap_or_default();
                    if deferred.is_empty() {
                        break;
                    }
                    let mut returns = ChargeToken::new(core);
                    for sequence in deferred {
                        core.publisher
                            .publish_sequence(core, sequence, false, &mut returns)?;
                    }
                }
                // The lower prefix became contiguous with the range
                // durable: the tracker publishes the range itself.
                Some(range)
                    if state.published_next == range
                        && core.sequencer.resolution(range) == Some(Resolution::Durable) =>
                {
                    let returns = &mut ChargeToken::new(core);
                    core.publisher
                        .publish_sequence(core, range, true, returns)?;
                }
                _ => break,
            }
        }
        Ok(())
    }))
    .unwrap_or_else(|_| Err(LocalDbError::new("native publication callback panicked")));
    TrackerOutcome { result, credits }
}
