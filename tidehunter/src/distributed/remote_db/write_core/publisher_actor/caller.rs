//! The owning caller's side: waits for its handoff or outcome and applies its
//! own batch.

use super::super::super::{LocalDbError, Mutation};
use super::super::core::WriteCore;
use super::super::sequencer::{Resolution, SlotData};
use super::PublisherHandle;
use super::guards::{ChargeToken, HarvestGuard};
use crate::distributed::types::BatchVersion;
use std::sync::atomic::Ordering;
use std::time::Instant;

enum CallerWaitStep {
    Outcome(Result<BatchVersion, LocalDbError>),
    /// The handoff is consumed and the slot claimed for this caller.
    Apply,
    Failed(LocalDbError),
}

fn outcome_from_slot(data: &SlotData, version: BatchVersion) -> Result<BatchVersion, LocalDbError> {
    match &data.outcome {
        Some(Ok(version)) => Ok(*version),
        Some(Err(error)) => Err(super::super::write::copy_error(error)),
        None => Err(LocalDbError::unknown(
            version,
            "write outcome is not installed",
        )),
    }
}

impl PublisherHandle {
    /// Wait for a caller-owned generation and apply its batch on this thread.
    /// `source` is the caller's mutation list of the batch at `version`, in
    /// member order, or empty; the caller's own apply indexes its keys.
    pub(in crate::distributed::remote_db::write_core) fn wait_owning_caller(
        &self,
        core: &WriteCore,
        version: BatchVersion,
        source: &[Mutation],
        deadline: Instant,
    ) -> Result<BatchVersion, LocalDbError> {
        let slot = core.sequencer.slot(version.sequence);
        core.test_hooks.handoff_wait(slot);
        // Declaration order is drop order in reverse: an unwind drops the slot
        // lock first, then the apply guard (fail-stop), then the handoff count,
        // which stays until the outcome or the fail-stop.
        let mut _handoff = None;
        let mut apply_guard = None;
        let mut claimed = None;
        // A wake claims under the guard it returns with. Every pass of the loop
        // breaks, parks until the deadline or consumes the one handoff.
        let step = {
            let mut data = slot.data.lock();
            // Set by the wait that reached the deadline, so no pass reads the
            // clock.
            let mut expired = false;
            loop {
                if core.sequencer.generation(version.sequence) != Some(version.sequence) {
                    break CallerWaitStep::Outcome(Err(LocalDbError::unknown(
                        version,
                        "write slot generation changed",
                    )));
                }
                if data.handoff {
                    data.handoff = false;
                    data.waiting = false;
                    _handoff = Some(HarvestGuard(&self.shared.handoff_in_flight));
                    slot.turn_ready.store(false, Ordering::Relaxed);
                    // Consume and claim in one hold, so no dispatcher applies
                    // the batch in between.
                    if core.sequencer.resolution(version.sequence) != Some(Resolution::Durable) {
                        continue;
                    }
                    match self.claim_payload(core, version.sequence, &mut data, &mut apply_guard) {
                        Ok(Some(payload)) => {
                            data.caller_claimed = true;
                            claimed = Some(payload);
                            break CallerWaitStep::Apply;
                        }
                        Ok(None) => continue,
                        Err(error) => break CallerWaitStep::Failed(error),
                    }
                }
                if data.outcome.is_some() {
                    break CallerWaitStep::Outcome(outcome_from_slot(&data, version));
                }
                if expired {
                    data.waiting = false;
                    break CallerWaitStep::Outcome(Err(LocalDbError::unknown(
                        version,
                        "write outcome not resolved before deadline",
                    )));
                }
                core.test_hooks.caller_parks();
                expired = slot.done.wait_until(&mut data, deadline).timed_out();
                core.test_hooks.caller_woke(&mut data, slot);
            }
        };
        match step {
            CallerWaitStep::Outcome(outcome) => outcome,
            CallerWaitStep::Apply => {
                let (Some((durable, publication)), Some(guard)) =
                    (claimed.take(), apply_guard.take())
                else {
                    return Err(LocalDbError::unknown(version, "claim lost its payload"));
                };
                let returns = &mut ChargeToken::new(core);
                self.apply_claimed(
                    core,
                    version.sequence,
                    (durable, publication),
                    source,
                    guard,
                    returns,
                )?;
                Ok(version)
            }
            CallerWaitStep::Failed(error) => {
                let failure = LocalDbError::unknown(version, error);
                let installed = self.installed_outcome(core, version.sequence);
                core.begin_failure(&failure);
                core.finish_failure();
                installed.unwrap_or(Err(failure))
            }
        }
    }

    /// Cleanup for a caller that exits before consuming its handoff.
    pub(in crate::distributed::remote_db::write_core) fn abandon_window_sequence(
        &self,
        core: &WriteCore,
        sequence: u64,
    ) {
        let slot = core.sequencer.slot(sequence);
        // Same drop order as `wait_owning_caller`.
        let mut _handoff = None;
        let mut apply_guard = None;
        let claimed = {
            let mut data = slot.data.lock();
            if core.sequencer.generation(sequence) != Some(sequence) {
                return;
            }
            let resolution = core.sequencer.resolution(sequence);
            if resolution == Some(Resolution::Inserting) && (data.caller_claimed || data.waiting) {
                drop(data);
                let error = LocalDbError::unknown(
                    BatchVersion {
                        epoch: core.epoch,
                        sequence,
                    },
                    "caller dropped while its slot was inserting",
                );
                core.begin_failure(&error);
                core.finish_failure();
                return;
            }
            if data.handoff {
                data.handoff = false;
                data.waiting = false;
                _handoff = Some(HarvestGuard(&self.shared.handoff_in_flight));
                slot.turn_ready.store(false, Ordering::Relaxed);
                if resolution == Some(Resolution::Durable) {
                    let claimed = self.claim_payload(core, sequence, &mut data, &mut apply_guard);
                    data.caller_claimed |= matches!(claimed, Ok(Some(_)));
                    claimed
                } else {
                    Ok(None)
                }
            } else {
                data.waiting = false;
                Ok(None)
            }
        };
        match (claimed, apply_guard) {
            (Ok(Some((durable, publication))), Some(guard)) => {
                let returns = &mut ChargeToken::new(core);
                let _ =
                    self.apply_claimed(core, sequence, (durable, publication), &[], guard, returns);
            }
            (Err(error), _) => {
                let failure = LocalDbError::unknown(
                    BatchVersion {
                        epoch: core.epoch,
                        sequence,
                    },
                    error,
                );
                core.begin_failure(&failure);
                core.finish_failure();
            }
            _ => {}
        }
    }
}
