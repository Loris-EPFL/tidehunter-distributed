//! The write engine's entry points for owner workers and the fail-stop.

use super::super::super::{LocalDbError, record_first_failure};
use super::super::completion::Harvested;
use super::super::core::WriteCore;
use super::{ControlMsg, HarvestContext, Offered, PublishOutcome};
use crate::distributed::types::BatchVersion;

impl WriteCore {
    /// Publishes one harvested frame on the calling owner worker.
    pub(in crate::distributed::remote_db::write_core) fn on_durable(
        &self,
        owner: u32,
        receipts: Harvested,
    ) -> Offered {
        self.test_hooks.before_publish();
        if let Some(cut) = self.durable_cut.get()
            && let Some(&index) = self.partition_indexes.get(&owner)
            && let Some(last) = receipts.iter().map(|(sequence, _)| *sequence).max()
        {
            // Before the publisher stores the floor; see `DurableCut::receipted`.
            cut.receipted(index, last.saturating_add(1));
        }
        if self.ensure_healthy().is_err() {
            // A failed authority publishes nothing: every unresolved outcome is
            // already installed as unknown by the failure path.
            return Offered::Discarded;
        }
        // The harvesting thread publishes its own frame and the tracker is an
        // off-path scanner. The acknowledgement is the slot outcome
        // `publish_one` installs, so no hand-off runs here.
        let outcome = self
            .publisher
            .publish_one(self, HarvestContext { owner, receipts });
        match outcome {
            PublishOutcome::Published => Offered::Accepted,
            PublishOutcome::Discarded => Offered::Discarded,
        }
    }

    pub(in crate::distributed::remote_db::write_core) fn on_append_failed(
        &self,
        owner: u32,
        sequences: &[u64],
        error: LocalDbError,
    ) {
        let version = error.uncertain_version.or_else(|| {
            sequences.first().map(|&sequence| BatchVersion {
                epoch: self.epoch,
                sequence,
            })
        });
        record_first_failure(
            &self.first_failure,
            Some(owner),
            version,
            "owner_append",
            &error,
        );
        // An uncertain append can already have changed WAL bytes. Fail
        // finalization marks every unresolved generation UNKNOWN, poisons
        // value delivery and closes/wakes all admissions.
        self.fail(match version {
            Some(version) => LocalDbError::unknown(version, error),
            None => error,
        });
    }

    /// Serialised fail-stop: publish the atomic failure state here, then let the
    /// actor install the slot outcomes, so exactly one thread writes them while
    /// the actor is alive. The sticky flag is raised unconditionally, before the
    /// request: a request that cannot be enqueued loses nothing, because the
    /// actor services the flag between passes. Only a *confirmed* actor exit
    /// permits the local fallback; a timed-out request means the actor was busy,
    /// and it may still be inserting — running `finish_failure` then could
    /// overwrite an outcome it is about to publish.
    pub(in crate::distributed::remote_db) fn fail(&self, cause: LocalDbError) {
        self.begin_failure(&cause);
        self.publisher.signal_failure();
        if self
            .publisher
            .request(|reply| ControlMsg::Fail { reply })
            .is_err()
            && self.publisher.exited()
        {
            self.finish_failure();
        }
    }
}
