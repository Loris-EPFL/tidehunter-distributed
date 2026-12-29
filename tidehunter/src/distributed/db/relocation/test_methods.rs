//! The observed relocation pass of external harnesses.

use super::super::*;

impl Db {
    /// One named observed pass, waited for until `deadline` (the deadline
    /// drops only the waiter). Both backends return the native report shape
    /// (streams, ordered callbacks, copied survivors), so a native and a
    /// leased pass compare field by field. A remote pass also returns its
    /// [`RelocationReceipt`], the persistence evidence native has no analogue
    /// for; it is `None` on native.
    #[cfg(feature = "test_methods")]
    pub fn start_relocation_for_test(
        &self,
        deadline: Instant,
    ) -> std::result::Result<
        (crate::RelocationObservation, Option<RelocationReceipt>),
        crate::RelocationTestError,
    > {
        use crate::RelocationTestError;
        use crate::distributed::remote_db::{CallbackDecision, RelocationGate};
        let remote = match &self.backend {
            Backend::Native(db) => {
                return db
                    .start_relocation_for_test(deadline)
                    .map(|observation| (observation, None));
            }
            Backend::Remote(remote) => remote,
        };
        let relocator = &remote.relocator;
        let report = relocator
            .run_for_test(deadline)
            .map_err(|cause| match cause {
                relocation::TestError::Busy => RelocationTestError::Busy,
                relocation::TestError::DeadlineExceeded => RelocationTestError::DeadlineExceeded,
                relocation::TestError::WorkerStopped => RelocationTestError::WorkerStopped,
                relocation::TestError::Pass(cause) => RelocationTestError::Native(error(cause)),
            })?;
        let receipt = RelocationReceipt {
            deferred: report.deferred,
            files_left: report.files_left,
            scan_cut: report.scan_cut,
            stored_target: report.stored_target,
            stored_forced: report.stored_forced,
            promotion_cut: report.promotion_cut,
            copied_survivors: report.copied_survivors,
            rejected_survivors: report.rejected_survivors,
        };
        let observation = crate::RelocationObservation {
            gate: match report.gate {
                RelocationGate::NoWork => crate::RelocationGate::NoWork,
                RelocationGate::DidWork => crate::RelocationGate::DidWork,
            },
            streams: report
                .streams
                .iter()
                .map(|stream| crate::StreamObservation {
                    stream_id: crate::RelocationStreamId {
                        partition: stream.partition,
                        fencing_generation: stream.fencing_generation,
                    },
                    processed_upper: stream.processed_upper,
                    terminal_position: stream.terminal_position,
                    rounded_target: stream.rounded_target,
                })
                .collect(),
            callbacks: report
                .callbacks
                .into_iter()
                .map(|callback| crate::RelocationCallback {
                    keyspace: callback.keyspace,
                    key: callback.key,
                    value: callback.value,
                    wal_position: callback.wal_position,
                    decision: match callback.decision {
                        CallbackDecision::Keep => crate::Decision::Keep,
                        CallbackDecision::Remove => crate::Decision::Remove,
                        CallbackDecision::Stop => crate::Decision::StopRelocation,
                    },
                })
                .collect(),
            copied_survivors: report.copied_survivors,
            witness: crate::RelocationWorkerWitness::Completed,
        };
        Ok((observation, Some(receipt)))
    }
}
