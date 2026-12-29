//! Test accessors of a `StorageNode` that reach into its control owner.

use super::super::super::StorageNode;
use super::super::*;

impl StorageNode {
    /// Whether the owner's control queue stopped (a failed persistence or
    /// shutdown), so later requests are answered as terminal.
    pub(crate) fn owner_control_stopped_for_test(&self) -> bool {
        self.control.stopped_for_test()
    }

    /// Requests answered through the stopped-owner arm.
    pub(crate) fn owner_failed_answers_for_test(&self) -> u64 {
        self.control.owner_failed_answers()
    }

    /// One control through the owner's queue that still joins the owner-wide
    /// flush barrier. The read-only `InventoryPage` request is the vehicle;
    /// diagnostics leave the barrier. A stopped queue answers with an
    /// owner-stopped error.
    pub(crate) fn barrier_control_for_test(&self, id: u64) -> Result<(), TcpError> {
        let (incarnation, revision) = {
            let inventory = self.inventory.lock();
            (inventory.incarnation(), inventory.inventory_revision())
        };
        let (completed, received) = mpsc::sync_channel(1);
        let admitted = self.control.try_submit(ControlWork {
            id,
            session: 0,
            request: Request::InventoryPage(generation_control::InventoryPageRequest {
                incarnation,
                revision,
                after: None,
                limit: 1,
            }),
            limits: TcpLimits::default(),
            queued: None,
            charge: 1,
            completed,
            progress: None,
        });
        match admitted {
            Submit::Accepted => {}
            Submit::Stopped => {
                return Err(TcpError::owner_stopped(format!(
                    "control {id} reached a stopped owner queue"
                )));
            }
            Submit::Full(_) => panic!("control queue rejected barrier control {id}"),
        }
        let completion = received
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the barrier control answered");
        assert_eq!(completion.id, id);
        completion.response.map(|_| ())
    }

    /// Live owner pins, so a shutdown test can prove a release has something
    /// to release.
    pub(crate) fn live_pins_for_test(&self) -> usize {
        self.inventory.lock().live_pins.len()
    }

    /// The owner's log of `epoch`, for frontier assertions.
    pub(crate) fn log_for_test(
        &self,
        epoch: u64,
    ) -> Arc<crate::distributed::storage::PartitionLog> {
        self.inventory.lock().active(epoch).unwrap()
    }

    /// Inspect a sealed generation without requiring an active authority.
    /// Drop the returned handle before testing generation trimming.
    pub(crate) fn sealed_log_for_test(
        &self,
        epoch: u64,
    ) -> Arc<crate::distributed::storage::PartitionLog> {
        self.inventory.lock().sealed_log_for_test(epoch)
    }

    /// The log of `epoch` with its stream frontier and syncer attached, as the
    /// first lease does.
    pub(crate) fn stream_log_for_test(
        &self,
        epoch: u64,
    ) -> Arc<crate::distributed::storage::PartitionLog> {
        let log = self.log_for_test(epoch);
        self.control.shared.frontier_for(&log).unwrap();
        log
    }

    /// The owner's log of stream `source` while `authority` serves (the active
    /// log, or an older sealed one), to read records of either kind directly
    /// from the owner WAL.
    pub(crate) fn source_log_for_test(
        &self,
        authority: u64,
        source: u64,
    ) -> Arc<crate::distributed::storage::PartitionLog> {
        let inventory = self.inventory.lock();
        if source == authority {
            inventory.active(source).unwrap()
        } else {
            inventory.retirement_log(authority, source).unwrap()
        }
    }

    /// The kind names of the requests the control workers ran since the last
    /// call; the first call starts the record.
    pub(crate) fn take_recorded_requests_for_test(&self) -> Vec<&'static str> {
        self.control
            .shared
            .hooks
            .request_record
            .lock()
            .replace(Vec::new())
            .unwrap_or_default()
    }

    /// (grants, lapsed) of this database's coordinator lease.
    pub(crate) fn coordinator_lease_state_for_test(&self) -> (u64, bool) {
        let lease = &self.control_context.coordinator_lease;
        (lease.grants(), lease.is_lapsed())
    }

    /// Parks every admitted live-extent control before its handler. The
    /// control worker is the owner path that reads the extent for adoption.
    pub(crate) fn set_adopt_pause_for_test(&self, pause: Option<AdoptPause>) {
        self.control_context.set_adopt_pause_for_test(pause);
    }

    /// Cap of a durable-progress wait for requests submitted from now on.
    pub(crate) fn set_durable_progress_cap_for_test(&self, cap: Duration) {
        // Relaxed: read by the next poll; tests order it before the submission.
        self.control.shared.hooks.progress_cap_ms.store(
            u64::try_from(cap.as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}
