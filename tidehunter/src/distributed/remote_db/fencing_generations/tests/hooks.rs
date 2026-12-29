use crate::distributed::remote_db::archive_retirement::transport_error;
use crate::distributed::remote_db::write_core::core::WriteCore;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::{ArchiveRetirementVictim, Client};
use parking_lot::Mutex;
use std::time::Instant;

/// Coordinator crash points inside the trim transaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TrimCrash {
    /// The archive retirement helper returned; the trim intent is not committed.
    AfterArchiveRetire,
    /// The archive retirement request was accepted; the coordinator has not
    /// acknowledged it yet.
    AfterArchiveRetireRequest,
    /// No crash: the budget of the archive retirement acknowledgement is
    /// already spent.
    ArchiveAckTimeout,
    /// The first owner acknowledged one file; nothing else is acknowledged.
    AfterPartialArchiveAck,
    /// Every file is acknowledged and removed; no archive shard is deleted.
    BeforeArchiveShardDelete,
    /// No crash: wait on [`ACK_STALL`] before the first acknowledgement.
    StallBeforeArchiveAck,
    /// Every owner reported readiness; nothing was committed.
    BeforeCommit,
    /// The manifest excludes the generation and names it in `trim_pending`.
    AfterCommit,
    /// This many owners acknowledged the trim.
    AfterOwnerAcks(usize),
    /// The cut truncation was forgotten; `trim_pending` is still set.
    BeforeClear,
}

/// The channels of the one test that uses [`TrimCrash::StallBeforeArchiveAck`]:
/// the coordinator reports on the first and waits on the second.
pub(crate) static ACK_STALL: std::sync::Mutex<
    Option<(
        std::sync::mpsc::SyncSender<()>,
        std::sync::mpsc::Receiver<()>,
    )>,
> = std::sync::Mutex::new(None);

/// A simulated power cut: every earlier step was installed with a synced
/// rename, and the graceful shutdown checkpoint is suppressed so the next open
/// sees exactly the durable state at this boundary.
fn injected(core: &WriteCore, point: &str) -> LocalDbError {
    core.test_hooks.lock().skip_shutdown_checkpoint = true;
    LocalDbError::new(format!("injected coordinator crash {point}"))
}

#[derive(Clone, Copy)]
pub(in crate::distributed::remote_db) struct TrimHooks(Option<TrimCrash>);

impl TrimHooks {
    pub(in crate::distributed::remote_db) fn new(crash: Option<TrimCrash>) -> Self {
        Self(crash)
    }

    fn crash_at(self, at: TrimCrash, core: &WriteCore, point: &str) -> Result<(), LocalDbError> {
        if self.0 == Some(at) {
            return Err(injected(core, point));
        }
        Ok(())
    }

    pub(in crate::distributed::remote_db) fn before_commit(
        self,
        core: &WriteCore,
    ) -> Result<(), LocalDbError> {
        self.crash_at(TrimCrash::AfterArchiveRetire, core, "after archive retire")?;
        self.crash_at(TrimCrash::BeforeCommit, core, "before trim commit")
    }

    pub(in crate::distributed::remote_db) fn after_commit(
        self,
        core: &WriteCore,
    ) -> Result<(), LocalDbError> {
        self.crash_at(TrimCrash::AfterCommit, core, "after trim commit")
    }

    /// The injected crash after `acks` owners asks no owner beyond them.
    pub(in crate::distributed::remote_db) fn owners_to_trim(self, owners: usize) -> usize {
        match self.0 {
            Some(TrimCrash::AfterOwnerAcks(acks)) => owners.min(acks),
            _ => owners,
        }
    }

    pub(in crate::distributed::remote_db) fn after_owner_acks(
        self,
        core: &WriteCore,
    ) -> Result<(), LocalDbError> {
        if matches!(self.0, Some(TrimCrash::AfterOwnerAcks(_))) {
            return Err(injected(core, "after owner trim acknowledgements"));
        }
        Ok(())
    }

    pub(in crate::distributed::remote_db) fn before_clear(
        self,
        core: &WriteCore,
    ) -> Result<(), LocalDbError> {
        self.crash_at(TrimCrash::BeforeClear, core, "before trim intent clear")
    }

    pub(in crate::distributed::remote_db) fn after_retire_request(
        self,
        core: &WriteCore,
    ) -> Result<(), LocalDbError> {
        self.crash_at(
            TrimCrash::AfterArchiveRetireRequest,
            core,
            "after archive retire request",
        )
    }

    pub(in crate::distributed::remote_db) fn ack_deadline(self, deadline: Instant) -> Instant {
        match self.0 {
            Some(TrimCrash::ArchiveAckTimeout) => Instant::now(),
            _ => deadline,
        }
    }

    pub(in crate::distributed::remote_db) fn before_ack(
        self,
        core: &WriteCore,
        node: usize,
        client: &Mutex<Client>,
        chunks: &[(u64, Vec<ArchiveRetirementVictim>)],
        map_revision: u64,
    ) -> Result<(), LocalDbError> {
        match self.0 {
            Some(TrimCrash::StallBeforeArchiveAck) => {
                let stall = ACK_STALL.lock().unwrap().take();
                if let Some((entered, resume)) = stall {
                    entered.send(()).unwrap();
                    resume.recv().unwrap();
                }
            }
            Some(TrimCrash::AfterPartialArchiveAck) => {
                let epoch = core.epoch;
                if node == 0
                    && let Some((request_id, victims)) = chunks.first()
                {
                    assert!(victims.len() > 1, "premise: a file stays unacknowledged");
                    let first = (victims[0].generation, victims[0].file_index);
                    let acked = client
                        .lock()
                        .ack_archive_retirement(epoch, *request_id, vec![first], map_revision)
                        .map_err(transport_error)?;
                    assert_eq!(
                        acked.identities,
                        [first],
                        "premise: one file is acknowledged"
                    );
                }
                return Err(injected(core, "after a partial archive acknowledgement"));
            }
            _ => {}
        }
        Ok(())
    }

    pub(in crate::distributed::remote_db) fn before_shard_delete(
        self,
        core: &WriteCore,
    ) -> Result<(), LocalDbError> {
        self.crash_at(
            TrimCrash::BeforeArchiveShardDelete,
            core,
            "before the archive shard delete",
        )
    }
}
