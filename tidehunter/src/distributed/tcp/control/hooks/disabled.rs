use super::super::*;
use crate::distributed::storage::PartitionLog;

/// Hooks of one database's control context.
#[derive(Default)]
pub(in crate::distributed::tcp) struct ContextHooks {}

/// Hooks of one control owner and its workers.
#[derive(Default)]
pub(in crate::distributed::tcp) struct OwnerHooks {}

/// Reports that one file preparer waits for the lifecycle gate.
#[derive(Clone, Default)]
pub(in crate::distributed::tcp) struct GateWait {}

/// A one-shot hook that a spawned thread runs.
pub(in crate::distributed::tcp) struct Deferred;

/// Stages of one live extent request before its handler.
pub(in crate::distributed::tcp) struct GrantProbe;

/// Stages of one live lease.
pub(in crate::distributed::tcp) struct LeaseTiming;

/// Duration of one background file export.
pub(in crate::distributed::tcp) struct ExportTimer;

impl ContextHooks {
    pub(in crate::distributed::tcp) fn before_live_extent(&self, _request: &Request) {}

    pub(in crate::distributed::tcp) fn before_fence(&self) {}

    pub(in crate::distributed::tcp) fn before_poison_publication(&self) {}

    pub(in crate::distributed::tcp) fn open_live_exports(&self) -> Result<(), TcpError> {
        Ok(())
    }

    pub(in crate::distributed::tcp) fn before_open_live_archive(&self) {}

    pub(in crate::distributed::tcp) fn after_open_live_archive(&self) {}

    pub(in crate::distributed::tcp) fn before_replay_live_wal(&self) {}

    pub(in crate::distributed::tcp) fn before_stage_shard(&self) -> Deferred {
        Deferred
    }

    pub(in crate::distributed::tcp) fn after_first_teardown_step(&self) -> Deferred {
        Deferred
    }

    pub(in crate::distributed::tcp) fn before_sweep_generation(&self) -> Deferred {
        Deferred
    }

    pub(in crate::distributed::tcp) fn before_publish_live_leases(&self) {}

    pub(in crate::distributed::tcp) fn refuses_holder_check(&self) -> bool {
        false
    }
}

impl OwnerHooks {
    pub(in crate::distributed::tcp) fn before_request(&self, _request: &Request) {}

    pub(in crate::distributed::tcp) fn progress_wait(&self, max_wait_ms: u32) -> Duration {
        durable_progress::capped_wait(max_wait_ms)
    }

    pub(in crate::distributed::tcp) fn progress_nudge(
        &self,
        _log: &PartitionLog,
    ) -> Result<(), TcpError> {
        Ok(())
    }

    pub(in crate::distributed::tcp) fn barrier_timeout(&self) -> Duration {
        super::super::FLUSH_BARRIER_TIMEOUT
    }

    pub(in crate::distributed::tcp) fn barrier_enqueued(&self) {}

    pub(in crate::distributed::tcp) fn spawn_syncer(&self) -> std::io::Result<()> {
        Ok(())
    }

    pub(in crate::distributed::tcp) fn spawn_sealer(&self) -> std::io::Result<()> {
        Ok(())
    }

    pub(in crate::distributed::tcp) fn before_target_shutdown(&self) {}

    pub(in crate::distributed::tcp) fn owner_failed_answer(&self) {}

    pub(in crate::distributed::tcp) fn log_line(&self, _line: &str) {}

    pub(in crate::distributed::tcp) fn granted(
        &self,
        _probe: GrantProbe,
        _id: u64,
        _reply: &Response,
        _log: &PartitionLog,
    ) {
    }
}

impl GateWait {
    pub(in crate::distributed::tcp) fn blocked(&self) {}

    /// The preparer that reported through this is joined.
    pub(in crate::distributed::tcp) fn retire(self) {}
}

impl Deferred {
    pub(in crate::distributed::tcp) fn run(&mut self) {}
}

impl GrantProbe {
    pub(in crate::distributed::tcp) fn start() -> Self {
        Self
    }

    pub(in crate::distributed::tcp) fn log_found(&mut self) {}

    pub(in crate::distributed::tcp) fn frontier_ready(&mut self) {}
}

impl LeaseTiming {
    pub(in crate::distributed::tcp) fn start() -> Self {
        Self
    }

    pub(in crate::distributed::tcp) fn log_found(&mut self) {}

    pub(in crate::distributed::tcp) fn granted(&mut self) {}

    pub(in crate::distributed::tcp) fn gate_acquired(&mut self) {}

    pub(in crate::distributed::tcp) fn published(&mut self) {}

    pub(in crate::distributed::tcp) fn record(self, _log: &PartitionLog) {}
}

impl ExportTimer {
    pub(in crate::distributed::tcp) fn start() -> Self {
        Self
    }

    pub(in crate::distributed::tcp) fn record(
        self,
        _log: &PartitionLog,
        _file: u64,
        _attempt: u64,
        _exported: bool,
    ) {
    }
}
