//! Relocation passes on an interval while a run measures, as the paper's
//! benchmark runs them beside its writers.

use crate::backend::BackendResult;
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::{RecvTimeoutError, Sender, channel};
use std::thread::{Builder, JoinHandle};
use std::time::Duration;
use tidehunter::distributed::sui;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RelocationSchedule {
    pub(super) interval_seconds: u64,
    /// No pass is requested until this file exists: the harness creates it
    /// once the run has overwritten enough for a pass to have dead data.
    pub(super) start_file: PathBuf,
}

/// The thread that requests the passes. It holds its own handle of the
/// database, so it is stopped before the database is drained.
pub(super) struct RelocationDriver {
    stop: Sender<()>,
    thread: JoinHandle<BackendResult<()>>,
}

impl RelocationDriver {
    pub(super) fn start(db: Arc<sui::Db>, schedule: RelocationSchedule) -> BackendResult<Self> {
        let (stop, stopped) = channel::<()>();
        let interval = Duration::from_secs(schedule.interval_seconds);
        let thread = Builder::new()
            .name("relocation-driver".into())
            .spawn(move || {
                // A dropped sender ends the wait at once.
                while matches!(
                    stopped.recv_timeout(interval),
                    Err(RecvTimeoutError::Timeout)
                ) {
                    if schedule.start_file.exists() {
                        // Requests made while a pass runs coalesce into one.
                        db.start_relocation()
                            .map_err(|error| format!("relocation pass refused: {error:?}"))?;
                    }
                }
                Ok(())
            })?;
        Ok(Self { stop, thread })
    }

    /// Stop the thread and report what it met.
    pub(super) fn stop(self) -> BackendResult<()> {
        drop(self.stop);
        self.thread
            .join()
            .map_err(|_| "relocation driver panicked")?
    }
}
