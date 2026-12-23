//! Recovery replay: whole WAL groups from the owner, without their values.

use super::live_control::ReplayAssembly;
use super::live_read::LiveReadTiming;
use super::live_wire::ReplayCursor;
use super::{Client, RecoveryPage, TcpError};
use crate::distributed::nvmeof::live_metrics::LiveTimingStage;
use std::io;
use std::time::{Duration, Instant};

/// The wait a replay producer was in when the shared deadline expired.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RecoveryStage {
    /// Waiting for an owner page request or its control reply.
    OwnerPageRequest,
    /// Waiting for the local merge to take a produced page.
    LocalHandOff,
}

impl RecoveryStage {
    fn as_str(self) -> &'static str {
        match self {
            Self::OwnerPageRequest => "owner page request",
            Self::LocalHandOff => "local hand-off",
        }
    }
}

/// The expiry text names the waiting stage, the stream and the idle time since
/// the last progress. The leading text stays stable for log matchers.
fn expired_message(stage: RecoveryStage, partition: u32, generation: u64, idle_ms: u128) -> String {
    format!(
        "owner replay deadline expired: stage={}, stream={partition}/{generation}, idle_ms={idle_ms}",
        stage.as_str()
    )
}

/// One replay run's shared connect/read deadline and cancellation.
///
/// All retained-stream producers share one control. A successful page extends
/// the deadline for the next one, while a final failure cancels the other
/// producers so they do not start another blocking wait.
pub(crate) struct RecoveryControl {
    timeout: Duration,
    state: parking_lot::Mutex<RecoveryState>,
}

struct RecoveryState {
    deadline: Instant,
    last_progress: Instant,
    cancelled: bool,
    first_error: Option<TcpError>,
}

impl RecoveryControl {
    pub(crate) fn new(timeout: Duration) -> Self {
        let timeout = timeout.max(Duration::from_millis(1));
        let now = Instant::now();
        Self {
            timeout,
            state: parking_lot::Mutex::new(RecoveryState {
                deadline: now + timeout,
                last_progress: now,
                cancelled: false,
                first_error: None,
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn deadline(&self) -> Instant {
        self.state.lock().deadline
    }

    pub(crate) fn cancelled(&self) -> bool {
        self.state.lock().cancelled
    }

    pub(crate) fn cancel_with(&self, error: &TcpError) {
        let mut state = self.state.lock();
        state.cancelled = true;
        if state.first_error.is_none() {
            state.first_error = Some(error.duplicate());
        }
    }

    pub(crate) fn progressed(&self) {
        let mut state = self.state.lock();
        if !state.cancelled {
            let now = Instant::now();
            state.deadline = now + self.timeout;
            state.last_progress = now;
        }
    }

    fn cancelled_failure_for(state: &RecoveryState) -> TcpError {
        if let Some(error) = &state.first_error {
            return error.duplicate();
        }
        TcpError::with_kind(
            io::ErrorKind::Interrupted,
            "owner replay cancelled after another stream failed",
        )
    }

    fn expired_failure_for(
        state: &RecoveryState,
        stage: RecoveryStage,
        partition: u32,
        generation: u64,
    ) -> TcpError {
        let idle_ms = state.last_progress.elapsed().as_millis();
        TcpError::with_kind(
            io::ErrorKind::TimedOut,
            expired_message(stage, partition, generation, idle_ms),
        )
    }

    /// The stored cancellation failure without an expiry stage.
    pub(crate) fn cancelled_failure(&self) -> TcpError {
        let state = self.state.lock();
        Self::cancelled_failure_for(&state)
    }

    /// Return the failure when the control is cancelled or its deadline has
    /// expired, naming the stage that was waiting.
    pub(crate) fn check(
        &self,
        stage: RecoveryStage,
        partition: u32,
        generation: u64,
    ) -> Option<TcpError> {
        let state = self.state.lock();
        if state.cancelled {
            return Some(Self::cancelled_failure_for(&state));
        }
        if Instant::now() >= state.deadline {
            return Some(Self::expired_failure_for(
                &state, stage, partition, generation,
            ));
        }
        None
    }
}

impl Client {
    /// Replay whole WAL groups. `next` is a WAL byte offset, not a receipt ordinal.
    /// Runs during bounded open/recovery, never on the shared read reactor. A
    /// failed page fail-stops the client.
    pub fn replay_live_wal_page(
        &mut self,
        authority_epoch: u64,
        source_epoch: u64,
        from: u64,
        limit: usize,
        require_end: u64,
    ) -> Result<RecoveryPage, TcpError> {
        let timeout = self
            .live_config
            .as_ref()
            .map_or(Duration::from_secs(30), |config| {
                Duration::from_millis(config.connect_timeout_ms)
            });
        let control = RecoveryControl::new(timeout);
        self.replay_live_wal_page_controlled(
            authority_epoch,
            source_epoch,
            from,
            limit,
            require_end,
            &control,
        )
    }

    pub(crate) fn replay_live_wal_page_controlled(
        &mut self,
        authority_epoch: u64,
        source_epoch: u64,
        from: u64,
        limit: usize,
        require_end: u64,
        control: &RecoveryControl,
    ) -> Result<RecoveryPage, TcpError> {
        if limit == 0 || limit > 1024 {
            return Err(TcpError::new("invalid recovery page limit"));
        }
        let page_limit = limit.min(self.page_limit).min(256);
        let partition = self.expected.partition;
        let mut page = ReplayAssembly::default();
        let mut at = ReplayCursor::at(from);
        // A reply that ends inside a group frame is followed by the next one of
        // the same frame: the caller gets whole frames. The cursor advances with
        // every reply.
        let result = loop {
            if let Some(error) =
                control.check(RecoveryStage::OwnerPageRequest, partition, source_epoch)
            {
                break Err(error);
            }
            if let Some(counters) = &self.live_counters {
                counters.record_metadata_request();
            }
            let _control = LiveReadTiming::start(&self.live_counters, LiveTimingStage::Control);
            let next = self
                .request(super::Request::ReplayLiveWal {
                    authority_epoch,
                    source_epoch,
                    from: at,
                    limit: page_limit,
                    require_end,
                })
                .and_then(|response| {
                    self.append_live_recovery_reply(
                        response,
                        &mut page,
                        authority_epoch,
                        source_epoch,
                        at,
                        page_limit,
                    )
                });
            match next {
                Ok(Some(next)) if next.is_split() => {
                    control.progressed();
                    at = next;
                }
                Ok(next) => {
                    break next
                        .map(|next| usize::try_from(next.offset))
                        .transpose()
                        .map_err(|_| TcpError::new("replay offset exceeds address space"))
                        .map(|next| RecoveryPage {
                            batches: std::mem::take(&mut page.batches),
                            next,
                        });
                }
                Err(error) => break Err(error),
            }
        };
        match &result {
            Ok(_) => control.progressed(),
            Err(error) => {
                control.cancel_with(error);
                self.broken = true;
                if let Some(counters) = &self.live_counters {
                    counters.record_error();
                }
            }
        }
        result
    }
}

#[cfg(test)]
#[path = "live_recovery_tests.rs"]
mod tests;
