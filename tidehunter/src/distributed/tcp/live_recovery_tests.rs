//! The replay deadline, and the lost-controller rule of the read path.

use super::{Client, RecoveryControl, RecoveryPage, RecoveryStage, TcpError, expired_message};
use crate::distributed::nvmeof::live_namespace::retryable_lost_read;
use std::io;
use std::time::{Duration, Instant};

impl RecoveryControl {
    pub(crate) fn deadline(&self) -> Instant {
        self.state.lock().deadline
    }
}

impl Client {
    /// [`Client::replay_live_wal_page_controlled`] with the connect timeout as
    /// its deadline.
    pub(crate) fn replay_live_wal_page(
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
}

#[test]
fn recovery_retries_a_lost_controller_but_never_a_live_read_verdict() {
    let short = io::Error::new(io::ErrorKind::UnexpectedEof, "short namespace read");
    assert!(
        !retryable_lost_read(&short, false),
        "a short read on a live controller is fatal: {short}"
    );
    assert!(
        retryable_lost_read(&short, true),
        "the same short read after the controller vanished is retryable: {short}"
    );
    let eio = io::Error::from_raw_os_error(libc::EIO);
    assert!(
        !retryable_lost_read(&eio, false),
        "an EIO on a live controller is a media verdict: {eio}"
    );
    assert!(
        retryable_lost_read(&eio, true),
        "an EIO on a verifiably lost controller is retryable: {eio}"
    );
    let owner_verdict = io::Error::new(io::ErrorKind::InvalidData, "receipt mismatch");
    assert!(
        !retryable_lost_read(&owner_verdict, true),
        "an owner verdict is never retried, even after a loss: {owner_verdict}"
    );
    let lost = crate::distributed::nvmeof::live_namespace::controller_lost_error();
    assert!(
        retryable_lost_read(&lost, true),
        "a typed controller loss with the sysfs verdict is retryable: {lost}"
    );
    // A retired member is the one failure a re-resolve repairs; it is never a
    // controller resume, so the lane must not spend its reconnect on it.
    let retired = io::Error::new(io::ErrorKind::NotFound, "member retired");
    assert!(
        !retryable_lost_read(&retired, true),
        "a retired member is never relabelled as a controller loss: {retired}"
    );
    // A deadline and a cancelled ring never retry through this predicate: the
    // deadline has its own bounded submission retry and a cancellation is not
    // retry-safe.
    let deadline = io::Error::new(io::ErrorKind::TimedOut, "live read I/O deadline expired");
    assert!(
        !retryable_lost_read(&deadline, true),
        "a deadline is never a controller resume: {deadline}"
    );
    // `EREMOTEIO` is a Linux target rejection; the rule it proves (an errno the
    // predicate never classifies stays fatal) holds on every target.
    #[cfg(target_os = "linux")]
    {
        let other = io::Error::from_raw_os_error(libc::EREMOTEIO);
        assert!(
            !retryable_lost_read(&other, true),
            "an unclassified errno stays fatal even after a loss: {other}"
        );
    }
}

#[test]
fn expired_deadline_names_stage_stream_and_idle_time() {
    assert_eq!(
        expired_message(RecoveryStage::LocalHandOff, 7, 3, 30012),
        "owner replay deadline expired: stage=local hand-off, stream=7/3, idle_ms=30012",
        "the expiry text must name the stage, stream and idle time"
    );
    let control = RecoveryControl::new(Duration::from_millis(1));
    std::thread::sleep(Duration::from_millis(5));
    let error = control
        .check(RecoveryStage::OwnerPageRequest, 2, 1)
        .expect("the deadline passed");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "an expired deadline keeps the timeout class: {error}"
    );
    let text = error.to_string();
    assert!(
        text.starts_with(
            "owner replay deadline expired: stage=owner page request, stream=2/1, idle_ms="
        ),
        "the expiry text must keep the stable prefix and name the waiting stage: {text}"
    );
}
