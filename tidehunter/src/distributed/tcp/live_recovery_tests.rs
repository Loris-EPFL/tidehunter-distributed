//! Frame checks of one live recovery page.

use super::{RecoveryControl, RecoveryStage, exact_frame_payload, expired_message, wave_done};
use crate::crc::CrcFrame;
use crate::distributed::nvmeof::live_namespace::retryable_lost_read;
use crate::distributed::tcp::TcpError;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[test]
fn recovery_rejects_corrupt_or_nonexact_inner_frames() {
    let frame = CrcFrame::new(&vec![1, 2, 3]);
    let bytes = frame.as_ref();
    assert_eq!(exact_frame_payload(bytes).unwrap(), &[1, 2, 3]);
    let mut corrupt = bytes.to_vec();
    corrupt[8] ^= 1;
    assert!(exact_frame_payload(&corrupt).is_err());
    assert!(exact_frame_payload(&bytes[..bytes.len() - 1]).is_err());
    let mut trailing = bytes.to_vec();
    trailing.push(0);
    assert!(exact_frame_payload(&trailing).is_err());
}

/// A short read or an `EIO`/`EBADF` on a controller the probe says is live is
/// a media or namespace verdict: it must stay fatal. The same class retries
/// only after the error path proved the controller is gone. This one predicate
/// is shared by the recovery page read and the live read lane, so a class the
/// lane must resume can never diverge from what recovery retries.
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
        expired_message(RecoveryStage::ArchiveWave, 7, 3, 30012),
        "owner replay deadline expired: stage=archive wave, stream=7/3, idle_ms=30012",
        "the expiry text must name the stage, stream and idle time"
    );
    let control = RecoveryControl::new(Duration::from_millis(1));
    std::thread::sleep(Duration::from_millis(5));
    let error = control.failure(RecoveryStage::OwnerPageRequest, 2, 1);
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

#[test]
fn wave_done_extends_expired_deadline_and_cancellation_returns_first_failure() {
    let control = Arc::new(RecoveryControl::new(Duration::from_millis(100)));
    {
        let mut state = control.state.lock();
        state.deadline = Instant::now() - Duration::from_millis(1);
    }
    let expired = control.deadline();
    let peer = Arc::clone(&control);
    let refreshed =
        wave_done(control.as_ref()).expect("a completed healthy wave extends the shared deadline");
    assert!(
        refreshed > expired,
        "wave completion must refresh an expired deadline: expired {expired:?}, refreshed {refreshed:?}"
    );
    assert_eq!(
        peer.deadline(),
        refreshed,
        "a peer's wave completion must be visible through the shared control"
    );

    let cancelled = RecoveryControl::new(Duration::from_secs(1));
    let first = TcpError::with_kind(
        io::ErrorKind::ConnectionAborted,
        "first producer lost its controller",
    );
    cancelled.cancel_with(&first);
    let before = cancelled.deadline();
    let error = wave_done(&cancelled).expect_err("a cancelled wave must fail");
    assert_eq!(
        error.kind(),
        io::ErrorKind::ConnectionAborted,
        "wave_done must return the stored primary failure: {error}"
    );
    assert_eq!(
        error.to_string(),
        "first producer lost its controller",
        "wave_done must preserve the first failure message"
    );
    assert_eq!(
        cancelled.deadline(),
        before,
        "a cancelled wave must not extend the shared deadline"
    );
}
