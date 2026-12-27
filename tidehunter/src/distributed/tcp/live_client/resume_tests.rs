//! W1 write-resume tests against a local-file leased owner.
//!
//! Every wait is on an observable signal: a reply the fixture queue delivers, a
//! CQE the test harvests, or a counter read after the operation returned. No
//! test sleeps or assumes elapsed time, and every temp tree is unique.

use super::super::leased_tests::{Fixture, owner_read};
use super::super::{Client, HeldWrite, LIFECYCLE_TIMEOUT, TcpError};
use super::LeasedSubmit;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::write_timeline::WriteTimeline;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::time::Instant;

/// Linux's `EREMOTEIO`. `libc` has no such constant on every target, and the
/// off-Linux type-check compiles this file, so the fixture names the value the
/// Linux device returns.
const EREMOTEIO: i32 = 121;

/// One leased write client of `fixture` with the resume enabled.
///
/// The I/O deadline is the resume's own budget, so it is set far above any real
/// wait here: these tests drive the resume logic and must not depend on how
/// long a debug build takes to schedule a thread.
fn resumed_writer(fixture: &Fixture) -> Client {
    let mut client = fixture.writer();
    client.leased_test_resume(true);
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 60_000;
    client
}

fn submit(client: &mut Client, fixture: &Fixture, sequence: u64) -> u64 {
    match client
        .submit_leased_group(
            1,
            vec![fixture.batch(sequence)],
            &WriteTimeline::default(),
            2,
            true,
            false,
        )
        .expect("leased submission")
    {
        LeasedSubmit::Submitted(id) => id,
        LeasedSubmit::Deferred(_) => panic!("frame {sequence} was deferred with spare capacity"),
    }
}

/// The bytes of the owner file at `path` in `[start, end)`, read through the
/// page cache.
fn file_bytes(path: &std::path::Path, start: u64, end: u64) -> Vec<u8> {
    let mut bytes = vec![0u8; usize::try_from(end - start).expect("bounded extent")];
    std::fs::File::open(path)
        .expect("owner WAL file")
        .read_exact_at(&mut bytes, start)
        .expect("owner WAL region");
    bytes
}

fn owned_bytes(client: &Client, start: u64, end: u64) -> Vec<u8> {
    let extent = client.live_leased.current.as_ref().expect("an open extent");
    file_bytes(&extent.lease.extent.segment.path, start, end)
}

/// Overwrite `bytes` at `offset` of the owner file at `path`.
fn write_file_bytes(path: &std::path::Path, offset: u64, bytes: &[u8]) {
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("owner WAL file")
        .write_all_at(bytes, offset)
        .expect("tear the owner WAL region");
}

/// Overwrite `bytes` at `offset` of the owner file, as a lost or torn write does.
fn write_bytes(client: &Client, offset: u64, bytes: &[u8]) {
    let path = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .segment
        .path
        .clone();
    write_file_bytes(&path, offset, bytes);
}

/// The bytes of `path` in the absolute extent range `[start, end)`. A file
/// holds whole extents, so the file offset is the absolute start modulo the
/// segment length.
fn extent_bytes(path: &std::path::Path, start: u64, end: u64, segment_bytes: u64) -> Vec<u8> {
    let begin = start % segment_bytes;
    file_bytes(path, begin, begin + (end - start))
}

fn counters(fixture: &Fixture) -> crate::distributed::nvmeof::live_metrics::LiveNvmeCounts {
    fixture.metrics.snapshot().counts
}

/// Frames release on their own completion, so pair each released receipt with
/// its batch by version: the sequences are `0..released.len()`, each once.
fn assert_released_read_back(
    fixture: &Fixture,
    released: &[(u64, crate::distributed::tcp::Receipts)],
) {
    let mut receipts: Vec<_> = released.iter().map(|(_, receipts)| receipts[0]).collect();
    receipts.sort_unstable_by_key(|receipt| receipt.appended().version().sequence);
    for (sequence, receipt) in (0u64..).zip(&receipts) {
        assert_eq!(
            receipt.appended().version().sequence,
            sequence,
            "each frame releases once"
        );
        assert_reads_back(fixture, &fixture.batch(sequence), receipt);
    }
}

fn assert_reads_back(
    fixture: &Fixture,
    batch: &crate::distributed::tcp::CompleteBatch,
    receipt: &crate::distributed::tcp::DurableBatch,
) {
    let reference = batch
        .record_reference(receipt.appended().address(), 0)
        .expect("record reference");
    assert_eq!(
        owner_read(fixture, &reference),
        batch.mutations(),
        "batch {} does not read back after the resume",
        batch.version().sequence
    );
}

/// A control-session reset with frames in flight resumes on the same
/// incarnation, rewrites nothing, and every acknowledged batch still reads
/// back.
#[test]
fn session_reset_mid_flight_resumes_without_a_rewrite() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    for sequence in 0..4 {
        submit(&mut client, &fixture, sequence);
    }
    assert_eq!(
        client.leased_test_slots_len(),
        4,
        "four frames are in flight before the reset"
    );
    // The owner process keeps running and its incarnation does not change.
    client.fail_connection_for_test();
    client
        .progress_session()
        .expect("the session break resumes instead of failing the writer");
    client
        .drain_leased_flights(&mut released, None)
        .expect("the queued frames still complete");
    assert_eq!(released.len(), 4, "every in-flight frame was released");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "exactly one resume attempt");
    assert_eq!(counts.resume_refused, 0, "the resume was not refused");
    assert_released_read_back(&fixture, &released);
}

/// A Session resume on a kept queue must not settle the zero-length skip
/// marker: its own CQE is still owed, and only a rewritten queue may settle a
/// flight whose CQE died with the detached queue.
#[test]
fn kept_queue_resume_leaves_the_skip_marker_owed_its_cqe() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    client.leased_test_open_queue();
    client.leased_test_timeout_write();
    let error = client
        .write_leased_skip()
        .expect_err("the timed-out skip marker fails with an unknown outcome");
    assert!(
        error.to_string().contains("unknown"),
        "the failure must name the unknown write: {error}"
    );
    assert!(
        counters(&fixture).resume_attempts >= 1,
        "the expired marker took a Session resume"
    );
    let slot = client
        .live_leased
        .slots
        .front()
        .expect("the skip slot remains in the kept queue");
    assert_eq!(slot.frame_len, 0, "the slot is the zero-length skip marker");
    assert!(
        !slot.completed,
        "a kept queue must wait for the skip marker's own CQE"
    );
    let mut failed = client
        .take_failed_live_writer()
        .expect("the failed writer is detached for drain");
    failed.drain_failed().unwrap();
}

/// The episode budget bounds every step, not only the reconnect: a spent
/// deadline refuses a probe, a declaration and a queue open, and a capped
/// exchange restores the session timeout it borrowed.
#[test]
fn resume_budget_bounds_every_step_and_is_restored() {
    use std::time::Duration;
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let session_timeout = client.timeout;
    let connect_timeout = client
        .live_config
        .as_ref()
        .expect("a configured writer")
        .connect_timeout_ms;
    let spent = Instant::now() - Duration::from_millis(1);
    // A spent deadline refuses before the wire, and restores what it touched.
    let error = client
        .remaining_resume(spent)
        .expect_err("a spent budget refuses the next step");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "a spent budget is a typed timeout"
    );
    assert_eq!(
        error.to_string(),
        "live write resume budget expired",
        "the refusal names the budget"
    );
    assert!(
        client
            .within_resume_budget(spent, |client| client.progress_session())
            .is_err(),
        "a spent budget never reaches an exchange"
    );
    assert_eq!(client.timeout, session_timeout, "the timeout is restored");
    let leased = client
        .live_leased
        .current
        .as_ref()
        .map(|extent| extent.lease.clone());
    assert!(
        leased.is_none(),
        "no extent exists before a lease, so the open guard is the only step"
    );
    // A live deadline caps the exchange and restores the session timeout.
    let budget = Instant::now() + Duration::from_millis(100);
    let capped = client
        .within_resume_budget(budget, |client| Ok(client.timeout))
        .expect("a live budget admits the step");
    assert!(
        capped <= Duration::from_millis(100),
        "the exchange borrows at most the remaining budget, saw {capped:?}"
    );
    assert_eq!(client.timeout, session_timeout, "the timeout is restored");
    let wide = Instant::now() + session_timeout.saturating_mul(2);
    let unchanged = client
        .within_resume_budget(wide, |client| Ok(client.timeout))
        .expect("a wide budget admits the step");
    assert_eq!(
        unchanged, session_timeout,
        "a budget wider than the session timeout changes nothing"
    );
    assert_eq!(
        client
            .live_config
            .as_ref()
            .expect("a configured writer")
            .connect_timeout_ms,
        connect_timeout,
        "no open ran, so the connect timeout is untouched"
    );
}

/// An episode whose deadline is already spent must not start a second attempt:
/// it could only fail in the connect pre-check before any I/O, and that
/// refusal would hide the first cause. The error keeps the first attempt's
/// message and says the retry was skipped. The spent deadline is passed
/// directly, so no wall-clock wait and no owner state are involved.
#[test]
fn spent_budget_skips_the_retry_and_keeps_the_first_cause() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let spent = Instant::now() - std::time::Duration::from_millis(1);
    let error = client
        .resume_episode(super::resume::BreakKind::Session, spent)
        .expect_err("a spent episode budget must refuse the resume");
    let text = error.to_string();
    assert!(
        text.starts_with("attempt 1: "),
        "the refusal must name the first attempt: {text}"
    );
    assert!(
        text.contains("attempt 2 skipped: budget spent"),
        "the refusal must name the skipped retry: {text}"
    );
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_attempts, 1,
        "a retry that cannot pay for its setup is not started: {text}"
    );
    assert_eq!(
        client.leased_test_attempt_steps(),
        [0],
        "the first attempt failed in its session setup"
    );
}

/// A reconnect that gets no answer uses its share of the budget, not all of it:
/// the retry reaches the owner on a new connection and heals the episode.
#[test]
fn an_unanswered_reconnect_leaves_the_retry_its_share_of_the_budget() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    // A budget of four seconds: the unanswered connect may take two.
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 2_000;
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes");
    let owner: std::net::SocketAddr = fixture.endpoint.parse().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    client.route.endpoint = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        let (_unanswered, _) = listener.accept().unwrap();
        let (client, _) = listener.accept().unwrap();
        let server = std::net::TcpStream::connect(owner).unwrap();
        let (mut from, mut to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
        std::thread::spawn(move || std::io::copy(&mut from, &mut to));
        let (mut from, mut to) = (server, client);
        let _ = std::io::copy(&mut from, &mut to);
    });
    client.fail_connection_for_test();
    client
        .progress_session()
        .expect("the retry heals the resume");
    assert_eq!(counters(&fixture).resume_attempts, 2);
}

/// A first attempt that fails fast leaves the budget intact, so the episode
/// retries once and heals. The first attempt loses its session at the
/// declaration.
#[test]
fn a_fast_first_attempt_with_budget_left_retries_once() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes");
    client.leased_test_fail_declare_once();
    client.fail_connection_for_test();
    client
        .progress_session()
        .expect("the retry heals the resume");
    submit(&mut client, &fixture, 1);
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts both frames");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 2, "the retry started and ran");
    assert_eq!(counts.resume_refused, 0, "the retry was not refused");
    assert_eq!(
        client.leased_test_attempt_steps(),
        [4, 6],
        "the first attempt stops at its declaration, the retry completes"
    );
    assert!(
        !client.live_write_failed,
        "a healed resume never poisons the writer"
    );
    assert_eq!(released.len(), 2, "every frame was released once");
    assert_released_read_back(&fixture, &released);
}

/// When both attempts run and fail differently, the record names each cause
/// instead of keeping only the last. The lapse lands after the first attempt's
/// data step, so it fails at its declaration and the retry at its probe.
#[test]
fn a_second_attempt_error_is_joined_to_the_first() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes");
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    client.set_lease_validity(Arc::clone(&validity));
    client.leased_test_lapse_lease_after_step(4, validity);
    client.fail_connection_for_test();
    let error = client
        .progress_session()
        .expect_err("the declaration must fail after the lapse");
    let text = error.to_string();
    assert!(
        text.starts_with("original break:")
            && text.contains("attempt 1: ")
            && text.contains("; attempt 2: "),
        "the record must name the break and both attempt causes: {text}"
    );
    assert!(
        text.contains("coordinator lease lapsed on owner partition 2"),
        "the record must keep the retry's cause: {text}"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 2, "both attempts ran");
    assert_eq!(counts.resume_refused, 1, "the episode is one refusal");
}

/// A resume that fails after a transient break names the break in the first
/// failure text: the record keeps the break's class, request, owner, error
/// and wall clock, followed by the resume's own error. Without the record the
/// first causal failure would name only the resume.
#[test]
fn a_failed_resume_after_a_transient_break_names_the_original_break() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first frame");
    // The lease lapses once the episode finished its first step, so the
    // resume must fail at its probe step.
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    client.set_lease_validity(Arc::clone(&validity));
    client.leased_test_lapse_lease_after_step(1, validity);
    // The transient break: binding the queue for the next frame fails, with
    // every earlier write completed, so the resume runs.
    client.live_writer = None;
    client.leased_test_fail_next_queue_open();
    let error = match client.submit_leased_group(
        1,
        vec![fixture.batch(1)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    ) {
        Err(error) => error,
        Ok(_) => panic!("the resume must fail after the lapse"),
    };
    let text = error.to_string();
    assert!(
        text.contains("original break:"),
        "the first failure must name the original break: {text}"
    );
    assert!(
        text.contains("kind=Data") && text.contains("request=bind_queue"),
        "the record must name the break class and the interrupted request: {text}"
    );
    assert!(
        text.contains("owner=") && text.contains("epoch-ms"),
        "the record must carry the owner and the break's wall clock: {text}"
    );
    assert!(
        text.contains("resume:") && text.contains("coordinator lease lapsed"),
        "the record must keep the resume's own error: {text}"
    );
}

/// A different owner incarnation proves the in-memory adoption prefix is gone,
/// so the resume refuses and the database fail-stops.
#[test]
fn new_incarnation_is_refused() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    // The owner restarted: a new incarnation, so its adoption state is gone.
    client
        .connected_status
        .as_mut()
        .expect("a connected status")
        .incarnation[0] ^= 0xff;
    client.fail_connection_for_test();
    let error = client
        .progress_session()
        .expect_err("a restarted owner cannot be resumed");
    assert!(
        error.to_string().contains("restarted; reopen required"),
        "unexpected refusal: {error}"
    );
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "a refused identity gate is not retried"
    );
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_attempts, 1,
        "the identity gate stops at one attempt"
    );
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
}

/// A lapsed coordinator lease withdraws the right to write, so the resume
/// refuses with the Phase 2 lapse message and rewrites nothing.
#[test]
fn lapsed_lease_is_refused() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    client.set_lease_validity(Arc::new(
        crate::distributed::remote_db::coordinator_lease::LeaseValidity::expired_for_test(),
    ));
    client.fail_connection_for_test();
    let error = client
        .progress_session()
        .expect_err("a lapsed lease refuses the resume");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::ConnectionAborted,
        "the lapse keeps the Phase 2 error shape"
    );
    let text = error.to_string();
    assert!(
        text.contains("coordinator lease lapsed on owner partition 2"),
        "the lapse names the partition: {text}"
    );
    assert!(
        text.starts_with("original break:") && text.contains("request=progress_session"),
        "the refusal names the break that triggered the resume: {text}"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
}

/// The submission-time lease gate refuses before any frame is encoded, so no
/// resume episode is spent on a lease that is already withdrawn.
#[test]
fn lapsed_lease_refuses_before_a_resume_episode() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    client.set_lease_validity(Arc::new(
        crate::distributed::remote_db::coordinator_lease::LeaseValidity::expired_for_test(),
    ));
    let result = client.submit_leased_group(
        1,
        vec![fixture.batch(0)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    );
    let error: TcpError = match result {
        Err(error) => error,
        Ok(_) => panic!("a lapsed lease refuses the frame before it is encoded"),
    };
    assert_eq!(
        error.to_string(),
        "coordinator lease lapsed on owner partition 2",
        "the submission gate names the lapse"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 0, "no resume episode ran");
}

fn controller_pool() -> (
    tempdir::TempDir,
    Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>,
) {
    use crate::distributed::nvmeof::live_connect::{LiveConnectionRegistry, RegistryMode};
    let directory = tempdir::TempDir::new("w1-controller-loss").expect("a private pool directory");
    let registry =
        LiveConnectionRegistry::open(&directory.path().join("registry"), RegistryMode::Retire)
            .expect("a fresh connection registry");
    let pool = crate::distributed::nvmeof::live_pool::LiveControllerPool::new(registry, 2, 1)
        .expect("a controller pool");
    (directory, Arc::new(pool))
}

/// A submission that reports `EIO` after the pinned controller has been deleted
/// is a data break, not a media verdict. With writes outstanding the data break
/// fail-stops and asks for a reopen.
#[test]
fn eio_from_a_deleting_controller_is_a_data_break() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    // The dead namespace gendisk answers `EIO` before any SQE, and the pinned
    // controller is not live: a stopped controller, not a media verdict.
    client.leased_test_controller_lost(true);
    client.leased_test_fail_submit(libc::EIO);
    let error = match client.submit_leased_group(
        1,
        vec![fixture.batch(1)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    ) {
        Err(error) => error,
        Ok(_) => panic!("a data break with an outstanding write fail-stops"),
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "the data break fail-stops: {error}"
    );
    assert!(
        error.to_string().contains("kind=Data") && error.to_string().contains("reopen required"),
        "the refusal names the data break: {error}"
    );
    assert!(client.live_write_failed, "the writer fail-stops");
    assert_eq!(
        counters(&fixture).resume_refused,
        1,
        "the refusal is counted"
    );
}

/// The same `EIO`, but the pinned controller is still live: it is the device's
/// media verdict, so the writer fail-stops and nothing is retried.
#[test]
fn eio_with_a_live_controller_fail_stops() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    client.leased_test_controller_lost(false);
    client.leased_test_fail_write(-libc::EIO);
    submit(&mut client, &fixture, 1);
    let error = client
        .drain_leased_flights(&mut released, None)
        .expect_err("a live controller's EIO is a media verdict");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::Other,
        "a media EIO is not a transient break: {error}"
    );
    assert!(
        error.to_string().contains("errno 5"),
        "the refusal names the device errno: {error}"
    );
    assert!(client.live_write_failed, "the writer fail-stops");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 0, "no resume episode ran");
}

/// `EREMOTEIO` is a typed target or media rejection. It stays fatal even when
/// the pinned controller is verifiably gone, because the ambiguous class is
/// exactly `EIO`/`EBADF`/`ENOSPC`.
#[test]
fn eremoteio_fail_stops_even_when_the_controller_is_gone() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    client.leased_test_controller_lost(true);
    client.leased_test_fail_write(-EREMOTEIO);
    submit(&mut client, &fixture, 1);
    let error = client
        .drain_leased_flights(&mut released, None)
        .expect_err("a target rejection is never retried");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::Other,
        "EREMOTEIO is not a transient break: {error}"
    );
    assert!(
        error.to_string().contains("errno 121"),
        "the refusal names the target errno: {error}"
    );
    assert!(client.live_write_failed, "the writer fail-stops");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 0, "no resume episode ran");
}

/// A leased write that fails `-ENOSPC` while the kernel tears its namespace
/// down is the write-side form of the short namespace read: the capacity
/// reaches zero before sysfs reflects the deletion. With the probe's verdict it
/// is a data break, not a full filesystem, and it asks for a reopen.
#[test]
fn enospc_from_a_deleting_controller_is_a_data_break() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    // The namespace capacity is already zero, and the pinned controller is not
    // live: a stopped controller, not a full filesystem.
    client.leased_test_controller_lost(true);
    client.leased_test_fail_write(-libc::ENOSPC);
    submit(&mut client, &fixture, 1);
    let error = client
        .drain_leased_flights(&mut released, None)
        .expect_err("a data break with an outstanding write fail-stops");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "the data break fail-stops: {error}"
    );
    assert!(
        error.to_string().contains("kind=Data") && error.to_string().contains("reopen required"),
        "the refusal names the data break: {error}"
    );
    assert!(client.live_write_failed, "the writer fail-stops");
    assert_eq!(released.len(), 1, "only the completed frame was released");
}

/// The same `-ENOSPC` with a live controller is the filesystem's verdict: the
/// writer fail-stops and nothing is retried.
#[test]
fn enospc_with_a_live_controller_fail_stops() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    client.leased_test_controller_lost(false);
    client.leased_test_fail_write(-libc::ENOSPC);
    submit(&mut client, &fixture, 1);
    let error = client
        .drain_leased_flights(&mut released, None)
        .expect_err("a live controller's ENOSPC is a filesystem verdict");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::Other,
        "a filesystem ENOSPC is not a transient break: {error}"
    );
    assert!(
        error.to_string().contains("errno 28"),
        "the refusal names the filesystem errno: {error}"
    );
    assert!(client.live_write_failed, "the writer fail-stops");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 0, "no resume episode ran");
}

/// An open break evicts the lost controller before it reopens: the pool caches
/// a fresh lease, so the next write cannot land on the namespace of the
/// controller the kernel already stopped.
#[test]
fn an_open_break_evicts_the_cached_controller_before_the_reopen() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let (_pool_directory, pool) = controller_pool();
    client.set_live_pool(pool.clone());
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    let nqn = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .binding
        .nqn
        .clone();
    let cached = pool
        .cached_lease(&nqn)
        .expect("the first queue cached its controller");
    // A local-file lease has no kernel controller to probe: the test reports
    // the deletion the kernel would report.
    cached.force_controller_lost(true);
    client.live_writer = None;
    client.leased_test_fail_next_queue_open();
    submit(&mut client, &fixture, 1);
    let reopened = pool
        .cached_lease(&nqn)
        .expect("the resume cached the controller it reconnected");
    assert!(
        !Arc::ptr_eq(&cached, &reopened),
        "the resume must evict the lost controller before it reopens"
    );
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts both frames");
    assert_eq!(released.len(), 2, "every frame was released once");
    assert_released_read_back(&fixture, &released);
}

/// A lease that lapses while an open-break resume runs still fails the
/// database, even after the dead controller was evicted: the right to write is
/// checked before the declaration.
#[test]
fn open_break_resume_fails_stop_when_the_lease_lapses_mid_episode() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let (_pool_directory, pool) = controller_pool();
    client.set_live_pool(pool.clone());
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    let nqn = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .binding
        .nqn
        .clone();
    pool.cached_lease(&nqn)
        .expect("the first queue cached its controller")
        .force_controller_lost(true);
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    client.set_lease_validity(Arc::clone(&validity));
    // The lapse lands after the probe, at the boundary before the data step.
    client.leased_test_lapse_lease_after_step(3, validity);
    client.live_writer = None;
    client.leased_test_fail_next_queue_open();
    let error = match client.submit_leased_group(
        1,
        vec![fixture.batch(1)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    ) {
        Err(error) => error,
        Ok(_) => panic!("a lapsed lease refuses the resume"),
    };
    assert!(
        error
            .to_string()
            .contains("coordinator lease lapsed on owner partition 2"),
        "the refusal names the lapse: {error}"
    );
    assert!(client.live_write_failed, "the writer fail-stops");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 2, "one attempt and its retry");
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
    assert_eq!(
        client.leased_test_attempt_steps(),
        [4, 2],
        "the first attempt stops at its declaration and the retry at its probe"
    );
    assert!(
        pool.cached_lease(&nqn).is_none(),
        "the lost controller was evicted, and the refused resume cached nothing"
    );
}

/// A deadline that expires after a probe completed no frame is not probed a
/// second time: it is a data break, and with the frame still outstanding the
/// database fail-stops (design 7.3).
#[test]
fn timeout_probe_escalates_to_a_fail_stop_when_the_queue_stalls() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    // Both expiries this test reports are deadlines it sets: the flight's own
    // below, and the probe's retimed window here. The window is therefore
    // empty, so the escalation is observed on the next pass rather than by
    // waiting it out, and the resume keeps the suite's wide hang guard instead
    // of a short budget a parallel debug run can outrun.
    client.leased_test_set_retime_window(std::time::Duration::ZERO);
    // The frame reaches the device, and its CQE is reaped but never delivered:
    // the queue stalls with a frame outstanding and nothing to harvest.
    let _hold = client.leased_test_hold(HeldWrite::Frame(0));
    submit(&mut client, &fixture, 0);
    let retire_by = Instant::now() + PROGRESS_CAP;
    while client.leased_test_reaped_writes() == 0 {
        assert!(
            Instant::now() < retire_by,
            "the withheld write did not reach the completion queue"
        );
        let writer = client.live_writer.as_mut().expect("a bound queue");
        let mut completions = Vec::new();
        writer
            .io
            .progress_into(&mut completions)
            .expect("the queue reaps the write");
    }
    assert_eq!(
        client.leased_test_slots_len(),
        1,
        "the withheld completion leaves the flight outstanding"
    );
    // Expire the flight outright: the first pass probes, and the probe's
    // retimed window is already spent, which is the escalation.
    client
        .live_leased
        .slots
        .front_mut()
        .expect("one outstanding flight")
        .deadline = Instant::now();
    let mut released = Vec::new();
    let error = client
        .drain_leased_flights(&mut released, None)
        .expect_err("a stalled queue with a write outstanding fail-stops");
    assert!(
        error.to_string().contains("reopen required"),
        "the escalation is a refused data break: {error}"
    );
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_attempts, 1,
        "one timeout probe; the escalation refuses without a second one"
    );
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
    assert!(released.is_empty(), "the stalled frame is not confirmed");
}

/// An owner that refuses adoption because its own scan hit a torn frame is
/// terminal for this epoch: the resume refuses once and never retries.
#[test]
fn poisoned_owner_is_refused_without_retry() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    for sequence in 0..2 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first two frames complete");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first prefix");
    for sequence in 2..4 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the two later frames complete");
    let (_, cursor, _, adopted_end) = client.leased_test_extent_ends().expect("an open extent");
    // The explicit adoption below scans this window; tear its second frame so
    // the owner's own scan stops on an invalid frame and it poisons itself.
    // Both frames have the same length.
    let frame = (cursor - adopted_end) / 2;
    write_bytes(
        &client,
        adopted_end + frame,
        &vec![0u8; usize::try_from(frame).expect("bounded frame")],
    );
    let token = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .token;
    let poisoned = client
        .adopt_live_extent(1, token, cursor, false)
        .expect_err("a torn frame in an explicit adoption poisons the owner");
    assert!(
        poisoned.to_string().contains("incomplete live frame"),
        "the owner reported the invalid frame, not a transport error: {poisoned}"
    );
    // The session breaks next; the rebuilt session's handshake sees the owner
    // is no longer recovery-clean and the resume refuses without a retry.
    client.fail_connection_for_test();
    let error = client
        .progress_session()
        .expect_err("a poisoned owner cannot be resumed");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied,
        "the recovery-clean gate is terminal: {error}"
    );
    assert!(
        error.to_string().contains("reopen required"),
        "the refusal names the repair: {error}"
    );
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_attempts, 1,
        "the recovery-clean gate stops at one attempt"
    );
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
}

/// A link that flaps without carrying a frame cannot live forever: three
/// resumes with no adopted frame between are the budget, and the fourth
/// refuses and fail-stops.
#[test]
fn second_break_exhausts_the_budget() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    for expected in 1..=2 {
        client.fail_connection_for_test();
        client
            .progress_session()
            .expect("the break resumes while the budget lasts");
        assert_eq!(
            counters(&fixture).resume_attempts,
            expected,
            "each break is one episode"
        );
    }
    client.fail_connection_for_test();
    client
        .progress_session()
        .expect("the third consecutive resume is still inside the budget");
    assert_eq!(
        counters(&fixture).resume_attempts,
        3,
        "three resumes without an adopted frame"
    );
    client.fail_connection_for_test();
    let error = client
        .progress_session()
        .expect_err("the fourth consecutive resume is refused");
    assert!(
        error.to_string().contains("3 consecutive resumes"),
        "the refusal names the budget: {error}"
    );
    assert_eq!(
        counters(&fixture).resume_attempts,
        3,
        "a refused resume is not an attempt"
    );
    assert_eq!(
        counters(&fixture).resume_refused,
        1,
        "the refusal is counted"
    );
}

/// A shutdown close that loses its control session while it still holds the
/// writer resumes like any other session break. Admission is already closed, so
/// the close itself is the only work left, and it adopts the whole prefix.
#[test]
fn close_resumes_a_session_break_while_it_holds_the_writer() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes before the break");
    let (_, cursor, written_end, _) = client.leased_test_extent_ends().expect("an open extent");
    assert_eq!(
        written_end, cursor,
        "the one frame is written at the extent cursor"
    );
    assert!(
        client.live_writer.is_some(),
        "the close still owns the write queue when it starts"
    );
    client.fail_connection_for_test();
    client
        .close_live_writer(&mut released, None)
        .expect("the close resumes its control session and finishes");
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_attempts, 1,
        "the close ran exactly one resume episode"
    );
    assert_eq!(counts.resume_refused, 0, "the close was not refused");
    assert!(
        client.live_writer.is_none(),
        "the finished drain released the write queue"
    );
    assert_eq!(released.len(), 1, "the one frame was released once");
    assert_reads_back(&fixture, &fixture.batch(0), &released[0].1[0]);
}

/// A close whose resume runs into a lapsed lease reports the lapse, the real
/// cause, instead of the closing state. The lease lapses between two resume
/// steps, after the episode was admitted while the writer was still held.
#[test]
fn close_resume_with_a_lapsed_lease_reports_the_lapse() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes before the break");
    let validity =
        Arc::new(crate::distributed::remote_db::coordinator_lease::LeaseValidity::fresh_for_test());
    client.set_lease_validity(Arc::clone(&validity));
    client.leased_test_lapse_lease_after_step(1, validity);
    client.fail_connection_for_test();
    let error = client
        .close_live_writer(&mut released, None)
        .expect_err("a lapsed lease refuses the close's resume");
    assert!(
        error
            .to_string()
            .contains("coordinator lease lapsed on owner partition 2"),
        "the close must report the lapse, not the closing state: {error}"
    );
    assert!(
        !error
            .to_string()
            .contains("live write resume is not available"),
        "the closing refusal must not hide the lapsed lease: {error}"
    );
    assert_eq!(
        counters(&fixture).resume_refused,
        1,
        "the lapsed resume is recorded as the one refusal"
    );
}

/// The owner applied the final close of the current extent and the reply died
/// with the session. A plain probe cannot reconcile that: the owner answers a
/// closed extent only with its stored summary, so the resume re-issues the
/// recorded declaration and retires the extent it names.
#[test]
fn final_close_with_a_lost_reply_is_reconciled() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes before the close");
    // The production order harvests the prelease before the close request, so
    // the owner promotes this grant when it applies the close.
    client
        .wait_leased_adoption()
        .expect("the preleased successor is harvested");
    assert!(
        client.live_leased.next.is_some(),
        "the successor is harvested before the close"
    );
    let (epoch, token, cursor, path, segment_bytes) = {
        let extent = client.live_leased.current.as_ref().expect("an open extent");
        (
            extent.lease.extent.segment.epoch,
            extent.lease.extent.token,
            extent.cursor(),
            extent.lease.extent.segment.path.clone(),
            extent.lease.extent.segment.bytes,
        )
    };
    client.write_leased_skip().expect("the close's tail marker");
    let closed = client
        .adopt_live_extent(epoch, token, cursor, true)
        .expect("the owner closes the whole written prefix");
    assert!(
        closed.adoption.closed,
        "the owner reports the extent closed"
    );
    let closed_marker = file_bytes(
        &path,
        cursor % segment_bytes,
        (cursor + 4096) % segment_bytes,
    );
    // The client never saw that reply: it still holds the extent and records
    // the declaration whose answer was lost.
    assert!(
        client.live_leased.current.is_some(),
        "the lost reply left the extent installed"
    );
    client.leased_test_mark_close_in_flight(epoch, token, cursor);
    client.fail_connection_for_test();
    client
        .close_live_writer(&mut released, None)
        .expect("the close reconciles the lost reply and finishes");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume re-issued the close");
    assert_eq!(counts.resume_refused, 0, "the close was not refused");
    assert!(
        client.live_leased.current.is_none(),
        "the closed current extent is retired"
    );
    assert!(
        client.live_leased.next.is_none(),
        "the successor the owner promoted is closed, not abandoned"
    );
    assert!(
        !client.live_write_failed,
        "the reconciled close leaves the writer clean"
    );
    assert_eq!(
        file_bytes(
            &path,
            cursor % segment_bytes,
            (cursor + 4096) % segment_bytes
        ),
        closed_marker,
        "the replayed close writes the same bytes and nothing else"
    );
    assert_eq!(released.len(), 1, "the one frame was released once");
    assert_reads_back(&fixture, &fixture.batch(0), &released[0].1[0]);
}

/// A closed reply for an extent this coordinator never closed stays a hard
/// mismatch. The reconciliation must retire only the declaration it sent, never
/// a foreign close.
#[test]
fn closed_current_this_coordinator_did_not_close_stays_a_mismatch() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes before the close");
    // Harvest the asynchronous prelease so the control slot is free for the
    // direct close below.
    client
        .wait_leased_adoption()
        .expect("the preleased successor is harvested");
    let (epoch, token, cursor) = {
        let extent = client.live_leased.current.as_ref().expect("an open extent");
        (
            extent.lease.extent.segment.epoch,
            extent.lease.extent.token,
            extent.cursor(),
        )
    };
    client.write_leased_skip().expect("the close's tail marker");
    let closed = client
        .adopt_live_extent(epoch, token, cursor, true)
        .expect("a foreign session closes the extent");
    assert!(
        closed.adoption.closed,
        "the owner reports the extent closed"
    );
    // No pending close is recorded: this client never sent that declaration.
    client.fail_connection_for_test();
    let error = client
        .resume_after_break(super::resume::BreakKind::Session)
        .expect_err("a foreign closed extent is not retired");
    assert!(
        error
            .to_string()
            .contains("leased adoption identity or frontier mismatch"),
        "the closed current extent stays a hard mismatch: {error}"
    );
    assert!(
        client.live_leased.current.is_some(),
        "the mismatch must not retire the extent"
    );
    assert_eq!(
        counters(&fixture).resume_refused,
        1,
        "the mismatch is recorded as the refusal"
    );
}

/// The final close of the current extent meets a close the owner is still
/// executing: the re-issued declaration is refused as retry-later, the resume
/// backs off and re-issues, and the finished close returns its summary. The
/// resume session is rebuilt before the pause, so its status handshake is not
/// held behind the owner's close.
#[test]
fn current_close_in_progress_is_reissued_then_reconciled() {
    use crate::distributed::storage::LivePausePoint;
    use crate::distributed::test_bounds::PROGRESS_CAP;
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes before the close");
    let (epoch, token, cursor, path, segment_bytes) = {
        let extent = client.live_leased.current.as_ref().expect("an open extent");
        (
            extent.lease.extent.segment.epoch,
            extent.lease.extent.token,
            extent.cursor(),
            extent.lease.extent.segment.path.clone(),
            extent.lease.extent.segment.bytes,
        )
    };
    client.write_leased_skip().expect("the close's tail marker");
    let marker = file_bytes(
        &path,
        cursor % segment_bytes,
        (cursor + 4096) % segment_bytes,
    );
    let log = fixture.node.log_for_test(1);
    let (owner_entered, owner_release) = log.pause_live(LivePausePoint::CloseSuffix);
    // A session that must exist before the close starts: a new session's
    // status handshake is an exclusive control and waits for the close's
    // stream work to finish.
    let mut closer = fixture.client();
    // Pause the resume after it rebuilt its session, so the owner close can
    // start and still be executing when the probe re-issues the declaration.
    let (at_probe, probe_seen) = std::sync::mpsc::sync_channel(1);
    let (release_probe, at_probe_release) = std::sync::mpsc::sync_channel(1);
    client.leased_test_pause_before_resume_probe(at_probe, at_probe_release);
    let (notified, notifies) = std::sync::mpsc::sync_channel(4);
    client.leased_test_notify_close_in_progress(notified);
    client.leased_test_mark_close_in_flight(epoch, token, cursor);
    client.fail_connection_for_test();
    let drained = std::thread::scope(|scope| {
        let helper = scope.spawn(move || {
            probe_seen
                .recv_timeout(PROGRESS_CAP)
                .expect("the resume reached its probe");
            let owner_close =
                scope.spawn(move || closer.adopt_live_extent(epoch, token, cursor, true));
            owner_entered
                .recv_timeout(PROGRESS_CAP)
                .expect("the owner is closing the extent");
            release_probe.send(()).expect("the probe is waiting");
            let met = notifies
                .recv_timeout(PROGRESS_CAP)
                .and_then(|()| notifies.recv_timeout(PROGRESS_CAP))
                .is_ok();
            owner_release.send(()).expect("the paused close is live");
            (owner_close.join().expect("the owner close panicked"), met)
        });
        let drained = client.close_live_writer(&mut released, None);
        let (closed, met) = helper.join().expect("the helper thread panicked");
        assert!(
            met,
            "the resume re-issued the close while the owner was closing: reprobes={}",
            client.leased_test_close_reprobes()
        );
        assert!(
            closed.expect("the held close is answered").adoption.closed,
            "the owner finished the close"
        );
        drained
    });
    drained.expect("the close reconciles the in-progress close and finishes");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume reconciled the close");
    assert_eq!(counts.resume_refused, 0, "the close was not refused");
    assert!(
        client.leased_test_close_reprobes() >= 2,
        "the resume re-issued the close while the owner executed it"
    );
    assert!(
        client.live_leased.current.is_none(),
        "the closed current extent is retired"
    );
    assert!(
        !client.live_write_failed,
        "the reconciled close leaves the writer clean"
    );
    assert_eq!(
        file_bytes(
            &path,
            cursor % segment_bytes,
            (cursor + 4096) % segment_bytes
        ),
        marker,
        "the in-progress close and its replay change no bytes"
    );
    assert_eq!(released.len(), 1, "the one frame was released once");
    assert_reads_back(&fixture, &fixture.batch(0), &released[0].1[0]);
}

/// A resumed shutdown close must close the harvested successor too: the owner
/// promotes the prelease when it applies the close of the current extent, so
/// leaving it installed would abandon an open extent.
#[test]
fn resumed_shutdown_close_closes_the_harvested_successor() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes before the close");
    // Production order: the prelease is harvested before the close request.
    client
        .wait_leased_adoption()
        .expect("the preleased successor is harvested");
    assert!(
        client.live_leased.next.is_some(),
        "the successor is harvested before the close"
    );
    client.fail_connection_for_test();
    client
        .close_live_writer(&mut released, None)
        .expect("the close resumes and finishes");
    assert!(
        client.live_leased.current.is_none() && client.live_leased.next.is_none(),
        "the close retires the current extent and its successor"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume reconciled the close");
    assert_eq!(counts.resume_refused, 0, "the close was not refused");
    // No open extent is left at the owner: a fresh lease is granted.
    let mut probe = fixture.client();
    probe
        .lease_live_extent(1)
        .expect("the owner has no open extent after the close");
}

/// The control close takes the same path. After it, the worker's next append
/// must lease a new extent instead of failing with 'live extent already open'.
#[test]
fn resumed_control_close_closes_the_harvested_successor_and_admits() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes before the close");
    client
        .wait_leased_adoption()
        .expect("the preleased successor is harvested");
    assert!(
        client.live_leased.next.is_some(),
        "the successor is harvested before the close"
    );
    client.fail_connection_for_test();
    client
        .close_leased_extent_for_control(&mut released, None)
        .expect("the control close resumes and finishes");
    assert!(
        client.live_leased.current.is_none() && client.live_leased.next.is_none(),
        "the control close retires the current extent and its successor"
    );
    // The owner has no open extent, so the worker's next append can lease one.
    submit(&mut client, &fixture, 1);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the append after the control close completes");
    assert!(
        !client.live_write_failed,
        "the control close leaves the writer usable"
    );
}

/// A close that loses the prelease request re-issues it: the owner answers a
/// repeated prelease from the reservation it already made, so the successor is
/// recovered and closed instead of abandoned.
#[test]
fn closing_resume_reharvests_a_dropped_prelease() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes before the close");
    assert!(
        client.live_leased.next.is_none(),
        "the successor is not harvested yet"
    );
    assert!(
        client
            .live_leased
            .pending
            .is_some_and(|pending| pending.target == super::PendingTarget::Prelease),
        "the prelease request is still in flight at the break"
    );
    client.fail_connection_for_test();
    client
        .close_live_writer(&mut released, None)
        .expect("the close re-harvests the successor and finishes");
    assert!(
        client.live_leased.current.is_none() && client.live_leased.next.is_none(),
        "the recovered successor is closed with the current extent"
    );
    assert_eq!(
        counters(&fixture).resume_refused,
        0,
        "the close was not refused"
    );
    // No open extent is left at the owner.
    let mut probe = fixture.client();
    probe
        .lease_live_extent(1)
        .expect("the owner has no open extent after the close");
}

/// Once the close drained the writer there is nothing left to resume. The
/// refusal names the closing state, the absent writer and the break that asked.
#[test]
fn resume_after_a_finished_close_is_refused() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes before the close");
    client
        .close_live_writer(&mut released, None)
        .expect("the close finishes without a break");
    assert!(
        client.live_writer.is_none(),
        "the drained close released the write queue"
    );
    let error = client
        .resume_after_break(super::resume::BreakKind::Session)
        .expect_err("a finished close has nothing to resume");
    let message = error.to_string();
    assert!(
        message.contains("closing true"),
        "the refusal names the closing state: {message}"
    );
    assert!(
        message.contains("writer false"),
        "the refusal names the absent writer: {message}"
    );
    assert!(
        message.contains("break Session"),
        "the refusal names the break that asked: {message}"
    );
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_attempts, 0,
        "a refused resume is not an attempt"
    );
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
}

/// A reaper that cannot take the detached queue is a capacity condition, not a
/// break: the resume fails once, the queue waits for the shutdown drain, and no
/// later detach can replace it.
#[test]
fn reaper_full_is_refused_without_a_retry() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    // A rendezvous channel never accepts a send without a waiting receiver, so
    // every `try_send` reports a full reaper.
    let (sender, _receiver) = std::sync::mpsc::sync_channel(0);
    client.set_resume_writes(true, Some(sender));
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the frame");
    // An open break with nothing outstanding reaches the data step, which
    // retires the bound queue.
    let error = client
        .resume_after_open_break()
        .expect_err("a full reaper fails the resume");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::Other,
        "reaper saturation is not a transient break: {error}"
    );
    assert!(
        error.to_string().contains("reaper cannot retire"),
        "the refusal names the reaper: {error}"
    );
    assert_eq!(
        counters(&fixture).resume_attempts,
        1,
        "a full reaper is not retried"
    );
    // A second data break must not replace the parked queue.
    client
        .resume_after_break(super::resume::BreakKind::Data)
        .expect_err("a parked queue refuses another detach");
    assert!(
        client.live_leased.undrained.is_some(),
        "the first detached queue is still parked"
    );
    let mut parked = client
        .take_failed_live_writer()
        .expect("the parked queue is handed to the shutdown drain");
    assert!(
        client.live_leased.undrained.is_none(),
        "taking the parked queue clears the slot"
    );
    parked
        .drain_failed()
        .expect("the fixture queue's bounded drain completes inline");
}

/// One extent of the owner WAL, as the tests name it.
struct ExtentSnapshot {
    token: [u8; 16],
    start: u64,
    end: u64,
    cursor: u64,
    path: std::path::PathBuf,
    segment_bytes: u64,
}

fn snapshot(extent: &super::Extent) -> ExtentSnapshot {
    ExtentSnapshot {
        token: extent.lease.extent.token,
        start: extent.lease.extent.start,
        end: extent.lease.extent.end,
        cursor: extent.cursor(),
        path: extent.lease.extent.segment.path.clone(),
        segment_bytes: extent.lease.extent.segment.bytes,
    }
}

fn closing_snapshot(client: &Client) -> ExtentSnapshot {
    snapshot(
        client
            .live_leased
            .closing
            .as_ref()
            .expect("an extent is closing"),
    )
}

fn current_snapshot(client: &Client) -> ExtentSnapshot {
    snapshot(client.live_leased.current.as_ref().expect("an open extent"))
}

/// Submits `fixture.big_batch(sequence)`, letting a deferred switch settle.
fn submit_big(
    client: &mut Client,
    fixture: &Fixture,
    released: &mut Vec<(u64, crate::distributed::tcp::Receipts)>,
    sequence: u64,
) {
    for _ in 0..8 {
        let submitted = client
            .submit_leased_group(
                1,
                vec![fixture.big_batch(sequence)],
                &WriteTimeline::default(),
                2,
                true,
                false,
            )
            .expect("leased submission");
        client
            .drain_leased_flights(released, None)
            .expect("the frame completes");
        if matches!(submitted, LeasedSubmit::Submitted(_)) {
            return;
        }
    }
    panic!("frame {sequence} stayed deferred");
}

/// The owner holds one receipt per `big_batch` of `0..count`, and every
/// released receipt reads back.
fn assert_big_confirmed(
    fixture: &Fixture,
    released: &[(u64, crate::distributed::tcp::Receipts)],
    count: u64,
) {
    let adopted = fixture
        .node
        .log_for_test(1)
        .receipt_page(0, 32)
        .expect("the owner's receipt page");
    let sequences: Vec<u64> = adopted
        .iter()
        .map(|receipt| receipt.version().sequence)
        .collect();
    assert_eq!(
        sequences,
        (0..count).collect::<Vec<_>>(),
        "one receipt per batch, with no gap and no duplicate"
    );
    assert_eq!(
        released.len() as u64,
        count,
        "every frame was released once"
    );
    for (_, receipts) in released {
        let sequence = receipts[0].appended().version().sequence;
        assert_reads_back(fixture, &fixture.big_batch(sequence), &receipts[0]);
    }
}

/// Fill the first file through two extents, switch to the second file, and
/// write `extra` frames into the new current extent. Returns the closing extent
/// (not closed at the owner), the current one and the number of batches.
fn rollover_with_current_frames(
    fixture: &Fixture,
    client: &mut Client,
    released: &mut Vec<(u64, crate::distributed::tcp::Receipts)>,
    extra: u64,
) -> (ExtentSnapshot, ExtentSnapshot, u64) {
    let mut sequence = 0;
    // Two 16 KiB extents fill the first 32 KiB file.
    while client
        .live_leased
        .current
        .as_ref()
        .is_none_or(|extent| extent.lease.extent.start < 2 * 16384)
    {
        assert!(sequence < 16, "the writer never reached the second file");
        submit_big(client, fixture, released, sequence);
        sequence += 1;
    }
    for _ in 0..extra {
        submit_big(client, fixture, released, sequence);
        sequence += 1;
    }
    (closing_snapshot(client), current_snapshot(client), sequence)
}

/// A session break while one extent is closing resumes the closing extent
/// first, then the current one: the closing grant is probed and closed before
/// the extent that replaced it, and every batch stays confirmed once.
#[test]
fn closing_extent_is_resumed_then_current() {
    let fixture = Fixture::new(16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, current, count) =
        rollover_with_current_frames(&fixture, &mut client, &mut released, 2);
    assert_eq!(
        current.start, closing.end,
        "the new extent starts where the closing one ends"
    );
    client.fail_connection_for_test();
    client
        .progress_session()
        .expect("the session break resumes");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume attempt");
    assert_eq!(counts.resume_refused, 0, "the resume was not refused");
    assert_eq!(
        client.leased_test_resume_targets(),
        vec!["closing", "current"],
        "the resume probes the closing extent before the current one"
    );
    assert!(
        client.live_leased.closing.is_none(),
        "the resume closed the closing extent and retired it"
    );
    submit_big(&mut client, &fixture, &mut released, count);
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the current extent's prefix");
    assert_big_confirmed(&fixture, &released, count + 1);
}

/// The same resume when the owner applied the closing extent's close and its
/// reply died with the old session. The closing probe must accept the closed
/// summary and retire the extent.
#[test]
fn closing_extent_with_a_lost_close_reply_is_resumed_then_current() {
    let fixture = Fixture::new(16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, _current, count) =
        rollover_with_current_frames(&fixture, &mut client, &mut released, 2);
    let clean_closing = extent_bytes(
        &closing.path,
        closing.start,
        closing.cursor,
        closing.segment_bytes,
    );
    // The owner applies the close of the closing extent; the reply is received
    // here and dropped, as a session break drops the answer it produced.
    let lost = client
        .adopt_live_extent(1, closing.token, closing.cursor, true)
        .expect("the owner adopts and closes the closing extent");
    assert_eq!(
        lost.adoption.adopted_end, closing.cursor,
        "the owner closed the whole written prefix"
    );
    assert!(lost.adoption.closed, "the owner reports the extent closed");
    client.fail_connection_for_test();
    client
        .progress_session()
        .expect("the session break resumes");
    assert_eq!(counters(&fixture).resume_attempts, 1, "one resume attempt");
    assert_eq!(
        client.leased_test_resume_targets(),
        vec!["closing", "current"],
        "the resume probes the closing extent before the current one"
    );
    assert!(
        client.live_leased.closing.is_none(),
        "the closed summary retired the closing extent"
    );
    assert_eq!(
        extent_bytes(
            &closing.path,
            closing.start,
            closing.cursor,
            closing.segment_bytes
        ),
        clean_closing,
        "the closed extent's bytes are untouched"
    );
    submit_big(&mut client, &fixture, &mut released, count);
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the current extent's prefix");
    assert_big_confirmed(&fixture, &released, count + 1);
}

/// The owner answers a no-op probe of the extent it preleased for the switch,
/// because that extent has adopted nothing yet. A probe past that extent's start
/// stays refused: only the open extent's scan may adopt frames.
#[test]
fn probe_of_a_preleased_extent_past_its_start_is_refused() {
    let fixture = Fixture::new(16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, current, _) =
        rollover_with_current_frames(&fixture, &mut client, &mut released, 1);
    assert!(
        client.live_leased.closing.is_some(),
        "the first extent of the switch is still closing at the owner"
    );
    // The preleased extent's real fresh state: nothing adopted, nothing closed.
    let fresh = client
        .adopt_live_extent(1, current.token, current.start, false)
        .expect("the preleased extent answers its own no-op probe");
    assert_eq!(
        fresh.adoption.adopted_end, current.start,
        "the preleased extent adopted nothing"
    );
    assert_eq!(fresh.adoption.receipt_count, 0, "no receipt is adopted");
    assert!(!fresh.adoption.closed, "the preleased extent is not closed");
    // One block past its start would claim adoption the owner never scanned.
    let refused = client
        .adopt_live_extent(1, current.token, current.start + 4096, false)
        .expect_err("only the open extent may adopt frames");
    assert!(
        refused.to_string().contains("foreign live extent"),
        "the refusal names the foreign extent: {refused}"
    );
    assert_eq!(
        current.start, closing.end,
        "the current extent is still the preleased successor"
    );
}

/// A closed summary whose frontier differs from what the coordinator wrote is
/// an identity mismatch, not a completed rollover: retiring the extent would
/// drop confirmed frames, so the resume fails the database.
#[test]
fn closed_reply_with_a_different_adopted_end_fail_stops() {
    let fixture = Fixture::new(16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, _current, _) =
        rollover_with_current_frames(&fixture, &mut client, &mut released, 2);
    client
        .adopt_live_extent(1, closing.token, closing.cursor, true)
        .expect("the owner adopts and closes the closing extent");
    // The coordinator's recorded written end is now below the frontier the
    // owner closed, as a client that holds fewer frames than the owner adopted.
    client
        .live_leased
        .closing
        .as_mut()
        .expect("an extent is closing")
        .written_end -= 8;
    client.fail_connection_for_test();
    let error = client
        .progress_session()
        .expect_err("a closed frontier the coordinator did not write is refused");
    assert!(
        error.to_string().contains("identity or frontier mismatch"),
        "the refusal names the mismatch: {error}"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "the refusal is not retried");
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
}

/// The owner applied an adoption but its reply was lost, so the coordinator's
/// adopted end is behind the owner's frontier. The resume's adopted-end query
/// proves that frontier: it duplicates no receipt and leaves no gap, and every
/// acknowledged batch reads back.
#[test]
fn lost_adoption_reply_is_idempotent() {
    let fixture = Fixture::single_partition(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    for sequence in 0..4 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first four frames complete");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first prefix");
    for sequence in 4..6 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the two later frames complete");
    let (start, cursor, _, adopted_end) = client.leased_test_extent_ends().expect("an open extent");
    let clean = owned_bytes(&client, start, cursor);
    // The owner applies the adoption of the whole written window; the reply is
    // received here and dropped, as a session break drops the answer that the
    // coordinator's own request produced.
    let token = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .token;
    let lost = client
        .adopt_live_extent(1, token, cursor, false)
        .expect("the owner adopts the written window");
    assert_eq!(
        lost.adoption.adopted_end, cursor,
        "the owner is ahead of the coordinator's adopted end of {adopted_end}"
    );
    client.fail_connection_for_test();
    client
        .progress_session()
        .expect("the session break resumes");
    assert_eq!(counters(&fixture).resume_attempts, 1, "one resume attempt");
    submit(&mut client, &fixture, 6);
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts every frame");
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "an answered adoption changes no byte"
    );
    // No duplicate and no gap: one receipt per submitted frame, in order.
    let owner = fixture.node.log_for_test(1);
    assert_eq!(owner.receipt_count(), 7, "seven frames, seven receipts");
    let adopted = owner.receipt_page(0, 16).expect("the owner's receipt page");
    assert_eq!(adopted.len(), 7, "the page holds every receipt");
    for (index, receipt) in adopted.iter().enumerate() {
        assert_eq!(
            receipt.version().sequence,
            index as u64,
            "receipt {index} is the {index}th batch: no gap and no duplicate"
        );
    }
    assert_eq!(released.len(), 7, "every frame was released once");
    assert_released_read_back(&fixture, &released);
}

/// A break whose declaration lands inside the owner's close of the previous
/// extent is not a fail-stop: the owner answers the close with the typed
/// retry-later refusal, the resume re-probes the closing frontier while the
/// owner finishes, and the rollover completes with the current extent's
/// unadopted frames resent byte-identically.
#[test]
fn close_in_progress_at_the_owner_is_awaited_then_resumed() {
    use crate::distributed::storage::LivePausePoint;
    use crate::distributed::test_bounds::PROGRESS_CAP;
    let fixture = Fixture::new(16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, _current, count) =
        rollover_with_current_frames(&fixture, &mut client, &mut released, 2);
    let clean_closing = extent_bytes(
        &closing.path,
        closing.start,
        closing.cursor,
        closing.segment_bytes,
    );
    // The session that broke had sent the close of the closing extent; the
    // owner is still executing it when the resume declares. Both helper
    // sessions exist before the close starts: a new session waits for in-flight
    // stream work, so it could not connect while the close is held.
    let log = fixture.node.log_for_test(1);
    let mut closer = fixture.client();
    let mut probe = fixture.client();
    let (entered, close_resume) = log.pause_live(LivePausePoint::CloseSuffix);
    let (notified, notifies) = std::sync::mpsc::sync_channel(2);
    client.leased_test_notify_close_in_progress(notified);
    let (at_declaration, declaration) = std::sync::mpsc::sync_channel(1);
    let (release_declaration, at_declaration_release) = std::sync::mpsc::sync_channel(1);
    client.leased_test_pause_before_declaration(at_declaration, at_declaration_release);
    client.fail_connection_for_test();
    // Start the owner's close once the resume has probed, hold it
    // at its suffix scan across the declaration, and release it once the resume
    // is waiting on it. A new session could not connect while it is held.
    let drained = std::thread::scope(|scope| {
        let helper = scope.spawn(move || {
            declaration
                .recv_timeout(PROGRESS_CAP)
                .expect("the resume reached its declaration");
            let close = scope
                .spawn(move || closer.adopt_live_extent(1, closing.token, closing.cursor, true));
            entered
                .recv_timeout(PROGRESS_CAP)
                .expect("the owner is closing the extent");
            release_declaration
                .send(())
                .expect("the resume is waiting at its declaration");
            let met = notifies
                .recv_timeout(PROGRESS_CAP)
                .and_then(|()| notifies.recv_timeout(PROGRESS_CAP))
                .is_ok();
            close_resume.send(()).expect("the paused close is live");
            (close.join().expect("the close thread panicked"), met)
        });
        let drained = client.progress_session();
        let (closed, met) = helper.join().expect("the helper thread panicked");
        // The owner answers a second close with the typed retry-later refusal
        // while it executes the first one.
        let refused = probe
            .adopt_live_extent(1, closing.token, closing.cursor, true)
            .expect("the finished close answers the retry");
        assert!(
            refused.adoption.closed,
            "the retry reads the closed summary"
        );
        assert!(closed.expect("the held close is answered").adoption.closed);
        assert!(
            met,
            "the resume never met the in-progress close: targets={:?} steps={:?} reprobes={} closing={} attempts={}",
            client.leased_test_resume_targets(),
            client.leased_test_attempt_steps(),
            client.leased_test_close_reprobes(),
            client.live_leased.closing.is_some(),
            counters(&fixture).resume_attempts,
        );
        drained
    });
    drained.expect("the resume awaits the owner's close and completes");
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_attempts, 1,
        "the in-progress close is not a retry"
    );
    assert_eq!(counts.resume_refused, 0, "the close is not a refusal");
    assert_eq!(
        client.leased_test_attempt_steps(),
        [6],
        "one attempt completes every resume step"
    );
    assert!(
        client.leased_test_close_reprobes() >= 1,
        "the resume re-probed the closing frontier while the owner closed"
    );
    assert!(
        client.live_leased.closing.is_none(),
        "the finished close retired the closing extent"
    );
    assert!(
        !client.live_write_failed,
        "the writer stays usable after the awaited close"
    );
    let targets = client.leased_test_resume_targets();
    assert_eq!(
        targets[..2],
        ["closing", "current"],
        "the resume probes the closing extent before the current one"
    );
    assert!(
        targets[2..].iter().all(|target| *target == "closing"),
        "the wait re-probes only the extent being closed: {targets:?}"
    );
    // The close adopted the closing extent without writing it.
    assert_eq!(
        extent_bytes(
            &closing.path,
            closing.start,
            closing.cursor,
            closing.segment_bytes
        ),
        clean_closing,
        "the closed extent's bytes are unchanged"
    );
    submit_big(&mut client, &fixture, &mut released, count);
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the current extent's prefix");
    assert_big_confirmed(&fixture, &released, count + 1);
}

/// A plain lease whose reply is lost is retried as the same request: the owner
/// answers with the extent it already granted, so the first write goes on.
#[test]
fn lost_lease_reply_is_answered_with_the_same_extent() {
    let fixture = Fixture::new(16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    client.leased_test_drop_next_lease_reply();
    submit_big(&mut client, &fixture, &mut released, 0);
    let lost = client
        .leased_test_lost_lease()
        .expect("the lease reply was lost");
    let current = client.live_leased.current.as_ref().expect("an open extent");
    assert_eq!(
        current.lease.extent, lost.extent,
        "the write uses the extent the lost reply named"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume attempt");
    assert_eq!(counts.resume_refused, 0, "the repeat is not a refusal");
    assert!(!client.live_write_failed);
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the frame");
    assert_big_confirmed(&fixture, &released, 1);
}

/// A prelease whose reply is lost repeats the same grant: the next grant of the
/// successor extent is answered with the reservation the owner already holds,
/// so the switch continues writing into it instead of fail-stopping, and no
/// second extent is allocated.
#[test]
fn lost_prelease_reply_is_answered_with_the_same_reservation() {
    let fixture = Fixture::new(16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    // The lease install preleases the successor. The reply is harvested and
    // lost, as a session break loses it, so the owner holds it and the client
    // does not.
    client.leased_test_drop_next_prelease_reply();
    // Three 5 KB frames fill one 16 KiB extent.
    for sequence in 0..3 {
        submit_big(&mut client, &fixture, &mut released, sequence);
    }
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the prefix");
    let lost = client
        .leased_test_lost_prelease()
        .expect("the prelease reply was lost");
    let first_end = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .end;
    assert_eq!(
        lost.extent.start, first_end,
        "the lost reply named the successor extent"
    );
    assert!(
        !client.leased_test_ahead_state().1,
        "the lost reply leaves the client without a reservation"
    );
    client.fail_connection_for_test();
    client
        .progress_session()
        .expect("the session break resumes");
    submit_big(&mut client, &fixture, &mut released, 3);
    let current = client.live_leased.current.as_ref().expect("an open extent");
    assert_eq!(
        current.lease.extent, lost.extent,
        "the switch uses the extent the lost reply named, with no second grant"
    );
    assert_eq!(
        current.lease.binding, lost.binding,
        "the repeated reply names the same binding"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume attempt");
    assert_eq!(counts.resume_refused, 0, "the repeat is not a refusal");
    assert_eq!(
        counts.extent_preleases, 2,
        "the prelease was answered twice"
    );
    assert!(
        !client.live_write_failed,
        "the writer stays usable after the repeated prelease"
    );
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the frame");
    assert_big_confirmed(&fixture, &released, 4);
}

/// A namespace open that reports the deleting controller is the first evidence
/// a real controller loss produces, and it arrives before any submission can
/// return `EIO`. With every earlier write completed it resumes: one episode, no
/// write is repeated and nothing fail-stops.
#[test]
fn a_verify_report_of_a_dead_controller_resumes_before_any_eio() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first frame");
    submit(&mut client, &fixture, 1);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the second frame completes");
    let (start, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let clean = owned_bytes(&client, start, cursor);
    // Drop the bound queue, so the next submission binds one and its namespace
    // verify sees the deleting controller.
    client.live_writer = None;
    client.leased_test_fail_next_queue_open();
    submit(&mut client, &fixture, 2);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the verify failure is resumed");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts both later frames");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume episode");
    assert_eq!(counts.resume_refused, 0, "the resume was not refused");
    assert!(
        !client.live_write_failed,
        "a resumed verify failure never poisons the writer"
    );
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "the written prefix is unchanged"
    );
    assert_eq!(fixture.node.log_for_test(1).receipt_count(), 3);
    assert_released_read_back(&fixture, &released);
}

/// The first connect the pool makes for a write queue can fail while it
/// verifies the controller it created. With every earlier write completed the
/// writer resumes and writes on through the controller it reconnects.
#[test]
fn a_lost_acquire_resumes_the_write() {
    use crate::distributed::nvmeof::live_connect::LiveConnectTarget;
    use crate::distributed::nvmeof::live_connect::{LiveConnectionRegistry, RegistryMode};
    use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first frame");
    // Route the write queue through a controller pool, so the acquire path is
    // the one that fails.
    let (binding, segment) = {
        let extent = client.live_leased.current.as_ref().expect("an open extent");
        (
            extent.lease.binding.clone(),
            extent.lease.extent.segment.clone(),
        )
    };
    let dir = tempdir::TempDir::new("w1-acquire-loss").expect("a private pool directory");
    let registry = LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire)
        .expect("a fresh connection registry");
    let pool = Arc::new(LiveControllerPool::new(registry, 2, 1).expect("a controller pool"));
    let target = LiveConnectTarget {
        nqn: binding.nqn.clone(),
        uuid: binding.uuid,
        nsid: binding.nsid,
        bytes: binding.bytes,
        block_size: binding.block_size,
        address: binding.address.clone(),
        service: binding.service,
        transport: binding.transport,
        geometry: client
            .live_config
            .as_ref()
            .expect("a configured writer")
            .queue_geometry,
    };
    pool.register_local_target(
        &target,
        LiveNamespaceAccess::ReadWrite,
        segment.path.clone(),
    )
    .expect("the fixture member");
    client.set_live_pool(pool.clone());
    client.live_write_local_fixture = false;
    submit(&mut client, &fixture, 1);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the second frame completes");
    let (start, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let clean = owned_bytes(&client, start, cursor);
    // The next rebind's first connect verifies a controller the kernel stopped.
    client.live_writer = None;
    pool.fail_next_connect_lost();
    submit(&mut client, &fixture, 2);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the lost acquire is resumed");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts both later frames");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume episode");
    assert!(
        !client.live_write_failed,
        "a resumed acquire failure never poisons the writer"
    );
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "the written prefix is unchanged"
    );
    assert_released_read_back(&fixture, &released);
    client.live_writer = None;
    client.live_pool = None;
    pool.shutdown(Instant::now() + PROGRESS_CAP)
        .expect("the pooled lease is released");
}

/// A leased writer that acknowledged frame 0 and whose next queue open
/// connects through a controller pool, as the first write after a reopen does.
struct PooledWriter {
    client: Client,
    released: Vec<(u64, crate::distributed::tcp::Receipts)>,
    pool: Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>,
    _dir: tempdir::TempDir,
}

fn pooled_writer(fixture: &Fixture) -> PooledWriter {
    use crate::distributed::nvmeof::live_connect::LiveConnectTarget;
    use crate::distributed::nvmeof::live_connect::{LiveConnectionRegistry, RegistryMode};
    use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let mut client = resumed_writer(fixture);
    let mut released = Vec::new();
    submit(&mut client, fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first frame");
    let (binding, segment) = {
        let extent = client.live_leased.current.as_ref().expect("an open extent");
        (
            extent.lease.binding.clone(),
            extent.lease.extent.segment.clone(),
        )
    };
    let dir = tempdir::TempDir::new("w1-acquire-reject").expect("a private pool directory");
    let registry = LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire)
        .expect("a fresh connection registry");
    let pool = Arc::new(LiveControllerPool::new(registry, 2, 1).expect("a controller pool"));
    let target = LiveConnectTarget {
        nqn: binding.nqn.clone(),
        uuid: binding.uuid,
        nsid: binding.nsid,
        bytes: binding.bytes,
        block_size: binding.block_size,
        address: binding.address.clone(),
        service: binding.service,
        transport: binding.transport,
        geometry: client
            .live_config
            .as_ref()
            .expect("a configured writer")
            .queue_geometry,
    };
    pool.register_local_target(
        &target,
        LiveNamespaceAccess::ReadWrite,
        segment.path.clone(),
    )
    .expect("the fixture member");
    client.set_live_pool(pool.clone());
    client.live_write_local_fixture = false;
    client.live_writer = None;
    PooledWriter {
        client,
        released,
        pool,
        _dir: dir,
    }
}

impl PooledWriter {
    /// Ends the writer's use of the pool, so that it can shut down.
    fn close(mut self) {
        self.client.live_writer = None;
        self.client.live_pool = None;
        self.pool
            .shutdown(Instant::now() + PROGRESS_CAP)
            .expect("the pooled lease is released");
    }

    fn submit_refused(&mut self, fixture: &Fixture, sequence: u64) -> TcpError {
        self.client
            .submit_leased_group(
                1,
                vec![fixture.batch(sequence)],
                &WriteTimeline::default(),
                2,
                true,
                false,
            )
            .map(|_| ())
            .expect_err("every connect is refused")
    }
}

/// The owner refuses a few connects of the first write after a reopen (it
/// cannot allocate a queue pair for a moment): the connect is retried in place,
/// with no resume, and the write succeeds.
#[test]
fn refused_connects_of_a_write_are_retried_without_a_resume() {
    for refused in [1, 2, 5] {
        let fixture = Fixture::new(64 * 1024);
        let mut writer = pooled_writer(&fixture);
        writer.pool.fail_connects_rejected_for_test(refused);
        submit(&mut writer.client, &fixture, 1);
        writer
            .client
            .drain_leased_flights(&mut writer.released, None)
            .expect("the write after the refusals completes");
        writer
            .client
            .settle_leased_extent(&mut writer.released, None)
            .expect("the owner adopts both frames");
        assert_eq!(
            writer.pool.connect_attempts(),
            refused + 1,
            "{refused} refusals"
        );
        let counts = counters(&fixture);
        assert_eq!(counts.resume_attempts, 0, "{refused} refusals: {counts:?}");
        assert!(!writer.client.live_write_failed, "{refused} refusals");
        assert_released_read_back(&fixture, &writer.released);
        writer.close();
    }
}

/// An owner that refuses every connect makes the write fail by its connect
/// deadline, and a new authority reads every acknowledged write.
#[test]
fn a_write_whose_connects_stay_refused_fails_and_keeps_acknowledged_writes() {
    let fixture = Fixture::new(64 * 1024);
    let mut writer = pooled_writer(&fixture);
    writer
        .client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .connect_timeout_ms = 100;
    writer.pool.fail_connects_rejected_for_test(u32::MAX);
    let error = writer.submit_refused(&fixture, 1);
    assert!(
        error.to_string().contains("connect rejected"),
        "the failure names the refusal: {error}"
    );
    assert!(
        writer.pool.connect_attempts() > 2,
        "the connect was retried: {}",
        writer.pool.connect_attempts()
    );
    // A new authority recovers the stream of the failed one.
    let mut recovery = fixture.client();
    recovery.fence_to(2, Vec::new()).unwrap();
    let log = fixture
        .node
        .inventory
        .lock()
        .live_recovery_log(2, 1)
        .unwrap()
        .expect("the stream of the first authority");
    let [(_, receipts)] = writer.released.as_slice() else {
        panic!("one acknowledged frame: {}", writer.released.len());
    };
    let batch = fixture.batch(0);
    let reference = batch
        .record_reference(receipts[0].appended().address(), 0)
        .expect("record reference");
    assert_eq!(
        log.read_record(&reference).unwrap(),
        batch.mutations()[0],
        "the acknowledged write is returned"
    );
    writer.close();
}

/// The retries stop when the coordinator lease ends, long before the connect
/// deadline.
#[test]
fn a_lapsed_lease_ends_the_connect_retries() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    use std::time::Duration;
    let fixture = Fixture::new(64 * 1024);
    let mut writer = pooled_writer(&fixture);
    writer
        .client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .connect_timeout_ms = 300_000;
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    validity.renew_for_test(Duration::from_secs(1));
    writer.client.set_lease_validity(Arc::clone(&validity));
    writer.pool.fail_connects_rejected_for_test(u32::MAX);
    let started = Instant::now();
    let error = writer.submit_refused(&fixture, 1);
    assert!(
        started.elapsed() < PROGRESS_CAP,
        "the lease, not the connect deadline, ended the retries: {error}"
    );
    assert!(
        Instant::now() >= validity.admitted_until(),
        "the write failed only when the lease ended: {error}"
    );
    writer.close();
}

/// A queue open made for one frame can outlast the lease, through its retries
/// or a slow connect: the frame is refused, not written.
#[test]
fn no_frame_is_written_after_a_connect_that_outlasts_the_lease() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    use std::time::Duration;
    let fixture = Fixture::new(64 * 1024);
    let mut writer = pooled_writer(&fixture);
    let (start, _, _, _) = writer
        .client
        .leased_test_extent_ends()
        .expect("an open extent");
    let end = start + 64 * 1024;
    let before = owned_bytes(&writer.client, start, end);
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    validity.renew_for_test(Duration::from_secs(1));
    writer.client.set_lease_validity(Arc::clone(&validity));
    writer.pool.fail_connects_rejected_for_test(2);
    let lease = Arc::clone(&validity);
    writer
        .client
        .leased_test_late_namespace_wait(Arc::new(move |_| {
            std::thread::sleep(
                lease
                    .admitted_until()
                    .saturating_duration_since(Instant::now()),
            );
            Ok(())
        }));
    let error = writer
        .client
        .write_leased_skip()
        .expect_err("the lease ended while the queue was bound");
    assert!(error.to_string().contains("lease lapsed"), "{error}");
    assert_eq!(
        writer.pool.connect_attempts(),
        3,
        "two refusals, then bound"
    );
    assert_eq!(writer.client.leased_test_slots_len(), 0, "no flight");
    assert!(
        owned_bytes(&writer.client, start, end) == before,
        "no frame reached the extent"
    );
    writer.close();
}

/// A close whose queue connects are refused ends by its own deadline, not by the
/// longer connect deadline.
#[test]
fn refused_connects_end_a_close_by_its_deadline() {
    use std::time::Duration;
    let fixture = Fixture::new(64 * 1024);
    let mut writer = pooled_writer(&fixture);
    writer
        .client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .connect_timeout_ms = 300_000;
    writer.pool.fail_connects_rejected_for_test(u32::MAX);
    let started = Instant::now();
    let error = writer
        .client
        .close_live_writer_until(
            &mut writer.released,
            None,
            Instant::now() + Duration::from_millis(500),
        )
        .expect_err("the close cannot bind its queue");
    assert!(
        started.elapsed() < PROGRESS_CAP,
        "the close deadline ended the retries: {error}"
    );
    assert!(
        writer.pool.connect_attempts() > 1,
        "the connect was retried: {error}"
    );
    writer.close();
}

/// The episode's ceiling is not the lease: a stamp renewed after the break
/// admits a step the copy taken at break detection would refuse. The frozen
/// deadline is passed as a ceiling on purpose, so the contrast is observable
/// without a clock or a sleep.
#[test]
fn a_lease_renewed_mid_episode_admits_a_step_the_frozen_copy_refuses() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    use std::time::Duration;
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    // The stamp starts expired but repairable: a real renewer would extend it,
    // and `renew_for_test` is that grant without a clock.
    validity.renew_for_test(Duration::ZERO);
    client.set_lease_validity(Arc::clone(&validity));
    let ceiling = Instant::now() + Duration::from_secs(60);
    // The old code stored this instant at break detection and never re-read it.
    let frozen = validity.admitted_until();
    assert!(
        client.remaining_resume(frozen).is_err(),
        "an expired stamp refuses the first step"
    );
    validity.renew_for_test(Duration::from_secs(30));
    assert!(
        client.remaining_resume(frozen).is_err(),
        "a frozen copy stays spent after the renewal"
    );
    let live_bound = validity
        .admitted_until()
        .saturating_duration_since(Instant::now());
    let ceiling_left = ceiling.saturating_duration_since(Instant::now());
    let remaining = client
        .remaining_resume(ceiling)
        .expect("the re-read stamp admits the next step");
    assert!(
        live_bound < ceiling_left,
        "the 30 s renewal is the binding bound: {live_bound:?} vs {ceiling_left:?}"
    );
    assert!(
        remaining <= live_bound,
        "the live lease caps the ceiling: {remaining:?} vs {live_bound:?}"
    );
    client
        .within_resume_budget(ceiling, |client| client.progress_session())
        .expect("a real exchange passes after the renewal");
}

/// The absolute ceiling still bounds the episode: a wider lease never extends
/// it, and a spent ceiling refuses even when the lease is fresh.
#[test]
fn the_resume_ceiling_still_expires_with_a_live_lease() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    use std::time::Duration;
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    client.set_lease_validity(Arc::clone(&validity));
    let ceiling = Instant::now() + Duration::from_millis(200);
    let remaining = client
        .remaining_resume(ceiling)
        .expect("a live ceiling admits the step");
    assert!(
        remaining <= Duration::from_millis(200),
        "the ceiling bounds a fresh lease, saw {remaining:?}"
    );
    let spent = Instant::now() - Duration::from_millis(1);
    assert!(
        client.remaining_resume(spent).is_err(),
        "a spent ceiling refuses even with a live lease"
    );
    // A live lease caps the same call below the wide ceiling. The relation is
    // checked against the live bound, not an assumed elapsed window.
    validity.renew_for_test(Duration::from_secs(30));
    let live_bound = validity
        .admitted_until()
        .saturating_duration_since(Instant::now());
    let ceiling = Instant::now() + Duration::from_secs(60);
    let ceiling_left = ceiling.saturating_duration_since(Instant::now());
    let remaining = client
        .remaining_resume(ceiling)
        .expect("a live lease still admits the step");
    assert!(
        live_bound < ceiling_left,
        "the 30 s renewal is below the 60 s ceiling: {live_bound:?} vs {ceiling_left:?}"
    );
    assert!(
        remaining <= live_bound,
        "the live lease caps the ceiling: {remaining:?} vs {live_bound:?}"
    );
}

/// A `SessionProbe` is answered while the owner's flush barrier is parked, and
/// so is a plain `Status`: neither joins the barrier. The probe returns the
/// same decision state the `Status` on the parked session returns.
#[test]
fn session_probe_bypasses_a_parked_flush_barrier() {
    use crate::distributed::storage::LivePausePoint;
    let fixture = Fixture::new(64 * 1024);
    let mut writer = fixture.writer();
    let mut status_client = fixture.client();
    // One adopted frame so the parked syncer has pending bytes to publish.
    let log = fixture.node.log_for_test(1);
    let (sync_entered, sync_resume) = log.pause_live(LivePausePoint::SyncerBeforePersist);
    let mut released = Vec::new();
    submit(&mut writer, &fixture, 0);
    writer
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes");
    writer
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the frame");
    log.frontier()
        .expect("a live frontier")
        .request_sync()
        .expect("the syncer accepts the request");
    sync_entered
        .recv_timeout(PROGRESS_CAP)
        .expect("the syncer parks before persisting");
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).unwrap();
    let (status_reply, status_done) = std::sync::mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let status_thread = scope.spawn(|| {
            let result = status_client.status();
            let _ = status_reply.send(result);
        });
        let probe = Client::connect_probe(
            &fixture.endpoint,
            &fixture.tls,
            PROGRESS_CAP,
            fixture.config.partition.clone(),
            &shape,
        );
        // The Status no longer joins the flush barrier: it answers while the
        // syncer is parked, long before the barrier could complete.
        let status = status_done
            .recv_timeout(PROGRESS_CAP)
            .expect("the Status answers while the barrier is parked")
            .expect("the Status succeeds");
        status_thread.join().expect("the Status thread joins");
        sync_resume.send(()).expect("release the syncer");
        let probe = probe.expect("the probe handshake does not take the parked flush barrier");
        let probed = probe.connected_status();
        assert_eq!(
            probed.incarnation, status.incarnation,
            "the probe reports the same incarnation"
        );
        assert_eq!(
            probed.active_epoch, status.active_epoch,
            "the probe reports the same active epoch"
        );
        assert_eq!(
            (probed.healthy, probed.recovery_clean),
            (status.healthy, status.recovery_clean),
            "the probe reports the same decision flags"
        );
        assert_eq!(
            (
                probed.max_frame_bytes,
                probed.max_reads,
                probed.recovery_page_batches,
                probed.polling
            ),
            (
                status.max_frame_bytes,
                status.max_reads,
                status.recovery_page_batches,
                status.polling
            ),
            "the probe reports the same negotiated limits"
        );
    });
    let _ = status_client;
}

/// A probe-first session is still initialized for the certificate rule: every
/// later `Status` revalidates the TLS peer, and the probe itself does not.
#[test]
fn a_probe_first_session_keeps_certificate_revalidation() {
    use std::sync::atomic::Ordering;
    let fixture = Fixture::new(64 * 1024);
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).unwrap();
    let mut probe = Client::connect_probe(
        &fixture.endpoint,
        &fixture.tls,
        PROGRESS_CAP,
        fixture.config.partition.clone(),
        &shape,
    )
    .expect("the probe handshake is accepted as the first request");
    let status_client = fixture.client();
    assert_eq!(
        fixture.node.revalidation_checks.load(Ordering::Relaxed),
        0,
        "a probe as the first request does not revalidate"
    );
    probe.status().expect("a later Status succeeds");
    assert_eq!(
        fixture.node.revalidation_checks.load(Ordering::Relaxed),
        1,
        "a later Status after a probe still revalidates the certificate"
    );
    probe.status().expect("a second later Status succeeds");
    assert_eq!(
        fixture.node.revalidation_checks.load(Ordering::Relaxed),
        2,
        "every later Status revalidates, not only the first"
    );
    let _ = status_client;
}

/// A slow but alive owner answers the adoption probe later than the
/// coordinator lease's remaining window. The read-only probe is capped by the
/// episode ceiling, not the lease, so the resume waits out the owner instead of
/// dying at the lease deadline: the lease really lapses while the probe is
/// parked and is renewed before the state-changing steps run.
#[test]
fn a_slow_owner_probe_past_the_lease_window_heals() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    use crate::distributed::test_bounds::PROGRESS_CAP;
    use std::sync::Mutex;
    use std::sync::mpsc;
    use std::time::Duration;

    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    // Four frames are submitted, released and adopted by the owner.
    for sequence in 0..4 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first four frames complete");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the released prefix");
    // Two more frames are written and released but the owner never adopts them.
    for sequence in 4..6 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the two later frames complete");
    let (start, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let clean = owned_bytes(&client, start, cursor);
    // The probe is capped by the episode ceiling, not a short live lease.
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    client.set_lease_validity(Arc::clone(&validity));
    validity.renew_for_test(Duration::from_millis(1_500));
    let lease_remaining = validity
        .admitted_until()
        .saturating_duration_since(Instant::now());
    let ceiling = Instant::now() + PROGRESS_CAP;
    let probe_timeout = client
        .within_probe_budget(ceiling, |client| Ok(client.timeout))
        .expect("the read-only probe uses the ceiling");
    assert!(
        probe_timeout > lease_remaining,
        "the probe was capped by the lease {lease_remaining:?}: {probe_timeout:?}"
    );
    validity.renew_for_test(Duration::from_secs(3600));
    // Set the lease window after the probe's entry check, then park the
    // request at the owner before the lease lapses.
    let (probe_entered_tx, probe_entered_rx) = mpsc::sync_channel(1);
    let (probe_release_tx, probe_release_rx) = mpsc::sync_channel(1);
    client.leased_test_pause_after_probe_entry(probe_entered_tx, probe_release_rx);
    // The owner's adoption reply is parked until the test releases it.
    let (owner_entered, owner_entered_rx) = mpsc::sync_channel::<u8>(8);
    let (owner_release, owner_release_rx) = mpsc::channel::<()>();
    let owner_release_rx = Arc::new(Mutex::new(owner_release_rx));
    let pause = Arc::new(move |kind: u8| {
        let _ = owner_entered.try_send(kind);
        if let Ok(release) = owner_release_rx.lock() {
            let _ = release.recv();
        }
    });
    fixture.node.set_adopt_pause_for_test(Some(pause));

    // The resume runs on this thread inside the submission. The helper sets
    // the short lease after the probe's entry check, lets the probe park at the
    // owner, waits for the lease to lapse, renews it so the state-changing
    // steps pass, and then lets the owner answer.
    std::thread::scope(|scope| {
        let helper = scope.spawn(move || {
            probe_entered_rx
                .recv_timeout(PROGRESS_CAP)
                .expect("the probe passed its entry lease check");
            validity.renew_for_test(Duration::from_millis(1_500));
            probe_release_tx
                .send(())
                .expect("the probe waits at its entry gate");
            owner_entered_rx
                .recv_timeout(PROGRESS_CAP)
                .expect("the probe parks at the owner");
            let lapse_deadline = Instant::now() + PROGRESS_CAP;
            while validity.admitted_until() > Instant::now() {
                assert!(
                    Instant::now() < lapse_deadline,
                    "the lease never lapsed under the parked probe"
                );
                std::thread::sleep(Duration::from_millis(2));
            }
            // Floor: let a lease-capped request time out while the owner is
            // still parked, then renew before any state-changing step.
            std::thread::sleep(Duration::from_millis(100));
            validity.renew_for_test(Duration::from_secs(30));
            // Dropping the sender releases the parked owner so the probe is
            // answered; the renewal above already made the lease valid again.
            drop(owner_release);
        });
        client.fail_connection_for_test();
        client
            .progress_session()
            .expect("the slow owner's resume completes");
        helper.join().expect("the helper thread panicked");
    });
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the recovered suffix");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "the slow probe was not retried");
    assert_eq!(counts.resume_refused, 0, "the resume was not refused");
    assert_eq!(released.len(), 6, "every frame was released once");
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "the resume wrote no byte of the confirmed prefix"
    );
    assert_released_read_back(&fixture, &released);
}

/// Parks every live-extent control of the owner that `parks` selects, until the
/// returned sender is dropped. The receiver reports each parked kind.
fn park_owner_controls(
    fixture: &Fixture,
    parks: fn(u8) -> bool,
) -> (std::sync::mpsc::Receiver<u8>, std::sync::mpsc::Sender<()>) {
    let (entered, parked) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = std::sync::Mutex::new(released);
    fixture
        .node
        .set_adopt_pause_for_test(Some(Arc::new(move |kind: u8| {
            if parks(kind) {
                let _ = entered.send(kind);
                if let Ok(released) = released.lock() {
                    let _ = released.recv();
                }
            }
        })));
    (parked, release)
}

/// A `Status` handshake queued behind a parked owner control ends at its own
/// deadline: no retry renews it and no nested connect runs. One that still has
/// time when the owner returns succeeds.
#[test]
fn a_status_handshake_behind_a_parked_owner_control_ends_at_its_deadline() {
    use std::time::Duration;

    let fixture = Fixture::new(64 * 1024);
    let mut writer = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut writer, &fixture, 0);
    writer
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes");
    writer
        .wait_leased_adoption()
        .expect("the preleased successor is harvested");
    let (parked, release) = park_owner_controls(&fixture, |_| true);
    writer
        .submit_leased_adoption(true)
        .expect("the adoption is queued");
    writer.progress_session().expect("the adoption is sent");
    parked
        .recv_timeout(PROGRESS_CAP)
        .expect("the owner control parks");

    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).unwrap();
    let (endpoint, tls, partition) = (&fixture.endpoint, &fixture.tls, &fixture.config.partition);
    let connect =
        |timeout| Client::connect(endpoint, tls, timeout, partition.clone(), &shape).map(drop);
    std::thread::scope(|scope| {
        let (reply, bounded) = std::sync::mpsc::sync_channel(1);
        scope.spawn(move || reply.send(connect(Duration::from_secs(1))));
        let bounded = bounded.recv_timeout(PROGRESS_CAP);
        let (reply, patient) = std::sync::mpsc::sync_channel(1);
        scope.spawn(move || reply.send(connect(PROGRESS_CAP)));
        // A floor that proves a negative: the Status waits behind the control.
        let waiting = patient.recv_timeout(Duration::from_millis(200));
        drop(release);
        let error = bounded
            .expect("the handshake outlived its deadline")
            .expect_err("a parked owner control answers no Status");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
        assert!(waiting.is_err(), "the Status did not wait: {waiting:?}");
        patient
            .recv_timeout(PROGRESS_CAP)
            .expect("the handshake completes once the owner returns")
            .expect("the owner answers the Status");
    });
    fixture.node.set_adopt_pause_for_test(None);
}

/// Each resume against a parked owner control ends at its own bound, and the
/// one after the owner returns heals with every confirmed frame kept.
#[test]
fn two_resumes_behind_a_parked_owner_control_end_at_their_bound_and_the_next_heals() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes");
    client
        .wait_leased_adoption()
        .expect("the preleased successor is harvested");
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 500;
    let (parked, release) = park_owner_controls(&fixture, |_| true);
    for attempt in 0..2 {
        let started = Instant::now();
        client
            .resume_after_break(super::resume::BreakKind::Session)
            .expect_err("a parked owner answers no probe");
        assert!(
            started.elapsed() < LIFECYCLE_TIMEOUT / 2,
            "resume {attempt} outlived its bound: {:?}",
            started.elapsed()
        );
    }
    parked.try_recv().expect("a probe parked");
    fixture.node.set_adopt_pause_for_test(None);
    drop(release);
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 60_000;
    client
        .resume_after_break(super::resume::BreakKind::Session)
        .expect("the owner is back");
    submit(&mut client, &fixture, 1);
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts both frames");
    assert_eq!(released.len(), 2, "both frames are confirmed once");
    assert_eq!(fixture.node.log_for_test(1).receipt_count(), 2);
}

/// A close resume recovers a dropped prelease within the resume's bound: the
/// prelease's lifecycle budget does not outlive it.
#[test]
fn a_recovered_prelease_wait_ends_at_the_resume_bound() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    // Kind 36 is the prelease; the lease of the first extent passes.
    let (parked, release) = park_owner_controls(&fixture, |kind| kind == 36);
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes");
    client
        .submit_leased_adoption(true)
        .expect("the prelease is queued");
    client.progress_session().expect("the prelease is sent");
    parked
        .recv_timeout(PROGRESS_CAP)
        .expect("the prelease parks");
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 500;
    client.fail_connection_for_test();
    let started = Instant::now();
    client
        .close_live_writer(&mut released, None)
        .expect_err("the owner answers no prelease");
    assert!(
        started.elapsed() < LIFECYCLE_TIMEOUT / 2,
        "the close outlived the resume bound: {:?}",
        started.elapsed()
    );
    fixture.node.set_adopt_pause_for_test(None);
    drop(release);
}

/// A dead owner never answers the adoption probe. The probe is capped by the
/// episode ceiling, not healed: the episode fails at the ceiling, so a dead
/// owner still fail-stops instead of living forever.
#[test]
fn a_dead_owner_probe_fails_at_the_ceiling() {
    use std::sync::Mutex;
    use std::sync::mpsc;

    let fixture = Fixture::new(64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    // One frame establishes the open extent the resume will probe.
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the frame completes");
    // The owner's live-extent control parks and is never released during the
    // test: a dead owner. The sender is dropped after the assertions so the
    // parked handler unblocks before the fixture tears down.
    let (owner_release, owner_release_rx) = mpsc::channel::<()>();
    let owner_release_rx = Arc::new(Mutex::new(owner_release_rx));
    let pause = Arc::new(move |_kind: u8| {
        if let Ok(release) = owner_release_rx.lock() {
            let _ = release.recv();
        }
    });
    fixture.node.set_adopt_pause_for_test(Some(pause));
    // A short ceiling: the unanswered probe fails at the episode bound, so the
    // test does not wait out the writer's full I/O deadline.
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .io_timeout_ms = 1_000;
    client.fail_connection_for_test();
    let error = client
        .progress_session()
        .expect_err("a dead owner never heals the resume");
    let text = error.to_string();
    assert!(
        text.contains("original break:") && text.contains("request=progress_session"),
        "the record must name the break and the interrupted request: {text}"
    );
    assert!(
        text.contains("resume:"),
        "the record must keep the resume's own error: {text}"
    );
    let counts = counters(&fixture);
    assert!(
        counts.resume_attempts >= 1,
        "the resume ran against the dead owner"
    );
    drop(owner_release);
}
