//! W1 write-resume tests against a local-file leased owner.
//!
//! Every wait is on an observable signal: a reply the fixture queue delivers, a
//! CQE the test harvests, or a counter read after the operation returned. No
//! test sleeps or assumes elapsed time, and every temp tree is unique.

use super::super::leased_tests::{Fixture, owner_read};
use super::super::{Client, TcpError};
use super::LeasedSubmit;
use crate::distributed::durability::DurabilityTier;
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

/// Overwrite `bytes` at the absolute extent start `start` of `path`.
fn write_extent_bytes(path: &std::path::Path, start: u64, segment_bytes: u64, bytes: &[u8]) {
    write_file_bytes(path, start % segment_bytes, bytes);
}

/// Zero the last retained frame of the owner file, so the owner can prove only
/// the prefix below it and the resume must resend it. Without the tear the
/// owner's probe adopts the frame it can read, and nothing is owed.
fn tear_retained_tail(client: &Client, cursor: u64) {
    let extent = client.live_leased.current.as_ref().expect("an open extent");
    let segment = extent.lease.extent.segment.bytes;
    let path = extent.lease.extent.segment.path.clone();
    let frame = client.leased_test_retained().1 as u64;
    assert!(
        frame > 0 && frame <= cursor,
        "a retained tail of {frame} bytes must sit below the cursor {cursor}"
    );
    write_extent_bytes(&path, cursor - frame, segment, &vec![0u8; frame as usize]);
}

/// The owner's adopted frontier of `extent`, read with the resume's own probe.
/// The probe asks at the extent's start, so the owner answers from memory and
/// adopts nothing: only the bytes above the returned frontier are owed a
/// resend, and no fixed frame count is assumed.
fn owner_frontier(client: &mut Client, extent: &ExtentSnapshot) -> u64 {
    client
        .probe_live_extent(1, extent.token, extent.start)
        .expect("the owner answers a probe at the extent's start")
        .adoption
        .adopted_end
}

fn counters(fixture: &Fixture) -> crate::distributed::nvmeof::live_metrics::LiveNvmeCounts {
    fixture.metrics.snapshot().counts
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    for sequence in 0..4 {
        submit(&mut client, &fixture, sequence);
    }
    assert_eq!(
        client.leased_flights_in_flight(),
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
    assert_eq!(
        counts.resume_rewrites, 0,
        "a session break rewrites nothing"
    );
    assert_eq!(counts.resume_refused, 0, "the resume was not refused");
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// A lost data queue rewrites exactly the frames the owner could not adopt, at
/// their recorded offsets, and restores the identical byte image.
///
/// The tear is what makes the premise deterministic: the owner's opportunistic
/// scan before every control request stops quietly at the first invalid frame,
/// so its frontier is a real adopted prefix below the coordinator's cursor, and
/// the resume must heal the rest.
#[test]
fn data_break_rewrites_only_the_unadopted_suffix() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    let (start, _, written_end, adopted_end) =
        client.leased_test_extent_ends().expect("an open extent");
    assert_eq!(
        written_end, adopted_end,
        "the first four frames are written and adopted"
    );
    // Two more frames are written and released but the owner never adopts them.
    for sequence in 4..6 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the two later frames complete");
    assert_eq!(
        client.leased_test_retained().0,
        2,
        "the two unadopted frames are retained"
    );
    let (_, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let extent = current_snapshot(&client);
    // Only the frames above the owner's frontier are owed a resend, so the tear
    // and the expected counts follow that frontier instead of a fixed layout.
    let frontier = owner_frontier(&mut client, &extent);
    let owed_bytes = usize::try_from(cursor - frontier).expect("bounded extent");
    assert!(
        owed_bytes.is_multiple_of(4096),
        "a resend tail is whole aligned frames"
    );
    let owed = owed_bytes / 4096;
    assert!(
        owed >= 1,
        "the tear needs a frame above the owner's frontier, saw {frontier}..{cursor}"
    );
    let clean = owned_bytes(&client, start, cursor);
    let retained_layout: Vec<(u64, usize)> = client
        .live_leased
        .retained
        .iter()
        .filter(|frame| frame.start >= frontier)
        .map(|frame| (frame.start, frame.payload.byte_len()))
        .collect();
    assert_eq!(
        retained_layout.len(),
        owed,
        "the retained frames above the frontier are exactly the owed ones"
    );
    // Tear the first owed frame: the owner can prove only the prefix below it,
    // so the resume has to rewrite every owed frame.
    let torn = owned_bytes(&client, frontier, cursor);
    write_bytes(&client, frontier, &vec![0u8; torn.len()]);
    // The next submission loses its queue before any SQE.
    client.leased_test_fail_submit(libc::ENODEV);
    submit(&mut client, &fixture, 6);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the resumed submission completes");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume attempt");
    assert_eq!(counts.resume_rewrites, 1, "one rewrite episode");
    assert_eq!(
        counts.resume_frames, owed as u64,
        "only the frames below the owner's frontier are rewritten"
    );
    assert_eq!(
        client.leased_test_retained().0,
        1,
        "the retried frame is retained until the owner adopts it"
    );
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the recovered suffix");
    assert_eq!(
        client.leased_test_retained(),
        (0, 0),
        "the declaration adopted every rewritten frame"
    );
    assert_eq!(released.len(), 7, "every frame was released once");
    // The rewrite landed at the recorded offsets, in ascending order, and the
    // retried frame followed it.
    let submissions = client.leased_test_write_submissions();
    assert_eq!(
        submissions.len(),
        owed + 1,
        "the new queue saw the rewrites and the retried frame"
    );
    let segment = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .segment
        .bytes;
    let expected: Vec<(u64, usize)> = retained_layout
        .iter()
        .map(|(frame_start, len)| (frame_start % segment, *len))
        .collect();
    assert_eq!(
        submissions[..owed],
        expected[..],
        "the rewrite reuses the recorded offsets in ascending order"
    );
    assert_eq!(
        submissions[owed].0,
        cursor % segment,
        "the retried frame follows the rewrite"
    );
    // Identical bytes: the healed region equals the image before the tear.
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "the rewrite is byte-identical at identical offsets"
    );
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// A Session resume on a kept queue must not settle the zero-length skip
/// marker: its own CQE is still owed, and only a rewritten queue may settle a
/// flight whose CQE died with the detached queue.
#[test]
fn kept_queue_resume_leaves_the_skip_marker_owed_its_cqe() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    client.leased_test_hold_completions(&[]);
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

/// A data break settles the flights the owner had already adopted even when
/// their CQEs were never harvested and no declaration exchange is needed. The
/// old queue is gone, so nothing else can ever complete them, and the release
/// still waits for its own durability gate.
#[test]
fn data_break_settles_owner_adopted_flights_without_their_cqes() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
        .expect("the owner adopts the released prefix");
    let (start, _, _, adopted_end) = client.leased_test_extent_ends().expect("an open extent");
    // Two frames reach the device, and their CQEs are withheld: the queue
    // reaps them, so the owner can read the bytes, but no flight completes.
    let mut ids = Vec::new();
    for sequence in 4..6 {
        ids.push(submit(&mut client, &fixture, sequence));
    }
    client.leased_test_hold_completions(&ids);
    let settled = released.len();
    // Progress until both CQEs are reaped, which is when their bytes are on
    // disk: each pass submits and harvests, and the held ids are withheld.
    let retire_by = Instant::now() + std::time::Duration::from_secs(30);
    loop {
        client.wait_leased_flights().expect("the queue progresses");
        client
            .progress_leased_flights(&mut released, None)
            .expect("the CQEs are reaped and withheld");
        let outstanding = client
            .live_writer
            .as_ref()
            .map_or(0, |writer| writer.io.outstanding());
        if outstanding == 0 {
            break;
        }
        assert!(
            Instant::now() < retire_by,
            "the withheld writes did not retire"
        );
    }
    assert_eq!(
        released.len(),
        settled,
        "a withheld completion releases no receipt"
    );
    assert_eq!(
        client.leased_flights_in_flight(),
        2,
        "both frames wait for a completion the coordinator has not received"
    );
    let (_, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let clean = owned_bytes(&client, start, cursor);
    assert!(
        clean
            .chunks(4096)
            .skip(4)
            .all(|frame| frame.iter().any(|&byte| byte != 0)),
        "both withheld frames are on disk before the probe"
    );
    // The owner adopts the withheld window, and the coordinator deliberately
    // ignores the reply: this is a declaration whose answer was lost with the
    // session, so the owner's frontier is ahead of what the coordinator knows.
    let token = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .token;
    let lost = client
        .adopt_live_extent(1, token, cursor, false, false)
        .expect("the owner adopts the written withheld window");
    assert_eq!(
        lost.adoption.adopted_end, cursor,
        "the owner is ahead of the coordinator's adopted end of {adopted_end}"
    );
    // The queue is lost on the next submission: nothing to rewrite, and the
    // recovered frontier already covers the prefix, so no declaration is sent.
    client.leased_test_fail_submit(libc::ENODEV);
    submit(&mut client, &fixture, 6);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the adopted flights settle and the retried frame completes");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume attempt");
    assert_eq!(counts.resume_rewrites, 0, "nothing needed a rewrite");
    assert_eq!(counts.resume_frames, 0, "no frame was rewritten");
    assert_eq!(
        released.len(),
        7,
        "every frame was released once, in receipt order"
    );
    assert_eq!(
        client.leased_test_retained(),
        (1, 4096),
        "only the retried frame stays retained until the owner adopts it"
    );
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "settling an adopted window changes no byte"
    );
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// The episode budget bounds every step, not only the reconnect: a spent
/// deadline refuses a probe, a declaration and a queue open, and a capped
/// exchange restores the session timeout it borrowed.
#[test]
fn resume_budget_bounds_every_step_and_is_restored() {
    use std::time::Duration;
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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

/// A first attempt that fails fast leaves the budget intact, so the episode
/// retries once as before. The failed queue open is consumed by the first
/// attempt; the retry rewrites the retained frame and heals the extent.
#[test]
fn a_fast_first_attempt_with_budget_left_retries_once() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the adopted frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first frame");
    submit(&mut client, &fixture, 1);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the unadopted frame completes");
    assert_eq!(
        client.leased_test_retained().0,
        1,
        "the unadopted frame is retained for the rewrite"
    );
    let (_, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let extent = current_snapshot(&client);
    let frontier = owner_frontier(&mut client, &extent);
    assert!(
        frontier < cursor,
        "the tear needs a frame above the owner's frontier, saw {frontier}..{cursor}"
    );
    let clean = owned_bytes(&client, frontier, cursor);
    write_bytes(&client, frontier, &vec![0u8; clean.len()]);
    // The first attempt's queue open reports a deleting controller and fails
    // before any rewrite. The budget is wide, so the episode retries.
    client.leased_test_fail_next_queue_open();
    client.leased_test_fail_submit(libc::ENODEV);
    submit(&mut client, &fixture, 2);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the retry rewrites the retained frame");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the healed suffix");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 2, "the retry started and ran");
    assert_eq!(
        client.leased_test_attempt_steps(),
        [3, 7],
        "the first attempt stops at the rewrite's queue open, the retry completes"
    );
    assert_eq!(counts.resume_refused, 0, "the retry was not refused");
    assert_eq!(counts.resume_rewrites, 1, "one rewrite episode completed");
    assert_eq!(
        counts.resume_frames, 1,
        "the retained frame was resent once"
    );
    assert_eq!(
        owned_bytes(&client, frontier, cursor),
        clean,
        "the retry writes the retained bytes byte-identically"
    );
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// When both attempts run and fail differently, the record names each cause
/// instead of keeping only the last. The first attempt fails at its queue open;
/// the retry reaches the data step, where the lapsed lease refuses its
/// declaration.
#[test]
fn a_second_attempt_error_is_joined_to_the_first() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the adopted frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first frame");
    submit(&mut client, &fixture, 1);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the unadopted frame completes");
    assert_eq!(
        client.leased_test_retained().0,
        1,
        "the unadopted frame is retained for the rewrite"
    );
    let (_, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let extent = current_snapshot(&client);
    let frontier = owner_frontier(&mut client, &extent);
    assert!(
        frontier < cursor,
        "the tear needs a frame above the owner's frontier, saw {frontier}..{cursor}"
    );
    let clean = owned_bytes(&client, frontier, cursor);
    write_bytes(&client, frontier, &vec![0u8; clean.len()]);
    // The first attempt's queue open fails before its data step completes. The
    // retry completes that step, where the lapse refuses its declaration. The
    // budget is wide, so the retry starts and its error differs from the first.
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    client.set_lease_validity(Arc::clone(&validity));
    client.leased_test_lapse_lease_after_step(4, validity);
    client.leased_test_fail_next_queue_open();
    client.leased_test_fail_submit(libc::ENODEV);
    let error = match client.submit_leased_group(
        1,
        vec![fixture.batch(2)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    ) {
        Err(error) => error,
        Ok(_) => panic!("the retry's declaration must fail after the lapse"),
    };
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    // The transient break: the next frame submission loses its controller.
    client.leased_test_fail_submit(libc::ENODEV);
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
        text.contains("kind=Data") && text.contains("request=submit_frame"),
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    client.leased_test_fail_submit(libc::ENODEV);
    let refused = client.submit_leased_group(
        1,
        vec![fixture.batch(1)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    );
    let error = match refused {
        Err(error) => error,
        Ok(_) => panic!("a restarted owner cannot be resumed"),
    };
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
    assert_eq!(counts.resume_rewrites, 0, "nothing was rewritten");
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
}

/// A lapsed coordinator lease withdraws the right to write, so the resume
/// refuses with the Phase 2 lapse message and rewrites nothing.
#[test]
fn lapsed_lease_is_refused() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    assert_eq!(counts.resume_rewrites, 0, "a lapse rewrites nothing");
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
}

/// Retention is a bound, not a queue: above it a submission is deferred, and an
/// adoption releases the budget again.
#[test]
fn retention_backpressure_defers_instead_of_growing() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    let (retained, bytes) = client.leased_test_retained();
    assert_eq!(
        (retained, bytes),
        (1, 4096),
        "one aligned frame is retained"
    );
    // One frame fills the budget, so the next one waits for an adoption.
    client.leased_test_set_resume_retention(bytes);
    let deferred = client
        .submit_leased_group(
            1,
            vec![fixture.batch(1)],
            &WriteTimeline::default(),
            2,
            true,
            false,
        )
        .expect("the deferred submission is not an error");
    let LeasedSubmit::Deferred(batches) = deferred else {
        panic!("the retained budget must defer the second frame");
    };
    assert_eq!(
        client.leased_test_retained(),
        (1, bytes),
        "the deferred frame did not grow the retained set"
    );
    client
        .drain_leased_flights(&mut released, None)
        .expect("the retained frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("adoption prunes the retained frame");
    assert_eq!(
        client.leased_test_retained(),
        (0, 0),
        "adoption released the whole retained budget"
    );
    match client
        .submit_leased_group(1, batches, &WriteTimeline::default(), 2, true, false)
        .expect("the deferred frame is admitted again")
    {
        LeasedSubmit::Submitted(_) => {}
        LeasedSubmit::Deferred(_) => panic!("an adopted budget admits the frame"),
    }
}

/// The submission-time lease gate refuses before any frame is encoded, so no
/// resume episode is spent on a lease that is already withdrawn.
#[test]
fn lapsed_lease_refuses_before_a_resume_episode() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    assert_eq!(counts.resume_rewrites, 0, "nothing was rewritten");
}

/// The retained set is per grant: a frame the owner adopted is dropped even
/// when a later frame of the same extent is still retained.
#[test]
fn retention_is_pruned_by_the_owner_frontier() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    for sequence in 0..2 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("both frames complete");
    assert_eq!(
        client.leased_test_retained().0,
        2,
        "both frames are retained"
    );
    submit(&mut client, &fixture, 2);
    assert_eq!(
        client.leased_test_retained().0,
        3,
        "the third frame is retained with the first two"
    );
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the written prefix");
    assert_eq!(
        client.leased_test_retained(),
        (0, 0),
        "everything the owner adopted left the retained set"
    );
}

/// A writer whose frames are not per-frame FUA, so the group flush is the
/// acknowledgement point for every frame after the first.
///
/// The `native` tier is always durable at completion (its checkpoint is the
/// owner's page cache), so only the `synchronous` tier can leave a frame
/// waiting for the covering flush.
fn flush_writer(fixture: &Fixture) -> Client {
    let mut client = resumed_writer(fixture);
    client.leased_test_group_flush();
    client
        .live_config
        .as_mut()
        .expect("a configured writer")
        .leased_flush_min_frame_bytes = 0;
    client
}

/// An fsync data error is the filesystem's verdict, not a lost link: the flush
/// CQE carries `EIO`, the resume never runs, and the writer fail-stops.
#[test]
fn failed_flush_eio_is_not_resumed() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 64 * 1024);
    let mut client = flush_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    submit(&mut client, &fixture, 1);
    client.leased_test_fail_flush(-libc::EIO);
    let error = client
        .drain_leased_flights(&mut released, None)
        .expect_err("a failed fsync is sticky");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::Other,
        "a media error is not a transient break: {error}"
    );
    assert!(
        error.to_string().contains("errno 5"),
        "the refusal names the flush errno: {error}"
    );
    assert!(
        client.live_write_failed,
        "the writer fail-stops after a failed flush"
    );
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_attempts, 0,
        "a flush data error is never retried"
    );
    assert_eq!(counts.resume_rewrites, 0, "nothing was rewritten");
}

/// A pool of its own, so a resume test can observe the controller it evicts and
/// the fresh one the layout caches again.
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
/// is a data break, not a media verdict: the resume rewrites the unadopted
/// suffix from the retained frames, so the prefix the owner already adopted
/// stays byte-identical and the caller never sees an error.
#[test]
fn eio_from_a_deleting_controller_resumes_with_identical_bytes() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first frame");
    // One frame is written and released but not adopted: the resume owns a
    // retained suffix to rewrite, exactly as after a controller loss.
    submit(&mut client, &fixture, 1);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the second frame completes");
    assert_eq!(
        client.leased_test_retained().0,
        1,
        "the unadopted frame is retained"
    );
    let (start, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let clean = owned_bytes(&client, start, cursor);
    // The torn tail is the frame the resume must resend: the owner proves only
    // the prefix below it.
    tear_retained_tail(&client, cursor);
    // The dead namespace gendisk answers `EIO` before any SQE, and the pinned
    // controller is not live: a stopped controller, not a media verdict.
    client.leased_test_controller_lost(true);
    client.leased_test_fail_submit(libc::EIO);
    submit(&mut client, &fixture, 2);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the EIO submission is resumed");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the rewritten suffix");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume episode");
    assert_eq!(
        counts.resume_rewrites,
        1,
        "the unadopted frame is rewritten: retained={:?} steps={:?} rewrites={:?} frames={} attempts={}",
        client.leased_test_retained(),
        client.leased_test_attempt_steps(),
        client.leased_test_rewrites(),
        counts.resume_frames,
        counts.resume_attempts
    );
    assert_eq!(counts.resume_frames, 1, "exactly one frame was resent");
    assert_eq!(counts.resume_refused, 0, "the resume was not refused");
    assert!(
        !client.live_write_failed,
        "a resumed error never poisons the writer"
    );
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "the written prefix is byte-identical after the rewrite"
    );
    assert_eq!(released.len(), 3, "every frame was released once");
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// The same `EIO`, but the pinned controller is still live: it is the device's
/// media verdict, so the writer fail-stops and nothing is retried.
#[test]
fn eio_with_a_live_controller_fail_stops() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    assert_eq!(counts.resume_rewrites, 0, "nothing was rewritten");
}

/// `EREMOTEIO` is a typed target or media rejection. It stays fatal even when
/// the pinned controller is verifiably gone, because the ambiguous class is
/// exactly `EIO`/`EBADF`/`ENOSPC`.
#[test]
fn eremoteio_fail_stops_even_when_the_controller_is_gone() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    assert_eq!(counts.resume_rewrites, 0, "nothing was rewritten");
}

/// A leased write that fails `-ENOSPC` while the kernel tears its namespace
/// down is the write-side form of the short namespace read: the capacity
/// reaches zero before sysfs reflects the deletion. With the probe's verdict it
/// is a data break, so W1 resumes and the caller never sees the error.
#[test]
fn enospc_from_a_deleting_controller_resumes() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    client
        .drain_leased_flights(&mut released, None)
        .expect("the ENOSPC of a deleting controller is resumed");
    assert!(
        !client.live_write_failed,
        "a resumed ENOSPC never poisons the writer"
    );
    let counts = counters(&fixture);
    assert!(
        counts.resume_attempts >= 1,
        "the ENOSPC started a resume episode: {counts:?}"
    );
    assert_eq!(counts.resume_refused, 0, "the resume was not refused");
    assert_eq!(released.len(), 2, "both frames were released once");
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// The same `-ENOSPC` with a live controller is the filesystem's verdict: the
/// writer fail-stops and nothing is retried.
#[test]
fn enospc_with_a_live_controller_fail_stops() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    assert_eq!(counts.resume_rewrites, 0, "nothing was rewritten");
}

/// A data break evicts the lost controller before it reopens: the pool caches a
/// fresh lease, so the rewrite cannot land on the namespace of the controller
/// the kernel already stopped.
#[test]
fn data_break_evicts_the_cached_controller_before_the_reopen() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    // A written, released, but unadopted frame gives the resume a suffix to
    // rewrite through the controller it reconnects.
    submit(&mut client, &fixture, 1);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the second frame completes");
    let (start, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let clean = owned_bytes(&client, start, cursor);
    tear_retained_tail(&client, cursor);
    client.leased_test_controller_lost(true);
    client.leased_test_fail_submit(libc::EIO);
    submit(&mut client, &fixture, 2);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the EIO submission is resumed");
    let reopened = pool
        .cached_lease(&nqn)
        .expect("the resume cached the controller it reconnected");
    assert!(
        !Arc::ptr_eq(&cached, &reopened),
        "the resume must evict the lost controller before it reopens"
    );
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "the rewritten suffix went through the new controller byte-identically"
    );
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the rewritten suffix");
}

/// A lease that lapses while the EIO resume runs still fails the database, even
/// after the dead controller was evicted: the right to write is checked before
/// the first rewritten frame.
#[test]
fn eio_resume_fails_stop_when_the_lease_lapses_mid_episode() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    // A written, released, but unadopted frame makes the resume rewrite, so the
    // lapse lands inside the data step instead of after an empty one.
    submit(&mut client, &fixture, 1);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the second frame completes");
    let (_, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    tear_retained_tail(&client, cursor);
    // The lapse lands after the probe, at the boundary before the rewrite.
    client.leased_test_lapse_lease_after_step(3, validity);
    client.leased_test_controller_lost(true);
    client.leased_test_fail_submit(libc::EIO);
    let error = match client.submit_leased_group(
        1,
        vec![fixture.batch(2)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    ) {
        Err(error) => error,
        Ok(_) => panic!("a lapsed lease refuses the rewrite"),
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
    assert_eq!(counts.resume_rewrites, 0, "no rewrite episode completed");
    assert_eq!(counts.resume_frames, 0, "no frame was resent");
    assert_eq!(
        client.leased_test_attempt_steps(),
        [3, 2],
        "the first attempt stops at the rewrite step and the retry at its probe"
    );
    assert!(
        pool.cached_lease(&nqn).is_none(),
        "the lost controller was evicted, and the refused resume cached nothing"
    );
}

/// A session break while a group flush is in flight keeps the queue, so
/// `flushed_through_seq` is not reset and the flush CQE is still harvested.
#[test]
fn pending_flush_survives_a_session_break() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 64 * 1024);
    let mut client = flush_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    submit(&mut client, &fixture, 1);
    let retire_by = Instant::now() + std::time::Duration::from_secs(30);
    while client.leased_test_flush_state().1.is_none() {
        assert!(
            Instant::now() < retire_by,
            "the group flush was never submitted"
        );
        client.wait_leased_flights().expect("the queue progresses");
        client
            .progress_leased_flights(&mut released, None)
            .expect("the completions are harvested");
    }
    let (flushed, flush_id) = client.leased_test_flush_state();
    assert_eq!(
        flushed, 0,
        "no frame is proven flushed before the flush CQE"
    );
    client.fail_connection_for_test();
    client
        .progress_session()
        .expect("the session break resumes on the same incarnation");
    let (after, id) = client.leased_test_flush_state();
    assert_eq!(
        after, 0,
        "a kept queue keeps its flush coverage across a session break"
    );
    assert_eq!(id, flush_id, "the same flush is still awaited");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume episode");
    assert_eq!(
        counts.resume_rewrites, 0,
        "a session break rewrites nothing"
    );
    client
        .drain_leased_flights(&mut released, None)
        .expect("the pending flush CQE still releases its frame");
    assert!(
        client.leased_test_flush_state().0 > 0,
        "the kept flush completed and covered the frame"
    );
    assert_eq!(released.len(), 2, "both frames were released once");
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// A deadline that expires after a probe completed no frame is not probed a
/// second time: the queue is detached and the retained suffix rewritten
/// (design 7.3). The new queue proves the detach, because it reaped nothing.
#[test]
fn timeout_probe_escalates_to_the_data_path_when_the_queue_stalls() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    // Both expiries this test reports are deadlines it sets: the flight's own
    // below, and the probe's retimed window here. The window is therefore
    // empty, so the escalation is observed on the next pass rather than by
    // waiting it out, and the resume keeps the suite's wide hang guard instead
    // of a short budget a parallel debug run can outrun.
    client.leased_test_set_retime_window(std::time::Duration::ZERO);
    // The frame reaches the device, and its CQE is reaped but never delivered:
    // the queue stalls with a frame outstanding and nothing to harvest.
    client.leased_test_hold_next_completion();
    submit(&mut client, &fixture, 0);
    let retire_by = Instant::now() + std::time::Duration::from_secs(30);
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
        client.leased_flights_in_flight(),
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
    client
        .drain_leased_flights(&mut released, None)
        .expect("the escalation detaches the stalled queue and settles the frame");
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_attempts, 2,
        "one timeout probe, then one data resume"
    );
    // Whether the data resume had to resend the frame depends on how far the
    // owner's own scan got: the probe may already have proved it written (the
    // design's `ControlOnly` outcome) or the rewrite may still owe it. Both are
    // correct; what the second resume must not do is probe a third time.
    assert!(
        counts.resume_rewrites <= 1,
        "at most one rewrite episode: {}",
        counts.resume_rewrites
    );
    assert_eq!(released.len(), 1, "the frame was released once");
    assert_reads_back(&fixture, &fixture.batch(0), &released[0].1[0]);
}

/// A rewritten synchronous frame carries the FUA its original submission
/// recorded, so a resent receipt still implies the barrier (design 8).
#[test]
fn fua_frame_stays_fua_on_resend() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    // The fixture requests per-frame FUA, so a synchronous frame's
    // acknowledgement point is its own barrier rather than a group flush.
    let mut released = Vec::new();
    for sequence in 0..2 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the two FUA frames complete");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the FUA prefix");
    assert_eq!(
        client.leased_test_write_syncs(),
        vec![true, true],
        "both original submissions carried FUA"
    );
    let (_, cursor, _, adopted_end) = client.leased_test_extent_ends().expect("an open extent");
    assert_eq!(adopted_end, cursor, "the FUA prefix is written and adopted");
    for sequence in 2..4 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the two later FUA frames complete");
    assert_eq!(
        client.leased_test_retained().0,
        2,
        "the two unadopted frames are retained for a resend"
    );
    let (_, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let extent = current_snapshot(&client);
    // Only what sits above the owner's frontier is owed a resend, so the tear
    // and the expected counts follow that frontier.
    let frontier = owner_frontier(&mut client, &extent);
    let owed_bytes = usize::try_from(cursor - frontier).expect("bounded extent");
    assert!(
        owed_bytes.is_multiple_of(4096),
        "a resend tail is whole aligned frames"
    );
    let owed = owed_bytes / 4096;
    assert!(
        owed >= 1,
        "the tear needs a frame above the owner's frontier, saw {frontier}..{cursor}"
    );
    // Tearing the first owed frame keeps the owner's frontier below it, so the
    // resume must resend every owed frame instead of declaring them adopted.
    let torn = owned_bytes(&client, frontier, cursor);
    write_bytes(&client, frontier, &vec![0u8; torn.len()]);
    client.leased_test_fail_submit(libc::ENODEV);
    submit(&mut client, &fixture, 4);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the resumed submission completes");
    assert_eq!(
        client.leased_test_write_syncs(),
        vec![true; owed + 1],
        "the resends and the retried frame all carry FUA"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_rewrites, 1, "one rewrite episode");
    assert_eq!(
        counts.resume_frames, owed as u64,
        "every owed frame was resent"
    );
    assert_eq!(released.len(), 5, "every frame was released once");
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// An owner that refuses adoption because its own scan hit a torn frame is
/// terminal for this epoch: the resume refuses once and never retries.
#[test]
fn poisoned_owner_is_refused_without_retry() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    write_bytes(&client, adopted_end + 4096, &vec![0u8; 4096]);
    let token = client
        .live_leased
        .current
        .as_ref()
        .expect("an open extent")
        .lease
        .extent
        .token;
    let poisoned = client
        .adopt_live_extent(1, token, cursor, false, false)
        .expect_err("a torn frame in an explicit adoption poisons the owner");
    assert!(
        poisoned.to_string().contains("incomplete live frame"),
        "the owner reported the invalid frame, not a transport error: {poisoned}"
    );
    // The queue is lost next; the rebuilt session's handshake sees the owner is
    // no longer recovery-clean and the resume refuses without a retry.
    client.leased_test_fail_submit(libc::ENODEV);
    let refused = client.submit_leased_group(
        1,
        vec![fixture.batch(4)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    );
    let error = match refused {
        Err(error) => error,
        Ok(_) => panic!("a poisoned owner cannot be resumed"),
    };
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
    assert_eq!(counts.resume_rewrites, 0, "nothing was rewritten");
}

/// A link that flaps without carrying a frame cannot live forever: three
/// resumes with no adopted frame between are the budget, and the fourth
/// refuses and fail-stops.
#[test]
fn second_break_exhausts_the_budget() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    assert_eq!(
        client.leased_test_retained(),
        (0, 0),
        "adoption prunes only frames its adopted end covers, so none is retained"
    );
    assert_eq!(released.len(), 1, "the one frame was released once");
    assert_reads_back(&fixture, &fixture.batch(0), &released[0].1[0]);
}

/// A close whose resume runs into a lapsed lease reports the lapse, the real
/// cause, instead of the closing state. The lease lapses between two resume
/// steps, after the episode was admitted while the writer was still held.
#[test]
fn close_resume_with_a_lapsed_lease_reports_the_lapse() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
        .adopt_live_extent(epoch, token, cursor, true, false)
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
        .adopt_live_extent(epoch, token, cursor, true, false)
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
                scope.spawn(move || closer.adopt_live_extent(epoch, token, cursor, true, false));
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    // A rendezvous channel never accepts a send without a waiting receiver, so
    // every `try_send` reports a full reaper.
    let (sender, _receiver) = std::sync::mpsc::sync_channel(0);
    client.set_resume_writes(true, Some(sender));
    client.leased_test_fail_submit(libc::ENODEV);
    let refused = client.submit_leased_group(
        1,
        vec![fixture.batch(0)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    );
    let error = match refused {
        Err(error) => error,
        Ok(_) => panic!("a full reaper fails the resume"),
    };
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::Other,
        "reaper saturation is not a transient break: {error}"
    );
    assert!(
        error.to_string().contains("reaper cannot retire"),
        "the refusal names the reaper: {error}"
    );
    assert!(
        client.live_write_failed,
        "the writer fail-stops on a parked queue"
    );
    assert_eq!(
        counters(&fixture).resume_attempts,
        1,
        "a full reaper is not retried"
    );
    // A second detach must not replace the parked queue: the resume refuses
    // before it takes anything, so nothing is dropped on this thread.
    let again = client
        .resume_after_break(super::resume::BreakKind::Data)
        .expect_err("a parked queue refuses another detach");
    assert!(
        again.to_string().contains("already parked"),
        "the second detach is refused: {again}"
    );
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

/// Fill the first file through two extents, switch to the second file, and
/// write `extra` frames into the new current extent. Returns the closing extent
/// (four written frames, not closed at the owner) and the current one.
fn rollover_with_current_frames(
    fixture: &Fixture,
    client: &mut Client,
    released: &mut Vec<(u64, Vec<crate::distributed::tcp::DurableBatch>)>,
    extra: u64,
) -> (ExtentSnapshot, ExtentSnapshot) {
    // Four 4 KiB frames fill one 16 KiB extent, so eight fill the first 32 KiB
    // file through two extents.
    for sequence in 0..8 {
        submit(client, fixture, sequence);
        client
            .drain_leased_flights(released, None)
            .expect("each first-file frame completes");
    }
    // The ninth frame does not fit, so its submission switches extents: the
    // second extent of the first file becomes closing and the second file
    // becomes current.
    submit(client, fixture, 8);
    client
        .drain_leased_flights(released, None)
        .expect("the first frame of the second file completes");
    for sequence in 9..9 + extra {
        submit(client, fixture, sequence);
        client
            .drain_leased_flights(released, None)
            .expect("each second-file frame completes");
    }
    (closing_snapshot(client), current_snapshot(client))
}

/// A frame in a preleased successor is acknowledged before the owner promotes
/// that successor; on the synchronous tier the strict batch boundary answers
/// `NeedsPersistence` until the closing extent's close runs, while the live
/// read resolves the pinned successor directly (synchronizing its file). The
/// deterministic form of `write_survives_one_owner_connection_break`'s
/// rollover window: the new extent's first frame is already acknowledged and
/// the owner still has the old extent open.
#[test]
fn owner_read_serves_a_preleased_rollover_frame_on_the_synchronous_tier() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, current) = rollover_with_current_frames(&fixture, &mut client, &mut released, 0);
    assert_eq!(closing.cursor, closing.end, "the closing extent is full");
    assert_eq!(
        current.start, closing.end,
        "the acknowledged frame is in the preleased successor"
    );
    let (_, receipts) = released.last().expect("the successor's frame receipt");
    let receipt = receipts
        .first()
        .expect("one receipt for the successor frame");
    assert_reads_back(&fixture, &fixture.batch(8), receipt);
}

/// A break while one extent is closing resumes the closing extent first, then
/// the current one: the closing grant is probed and closed before the extent
/// that replaced it, every resend is byte-identical at its recorded offset, and
/// both extents reach the frontier their cursor proves.
#[test]
fn closing_extent_is_resumed_then_current() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, current) = rollover_with_current_frames(&fixture, &mut client, &mut released, 2);
    assert_eq!(
        current.start, closing.end,
        "the new extent starts where the closing one ends"
    );
    assert_eq!(
        closing.cursor, closing.end,
        "the closing extent holds four written frames"
    );
    assert_eq!(
        client.leased_test_retained().0,
        7,
        "the four closing frames and the three current frames wait for an adoption"
    );
    // Only what sits above the owner's frontier is owed a resend, so both the
    // tear and the expected counts follow it instead of a fixed layout.
    let closing_frontier = owner_frontier(&mut client, &closing);
    let current_frontier = owner_frontier(&mut client, &current);
    let owed_closing_bytes =
        usize::try_from(closing.cursor - closing_frontier).expect("bounded extent");
    let owed_current_bytes =
        usize::try_from(current.cursor - current_frontier).expect("bounded extent");
    assert!(
        owed_closing_bytes.is_multiple_of(4096) && owed_current_bytes.is_multiple_of(4096),
        "a resend tail is whole aligned frames"
    );
    let owed_closing = owed_closing_bytes / 4096;
    let owed_current = owed_current_bytes / 4096;
    assert!(
        owed_closing + owed_current >= 1,
        "the tear needs a frame above the owner's frontier, saw {closing_frontier}..{} and {current_frontier}..{}",
        closing.cursor,
        current.cursor
    );
    // The pre-break image of both unadopted tails, then their tear, so only a
    // byte-identical resend can restore what the coordinator acknowledged.
    let clean_closing = extent_bytes(
        &closing.path,
        closing_frontier,
        closing.cursor,
        closing.segment_bytes,
    );
    let clean_current = extent_bytes(
        &current.path,
        current_frontier,
        current.cursor,
        current.segment_bytes,
    );
    write_extent_bytes(
        &closing.path,
        closing_frontier,
        closing.segment_bytes,
        &vec![0u8; owed_closing_bytes],
    );
    write_extent_bytes(
        &current.path,
        current_frontier,
        current.segment_bytes,
        &vec![0u8; owed_current_bytes],
    );
    client.leased_test_fail_submit(libc::ENODEV);
    submit(&mut client, &fixture, 11);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the resumed submission completes");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume attempt");
    assert_eq!(counts.resume_rewrites, 1, "one rewrite episode");
    assert_eq!(
        counts.resume_frames,
        (owed_closing + owed_current) as u64,
        "the frames above each frontier are resent"
    );
    assert_eq!(
        client.leased_test_resume_targets(),
        vec!["closing", "current"],
        "the resume probes the closing extent before the current one"
    );
    assert!(
        client.live_leased.closing.is_none(),
        "the resume closed the closing extent and retired it"
    );
    let rewrites = client.leased_test_rewrites();
    assert_eq!(
        rewrites.len(),
        owed_closing + owed_current,
        "every unadopted frame was resent once"
    );
    let (closing_rewrites, current_rewrites) = rewrites.split_at(owed_closing);
    let mut expected = closing_frontier;
    for (token, start, len, _) in closing_rewrites {
        assert_eq!(
            *token, closing.token,
            "the first resends belong to the closing extent"
        );
        assert_eq!(
            *start, expected,
            "the closing resends ascend from its frontier"
        );
        assert_eq!(*len, 4096, "each resent frame is one aligned block");
        expected += u64::try_from(*len).expect("bounded frame");
    }
    assert_eq!(
        expected, closing.cursor,
        "the closing extent's resends cover its unadopted suffix"
    );
    let mut expected = current_frontier;
    for (token, start, len, _) in current_rewrites {
        assert_ne!(
            *token, closing.token,
            "the later resends belong to the current extent"
        );
        assert_eq!(
            *start, expected,
            "the current resends ascend from its frontier"
        );
        assert_eq!(*len, 4096, "each resent frame is one aligned block");
        expected += u64::try_from(*len).expect("bounded frame");
    }
    assert_eq!(
        expected, current.cursor,
        "the current extent's resends cover its unadopted suffix"
    );
    // Byte-identical: the tear is healed over the acknowledged image.
    assert_eq!(
        extent_bytes(
            &closing.path,
            closing_frontier,
            closing.cursor,
            closing.segment_bytes
        ),
        clean_closing,
        "the closing extent is resent byte-identically at its own offsets"
    );
    assert_eq!(
        extent_bytes(
            &current.path,
            current_frontier,
            current.cursor,
            current.segment_bytes
        ),
        clean_current,
        "the current extent is resent byte-identically at its own offsets"
    );
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the current extent's prefix");
    let (_, current_cursor, _, current_adopted) =
        client.leased_test_extent_ends().expect("an open extent");
    assert_eq!(
        current_adopted, current_cursor,
        "the current extent is adopted through its cursor"
    );
    assert_eq!(
        client.leased_test_retained(),
        (0, 0),
        "nothing is left to resend"
    );
    let owner = fixture.node.log_for_test(1);
    let adopted = owner.receipt_page(0, 32).expect("the owner's receipt page");
    assert_eq!(adopted.len(), 12, "twelve frames, one receipt each");
    for (index, receipt) in adopted.iter().enumerate() {
        assert_eq!(
            receipt.version().sequence,
            index as u64,
            "receipt {index} is the {index}th batch: no gap and no duplicate"
        );
    }
    assert_eq!(released.len(), 12, "every frame was released once");
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// The same resume when the owner applied the closing extent's close and its
/// reply died with the old session. The closing probe must accept the closed
/// summary, retire the extent, and rewrite only the current extent's unadopted
/// frames.
#[test]
fn closing_extent_with_a_lost_close_reply_is_resumed_then_current() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, current) = rollover_with_current_frames(&fixture, &mut client, &mut released, 2);
    let clean_closing = extent_bytes(
        &closing.path,
        closing.start,
        closing.cursor,
        closing.segment_bytes,
    );
    // The current extent is still preleased, so the owner cannot adopt it and its
    // frontier is its start. Tear the owed suffix now, before the close below
    // makes the extent open: the torn first frame then pins the frontier there.
    let current_frontier = owner_frontier(&mut client, &current);
    let owed_bytes = usize::try_from(current.cursor - current_frontier).expect("bounded extent");
    assert!(
        owed_bytes.is_multiple_of(4096),
        "a resend tail is whole aligned frames"
    );
    let owed = owed_bytes / 4096;
    assert!(
        owed >= 1,
        "the tear needs a frame above the owner's frontier, saw {current_frontier}..{}",
        current.cursor
    );
    let clean_current = extent_bytes(
        &current.path,
        current_frontier,
        current.cursor,
        current.segment_bytes,
    );
    write_extent_bytes(
        &current.path,
        current_frontier,
        current.segment_bytes,
        &vec![0u8; owed_bytes],
    );
    // The owner applies the close of the closing extent; the reply is received
    // here and dropped, as a session break drops the answer it produced.
    let lost = client
        .adopt_live_extent(1, closing.token, closing.cursor, true, false)
        .expect("the owner adopts and closes the closing extent");
    assert_eq!(
        lost.adoption.adopted_end, closing.cursor,
        "the owner closed the whole written prefix"
    );
    assert!(lost.adoption.closed, "the owner reports the extent closed");
    assert_eq!(
        client.leased_test_retained().0,
        7,
        "the coordinator still holds every frame of both extents"
    );
    assert_eq!(
        owner_frontier(&mut client, &current),
        current_frontier,
        "the torn first frame pins the current extent's frontier"
    );
    client.leased_test_fail_submit(libc::ENODEV);
    submit(&mut client, &fixture, 11);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the resumed submission completes");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume attempt");
    assert_eq!(counts.resume_rewrites, 1, "one rewrite episode");
    assert_eq!(
        counts.resume_frames, owed as u64,
        "only the current extent's unadopted frames are resent"
    );
    assert_eq!(
        client.leased_test_resume_targets(),
        vec!["closing", "current"],
        "the resume probes the closing extent before the current one"
    );
    assert!(
        client.live_leased.closing.is_none(),
        "the closed summary retired the closing extent"
    );
    let rewrites = client.leased_test_rewrites();
    assert_eq!(rewrites.len(), owed, "only the current extent was resent");
    let mut expected = current_frontier;
    for (token, start, len, _) in &rewrites {
        assert_ne!(
            *token, closing.token,
            "no frame of the closed extent is resent"
        );
        assert_eq!(
            *start, expected,
            "the current resends ascend from its frontier"
        );
        assert_eq!(*len, 4096, "each resent frame is one aligned block");
        expected += u64::try_from(*len).expect("bounded frame");
    }
    assert_eq!(
        expected, current.cursor,
        "the current extent's resends cover its unadopted suffix"
    );
    assert_eq!(
        extent_bytes(
            &current.path,
            current_frontier,
            current.cursor,
            current.segment_bytes
        ),
        clean_current,
        "the current extent is resent byte-identically at its own offsets"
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
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the current extent's prefix");
    assert_eq!(
        client.leased_test_retained(),
        (0, 0),
        "nothing is left to resend"
    );
    let owner = fixture.node.log_for_test(1);
    let adopted = owner.receipt_page(0, 32).expect("the owner's receipt page");
    assert_eq!(adopted.len(), 12, "twelve frames, one receipt each");
    for (index, receipt) in adopted.iter().enumerate() {
        assert_eq!(
            receipt.version().sequence,
            index as u64,
            "receipt {index} is the {index}th batch: no gap and no duplicate"
        );
    }
    assert_eq!(released.len(), 12, "every frame was released once");
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// The owner answers a no-op probe of the extent it preleased for the switch,
/// because that extent has adopted nothing yet. A probe past that extent's start
/// stays refused: only the open extent's scan may adopt frames.
#[test]
fn probe_of_a_preleased_extent_past_its_start_is_refused() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, current) = rollover_with_current_frames(&fixture, &mut client, &mut released, 1);
    assert!(
        client.live_leased.closing.is_some(),
        "the first extent of the switch is still closing at the owner"
    );
    // The preleased extent's real fresh state: nothing adopted, nothing closed.
    let fresh = client
        .adopt_live_extent(1, current.token, current.start, false, false)
        .expect("the preleased extent answers its own no-op probe");
    assert_eq!(
        fresh.adoption.adopted_end, current.start,
        "the preleased extent adopted nothing"
    );
    assert_eq!(fresh.adoption.receipt_count, 0, "no receipt is adopted");
    assert!(!fresh.adoption.closed, "the preleased extent is not closed");
    // One block past its start would claim adoption the owner never scanned.
    let refused = client
        .adopt_live_extent(1, current.token, current.start + 4096, false, false)
        .expect_err("only the open extent may adopt frames");
    assert!(
        refused.to_string().contains("foreign live extent"),
        "the refusal names the foreign extent: {refused}"
    );
    assert_eq!(
        current.start, closing.cursor,
        "the current extent is still the preleased successor"
    );
}

/// A closed summary whose frontier differs from what the coordinator wrote is
/// an identity mismatch, not a completed rollover: retiring the extent would
/// drop frames that still owe a resend, so the resume fails the database.
#[test]
fn closed_reply_with_a_different_adopted_end_fail_stops() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, _current) = rollover_with_current_frames(&fixture, &mut client, &mut released, 2);
    client
        .adopt_live_extent(1, closing.token, closing.cursor, true, false)
        .expect("the owner adopts and closes the closing extent");
    // The coordinator's recorded written end is now below the frontier the
    // owner closed, as a client that holds fewer frames than the owner adopted.
    client
        .live_leased
        .closing
        .as_mut()
        .expect("an extent is closing")
        .written_end -= 4096;
    client.leased_test_fail_submit(libc::ENODEV);
    let error = match client.submit_leased_group(
        1,
        vec![fixture.batch(11)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    ) {
        Err(error) => error,
        Ok(_) => panic!("a closed frontier the coordinator did not write is refused"),
    };
    assert!(
        error.to_string().contains("identity or frontier mismatch"),
        "the refusal names the mismatch: {error}"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "the refusal is not retried");
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
    assert_eq!(counts.resume_rewrites, 0, "nothing is rewritten");
    assert_eq!(
        client.leased_test_retained().0,
        7,
        "the retained frames are not dropped by a refused rollover"
    );
}

/// A resume resend allocates a completion id the stream never used. Reusing
/// one would let a late CQE of the original command settle the wrong frame, so
/// every resend id of several breaks must be new and appear exactly once.
#[test]
fn rewrite_ids_do_not_reuse_group_ids() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    // Four adopted frames put four ids into the stream.
    for sequence in 0..4 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first four frames complete");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first prefix");
    assert_eq!(
        client.leased_test_submitted_ids().len(),
        4,
        "four commands used four ids"
    );
    let mut seen = 0usize;
    for episode in 0..3u64 {
        let base = 4 + episode * 3;
        // Two frames above the owner's frontier, then a tear of exactly that
        // suffix: the resume must resend it, however far the frontier had run.
        for sequence in base..base + 2 {
            submit(&mut client, &fixture, sequence);
        }
        client
            .drain_leased_flights(&mut released, None)
            .expect("the two unadopted frames complete");
        let (_, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
        let extent = current_snapshot(&client);
        let frontier = owner_frontier(&mut client, &extent);
        let owed_bytes = usize::try_from(cursor - frontier).expect("bounded extent");
        assert!(
            owed_bytes.is_multiple_of(4096),
            "episode {episode}: a resend tail is whole aligned frames"
        );
        let owed = owed_bytes / 4096;
        assert!(
            owed >= 1,
            "episode {episode} needs a frame above the owner's frontier, saw {frontier}..{cursor}"
        );
        let torn = owned_bytes(&client, frontier, cursor);
        write_bytes(&client, frontier, &vec![0u8; torn.len()]);
        let entry = client.live_leased.next_flight_id;
        client.leased_test_fail_submit(libc::ENODEV);
        submit(&mut client, &fixture, base + 2);
        client
            .drain_leased_flights(&mut released, None)
            .expect("the resumed submission completes");
        let rewrites = client.leased_test_rewrites();
        assert_eq!(
            rewrites.len() - seen,
            owed,
            "episode {episode} resends exactly the frames above the frontier"
        );
        let used = client.leased_test_submitted_ids();
        let mut expected = frontier;
        for (_, start, len, id) in &rewrites[seen..] {
            assert_eq!(
                *start, expected,
                "episode {episode}: the resend keeps the recorded offset"
            );
            assert_eq!(*len, 4096, "episode {episode}: one aligned block");
            assert!(
                *id > entry,
                "episode {episode}: resend id {id} must be above the {entry} ids in use at entry"
            );
            assert_eq!(
                used.iter().filter(|candidate| *candidate == id).count(),
                1,
                "episode {episode}: resend id {id} is used exactly once"
            );
            expected += *len as u64;
        }
        assert_eq!(
            expected, cursor,
            "episode {episode}: the resends cover the unadopted suffix"
        );
        seen = rewrites.len();
        client
            .settle_leased_extent(&mut released, None)
            .expect("the owner adopts the recovered suffix");
    }
    // Across the whole stream no completion id was ever used twice.
    let ids = client.leased_test_submitted_ids();
    for (position, id) in ids.iter().enumerate() {
        assert_eq!(
            ids[..position]
                .iter()
                .filter(|candidate| *candidate == id)
                .count(),
            0,
            "id {id} is reused at position {position}"
        );
    }
    assert_eq!(
        counters(&fixture).resume_rewrites,
        3,
        "the stream ran three rewrite episodes"
    );
}

/// The owner applied an adoption but its reply was lost, so the coordinator's
/// adopted end is behind the owner's frontier. The resume's adopted-end query
/// proves that frontier: it resends nothing, duplicates no receipt and leaves
/// no gap, and every acknowledged batch reads back.
#[test]
fn lost_adoption_reply_is_idempotent() {
    let fixture = Fixture::single_partition(DurabilityTier::Native, 64 * 1024);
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
    assert_eq!(
        client.leased_test_retained().0,
        2,
        "the two later frames wait for an adoption"
    );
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
        .adopt_live_extent(1, token, cursor, false, false)
        .expect("the owner adopts the written window");
    assert_eq!(
        lost.adoption.adopted_end, cursor,
        "the owner is ahead of the coordinator's adopted end of {adopted_end}"
    );
    assert_eq!(
        client.leased_test_retained().0,
        2,
        "the lost reply leaves the coordinator's retained set unchanged"
    );
    // The queue is lost before the next submission, so only the resume's probe
    // can prove the owner's frontier.
    client.leased_test_fail_submit(libc::ENODEV);
    submit(&mut client, &fixture, 6);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the resumed submission completes");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume attempt");
    assert_eq!(
        counts.resume_rewrites, 0,
        "the adopted-end query answers the frontier, so nothing is resent"
    );
    assert_eq!(counts.resume_frames, 0, "no frame was resent");
    assert_eq!(
        client.leased_test_retained().0,
        1,
        "only the retried frame stays retained until the owner adopts it"
    );
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the retried frame");
    assert_eq!(
        client.leased_test_retained(),
        (0, 0),
        "the declaration adopted every frame"
    );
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
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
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
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    let (closing, current) = rollover_with_current_frames(&fixture, &mut client, &mut released, 2);
    let clean_closing = extent_bytes(
        &closing.path,
        closing.start,
        closing.cursor,
        closing.segment_bytes,
    );
    let clean_current = extent_bytes(
        &current.path,
        current.start,
        current.cursor,
        current.segment_bytes,
    );
    // The session that broke had sent the close of the closing extent; the
    // owner is still executing it when the resume declares. Both helper
    // sessions exist before the close starts: a new session waits for in-flight
    // stream work, so it could not connect while the close is held.
    let log = fixture.node.log_for_test(1);
    let mut closer = fixture.client();
    let mut probe = fixture.client();
    let (entered, close_resume) = log.pause_live(LivePausePoint::CloseSuffix);
    // Tear the current extent so its unadopted frames owe a resend.
    write_extent_bytes(
        &current.path,
        current.start,
        current.segment_bytes,
        &vec![0u8; usize::try_from(current.cursor - current.start).expect("bounded extent")],
    );
    let (notified, notifies) = std::sync::mpsc::sync_channel(2);
    client.leased_test_notify_close_in_progress(notified);
    let (at_declaration, declaration) = std::sync::mpsc::sync_channel(1);
    let (release_declaration, at_declaration_release) = std::sync::mpsc::sync_channel(1);
    client.leased_test_pause_before_declaration(at_declaration, at_declaration_release);
    client.leased_test_fail_submit(libc::ENODEV);
    // Start the owner's close once the resume has probed and rewritten, hold it
    // at its suffix scan across the declaration, and release it once the resume
    // is waiting on it. A new session could not connect while it is held.
    let drained = std::thread::scope(|scope| {
        let helper = scope.spawn(move || {
            declaration
                .recv_timeout(PROGRESS_CAP)
                .expect("the resume reached its declaration");
            let close = scope.spawn(move || {
                closer.adopt_live_extent(1, closing.token, closing.cursor, true, false)
            });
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
        submit(&mut client, &fixture, 11);
        let drained = client.drain_leased_flights(&mut released, None);
        let (closed, met) = helper.join().expect("the helper thread panicked");
        // The owner answers a second close with the typed retry-later refusal
        // while it executes the first one.
        let refused = probe
            .adopt_live_extent(1, closing.token, closing.cursor, true, false)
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
        [7],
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
    // Byte-identical: the current extent's tear is healed over its image, and
    // the close adopted the closing extent without rewriting it.
    assert_eq!(
        extent_bytes(
            &current.path,
            current.start,
            current.cursor,
            current.segment_bytes
        ),
        clean_current,
        "the current extent is resent byte-identically at its own offsets"
    );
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
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the current extent's prefix");
    assert_eq!(
        client.leased_test_retained(),
        (0, 0),
        "nothing is left to resend"
    );
    let owner = fixture.node.log_for_test(1);
    let adopted = owner.receipt_page(0, 32).expect("the owner's receipt page");
    assert_eq!(adopted.len(), 12, "twelve frames, one receipt each");
    for (index, receipt) in adopted.iter().enumerate() {
        assert_eq!(
            receipt.version().sequence,
            index as u64,
            "receipt {index} is the {index}th batch: no gap and no duplicate"
        );
    }
    assert_eq!(released.len(), 12, "every frame was released once");
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// A lapsed lease stops a rewrite between two frames: the first resend is
/// submitted, the lapse lands, and the per-frame check refuses the next one
/// before its command is submitted. The withheld completions keep the torn
/// frames owed, so the rewrite step cannot skip the check.
#[test]
fn lapsed_lease_stops_the_rewrite_between_frames() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    for sequence in 0..4 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the four adopted frames complete");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first prefix");
    for sequence in 4..7 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the three unadopted frames complete");
    let (_, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let extent = current_snapshot(&client);
    let frontier = owner_frontier(&mut client, &extent);
    let owed_bytes = usize::try_from(cursor - frontier).expect("bounded extent");
    assert!(
        owed_bytes.is_multiple_of(4096),
        "a resend tail is whole aligned frames"
    );
    let owed = owed_bytes / 4096;
    assert!(
        owed >= 2,
        "the test needs two frames above the owner's frontier, saw {frontier}..{cursor}"
    );
    let clean = owned_bytes(&client, frontier, cursor);
    write_bytes(&client, frontier, &vec![0u8; clean.len()]);
    // The lapse lands after the first resend, at the boundary before the second.
    let validity = std::sync::Arc::new(LeaseValidity::fresh_for_test());
    client.set_lease_validity(std::sync::Arc::clone(&validity));
    client.leased_test_lapse_lease_after_rewrite(1, validity);
    client.leased_test_fail_submit(libc::ENODEV);
    let error = match client.submit_leased_group(
        1,
        vec![fixture.batch(7)],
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
    let rewrites = client.leased_test_rewrites();
    assert_eq!(
        rewrites.len(),
        1,
        "only the frame before the lapse is resent, saw {rewrites:?}"
    );
    assert_eq!(
        client.leased_test_attempt_steps(),
        [3, 2],
        "the first attempt stops at the rewrite step and the retry at its probe"
    );
    assert_eq!(
        client.leased_test_retained().0,
        owed,
        "the owed frames are untouched by the refused resume"
    );
    // The first frame is healed; every frame after the lapse is still torn.
    assert_eq!(
        owned_bytes(&client, frontier, cursor),
        [clean[..4096].to_vec(), vec![0u8; clean.len() - 4096]].concat(),
        "no frame after the lapse is written"
    );
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 2, "one attempt and its retry");
    assert_eq!(counts.resume_refused, 1, "the refusal is counted");
    assert_eq!(counts.resume_rewrites, 0, "no rewrite episode completed");
}

/// A prelease whose reply is lost repeats the same grant: the resume's grant of
/// the successor extent is answered with the reservation the owner already
/// holds, so the switch continues writing into it instead of fail-stopping, and
/// no second extent is allocated.
#[test]
fn lost_prelease_reply_is_answered_with_the_same_reservation() {
    let fixture = Fixture::new(DurabilityTier::Native, 16384);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    // The lease install preleases the successor. The reply is harvested and
    // lost, as a session break loses it, so the owner holds it and the client
    // does not.
    client.leased_test_drop_next_prelease_reply();
    for sequence in 0..4 {
        submit(&mut client, &fixture, sequence);
    }
    client
        .drain_leased_flights(&mut released, None)
        .expect("the four frames complete");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the prefix");
    let lost = client
        .leased_test_lost_prelease()
        .expect("the prelease reply was lost");
    let (start, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    assert_eq!(cursor, start + 4 * 4096, "the first extent is full");
    assert_eq!(
        lost.extent.start, cursor,
        "the lost reply named the successor extent"
    );
    assert!(
        !client.leased_test_ahead_state().1,
        "the lost reply leaves the client without a reservation"
    );
    // The next frame loses the queue: the resume grants the successor again and
    // the switch must continue into the reservation the owner already holds.
    client.leased_test_fail_submit(libc::ENODEV);
    submit(&mut client, &fixture, 4);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the resumed submission completes");
    let current = client.live_leased.current.as_ref().expect("an open extent");
    assert_eq!(
        current.lease.extent, lost.extent,
        "the switch uses the extent the lost reply named, with no second grant"
    );
    assert_eq!(
        current.lease.binding, lost.binding,
        "the repeated reply names the same binding"
    );
    assert_eq!(
        current.lease.tier, lost.tier,
        "the repeated reply names the same tier"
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
    assert_eq!(released.len(), 5, "every frame was released once");
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// A namespace open that reports the deleting controller is the first evidence
/// a real controller loss produces, and it arrives before any submission can
/// return `EIO`. It must take the same data break: one resume, the unadopted
/// suffix rewritten byte-identically, and no fail-stop.
#[test]
fn a_verify_report_of_a_dead_controller_resumes_before_any_eio() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    tear_retained_tail(&client, cursor);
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
        .expect("the owner adopts the rewritten suffix");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume episode");
    assert_eq!(
        counts.resume_rewrites, 1,
        "the unadopted frame is rewritten"
    );
    assert_eq!(counts.resume_frames, 1, "exactly one frame was resent");
    assert_eq!(counts.resume_refused, 0, "the resume was not refused");
    assert!(
        !client.live_write_failed,
        "a resumed verify failure never poisons the writer"
    );
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "the rewritten suffix is byte-identical"
    );
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// A sampled group takes the extra `submit_pending_write` syscall. A controller
/// lost on that syscall must resume exactly as an untraced submission does;
/// tracing must not change the outcome of the same kernel error.
#[test]
fn a_sampled_group_resumes_a_lost_controller_on_submit() {
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
    let mut client = resumed_writer(&fixture);
    let mut released = Vec::new();
    submit(&mut client, &fixture, 0);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the first frame completes");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the first frame");
    client.leased_test_controller_lost(true);
    client.leased_test_fail_pending_submit(libc::EIO);
    let timeline = WriteTimeline::default();
    timeline.arm(1, 1).expect("the timeline arms one sample");
    let batch = fixture.batch(1);
    let sample = timeline.begin(0).expect("the sampled operation begins");
    timeline.operation(sample, batch.id().operation);
    timeline.batch(batch.id().operation, batch.version());
    let receipts = client
        .submit_and_drain_leased_group(1, vec![batch], &timeline, 2)
        .expect("the sampled group resumes the lost controller");
    assert_eq!(receipts.len(), 1, "one durable batch");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume episode");
    assert_eq!(counts.resume_refused, 0, "the resume was not refused");
    assert!(
        !client.live_write_failed,
        "a resumed sampled submit never poisons the writer"
    );
    assert_reads_back(&fixture, &fixture.batch(1), &receipts[0]);
}

/// The first connect the pool makes for a write queue can fail while it
/// verifies the controller it created. That is the same data break as a failed
/// submission, and the resume must rewrite the unadopted suffix through the
/// controller it reconnects.
#[test]
fn a_lost_acquire_resumes_the_write() {
    use crate::distributed::nvmeof::live_connect::LiveConnectTarget;
    use crate::distributed::nvmeof::live_connect::{LiveConnectionRegistry, RegistryMode};
    use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    // One written, released, unadopted frame gives the resume a suffix.
    submit(&mut client, &fixture, 1);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the second frame completes");
    let (start, cursor, _, _) = client.leased_test_extent_ends().expect("an open extent");
    let clean = owned_bytes(&client, start, cursor);
    tear_retained_tail(&client, cursor);
    // The next rebind's first connect verifies a controller the kernel stopped.
    client.live_writer = None;
    pool.fail_next_connect_lost();
    submit(&mut client, &fixture, 2);
    client
        .drain_leased_flights(&mut released, None)
        .expect("the lost acquire is resumed");
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the rewritten suffix");
    let counts = counters(&fixture);
    assert_eq!(counts.resume_attempts, 1, "one resume episode");
    assert_eq!(
        counts.resume_rewrites, 1,
        "the unadopted frame is rewritten"
    );
    assert_eq!(counts.resume_frames, 1, "exactly one frame was resent");
    assert!(
        !client.live_write_failed,
        "a resumed acquire failure never poisons the writer"
    );
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "the rewritten suffix is byte-identical"
    );
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
    client.live_writer = None;
    client.live_pool = None;
    pool.shutdown(Instant::now() + std::time::Duration::from_secs(1))
        .expect("the pooled lease is released");
}

/// A definitive target connect rejection with no controller present is a
/// transient break: the write resumes through the pool and rewrites the
/// unadopted suffix byte-identically in both frame layouts.
#[test]
fn a_definitive_acquire_rejection_resumes_the_write() {
    use crate::distributed::nvmeof::live_connect::LiveConnectTarget;
    use crate::distributed::nvmeof::live_connect::{LiveConnectionRegistry, RegistryMode};
    use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    use crate::distributed::remote_db::FramePacking;
    for packing in [FramePacking::Off, FramePacking::Pack] {
        let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
        let mut client = resumed_writer(&fixture);
        client.set_frame_packing(packing);
        let mut released = Vec::new();
        submit(&mut client, &fixture, 0);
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
        let registry =
            LiveConnectionRegistry::open(&dir.path().join("registry"), RegistryMode::Retire)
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
        let retained = client.leased_test_retained().1 as u64;
        if retained <= cursor {
            tear_retained_tail(&client, cursor);
        } else {
            // A packed page write retains its whole page even when the frame
            // ends inside it; zero the page at the extent start instead.
            let extent = client.live_leased.current.as_ref().expect("an open extent");
            let segment = extent.lease.extent.segment.bytes;
            let path = extent.lease.extent.segment.path.clone();
            write_extent_bytes(
                &path,
                extent.lease.extent.start,
                segment,
                &vec![0u8; retained as usize],
            );
        }
        client.live_writer = None;
        pool.fail_next_connect_rejected_for_test();
        submit(&mut client, &fixture, 2);
        client
            .drain_leased_flights(&mut released, None)
            .expect("the definitive acquire rejection is resumed");
        client
            .settle_leased_extent(&mut released, None)
            .expect("the owner adopts the rewritten suffix");
        let counts = counters(&fixture);
        assert_eq!(counts.resume_attempts, 1, "one resume episode");
        assert_eq!(
            counts.resume_rewrites, 1,
            "the unadopted frame is rewritten"
        );
        assert_eq!(counts.resume_frames, 1, "exactly one frame was resent");
        assert_eq!(counts.resume_refused, 0, "the resume was not refused");
        assert!(
            !client.live_write_failed,
            "a resumed definitive acquire rejection never poisons the writer"
        );
        assert_eq!(
            owned_bytes(&client, start, cursor),
            clean,
            "the rewritten suffix is byte-identical"
        );
        for (sequence, (_, receipts)) in released.iter().enumerate() {
            assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
        }
        client.live_writer = None;
        client.live_pool = None;
        pool.shutdown(Instant::now() + std::time::Duration::from_secs(1))
            .expect("the pooled lease is released");
    }
}

/// The episode's ceiling is not the lease: a stamp renewed after the break
/// admits a step the copy taken at break detection would refuse. The frozen
/// deadline is passed as a ceiling on purpose, so the contrast is observable
/// without a clock or a sleep.
#[test]
fn a_lease_renewed_mid_episode_admits_a_step_the_frozen_copy_refuses() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    use std::time::Duration;
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    use std::time::Duration;
    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
        .recv_timeout(Duration::from_secs(5))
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
            Duration::from_secs(2),
            fixture.config.partition.clone(),
            &shape,
        );
        // The Status no longer joins the flush barrier: it answers while the
        // syncer is parked, long before the barrier could complete.
        let status = status_done
            .recv_timeout(Duration::from_secs(2))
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
            probed.durability_tier, status.durability_tier,
            "the probe reports the same configured write tier"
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
    use std::time::Duration;
    // The non-default tier proves the probe stamps the configured value, not
    // the inventory default that `status_snapshot` leaves.
    let fixture = Fixture::new(DurabilityTier::Synchronous, 64 * 1024);
    let shape = crate::key_shape::KeyShape::from_yaml(&fixture.config.shape_yaml).unwrap();
    let mut probe = Client::connect_probe(
        &fixture.endpoint,
        &fixture.tls,
        Duration::from_secs(2),
        fixture.config.partition.clone(),
        &shape,
    )
    .expect("the probe handshake is accepted as the first request");
    assert_eq!(
        probe.connected_status().durability_tier,
        DurabilityTier::Synchronous,
        "the probe stamps the configured write tier"
    );
    let status_client = fixture.client();
    assert_eq!(
        status_client.connected_status().durability_tier,
        DurabilityTier::Synchronous,
        "a Status handshake reports the same tier"
    );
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
/// parked, it is renewed before the state-changing steps run, and the rewritten
/// frame is byte-identical.
#[test]
fn a_slow_owner_probe_past_the_lease_window_heals() {
    use crate::distributed::remote_db::coordinator_lease::LeaseValidity;
    use crate::distributed::test_bounds::PROGRESS_CAP;
    use std::sync::Mutex;
    use std::sync::mpsc;
    use std::time::Duration;

    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    // Tear the retained tail so the owner can prove only the prefix below it and
    // the resume owes a rewrite.
    tear_retained_tail(&client, cursor);
    // A short lease: it lapses while the probe is parked at the owner.
    let validity = Arc::new(LeaseValidity::fresh_for_test());
    validity.renew_for_test(Duration::from_millis(1_500));
    client.set_lease_validity(Arc::clone(&validity));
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

    // The resume runs on this thread inside the submission. The helper waits
    // until the lease has really lapsed under the parked probe, renews it so the
    // state-changing steps pass, and then lets the owner answer.
    std::thread::scope(|scope| {
        let helper = scope.spawn(move || {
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
            validity.renew_for_test(Duration::from_secs(30));
            // Dropping the sender releases the parked owner so the probe is
            // answered; the renewal above already made the lease valid again.
            drop(owner_release);
        });
        client.leased_test_fail_submit(libc::ENODEV);
        submit(&mut client, &fixture, 6);
        client
            .drain_leased_flights(&mut released, None)
            .expect("the resumed submission completes");
        helper.join().expect("the helper thread panicked");
    });
    client
        .settle_leased_extent(&mut released, None)
        .expect("the owner adopts the recovered suffix");
    let counts = counters(&fixture);
    assert!(
        counts.resume_frames > 0,
        "the resume rewrote the unadopted suffix, saw {} frames",
        counts.resume_frames
    );
    assert_eq!(
        owned_bytes(&client, start, cursor),
        clean,
        "the rewrite is byte-identical at identical offsets"
    );
    for (sequence, (_, receipts)) in released.iter().enumerate() {
        assert_reads_back(&fixture, &fixture.batch(sequence as u64), &receipts[0]);
    }
}

/// A dead owner never answers the adoption probe. The probe is capped by the
/// episode ceiling, not healed: the episode fails at the ceiling and no frame
/// is rewritten, so a dead owner still fail-stops instead of living forever.
/// The lease check stays on the state-changing steps, so a lease that lapsed
/// under a parked probe also refuses the next write; that refusal is the
/// existing `lease_lapse_between_resume_steps_fail_stops_and_recovers_a_prefix`
/// guarantee, reached here without a rewrite ever being submitted.
#[test]
fn a_dead_owner_probe_fails_at_the_ceiling() {
    use std::sync::Mutex;
    use std::sync::mpsc;

    let fixture = Fixture::new(DurabilityTier::Native, 64 * 1024);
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
    client.leased_test_fail_submit(libc::ENODEV);
    let error = match client.submit_leased_group(
        1,
        vec![fixture.batch(1)],
        &WriteTimeline::default(),
        2,
        true,
        false,
    ) {
        Err(error) => error,
        Ok(_) => panic!("a dead owner never heals the resume"),
    };
    let text = error.to_string();
    assert!(
        text.contains("original break:") && text.contains("request=submit_frame"),
        "the record must name the break and the interrupted request: {text}"
    );
    assert!(
        text.contains("resume:"),
        "the record must keep the resume's own error: {text}"
    );
    let counts = counters(&fixture);
    assert_eq!(
        counts.resume_rewrites, 0,
        "a dead owner's probe fails before any rewrite episode"
    );
    assert_eq!(
        counts.resume_frames, 0,
        "a dead owner's probe fails before any frame is rewritten, saw {}",
        counts.resume_frames
    );
    assert!(
        counts.resume_attempts >= 1,
        "the resume ran against the dead owner"
    );
    drop(owner_release);
}
