use super::*;

/// Abandoning a queue frees the buffers that its queued entries name, so no
/// later call may hand those entries to the kernel.
#[test]
fn an_abandoned_queue_never_enters_the_kernel_again() {
    let (_dir, mut io) = fixture();
    let _ = write_pattern(&mut io, 0, 5);
    let plan = io.plan_read_request(&[(0, 8)]).unwrap();
    io.submit_planned_reads_deferred(1, plan, Instant::now() + PROGRESS_CAP)
        .unwrap();
    assert!(io.abandon_unsubmitted());
    assert!(!io.submit_pending_write().unwrap());
    assert!(io.wait(Duration::from_millis(1)).is_err());
    assert!(io.shutdown().unwrap().is_empty());
    assert_eq!(io.ring.queued(), 1, "the entry stays in the queue");
}

#[test]
fn wait_times_out_idle_and_submits_without_harvesting() {
    let (_dir, mut io) = fixture();
    let timeout = Duration::from_millis(10);
    let started = Instant::now();
    assert!(!io.wait(timeout).unwrap());
    assert!(started.elapsed() >= timeout);
    let deadline = Instant::now() + Duration::from_secs(10);
    // Internal submit keeps SQEs queued, unlike the eager public read API.
    let reads = io
        .plan_reads(io.namespace.as_ref().unwrap().bytes, &[(20, 4), (40, 4)])
        .unwrap();
    assert_eq!(
        io.submit(0, reads, None, deadline, Instant::now()).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert_eq!(io.stats().submissions, 0);
    assert!(io.wait(Duration::from_secs(10)).unwrap());
    assert_eq!(io.stats().submissions, 1);
    assert_eq!(io.stats().completions, 0);
    assert_eq!(io.outstanding(), 1);
    assert!(io.queued.is_empty());
    assert!(io.operations.values().all(|op| op.submitted.is_some()));
    assert!(matches!(
        completion(&mut io).result,
        Ok(LiveIoResult::Reads(_))
    ));
    assert_eq!(io.stats().completions, 1);
    // Also exercise the eager public API without a preceding progress.
    io.submit_reads(2, &[(0, 1)], deadline).unwrap();
    assert!(io.wait(Duration::from_secs(10)).unwrap());
    assert_eq!(completion(&mut io).id, 2);
}

/// The inline read leaves its SQE queued and its waiting enter posts the SQE
/// and waits for the CQE in one `io_uring_enter`. A separate submit enter first
/// would be two enters for one read.
#[test]
fn deferred_read_wait_carries_its_submission_in_one_enter() {
    let (_dir, mut io) = fixture();
    let expected = write_pattern(&mut io, 0, 21);
    let before = io.stats();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = io.plan_read_request(&[(20, 16)]).unwrap();
    assert_eq!(
        io.submit_planned_reads_deferred(1, plan, deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    assert_eq!(
        (io.stats().enters, io.stats().submissions),
        (before.enters, before.submissions),
        "a deferred submission leaves the SQE queued without an enter"
    );
    assert!(io.wait(Duration::from_secs(10)).unwrap());
    assert_eq!(
        io.stats().enters - before.enters,
        1,
        "one enter posts the SQE and waits for its CQE"
    );
    assert_eq!(io.stats().submissions - before.submissions, 1);
    assert_eq!(io.stats().submit_calls - before.submit_calls, 1);
    let mut completions = io.progress().unwrap();
    assert_eq!(completions.len(), 1, "the read retires exactly once");
    let LiveIoResult::Reads(records) = completions.remove(0).result.unwrap() else {
        panic!("expected a read completion")
    };
    assert_eq!(&records[0][..], &expected[20..36]);
    assert_eq!(
        io.stats().enters - before.enters,
        1,
        "harvesting a posted CQE enters nothing"
    );
    assert!(io.shutdown().unwrap().is_empty());
}

/// A zero-timeout wait that carries a submission reports a timeout as
/// `Ok(false)`, never as a submission error: the SQE was consumed and the
/// request stays open.
#[test]
fn deferred_read_wait_timeout_is_not_a_submission_error() {
    let (_dir, mut io) = fixture();
    let _ = write_pattern(&mut io, 0, 22);
    let before = io.stats();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = io.plan_read_request(&[(0, 8)]).unwrap();
    io.submit_planned_reads_deferred(1, plan, deadline).unwrap();
    assert!(io.wait(Duration::ZERO).is_ok());
    assert_eq!(io.stats().enters - before.enters, 1);
    assert_eq!(io.stats().submissions - before.submissions, 1);
    assert_eq!(io.stats().errors, before.errors);
    assert_eq!(io.stats().timeouts, before.timeouts);
    let drained = io.shutdown().unwrap();
    assert_eq!(
        drained
            .iter()
            .filter(|completion| completion.result.is_err())
            .count(),
        0,
        "a wait timeout is not a verdict on the read"
    );
}

/// An enter that the kernel refuses while it carries a submission is a
/// submission error. The queued SQE stays queued and the request keeps that
/// error, rather than the failure passing as a wait timeout.
#[test]
fn refused_merged_enter_is_a_submission_error() {
    let (_dir, mut io) = fixture();
    let _ = write_pattern(&mut io, 0, 23);
    let before = io.stats();
    let deadline = Instant::now() + Duration::from_secs(10);
    let plan = io.plan_read_request(&[(0, 8)]).unwrap();
    io.submit_planned_reads_deferred(7, plan, deadline).unwrap();
    io.override_enter_result(libc::EIO);
    let error = io
        .wait(Duration::from_secs(10))
        .expect_err("a refused submit must not pass as a wait timeout");
    assert!(
        matches!(&error, LiveIoError::Io(error) if error.raw_os_error() == Some(libc::EIO)),
        "unexpected error: {error:?}"
    );
    assert_eq!(io.stats().errors, before.errors + 1);
    assert_eq!(
        io.stats().timeouts,
        before.timeouts,
        "a refused submit is not a deadline expiry"
    );
    assert_eq!(io.stats().enters - before.enters, 1);
    assert_eq!(
        io.stats().submissions,
        before.submissions,
        "the refused enter consumed no SQE"
    );
    // The next progress call still submits the queued SQE, and the request
    // reports the submission error it was marked with.
    let drained = io.shutdown().unwrap();
    assert_eq!(drained.len(), 1, "the queued read still retires");
    assert!(
        matches!(&drained[0].result, Err(LiveIoError::Io(_))),
        "the request keeps its submission error: {:?}",
        drained[0].result
    );
}
