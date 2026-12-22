//! Write-window default: withheld packed frames always make progress.
//!
//! The tests hold real page-write completions and observe the worker's
//! decision through its counters and queues, never through elapsed time.

use super::*;
use crate::distributed::remote_db::FramePacking;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + PROGRESS_CAP;
    while !condition() {
        assert!(Instant::now() < deadline, "{what}");
        thread::yield_now();
    }
}

fn start_worker(fixture: &Fixture, client: Client) -> (ClientWorker, Arc<AtomicBool>) {
    let completion = write_core::test_completion::TestCompletion::new(
        16.max(crate::distributed::tcp::APPEND_COMMAND_WINDOW),
    );
    worker_with_completion(
        fixture,
        client,
        16,
        Arc::new(std::sync::OnceLock::new()),
        (completion.clone(), completion),
        true,
        None,
        LeasedSealPolicy::default(),
    )
}

fn packed_client(fixture: &Fixture) -> Client {
    let mut client = fixture.writer();
    client.set_frame_packing(FramePacking::Pack);
    client
}

fn receive(reply: mpsc::Receiver<Result<Vec<DurableBatch>, LocalDbError>>) -> Vec<DurableBatch> {
    reply
        .recv_timeout(PROGRESS_CAP)
        .expect("the owner worker answers")
        .expect("the write succeeds")
}

/// A small frame wholly inside the in-flight page is withheld, the next small
/// frame joins it, and both release as one merged frame after the page write
/// completes. Without the gate the worker submits a second frame that records
/// an overlap wait.
#[test]
fn packed_worker_withholds_and_coalesces_overlapping_small_frames() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = packed_client(&fixture);
    let page_id = client.leased_test_next_flight_id() + 2;
    client.leased_test_hold_completions(&[page_id]);
    let (worker, failure) = start_worker(&fixture, client);

    let first = worker.enqueue(1, vec![fixture.batch(0)]).expect("queued");
    wait_until("the first page write is in flight", || {
        let client = worker.client.lock();
        client.leased_test_packed_inflight_len() == 1 && client.leased_test_slots_len() == 1
    });
    let second = worker.enqueue(1, vec![fixture.batch(1)]).expect("queued");
    let third = worker.enqueue(1, vec![fixture.batch(2)]).expect("queued");
    wait_until("the worker withholds an overlapping frame", || {
        let client = worker.client.lock();
        client.leased_test_packed_seal_withhelds() > 0 || client.leased_test_slots_len() > 1
    });
    {
        let client = worker.client.lock();
        assert!(
            client.leased_test_packed_seal_withhelds() > 0,
            "the seal gate did not withhold the overlapping frame"
        );
        assert_eq!(
            client.leased_test_slots_len(),
            1,
            "only the first frame is sealed while its page write is in flight"
        );
        assert!(
            client.leased_test_packed_waits_len() == 0,
            "a withheld frame records no overlap wait"
        );
    }
    worker.client.lock().leased_test_release_held();
    for reply in [first, second, third] {
        assert_eq!(receive(reply).len(), 1, "every batch gets its receipt");
    }
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.leased_frames, 2,
        "the two withheld batches release in one merged frame"
    );
    assert_eq!(
        counts.leased_packed_page_overlap_waits, 0,
        "no frame waited on an in-flight page"
    );
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

/// A large frame whose end passes the in-flight page starts fresh page writes
/// while that page is still in flight, and only the shared boundary page is
/// rewritten when the older write completes.
#[test]
fn packed_worker_keeps_large_frames_pipelined_and_rewrites_only_the_hole() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = packed_client(&fixture);
    let first_page = client.leased_test_next_flight_id() + 2;
    let second_page = first_page + 2;
    client.leased_test_hold_completions(&[first_page, second_page]);
    let (worker, failure) = start_worker(&fixture, client);

    let first = worker
        .enqueue(1, vec![fixture.big_batch(1)])
        .expect("queued");
    wait_until("the first big page write is in flight", || {
        worker.client.lock().leased_test_packed_inflight_len() == 1
    });
    let second = worker
        .enqueue(1, vec![fixture.big_batch(2)])
        .expect("queued");
    wait_until("the second big frame pipelines a fresh page write", || {
        let client = worker.client.lock();
        client.leased_test_slots_len() == 2 && client.leased_test_packed_inflight_len() == 2
    });
    {
        let client = worker.client.lock();
        assert_eq!(
            client.leased_test_packed_seal_withhelds(),
            0,
            "a large frame reaching past the in-flight page is not withheld"
        );
    }
    worker.client.lock().leased_test_release_held();
    assert_eq!(receive(first).len(), 1);
    assert_eq!(receive(second).len(), 1);
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(counts.leased_frames, 2, "both big frames release");
    assert_eq!(
        counts.leased_pages, 3,
        "frame 1, frame 2's fresh page write, and the shared hole page"
    );
    assert_eq!(
        counts.leased_packed_page_overlap_waits, 0,
        "no large frame waited in a slot for the hole"
    );
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

/// A failed page write fail-stops the worker and resolves the withheld group
/// unknown; it never hangs on a completion that will not come.
#[test]
fn packed_worker_reports_withheld_groups_unknown_on_error() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = packed_client(&fixture);
    let page_id = client.leased_test_next_flight_id() + 2;
    client.leased_test_hold_completions(&[page_id]);
    client.leased_test_fail_flight(page_id, -libc::EIO);
    let (worker, failure) = start_worker(&fixture, client);

    let first = worker.enqueue(1, vec![fixture.batch(0)]).expect("queued");
    wait_until("the failed page write is in flight", || {
        worker.client.lock().leased_test_packed_inflight_len() == 1
    });
    let withheld = worker.enqueue(1, vec![fixture.batch(1)]).expect("queued");
    wait_until("the second batch is withheld", || {
        worker.client.lock().leased_test_packed_seal_withhelds() > 0
    });
    worker.client.lock().leased_test_release_held();
    for (sequence, reply) in [first, withheld].into_iter().enumerate() {
        let error = reply
            .recv_timeout(PROGRESS_CAP)
            .expect("the fail-stop resolves the withheld group")
            .expect_err("a failed page write must not acknowledge");
        assert_eq!(
            error.uncertain_version,
            Some(fixture.batch(sequence as u64).version()),
            "batch {sequence} is reported unknown"
        );
    }
    assert!(failure.load(Ordering::Acquire));
    drop(worker);
}

/// Withheld groups seal and complete across an extent switch: the rollover
/// waits for the open page, the switch writes its marker, and every reply
/// succeeds.
#[test]
fn packed_worker_seals_withheld_groups_across_a_rollover() {
    let fixture = Fixture::new(20 * 1024);
    let mut client = packed_client(&fixture);
    client.leased_test_no_window(8);
    let first_page = client.leased_test_next_flight_id() + 2;
    let second_page = first_page + 2;
    client.leased_test_hold_completions(&[first_page, second_page]);
    let (worker, failure) = start_worker(&fixture, client);

    let first = worker
        .enqueue(1, vec![fixture.big_batch(1)])
        .expect("queued");
    wait_until("the first page write is in flight", || {
        worker.client.lock().leased_test_packed_inflight_len() == 1
    });
    let initial_start = worker
        .client
        .lock()
        .leased_test_extent_ends()
        .map(|(start, _, _, _)| start);
    let second = worker
        .enqueue(1, vec![fixture.big_batch(2)])
        .expect("queued");
    wait_until("the second fresh page write is in flight", || {
        worker.client.lock().leased_test_packed_inflight_len() == 2
    });
    let mut replies = vec![first, second];
    let third = worker
        .enqueue(1, vec![fixture.big_batch(3)])
        .expect("queued");
    replies.push(third);
    wait_until(
        "a frame is withheld behind the full page-write window",
        || {
            let client = worker.client.lock();
            client.leased_test_packed_seal_withhelds() > 0
        },
    );
    for sequence in 4..=6u64 {
        replies.push(
            worker
                .enqueue(1, vec![fixture.big_batch(sequence)])
                .expect("queued"),
        );
    }
    worker.client.lock().leased_test_release_held();
    for reply in replies {
        assert_eq!(receive(reply).len(), 1, "every frame releases");
    }
    let final_start = worker
        .client
        .lock()
        .leased_test_extent_ends()
        .map(|(start, _, _, _)| start);
    assert!(
        initial_start.is_some() && final_start != initial_start,
        "the extent rolled over: initial={initial_start:?} final={final_start:?}"
    );
    let counts = fixture.metrics.snapshot().counts;
    assert!(
        counts.leased_frames >= 1 && counts.leased_frames <= 6,
        "all six batches released in one or more frames"
    );
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

/// Withheld groups seal before a `DrainTo` control is acknowledged and before
/// close joins the worker; neither lifecycle event returns with a group lost.
#[test]
fn packed_worker_seals_withheld_groups_on_drain_and_close() {
    for close in [false, true] {
        let fixture = Fixture::new(64 * 1024);
        let mut client = packed_client(&fixture);
        let page_id = client.leased_test_next_flight_id() + 2;
        client.leased_test_hold_completions(&[page_id]);
        let (worker, failure) = start_worker(&fixture, client);

        let first = worker.enqueue(1, vec![fixture.batch(0)]).expect("queued");
        wait_until("the first page write is in flight", || {
            worker.client.lock().leased_test_packed_inflight_len() == 1
        });
        let withheld = worker.enqueue(1, vec![fixture.batch(1)]).expect("queued");
        wait_until("the second batch is withheld", || {
            worker.client.lock().leased_test_packed_seal_withhelds() > 0
        });
        let drain = if close {
            worker.sender.as_ref().expect("sender").close();
            None
        } else {
            let (reply, ack) = mpsc::sync_channel(1);
            worker
                .send(Command::DrainTo(fixture.batch(1).version(), reply))
                .expect("drain control queued");
            Some(ack)
        };
        worker.client.lock().leased_test_release_held();
        assert_eq!(receive(first).len(), 1);
        if let Some(ack) = drain {
            ack.recv_timeout(PROGRESS_CAP)
                .expect("the drain control answers")
                .expect("the drain control succeeds");
            // The drain answers only after it released the batch it names, so
            // that reply is there without a wait.
            let receipts = withheld
                .try_recv()
                .expect("the drain answered before the withheld batch")
                .expect("the write succeeds");
            assert_eq!(receipts.len(), 1);
        } else {
            assert_eq!(receive(withheld).len(), 1);
        }
        drop(worker);
        assert!(!failure.load(Ordering::Acquire));
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(counts.leased_frames, 2, "both batches released");
        assert_eq!(
            counts.leased_skip_markers, 1,
            "closing the extent writes one tail marker"
        );
    }
}

/// Explicit block layout stays page-aligned and never withholds; two frames
/// may be in flight together with the default window unchanged.
#[test]
fn block_layout_keeps_pipelining_without_withholding() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = fixture.writer();
    client.set_frame_packing(FramePacking::Off);
    client.leased_test_set_window(4);
    let first_write = client.leased_test_next_flight_id() + 1;
    let second_write = first_write + 1;
    client.leased_test_hold_completions(&[first_write, second_write]);
    let completion = write_core::test_completion::TestCompletion::new(
        16.max(crate::distributed::tcp::APPEND_COMMAND_WINDOW),
    );
    let (worker, failure) = worker_with_completion(
        &fixture,
        client,
        16,
        Arc::new(std::sync::OnceLock::new()),
        (completion.clone(), completion),
        true,
        None,
        LeasedSealPolicy::default(),
    );
    let first = worker.enqueue(1, vec![fixture.batch(0)]).expect("queued");
    wait_until("the first block frame is in flight", || {
        worker.client.lock().leased_test_slots_len() == 1
    });
    let second = worker.enqueue(1, vec![fixture.batch(1)]).expect("queued");
    wait_until("the second block frame pipelines", || {
        worker.client.lock().leased_test_slots_len() == 2
    });
    {
        let client = worker.client.lock();
        assert_eq!(
            client.leased_test_packed_seal_withhelds(),
            0,
            "block frames are never withheld"
        );
        assert_eq!(client.leased_write_window(), 4, "explicit window unchanged");
    }
    worker.client.lock().leased_test_release_held();
    assert_eq!(receive(first).len(), 1);
    assert_eq!(receive(second).len(), 1);
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}

/// Explicit window values still bound flights exactly: window 1 keeps one
/// frame in flight even with the packed gate active.
#[test]
fn explicit_window_one_still_serializes_packed_frames() {
    let fixture = Fixture::new(64 * 1024);
    let mut client = packed_client(&fixture);
    client.leased_test_set_window(1);
    let page_id = client.leased_test_next_flight_id() + 2;
    client.leased_test_hold_completions(&[page_id]);
    let (worker, failure) = start_worker(&fixture, client);
    let first = worker
        .enqueue(1, vec![fixture.big_batch(1)])
        .expect("queued");
    wait_until("the window-one frame is in flight", || {
        worker.client.lock().leased_test_packed_inflight_len() == 1
    });
    let second = worker
        .enqueue(1, vec![fixture.big_batch(2)])
        .expect("queued");
    wait_until("the second frame waits at the window", || {
        worker.accounting.formed_groups.lock().len() == 2
    });
    {
        let client = worker.client.lock();
        assert_eq!(client.leased_write_window(), 1, "explicit window one");
        assert_eq!(
            client.leased_test_slots_len(),
            1,
            "only one frame may be in flight"
        );
    }
    worker.client.lock().leased_test_release_held();
    assert_eq!(receive(first).len(), 1);
    assert_eq!(receive(second).len(), 1);
    drop(worker);
    assert!(!failure.load(Ordering::Acquire));
}
