//! The two write-path overlaps: a frame submitted before the previous frame's
//! receipts publish (F1a), and a caller whose batch already published reading
//! the lock-free floor mirror instead of the publisher mutex (F1b).
//!
//! Ordering comes from one-shot test hooks, the held-completion seam and the
//! write timeline's recorded instants, never from elapsed-time bounds.

use super::*;
use crate::distributed::write_timeline::{WriteTimelineExport, WriteTimelineStage};

/// A fixture whose leased writer admits one frame at a time, so the next
/// frame's slot comes only from harvesting the previous one. That is what makes
/// "submitted before published" observable instead of free.
fn single_flight_fixture() -> Fixture {
    Fixture::new_with_config(128, shape(), 2, |config| {
        config.live_nvme.leased_write_window = Some(1);
    })
}

/// Admits one traced write on its own thread.
fn spawn_traced(
    core: &Arc<WriteCore>,
    operation: [u8; 16],
    mutations: Vec<Mutation>,
    sample: Option<crate::distributed::write_timeline::WriteTimelineSample>,
) -> mpsc::Receiver<Result<BatchVersion, LocalDbError>> {
    spawn(core, move |core| {
        let result = core.write(operation, mutations, sample);
        if let Some(sample) = sample {
            core.write_timeline
                .complete(sample, result.as_ref().err().map(ToString::to_string));
        }
        result
    })
}

/// The traced instants of one stage of one batch, in recorded order.
fn event_ns(
    export: &WriteTimelineExport,
    version: BatchVersion,
    stage: WriteTimelineStage,
) -> Option<u64> {
    export
        .records
        .iter()
        .find(|record| record.batch == Some(version))
        .and_then(|record| record.events.iter().find(|event| event.stage == stage))
        .map(|event| event.elapsed_ns)
}

/// Frame N+1 leaves for the owner before frame N's receipts publish, so the
/// owner write of N+1 runs while this thread publishes N. The publication floor
/// is still contiguous: at the pause N is unpublished and the later caller has
/// not returned, and N's recorded `Published` event follows N+1's `LiveIoStarted`
/// only because this thread published after submitting.
#[test]
fn the_next_frame_is_submitted_before_the_harvested_receipts_publish() {
    let fixture = single_flight_fixture();
    let mut db = fixture.open();
    let core = Arc::clone(&db.core);
    core.write_timeline.arm(32, 1).unwrap();
    let operation = |seed: u64| fixture.operation(0, seed);
    // A warm-up write leases the extent and numbers the first flight, so the
    // hold below names the frame this test forms.
    let warmup = core.write(operation(90), vec![put(90, 0)], None).unwrap();
    let base = warmup.sequence + 1;
    {
        let mut client = core.clients[0].client.lock();
        client.leased_test_hold_next_completion();
    }
    let first_operation = operation(91);
    let next_operation = operation(92);
    let first_sample = core.write_timeline.begin(1);
    if let Some(sample) = first_sample {
        core.write_timeline.operation(sample, first_operation);
    }
    let first = spawn_traced(&core, first_operation, vec![put(1, 1)], first_sample);
    wait_for("the first frame is in flight", || {
        core.clients[0].client.lock().leased_flights_in_flight() == 1
    });
    // Groups formed so far: one per batch the worker drained into its local
    // queue. A formed group is in that queue before the turn's submission block.
    let formed = core.clients[0].accounting.formed_groups.lock().len();
    // The window holds one frame, so sequence `base + 1` stays READY until the
    // held completion is harvested.
    let next_sample = core.write_timeline.begin(2);
    if let Some(sample) = next_sample {
        core.write_timeline.operation(sample, next_operation);
    }
    let next = spawn_traced(&core, next_operation, vec![put(2, 2)], next_sample);
    wait_for("the second batch reached the worker's local queue", || {
        core.clients[0].accounting.formed_groups.lock().len() == formed + 1
    });
    // Publication of sequence `base` pauses before it takes the publisher lock,
    // which is after the worker submitted the next frame.
    let (hook, publishing, resume) = gate();
    core.test_hooks.lock().before_publish = Some(hook);
    core.clients[0].client.lock().leased_test_release_held();
    publishing.recv_timeout(WAIT).unwrap();
    assert_eq!(
        core.published_next(),
        base,
        "the earlier batch is unpublished at the pause"
    );
    assert_eq!(
        core.published_floor(),
        base,
        "the mirror never runs ahead of the publication cut"
    );
    assert!(
        matches!(next.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "the later caller returned below the unpublished earlier batch"
    );
    assert_ne!(
        core.sequencer.resolution(base + 1),
        Some(Resolution::Published),
        "the later batch published before the earlier one"
    );
    resume.send(()).unwrap();
    assert_eq!(
        first.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, base)
    );
    assert_eq!(
        next.recv_timeout(WAIT).unwrap().unwrap(),
        version(&core, base + 1)
    );
    assert_eq!(core.published_next(), base + 2);
    assert_eq!(core.published_floor(), core.published_next());
    assert_eq!(value(&mut db, 1), Some(vec![1; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![2; 32]));

    let export = core.write_timeline.finish().unwrap();
    let submitted_next = event_ns(
        &export,
        version(&core, base + 1),
        WriteTimelineStage::LiveIoStarted,
    )
    .expect("the next frame was submitted");
    let published_first = event_ns(&export, version(&core, base), WriteTimelineStage::Published)
        .expect("the earlier batch published");
    assert!(
        submitted_next < published_first,
        "frame {} was submitted at {submitted_next} ns but the earlier batch published at {published_first} ns",
        base + 1
    );
    // Publication stays in sequence order whichever frame left first.
    let published_next = event_ns(
        &export,
        version(&core, base + 1),
        WriteTimelineStage::Published,
    )
    .expect("the later batch published");
    assert!(
        published_first <= published_next,
        "publication order is {published_first} ns then {published_next} ns"
    );
    drop(core);
    db.shutdown().unwrap();
}

/// A publication failure after the next frame was submitted fail-stops with
/// both generations unknown, and the submitted frame is in the owner WAL: it is
/// replayed exactly once by the reopen rather than lost with the publication.
#[test]
fn a_publication_failure_after_the_next_submit_reports_it_unknown() {
    let fixture = single_flight_fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    core.write_timeline.arm(32, 1).unwrap();
    let operation = |seed: u64| fixture.operation(0, seed);
    let warmup = core.write(operation(90), vec![put(90, 0)], None).unwrap();
    let base = warmup.sequence + 1;
    {
        let mut client = core.clients[0].client.lock();
        client.leased_test_hold_next_completion();
    }
    core.test_hooks.lock().fail_publication = Some(base);
    let first_operation = operation(91);
    let next_operation = operation(92);
    let first_sample = core.write_timeline.begin(1);
    if let Some(sample) = first_sample {
        core.write_timeline.operation(sample, first_operation);
    }
    let first = spawn_traced(&core, first_operation, vec![put(1, 11)], first_sample);
    wait_for("the first frame is in flight", || {
        core.clients[0].client.lock().leased_flights_in_flight() == 1
    });
    let formed = core.clients[0].accounting.formed_groups.lock().len();
    let next_sample = core.write_timeline.begin(2);
    if let Some(sample) = next_sample {
        core.write_timeline.operation(sample, next_operation);
    }
    let next = spawn_traced(&core, next_operation, vec![put(2, 12)], next_sample);
    wait_for("the second batch reached the worker's local queue", || {
        core.clients[0].accounting.formed_groups.lock().len() == formed + 1
    });
    core.clients[0].client.lock().leased_test_release_held();
    let error = first.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(
        error.uncertain_version,
        Some(version(&core, base)),
        "{error}"
    );
    let error = next.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(
        error.uncertain_version,
        Some(version(&core, base + 1)),
        "{error}"
    );
    for sequence in [base, base + 1] {
        assert_eq!(
            core.sequencer.resolution(sequence),
            Some(Resolution::Unknown),
            "sequence {sequence} must be unknown after the fail-stop"
        );
    }
    assert_eq!(
        core.published_next(),
        base,
        "a failed publication never advances the cut"
    );
    assert_eq!(core.published_floor(), base);
    assert!(core.ensure_healthy().is_err());

    // The first failure is the publication injection, not a submission or
    // transport failure: the successor's frame was already submitted when the
    // publisher failed base, which is the ordering this test pins.
    assert!(
        core.first_failure.get().is_some_and(|failure| failure
            .to_string()
            .contains("injected publication callback failure")),
        "the first failure is {:?}",
        core.first_failure.get().map(ToString::to_string)
    );

    let export = core.write_timeline.finish().unwrap();
    assert!(
        event_ns(
            &export,
            version(&core, base + 1),
            WriteTimelineStage::LiveIoStarted
        )
        .is_some(),
        "the successor frame must be submitted before the publication failure"
    );
    assert!(
        event_ns(&export, version(&core, base), WriteTimelineStage::Published).is_none(),
        "the injected failure publishes nothing"
    );

    let epoch = core.epoch;
    assert!(core.shutdown().is_err());
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    // The submitted frame is durable at its owner: recovery replays it once
    // under the epoch the failed coordinator opened.
    assert_eq!(
        reopened.recovery_stats().tail_batches,
        3,
        "the warm-up, the unpublished batch and the submitted successor replay once each under epoch {epoch}"
    );
    assert_eq!(value(&mut reopened, 90), Some(vec![0; 32]));
    assert_eq!(value(&mut reopened, 1), Some(vec![11; 32]));
    assert_eq!(value(&mut reopened, 2), Some(vec![12; 32]));
    reopened.shutdown().unwrap();
}

/// The floor mirror only ever rises and always agrees with the publisher's
/// frontier once a publication pass returns, so a covered caller can trust it.
#[test]
fn the_published_floor_mirror_never_regresses() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let highest = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let regressed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watcher = {
        let core = Arc::clone(&core);
        let highest = Arc::clone(&highest);
        let regressed = Arc::clone(&regressed);
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            while !stop.load(Ordering::Acquire) {
                let floor = core.published_floor();
                let previous = highest.swap(floor, Ordering::AcqRel);
                if floor < previous {
                    regressed.store(true, Ordering::Release);
                }
                thread::yield_now();
            }
        })
    };
    for index in 0..8u64 {
        let written = core
            .write(
                fixture.operation((index % 5) as u32, 300 + index),
                vec![put(index as u32, index as u8)],
                None,
            )
            .unwrap();
        assert!(
            core.published_floor() > written.sequence,
            "an acknowledged version is covered by the mirror: {} vs {}",
            core.published_floor(),
            written.sequence
        );
        assert_eq!(
            core.published_floor(),
            core.published_next(),
            "the mirror agrees with the locked frontier after publication"
        );
    }
    stop.store(true, Ordering::Release);
    watcher.join().unwrap();
    assert!(
        !regressed.load(Ordering::Acquire),
        "the published floor mirror regressed"
    );
    assert_eq!(core.published_floor(), 8);
    assert_eq!(core.published_next(), 8);
    drop(core);
    db.shutdown().unwrap();
}

/// A caller whose batch is already published returns from its readable wait
/// without taking the publisher mutex; the acquisition counters prove it.
#[test]
fn a_covered_waiter_returns_without_the_publisher_mutex() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let written = core
        .write(fixture.operation(0, 400), vec![put(1, 1)], None)
        .unwrap();
    core.wait_settled().unwrap();
    assert!(core.published_floor() > written.sequence);
    let counts = |db: &RemoteDatabase| {
        db.live_nvmeof_stats()
            .expect("the fixture opens live metric counters")
            .counts
    };
    let before = counts(&db).publisher_other_acquisitions;
    for _ in 0..4 {
        assert_eq!(
            core.wait_readable(written, Instant::now() + WAIT, None)
                .unwrap(),
            written
        );
    }
    let after = counts(&db).publisher_other_acquisitions;
    assert_eq!(
        after, before,
        "a covered readable wait took the publisher mutex {after} - {before} times"
    );
    drop(core);
    db.shutdown().unwrap();
}
