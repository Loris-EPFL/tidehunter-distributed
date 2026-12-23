//! The two write-path overlaps: a frame submitted before the previous frame's
//! receipts publish (F1a), and a caller whose batch already published reading
//! the lock-free floor instead of any publication lock (F1b).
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
        // A packed page write adds a second in-flight id per frame; these
        // block-layout overlap tests hold and count one frame id.
        config.frame_packing = Some(crate::distributed::remote_db::FramePacking::Off);
    })
}

/// Admits one traced write on its own thread.
fn spawn_traced(
    core: &Arc<WriteCore>,
    mutations: Vec<Mutation>,
    sample: Option<crate::distributed::write_timeline::WriteTimelineSample>,
) -> mpsc::Receiver<Result<BatchVersion, LocalDbError>> {
    spawn(core, move |core| {
        let result = on_owner(0, || core.write(mutations, sample));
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

/// What both orders of a failed publication of `base` end in: the cut stays at
/// `base`, the injection is the first failure, and the reopen replays the
/// warm-up (key 90), `base` (key 1) and its successor (keys 1 and 2) once each.
fn assert_base_failure_replays_once(
    fixture: &Fixture,
    db: RemoteDatabase,
    core: Arc<WriteCore>,
    base: u64,
) {
    assert_eq!(
        core.published_next(),
        base,
        "a failed publication never advances the cut"
    );
    assert_eq!(core.published_floor(), base);
    assert!(core.ensure_healthy().is_err());
    assert!(
        core.first_failure.get().is_some_and(|failure| failure
            .to_string()
            .contains("injected publication callback failure")),
        "the first failure is {:?}",
        core.first_failure.get().map(ToString::to_string)
    );
    let epoch = core.epoch;
    assert!(core.shutdown().is_err());
    drop(core);
    drop(db);
    let mut reopened = fixture.open();
    // The submitted frames are durable at their owner: recovery replays them
    // once under the epoch the failed coordinator opened.
    assert_eq!(
        reopened.recovery_stats().tail_batches,
        3,
        "the warm-up, the unpublished batch and its successor replay once each under epoch {epoch}"
    );
    assert_eq!(value(&mut reopened, 90), Some(vec![0; 32]));
    assert_eq!(value(&mut reopened, 1), Some(vec![12; 32]));
    assert_eq!(value(&mut reopened, 2), Some(vec![12; 32]));
    reopened.shutdown().unwrap();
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
    let warmup = on_owner(0, || core.write(vec![put(90, 0)], None)).unwrap();
    let base = warmup.sequence + 1;
    let (first_frame, next_frame) = {
        let mut client = core.clients[0].client.lock();
        (
            client.leased_test_hold(HeldWrite::Frame(0)),
            client.leased_test_hold(HeldWrite::Frame(1)),
        )
    };
    // The caller of `base` applies it, so holding that caller before its claim
    // lets the worker submit the successor first, on any host.
    let (hook, claiming, resume_claim) = gate();
    let parks = {
        let mut hooks = core.test_hooks.lock();
        hooks.fail_publication = Some(base);
        // The successor's frame goes out, but its publication is held, so it
        // cannot apply before the failure of `base` is recorded.
        hooks.hold_publication = Some(base + 1);
        hooks.before_handoff_claim = Some(hook);
        hooks.caller_parks
    };
    let first_sample = core.write_timeline.begin(1);
    let first = spawn_traced(&core, vec![put(1, 11)], first_sample);
    wait_for("the first frame is in flight", || {
        core.clients[0].client.lock().leased_flights_in_flight() == 1
    });
    wait_for("the first caller parks", || {
        core.test_hooks.lock().caller_parks > parks
    });
    // Taking the slot lock after the park count proves that the caller released
    // it, so the worker sees a waiting caller and hands `base` to it.
    drop(core.sequencer.slot(base).data.lock());
    let formed = core.clients[0].accounting.formed_groups.lock().len();
    let next_sample = core.write_timeline.begin(2);
    let next = spawn_traced(&core, vec![put(1, 12), put(2, 12)], next_sample);
    wait_for("the second batch reached the worker's local queue", || {
        core.clients[0].accounting.formed_groups.lock().len() == formed + 1
    });
    core.clients[0]
        .client
        .lock()
        .leased_test_release(first_frame);
    claiming.recv_timeout(WAIT).unwrap();
    wait_for("the successor's frame completed", || {
        core.clients[0].client.lock().leased_test_held_completions() == 1
    });
    core.clients[0]
        .client
        .lock()
        .leased_test_release(next_frame);
    resume_claim.send(()).unwrap();
    let error = first.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(
        error.uncertain_version,
        Some(version(&core, base)),
        "{error}"
    );
    assert!(core.ensure_healthy().is_err());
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

    // The successor's frame was already submitted when the publisher failed
    // base, which is the ordering this test pins.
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
    assert_base_failure_replays_once(&fixture, db, core, base);
}

/// The other order: the successor applies and is confirmed while `base` is
/// still unpublished, then the publication of `base` fails. The `Ok` stands: the
/// reopen holds the successor's value once.
#[test]
fn a_publication_failure_below_a_confirmed_successor_keeps_it() {
    let fixture = single_flight_fixture();
    let db = fixture.open();
    let core = Arc::clone(&db.core);
    let warmup = on_owner(0, || core.write(vec![put(90, 0)], None)).unwrap();
    let base = warmup.sequence + 1;
    let (entered_sender, entered) = mpsc::sync_channel(1);
    let (resume, resume_receiver) = mpsc::sync_channel(1);
    {
        let mut hooks = core.test_hooks.lock();
        hooks.pause_after_claim = Some((entered_sender, resume_receiver));
        hooks.fail_publication = Some(base);
    }
    let first = spawn_traced(&core, vec![put(1, 11)], None);
    // The caller of `base` holds its claim, before the index insert.
    entered.recv_timeout(WAIT).unwrap();
    let next = spawn_traced(&core, vec![put(1, 12), put(2, 12)], None);
    let confirmed = next.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(confirmed, version(&core, base + 1));
    resume.send(()).unwrap();
    let error = first.recv_timeout(WAIT).unwrap().unwrap_err();
    assert_eq!(
        error.uncertain_version,
        Some(version(&core, base)),
        "{error}"
    );
    assert_eq!(core.sequencer.resolution(base), Some(Resolution::Unknown));
    assert_eq!(
        core.sequencer.resolution(base + 1),
        Some(Resolution::Published)
    );
    assert_base_failure_replays_once(&fixture, db, core, base);
}
