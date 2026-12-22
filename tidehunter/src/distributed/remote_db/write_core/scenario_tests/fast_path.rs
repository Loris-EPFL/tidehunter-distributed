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
    // Same-key successor: the dependency gate parks it behind the first
    // batch, so it is applied only after the publication failure is recorded
    // and must return an unknown error, never Ok.
    let next = spawn_traced(
        &core,
        next_operation,
        vec![put(1, 12), put(2, 12)],
        next_sample,
    );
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
    assert_eq!(value(&mut reopened, 1), Some(vec![12; 32]));
    assert_eq!(value(&mut reopened, 2), Some(vec![12; 32]));
    reopened.shutdown().unwrap();
}
