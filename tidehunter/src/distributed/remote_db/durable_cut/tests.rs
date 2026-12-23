use super::*;

const DB: [u8; 16] = [7; 16];

fn record(truncations: Vec<EpochCut>) -> CutRecord {
    CutRecord {
        format: FORMAT,
        database: DB,
        truncations,
    }
}

fn version(epoch: u64, sequence: u64) -> BatchVersion {
    BatchVersion { epoch, sequence }
}

fn replay(plan: &mut RecoveryPlan) -> Vec<u64> {
    [0, 1, 2, 3, 4, 6, 7]
        .into_iter()
        .filter(|&sequence| plan.keep(version(2, sequence)))
        .collect()
}

fn write_yaml(path: &Path, value: &serde_yaml::Value) {
    let bytes = encode_metadata(value).unwrap();
    install_metadata(path, RECORD, &bytes).unwrap();
}

/// Only a missing record means "no record". A directory in its place (EISDIR on
/// read) or a file in place of the authority directory (ENOTDIR) fails the load.
#[test]
fn unreadable_record_fails_instead_of_reading_as_absent() {
    let directory = tempdir::TempDir::new("durable-cut-record-errors").unwrap();
    assert_eq!(CutRecord::load(directory.path(), DB, 5).unwrap(), None);
    std::fs::create_dir(directory.path().join(RECORD)).unwrap();
    let error = CutRecord::load(directory.path(), DB, 5).unwrap_err();
    assert!(error.message().contains(RECORD), "{error}");
    let not_directory = directory.path().join("authority-file");
    std::fs::write(&not_directory, b"x").unwrap();
    assert!(CutRecord::load(&not_directory, DB, 5).is_err());
}

#[test]
fn format_2_and_unknown_formats_are_refused_by_the_format_probe() {
    let directory = tempdir::TempDir::new("durable-cut-formats").unwrap();
    let mut old = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
    old.as_mapping_mut()
        .unwrap()
        .insert("format".into(), 2.into());
    old.as_mapping_mut()
        .unwrap()
        .insert("live".into(), serde_yaml::Value::Null);
    write_yaml(directory.path(), &old);
    let error = CutRecord::load(directory.path(), DB, 5).unwrap_err();
    assert!(
        error.message().contains("has format 2")
            && error.message().contains("b3dbcdaf")
            && error.message().contains("Load the database again"),
        "{error}"
    );
    let mut future = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
    future
        .as_mapping_mut()
        .unwrap()
        .insert("format".into(), 99.into());
    write_yaml(directory.path(), &future);
    let error = CutRecord::load(directory.path(), DB, 5).unwrap_err();
    assert!(
        error.message().contains("has unsupported format 99")
            && error.message().contains("requires format 3"),
        "{error}"
    );
    for bad in [serde_yaml::Value::Mapping(serde_yaml::Mapping::new()), {
        let mut value = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
        value
            .as_mapping_mut()
            .unwrap()
            .insert("format".into(), "3".into());
        value
    }] {
        write_yaml(directory.path(), &bad);
        let error = CutRecord::load(directory.path(), DB, 5).unwrap_err();
        assert!(error.message().contains("invalid format field"), "{error}");
    }
}

#[test]
fn record_round_trips_and_rejects_foreign_or_future_state() {
    let directory = tempdir::TempDir::new("durable-cut-record").unwrap();
    assert_eq!(CutRecord::load(directory.path(), DB, 5).unwrap(), None);
    let stored = record(vec![EpochCut { epoch: 2, next: 3 }]);
    stored.persist(directory.path()).unwrap();
    assert_eq!(
        CutRecord::load(directory.path(), DB, 5).unwrap(),
        Some(stored.clone())
    );
    assert!(CutRecord::load(directory.path(), [8; 16], 5).is_err());
    // A record naming an epoch the authority never reserved is rejected.
    assert!(CutRecord::load(directory.path(), DB, 2).is_err());
    record(vec![
        EpochCut { epoch: 3, next: 0 },
        EpochCut { epoch: 2, next: 0 },
    ])
    .persist(directory.path())
    .unwrap();
    assert!(CutRecord::load(directory.path(), DB, 5).is_err());
}

#[test]
fn recovery_stops_at_the_first_missing_version() {
    let mut plan = RecoveryPlan::new(None, DB, version(0, 0));
    assert_eq!(replay(&mut plan), [0, 1, 2, 3, 4]);
    assert_eq!(plan.discarded, 2);
    let result = plan.finish(3, &[2]);
    assert_eq!(
        result.recovered,
        [RecoveredCut {
            epoch: 2,
            recovered_end: 5,
            last_persisted_cut: None,
            recovered_below_last: false,
            reason: RecoveryReason::Gap,
        }]
    );
    let record = result.record;
    assert_eq!(record.truncations, [EpochCut { epoch: 2, next: 5 }]);
    assert_eq!(
        result.recovered_state_cut,
        BatchVersion {
            epoch: 2,
            sequence: 5
        }
    );
}

#[test]
fn recovery_from_nothing_requires_sequence_zero() {
    let mut plan = RecoveryPlan::new(None, DB, version(0, 0));
    assert!(!plan.keep(version(2, 1)));
    assert!(!plan.keep(version(2, 2)));
    let result = plan.finish(3, &[2]);
    assert_eq!(result.recovered[0].recovered_end, 0);
    assert_eq!(result.record.truncations, [EpochCut { epoch: 2, next: 0 }]);
}

#[test]
fn the_region_cut_sets_the_first_epoch_start() {
    let mut plan = RecoveryPlan::new(None, DB, version(2, 4));
    // Below the loaded cut the replay source drops the batch; the epoch check
    // starts at the cut sequence.
    assert!(plan.keep(version(1, 9)));
    assert!(plan.keep(version(2, 3)));
    assert!(plan.keep(version(2, 4)));
    assert!(!plan.keep(version(2, 6)));
    let result = plan.finish(3, &[]);
    assert_eq!(result.recovered[0].recovered_end, 5);
    assert_eq!(result.record.truncations, [EpochCut { epoch: 2, next: 5 }]);
}

#[test]
fn recorded_truncations_are_always_honoured() {
    let truncations = vec![EpochCut { epoch: 2, next: 3 }];
    let mut plan = RecoveryPlan::new(Some(record(truncations.clone())), DB, version(0, 0));
    assert_eq!(replay(&mut plan), [0, 1, 2]);
    let result = plan.finish(4, &[2]);
    // The entry is unchanged at the observed end; the record is still
    // returned for trim, but open must not rewrite it.
    assert!(!result.changed);
    assert_eq!(result.record.truncations, truncations);
    assert_eq!(result.recovered[0].recovered_end, 3);
    assert_eq!(result.recovered[0].reason, RecoveryReason::None);
}

#[test]
fn finish_writes_every_served_retained_epoch_at_its_start() {
    let plan = RecoveryPlan::new(None, DB, version(0, 0));
    let result = plan.finish(3, &[1, 2]);
    assert_eq!(
        result.record.truncations,
        [
            EpochCut { epoch: 1, next: 0 },
            EpochCut { epoch: 2, next: 0 }
        ]
    );
    assert!(
        result
            .recovered
            .iter()
            .all(|epoch| epoch.recovered_end == 0)
    );
    assert_eq!(
        result.recovered_state_cut,
        BatchVersion {
            epoch: 2,
            sequence: 0
        }
    );
}

#[test]
fn equal_old_end_keeps_newer_epochs() {
    let mut plan = RecoveryPlan::new(
        Some(record(vec![EpochCut { epoch: 1, next: 3 }])),
        DB,
        version(0, 0),
    );
    for sequence in 0..3 {
        assert!(plan.keep(version(1, sequence)));
    }
    for sequence in 0..2 {
        assert!(plan.keep(version(2, sequence)));
    }
    let result = plan.finish(3, &[1, 2]);
    assert_eq!(
        result.record.truncations,
        [
            EpochCut { epoch: 1, next: 3 },
            EpochCut { epoch: 2, next: 2 }
        ]
    );
    assert!(
        result
            .recovered
            .iter()
            .all(|epoch| epoch.reason == RecoveryReason::None)
    );
}

#[test]
fn a_missing_tail_rejects_every_newer_epoch_and_records_its_start() {
    let mut plan = RecoveryPlan::new(
        Some(record(vec![
            EpochCut { epoch: 1, next: 3 },
            EpochCut { epoch: 2, next: 2 },
        ])),
        DB,
        version(0, 0),
    );
    assert!(plan.keep(version(1, 0)));
    assert!(plan.keep(version(1, 1)));
    // Epoch 1 lost its tail below 3: every newer epoch is rejected.
    assert!(!plan.keep(version(2, 0)));
    assert!(!plan.keep(version(3, 0)));
    let result = plan.finish(4, &[1, 2, 3]);
    assert_eq!(
        result.record.truncations,
        [
            EpochCut { epoch: 1, next: 2 },
            EpochCut { epoch: 2, next: 0 },
            EpochCut { epoch: 3, next: 0 }
        ]
    );
    assert_eq!(result.recovered[0].reason, RecoveryReason::Gap);
    assert_eq!(result.recovered[1].reason, RecoveryReason::OlderEpoch);
    assert_eq!(result.recovered[2].reason, RecoveryReason::OlderEpoch);
    assert_eq!(
        result.recovered_state_cut,
        BatchVersion {
            epoch: 1,
            sequence: 2
        }
    );
}

#[test]
fn an_old_epoch_with_no_surviving_batch_stops_newer_epochs() {
    let mut plan = RecoveryPlan::new(
        Some(record(vec![EpochCut { epoch: 1, next: 5 }])),
        DB,
        version(0, 0),
    );
    // The seeded epoch-1 prefix is below its recorded end before any epoch-2
    // batch is evaluated.
    assert!(!plan.keep(version(2, 0)));
    let result = plan.finish(3, &[1, 2]);
    assert_eq!(
        result.record.truncations,
        [
            EpochCut { epoch: 1, next: 0 },
            EpochCut { epoch: 2, next: 0 }
        ]
    );
    assert_eq!(result.recovered[1].reason, RecoveryReason::OlderEpoch);
}

#[test]
fn finish_applies_the_cross_epoch_check_without_newer_batches() {
    let plan = RecoveryPlan::new(
        Some(record(vec![EpochCut { epoch: 1, next: 5 }])),
        DB,
        version(0, 0),
    );
    let result = plan.finish(3, &[1, 2]);
    assert_eq!(
        result.record.truncations,
        [
            EpochCut { epoch: 1, next: 0 },
            EpochCut { epoch: 2, next: 0 }
        ]
    );
    assert_eq!(result.recovered[0].reason, RecoveryReason::Gap);
    assert_eq!(result.recovered[1].reason, RecoveryReason::OlderEpoch);
}

#[test]
fn no_record_and_no_tracked_epoch_writes_nothing() {
    let plan = RecoveryPlan::new(None, DB, version(0, 0));
    let result = plan.finish(3, &[]);
    assert!(!result.changed);
    assert!(result.record.truncations.is_empty());
    assert!(result.recovered.is_empty());
    assert_eq!(
        result.recovered_state_cut,
        BatchVersion {
            epoch: 0,
            sequence: 0
        }
    );
}

#[test]
fn two_damaged_epochs_stop_at_the_lower_epoch() {
    let mut plan = RecoveryPlan::new(
        Some(record(vec![
            EpochCut { epoch: 1, next: 3 },
            EpochCut { epoch: 2, next: 3 },
        ])),
        DB,
        version(0, 0),
    );
    assert!(plan.keep(version(1, 0)));
    assert!(!plan.keep(version(2, 0)));
    let result = plan.finish(3, &[1, 2]);
    assert_eq!(
        result.record.truncations,
        [
            EpochCut { epoch: 1, next: 1 },
            EpochCut { epoch: 2, next: 0 }
        ]
    );
    assert_eq!(result.recovered[0].recovered_end, 1);
    assert_eq!(result.recovered[0].reason, RecoveryReason::Gap);
    assert_eq!(result.recovered[1].recovered_end, 0);
    assert_eq!(result.recovered[1].reason, RecoveryReason::OlderEpoch);
    assert_eq!(
        result.recovered_state_cut,
        BatchVersion {
            epoch: 1,
            sequence: 1
        }
    );
}

#[test]
fn finish_record_is_idempotent_on_replay() {
    let batches = [version(1, 0), version(1, 1), version(2, 0), version(2, 1)];
    let mut first = RecoveryPlan::new(
        Some(record(vec![EpochCut { epoch: 1, next: 3 }])),
        DB,
        version(0, 0),
    );
    let first_kept: Vec<_> = batches
        .into_iter()
        .filter(|&version| first.keep(version))
        .collect();
    let first_result = first.finish(3, &[1, 2]);
    assert!(first_result.changed);

    let mut second = RecoveryPlan::new(Some(first_result.record.clone()), DB, version(0, 0));
    let second_kept: Vec<_> = batches
        .into_iter()
        .filter(|&version| second.keep(version))
        .collect();
    let second_result = second.finish(3, &[1, 2]);
    assert_eq!(second_kept, first_kept);
    assert_eq!(second_result.record, first_result.record);
    assert!(!second_result.changed);
}

#[test]
fn recovered_state_cut_is_never_below_the_region_cut() {
    let no_served = RecoveryPlan::new(None, DB, version(2, 4)).finish(3, &[]);
    assert_eq!(
        no_served.recovered_state_cut,
        BatchVersion {
            epoch: 2,
            sequence: 4
        }
    );
    let older_served = RecoveryPlan::new(None, DB, version(2, 4)).finish(3, &[1]);
    assert_eq!(
        older_served.recovered_state_cut,
        BatchVersion {
            epoch: 2,
            sequence: 4
        }
    );
    assert!(!older_served.changed);
}

#[test]
fn cut_is_the_minimum_over_pinning_owners_and_the_floor() {
    let mut tracker = Tracker::new(2);
    // {x=1,y=1} is v0 on owner 0 (synced); {x=2} is v1 on owner 1 (unsynced).
    tracker.report(0, 1);
    assert_eq!(tracker.evaluate(2, &[1, 2]), 0);
    tracker.report(1, 0);
    // Owner 1 pins the cut at its synced end; v1 stays above the cut.
    assert_eq!(tracker.evaluate(2, &[1, 2]), 0);
    tracker.report(1, 2);
    assert_eq!(tracker.evaluate(2, &[1, 2]), 2);
    // The published floor bounds the cut even when every owner is synced.
    tracker.report(0, 9);
    assert_eq!(tracker.evaluate(3, &[9, 2]), 3);
}

#[test]
fn idle_owner_does_not_pin_the_cut() {
    let mut tracker = Tracker::new(2);
    // Owner 1 never received a batch: its synced end stays 0 but it is idle.
    tracker.report(0, 6);
    assert_eq!(tracker.evaluate(6, &[6, 0]), 6);
    // A receipt makes owner 1 non-idle until a report covers it.
    assert_eq!(tracker.evaluate(8, &[6, 8]), 6);
    tracker.report(1, 8);
    assert_eq!(tracker.evaluate(8, &[6, 8]), 8);
}

#[test]
fn cut_never_moves_back_and_stale_reports_do_not_lower_it() {
    let mut tracker = Tracker::new(1);
    tracker.report(0, 4);
    assert_eq!(tracker.evaluate(4, &[4]), 4);
    // The cut advances only to an owner-reported synced end and the floor.
    tracker.report(0, 9);
    assert_eq!(tracker.evaluate(7, &[9]), 7);
    // A stale report cannot lower the owner's synced end or the cut.
    tracker.report(0, 2);
    assert_eq!(tracker.evaluate(7, &[9]), 7);
}

/// The inbox is pre-filled past several drain passes (owners + 8 messages
/// each). A loop that received one message beyond the bound would drop the
/// message at position `drain + 1` of the first pass and `2 * (drain + 1)` of
/// the second. This layout puts owner 3's only report (which lifts its synced
/// end and zeroes its mark) exactly there, and owner 0's final report (which
/// lifts the last pin) at `2 * (drain + 1)`. A lost report of either owner
/// leaves the cut pinned below `FLOOR`.
#[test]
fn saturated_inbox_handles_every_report() {
    const OWNERS: usize = 4;
    const FLOOR: u64 = 50;
    let shared = Shared {
        epoch: 1,
        published: AtomicU64::new(FLOOR),
        owners: (0..OWNERS).map(|_| OwnerShared::default()).collect(),
        consistent: AtomicU64::new(0),
        poller_wakes: (0..OWNERS).map(|_| mpsc::sync_channel(1).0).collect(),
        stopping: AtomicBool::new(false),
        advanced: Mutex::new(()),
        advanced_cv: Condvar::new(),
        counters: Counters::default(),
        publisher: None,
        park_samples: (0..OWNERS).map(|_| AtomicU64::new(0)).collect(),
        park_entries: (0..OWNERS).map(|_| AtomicU64::new(0)).collect(),
        owner_nudges: (0..OWNERS).map(|_| AtomicU64::new(0)).collect(),
        failure: Mutex::new(None),
    };
    for owner in shared.owners.iter() {
        owner.receipted.store(FLOOR, Ordering::Relaxed);
    }
    let drain = OWNERS + 8;
    let (messages, inbox) = mpsc::sync_channel(64);
    let report = |messages: &mpsc::SyncSender<Message>, owner, synced_next| {
        messages
            .send(Message::Report { owner, synced_next })
            .unwrap();
    };
    // Positions 1..=drain: filler reports keep owners 1 and 2 synced and pin
    // owners 0 and 3 at 0.
    for index in 0..drain {
        match index % 2 {
            0 => report(&messages, 1, FLOOR),
            _ => report(&messages, 2, FLOOR),
        }
    }
    // Position drain + 1: owner 3's only report.
    report(&messages, OWNERS - 1, FLOOR);
    // Fill through position 2 * (drain + 1) - 1, then owner 0's final report
    // at 2 * (drain + 1) lifts the last pin. Stop follows.
    for _ in drain + 2..2 * (drain + 1) {
        report(&messages, 1, FLOOR);
    }
    report(&messages, 0, FLOOR);
    messages.send(Message::Stop).unwrap();
    // A lost Stop then ends the actor by disconnect instead of a hang.
    drop(messages);
    run_actor(&inbox, &shared, Tracker::new(OWNERS));
    assert_eq!(
        shared.counters.persisted_next.load(Ordering::Relaxed),
        FLOOR
    );
}

/// A route whose progress lane cannot wait without spinning fails closed: the
/// poller counts one failed poll, stops instead of reconnecting and fails the
/// cut. Here the first session ends with the owner shutdown (an ordinary failed
/// poll) and the reconnect reports the route.
#[test]
fn poller_stops_instead_of_reconnecting_to_a_route_that_cannot_wait() {
    use super::super::pipeline_tests::Fixture;
    use crate::key_shape::{KeyShape, KeyType};
    const WATCHDOG: Duration = Duration::from_secs(120);
    let mut fixture = Fixture::new_with_root(
        tempdir::TempDir::new("durable-cut-wait-unavailable").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
    );
    let endpoint = fixture.config.endpoints[0].clone();
    let mut tls = fixture.config.tls.clone();
    tls.server_name = endpoint.server_name.clone();
    let client_config = tls.client_config_with_identity().unwrap();
    let expected = fixture.config.partition_config(1, endpoint.partition);
    let shape = fixture.shape.clone();
    let timeout = fixture.config.timeout;
    // Each connect attempt reports its number. The poller thread owns the
    // target, so the channel disconnects exactly when that thread exits.
    let (calls, attempts) = mpsc::sync_channel(16);
    let next_attempt = AtomicU64::new(0);
    let target = PollTarget {
        partition: endpoint.partition,
        connect: Box::new(move |stop| {
            let attempt = next_attempt.fetch_add(1, Ordering::Relaxed);
            let _ = calls.try_send(attempt);
            if attempt == 0 {
                Client::connect_progress_shared(
                    &endpoint.address,
                    &tls,
                    client_config.clone(),
                    timeout,
                    expected.clone(),
                    &shape,
                    stop,
                )
            } else {
                Err(TcpError::wait_unavailable(
                    "progress lane transport test has no completion queue wait fd",
                ))
            }
        }),
    };
    let cut = DurableCut::start(1, vec![target], None).unwrap();
    assert_eq!(attempts.recv_timeout(WATCHDOG), Ok(0));
    fixture.stop_owners();
    // A waiter on a receipt above the synced end makes the poller poll the
    // closed session.
    cut.receipted(0, 1);
    assert!(
        cut.wait_through(1, Duration::from_millis(50), || Ok(()))
            .is_err()
    );
    assert_eq!(attempts.recv_timeout(WATCHDOG), Ok(1));
    assert_eq!(
        attempts.recv_timeout(WATCHDOG),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "the poller reconnected to a route that cannot wait"
    );
    let stats = cut.stats();
    assert_eq!((stats.poll_failures, stats.reports), (2, 0));
    assert_eq!(stats.persisted_next, 0);
    let error = cut
        .wait_through(1, Duration::from_millis(50), || Ok(()))
        .unwrap_err();
    assert!(error.is_durable_cut_failed(), "{error}");
    cut.stop();
}
