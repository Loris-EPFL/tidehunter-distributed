use super::*;

const DB: [u8; 16] = [7; 16];
/// Owner fragment size of the tracker tests. With two owners the default byte
/// trigger is `2 * FRAGMENT` = 64 MiB.
const FRAGMENT: u64 = 32 << 20;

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

fn evaluate(
    tracker: &mut Tracker,
    at: Instant,
    published: u64,
    receipted: &[u64],
) -> (u64, Vec<usize>) {
    let mut nudge = Vec::new();
    let cut = tracker.evaluate(at, published, receipted, &mut nudge);
    (cut, nudge)
}

#[test]
fn cut_is_the_minimum_over_pinning_owners_and_the_floor() {
    let mut tracker = Tracker::new(2, &DurableCutConfig::default(), FRAGMENT);
    let now = Instant::now();
    // {x=1,y=1} is v0 on owner 0 (synced); {x=2} is v1 on owner 1 (unsynced).
    tracker.report(0, 1, 100);
    assert_eq!(evaluate(&mut tracker, now, 2, &[1, 2]).0, 0);
    tracker.report(1, 0, 100);
    // Owner 1 pins the cut at its synced end; v1 stays above the cut.
    assert_eq!(evaluate(&mut tracker, now, 2, &[1, 2]).0, 0);
    tracker.report(1, 2, 120);
    assert_eq!(evaluate(&mut tracker, now, 2, &[1, 2]).0, 2);
    // The published floor bounds the cut even when every owner is synced.
    tracker.report(0, 9, 140);
    assert_eq!(evaluate(&mut tracker, now, 3, &[9, 2]).0, 3);
}

#[test]
fn idle_owner_does_not_pin_the_cut() {
    let mut tracker = Tracker::new(2, &DurableCutConfig::default(), FRAGMENT);
    let now = Instant::now();
    // Owner 1 never received a batch: its synced end stays 0 but it is idle.
    tracker.report(0, 6, 300);
    assert_eq!(evaluate(&mut tracker, now, 6, &[6, 0]).0, 6);
    // A receipt makes owner 1 non-idle until a report covers it.
    assert_eq!(evaluate(&mut tracker, now, 8, &[6, 8]).0, 6);
    tracker.report(1, 8, 50);
    assert_eq!(evaluate(&mut tracker, now, 8, &[6, 8]).0, 8);
}

#[test]
fn cut_never_moves_back_and_stale_reports_do_not_lower_it() {
    let mut tracker = Tracker::new(1, &DurableCutConfig::default(), FRAGMENT);
    let now = Instant::now();
    tracker.report(0, 4, 10);
    assert_eq!(evaluate(&mut tracker, now, 4, &[4]).0, 4);
    // The cut advances only to an owner-reported synced end and the floor.
    tracker.report(0, 9, 10);
    assert_eq!(evaluate(&mut tracker, now, 7, &[9]).0, 7);
    // A stale report cannot lower the owner's synced end or the cut.
    tracker.report(0, 2, 5);
    assert_eq!(evaluate(&mut tracker, now, 7, &[9]).0, 7);
}

#[test]
fn lagging_owners_are_nudged_after_the_age_bound() {
    let mut tracker = Tracker::new(3, &DurableCutConfig::default(), FRAGMENT);
    let start = Instant::now();
    tracker.report(0, 2, 10);
    tracker.report(1, 1, 10);
    tracker.report(2, 5, 10);
    // Owners 0 and 1 hold receipted batches above their synced ends; owner 2 is idle.
    let receipted = [4, 3, 5];
    assert_eq!(
        evaluate(&mut tracker, start, 5, &receipted),
        (1, Vec::new())
    );
    let later = start + Duration::from_millis(999);
    assert_eq!(
        evaluate(&mut tracker, later, 5, &receipted).1,
        Vec::<usize>::new()
    );
    let late = start + Duration::from_millis(1000);
    assert_eq!(evaluate(&mut tracker, late, 5, &receipted).1, [0, 1]);
    // Once the cut covers the oldest floor, the age restarts.
    tracker.report(0, 5, 10);
    tracker.report(1, 5, 10);
    assert_eq!(evaluate(&mut tracker, late, 5, &receipted), (5, Vec::new()));
}

/// The default byte trigger is one owner fragment per owner: two owners with
/// 32 MiB fragments nudge once more than 64 MiB were appended above the cut.
#[test]
fn lagging_owners_are_nudged_after_the_byte_bound() {
    let mut tracker = Tracker::new(2, &DurableCutConfig::default(), FRAGMENT);
    let now = Instant::now();
    assert_eq!(evaluate(&mut tracker, now, 0, &[0, 0]).0, 0);
    tracker.report(0, 0, 32 << 20);
    tracker.report(1, 2, 31 << 20);
    assert_eq!(
        evaluate(&mut tracker, now, 2, &[2, 2]).1,
        Vec::<usize>::new()
    );
    tracker.report(1, 2, (32 << 20) + 1);
    assert_eq!(evaluate(&mut tracker, now, 2, &[2, 2]), (0, vec![0]));
}

#[test]
fn full_sample_queue_keeps_the_oldest_age() {
    let mut tracker = Tracker::new(1, &DurableCutConfig::default(), FRAGMENT);
    let start = Instant::now();
    tracker.report(0, 0, 0);
    for floor in 1..=(MAX_SAMPLES as u64 * 2) {
        let at = start + Duration::from_micros(floor);
        assert!(evaluate(&mut tracker, at, floor, &[floor]).1.is_empty());
    }
    assert_eq!(tracker.samples.len(), MAX_SAMPLES);
    let late = start + Duration::from_millis(1001);
    assert_eq!(
        evaluate(
            &mut tracker,
            late,
            MAX_SAMPLES as u64 * 2,
            &[MAX_SAMPLES as u64 * 2]
        )
        .1,
        [0]
    );
}

/// A lagging peer pins the cut while owner 0 keeps appending and reporting.
/// The lag triggers stay true, yet owner 0 gets at most one nudge (one live
/// root install) per `lag_ms`: the first fires at once when the byte trigger
/// first holds, and its advancing reports do not re-arm it.
#[test]
fn nudges_to_a_pinned_owner_are_bounded_by_the_lag() {
    let config = DurableCutConfig::default();
    let lag = Duration::from_millis(config.lag_ms);
    let mut tracker = Tracker::new(2, &config, FRAGMENT);
    let start = Instant::now();
    let step = Duration::from_millis(10);
    let total = Duration::from_secs(10);
    // Owner 1 never syncs past its first receipt: it pins the cut at 0.
    tracker.report(1, 0, 0);
    let mut nudges = Vec::new();
    for k in 0..=(total.as_millis() / step.as_millis()) as u64 {
        let at = start + step * u32::try_from(k).unwrap();
        let published = k + 2;
        // Owner 0 reports one version behind its receipts, 1 MiB more each step.
        tracker.report(0, published - 1, (k + 1) << 20);
        let (cut, nudged) = evaluate(&mut tracker, at, published, &[published, 1]);
        assert_eq!(cut, 0);
        if nudged.contains(&0) {
            nudges.push(at - start);
        }
    }
    // 64 MiB above the cut first holds at step 63.
    assert_eq!(nudges.first(), Some(&Duration::from_millis(630)));
    assert!(nudges.windows(2).all(|pair| pair[1] - pair[0] >= lag));
    let bound = total.as_millis().div_ceil(lag.as_millis());
    assert!(nudges.len() as u128 <= bound, "{nudges:?}");
    assert_eq!(nudges.len(), 10);
}

/// The rate bound does not hold a catching-up peer back: it is re-nudged
/// exactly `lag_ms` after its previous nudge, and the evaluation after its
/// covering report advances the cut to the floor.
#[test]
fn cut_advances_within_the_lag_after_the_lagging_peer_catches_up() {
    let mut tracker = Tracker::new(2, &DurableCutConfig::default(), FRAGMENT);
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    tracker.report(0, 5, 0);
    tracker.report(1, 1, 0);
    let receipted = [5, 4];
    assert_eq!(
        evaluate(&mut tracker, at(0), 5, &receipted),
        (1, Vec::new())
    );
    assert_eq!(
        evaluate(&mut tracker, at(1000), 5, &receipted),
        (1, vec![1])
    );
    // The reply covers part of the peer's receipts; it stays pinned.
    tracker.report(1, 3, 0);
    assert_eq!(
        evaluate(&mut tracker, at(1500), 5, &receipted),
        (3, Vec::new())
    );
    assert_eq!(
        evaluate(&mut tracker, at(2000), 5, &receipted),
        (3, vec![1])
    );
    tracker.report(1, 4, 0);
    assert_eq!(
        evaluate(&mut tracker, at(2001), 5, &receipted),
        (5, Vec::new())
    );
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
        persisted_events: Mutex::new(None),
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
            .send(Message::Report {
                owner,
                synced_next,
                appended_end: 100,
            })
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
    run_actor(
        &inbox,
        &shared,
        Tracker::new(OWNERS, &DurableCutConfig::default(), FRAGMENT),
        Duration::from_millis(1),
        &CutSources::new(1, crate::distributed::durability::DurabilityTier::Native),
    );
    assert_eq!(
        shared.counters.persisted_next.load(Ordering::Relaxed),
        FLOOR
    );
}

/// A route whose progress lane cannot wait without spinning fails closed: the
/// poller counts one failed poll and stops instead of reconnecting, and the cut
/// keeps its last report. Here the first session ends with the owner shutdown
/// (an ordinary failed poll) and the reconnect reports the route.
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
    let cut = DurableCut::start(
        1,
        DurableCutConfig::default(),
        FRAGMENT,
        vec![target],
        CutSources::new(1, crate::distributed::durability::DurabilityTier::Native),
        None,
    )
    .unwrap();
    assert_eq!(attempts.recv_timeout(WATCHDOG), Ok(0));
    fixture.stop_owners();
    // A receipt above the synced end makes the poller poll the closed session.
    cut.receipted(0, 1);
    assert_eq!(attempts.recv_timeout(WATCHDOG), Ok(1));
    assert_eq!(
        attempts.recv_timeout(WATCHDOG),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "the poller reconnected to a route that cannot wait"
    );
    let stats = cut.stats();
    assert_eq!((stats.poll_failures, stats.reports), (2, 0));
    assert_eq!(stats.persisted_next, 0);
    cut.stop();
}
