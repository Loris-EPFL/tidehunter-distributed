use super::*;

fn record(id: u64, version: u64, at_ns: u64) -> [u8; RECORD] {
    let mut record = [0; RECORD];
    record[..8].copy_from_slice(&id.to_le_bytes());
    record[8..16].copy_from_slice(&version.to_le_bytes());
    record[16..].copy_from_slice(&at_ns.to_le_bytes());
    record
}

#[test]
fn a_lost_or_damaged_value_is_told_from_the_acknowledged_one() {
    let fill = value_bytes(&[7; 16], 1, 5, 4096, 1.0);
    let found = |bytes: &Bytes| judge(Some(bytes), 5, 9, &fill);
    assert_eq!(found(&versioned_value(5, 9, 4096)), Verdict::Current);
    // A later call that was applied but not acknowledged is no loss.
    assert_eq!(found(&versioned_value(5, 12, 4096)), Verdict::Current);
    assert_eq!(found(&versioned_value(5, 8, 4096)), Verdict::Old);
    assert_eq!(found(&fill), Verdict::Old);
    assert_eq!(judge(None, 5, 9, &fill), Verdict::Missing);
    assert_eq!(found(&versioned_value(6, 9, 4096)), Verdict::Wrong);
    let mut damaged = versioned_value(5, 9, 4096).to_vec();
    damaged[4000] ^= 1;
    assert_eq!(found(&Bytes::from(damaged)), Verdict::Wrong);
    assert_eq!(found(&versioned_value(5, 9, 1024)), Verdict::Wrong);
}

#[test]
fn the_check_takes_the_last_acknowledged_write_of_the_recent_keys() {
    let mut log = Vec::new();
    // Key 1: written long ago only. Key 2: long ago and recently. Key 3: two
    // recent writes whose records are out of order.
    for row in [
        record(1, 1, 10),
        record(2, 2, 20),
        record(3, 7, 120),
        record(2, 4, 100),
        record(3, 5, 110),
    ] {
        log.extend_from_slice(&row);
    }
    // Cut off by the kill.
    log.extend_from_slice(&record(4, 9, 130)[..10]);
    let keys = to_check(&log, 100);
    assert_eq!(
        keys.into_iter().collect::<Vec<_>>(),
        [
            (
                2,
                Acked {
                    version: 4,
                    at_ns: 100
                }
            ),
            (
                3,
                Acked {
                    version: 7,
                    at_ns: 120
                }
            )
        ]
    );
}

#[test]
fn the_report_splits_losses_at_the_kill() {
    let acked = |at_ns| Acked { version: 1, at_ns };
    let report = verify_report(
        10,
        &[
            (1, acked(2_000_000_000), Some(Verdict::Old)),
            (2, acked(2_900_000_000), Some(Verdict::Missing)),
            (3, acked(3_500_000_000), Some(Verdict::Old)),
            (4, acked(1_000_000_000), None),
        ],
        3_000_000_000,
    );
    assert_eq!(report["old"], 2);
    assert_eq!(report["missing"], 1);
    assert_eq!(report["unread_with_error"], 1);
    assert_eq!(report["lost_acknowledged_before_kill"], 2);
    assert_eq!(report["lost_acknowledged_before_kill_oldest_s"], 1.0);
    assert_eq!(report["lost_acknowledged_after_kill"], 1);
    assert_eq!(report["lost_acknowledged_after_kill_first_s"], 0.5);
    assert_eq!(report["lost_acknowledged_after_kill_latest_s"], 0.5);
}

#[test]
fn a_stall_is_not_caught_up_with_a_burst() {
    let mut pace = Pace {
        rate: 1000,
        counted: 0,
    };
    assert_eq!(pace.due(Duration::from_millis(10)), (10, 0));
    assert_eq!(pace.due(Duration::from_millis(11)), (1, 0));
    assert_eq!(pace.due(Duration::from_millis(511)), (50, 450));
    assert_eq!(pace.due(Duration::from_millis(512)), (1, 0));
}

#[test]
fn a_plan_whose_probes_are_written_is_refused() {
    let plan = |write_ids, probe_ids| Plan {
        backend: BackendSpec {
            kind: "tikv".into(),
            options: json!({}),
        },
        key_namespace_hex: "07".repeat(16),
        seed: 1,
        value_size: 4096,
        keys: 100,
        write_ids,
        probe_ids,
        epoch: 0,
        write_rate: 1,
        read_rate: 1,
        probe_rate: 1,
        drop_every: 0,
    };
    assert!(plan((0, 80), (80, 100)).check().is_ok());
    assert!(plan((0, 81), (80, 100)).check().is_err());
    assert!(plan((0, 101), (80, 100)).check().is_err());
    assert_eq!(plan((0, 80), (80, 100)).namespace().ok(), Some([7; 16]));
}
