//! `max_pending_bytes` at its largest value: a restore's batches are all
//! pending at once, the ledger stays exact at the bound, and a crash with all
//! of them unconfirmed loses none.

use super::concurrent::WriteGrant;
use super::pipeline_tests::Fixture;
use super::tests::fail_stop_without_checkpoint;
use super::*;
use std::thread;
use std::time::Instant;

const MIB: usize = 1024 * 1024;
/// The ingest workers of a Sui restore, each with one batch in flight.
const WRITERS: u32 = 14;
/// The operation count of a native Sui restore batch.
const RECORDS: u32 = 100_000;

/// A bijection that spreads the keys over the cells.
fn key(id: u32) -> [u8; 4] {
    id.wrapping_mul(0x9E37_79B1).to_be_bytes()
}

fn fixture() -> Fixture {
    let batch = 16 * MIB;
    Fixture::new_with_root(
        tempdir::TempDir::new("pending-limit").expect("scratch directory"),
        2,
        1024,
        KeyShape::new_single(4, 64, crate::key_shape::KeyType::uniform(16)),
        64,
        |config| {
            config.storage.batch_limits.max_operations = RECORDS;
            config.storage.batch_limits.max_encoded_bytes = batch;
            config.storage.group_limits.max_encoded_bytes = batch + 4096;
            config.storage.fragment_bytes = 32 * MIB as u64;
            config.storage.wal_file_bytes = 256 * MIB as u64;
            config.storage.max_reference_metadata_bytes = 256 * MIB;
            config.max_pending_bytes = RemoteDatabaseConfig::MAX_PENDING_BYTES;
            config.live_nvme.max_inflight_bytes =
                (2 * (batch + 8) + 3 * 4095).next_multiple_of(4096);
        },
        |_| {},
    )
}

#[test]
fn a_bound_above_the_largest_is_refused() {
    let mut config = fixture().config.clone();
    config.validate().expect("the largest bound is valid");
    config.max_pending_bytes += 1;
    config.validate().expect_err("one byte above the bound");
}

#[test]
fn the_ledger_is_exact_at_the_largest_bound() {
    let fixture = fixture();
    let db = fixture.open();
    let bound = RemoteDatabaseConfig::MAX_PENDING_BYTES;
    let admission = &db.core.admission;
    let all = admission
        .reserve(bound - 1, || Ok(()))
        .expect("below the bound");
    let last = admission.reserve(1, || Ok(())).expect("up to the bound");
    let charges = admission.charges();
    assert_eq!((charges.requests, charges.bytes), (2, bound));
    admission
        .reserve_grant(
            WriteGrant {
                requests: 1,
                bytes: 1,
                slots: 0,
                owner: None,
            },
            false,
            std::time::Instant::now(),
            || Ok(()),
        )
        .err()
        .expect("one byte above the bound does not fit");
    assert_eq!(admission.charges(), charges);
    drop((all, last));
    let charges = admission.charges();
    assert_eq!((charges.requests, charges.bytes), (0, 0));
}

#[test]
fn a_crash_with_every_restore_batch_unconfirmed_loses_none() {
    let fixture = fixture();
    let db = fixture.open();
    // No batch publishes, so every one stays pending with its charge.
    {
        let mut hooks = db.core.test_hooks.lock();
        hooks.hold_publication = Some(0);
        hooks.hold_publication_above = Some(0);
    }
    let value = Bytes::from(vec![7u8; 32]);
    thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let (db, value) = (&db, &value);
                scope.spawn(move || {
                    let first = writer * RECORDS;
                    db.write_batch(
                        (first..first + RECORDS)
                            .map(|id| Mutation::Put {
                                keyspace: KeySpace(0),
                                key: key(id).to_vec().into(),
                                value: value.clone(),
                            })
                            .collect(),
                    )
                })
            })
            .collect();
        // A writer that waited for admission would never get a sequence: the
        // others return their bytes only when they publish.
        let deadline = Instant::now() + fixture.config.timeout;
        while (0..u64::from(WRITERS)).any(|sequence| db.core.durable_receipt(sequence).is_none()) {
            assert!(
                Instant::now() < deadline,
                "a batch is not durable: {:?}",
                db.core.admission.charges()
            );
            thread::yield_now();
        }
        let charges = db.core.admission.charges();
        assert_eq!(charges.requests, WRITERS as usize);
        assert!(
            charges.bytes > 256 * MIB,
            "the batches fit the old bound: {charges:?}"
        );
        assert_eq!(db.core.admission.queued_waiters(), 0);
        db.core
            .begin_failure(&LocalDbError::new("injected fail-stop before reopen"));
        for writer in writers {
            writer
                .join()
                .expect("writer")
                .expect_err("an unpublished write has no outcome");
        }
    });
    fail_stop_without_checkpoint(db);
    let mut reopened = fixture.open();
    assert_eq!(reopened.recovery_stats().tail_batches, u64::from(WRITERS));
    for id in 0..WRITERS * RECORDS {
        assert_eq!(
            reopened
                .get(KeySpace(0), &key(id))
                .expect("read")
                .as_deref(),
            Some(&value[..]),
            "record {id}"
        );
    }
    reopened.shutdown().expect("shutdown");
}
