//! Device bytes written per put, from the production page counter.
//!
//! Frames lie back to back and several small puts share a 4 KiB page. The
//! table is the record of that: run it before and after a change of the log
//! format with
//! `cargo test ... packing_bytes -- --ignored --nocapture`.
//! With several callers the sharing depends on timing, so compare runs of one
//! host only.

use super::pipeline_tests::Fixture;
use super::*;
use crate::key_shape::KeyType;
use std::thread;

const VALUE_BYTES: [usize; 4] = [100, 512, 1024, 4096];
const CALLERS: [usize; 3] = [1, 16, 64];
/// Per cell, a multiple of every caller count.
const PUTS: usize = 640;
const MIB: usize = 1024 * 1024;

/// One owner with production-like frame and extent sizes.
fn fixture() -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("packing-bytes").expect("temp dir"),
        1,
        PUTS,
        KeyShape::new_single(8, 1, KeyType::uniform(1)),
        64,
        |config| {
            config.storage.batch_limits.max_encoded_bytes = 8 * 1024;
            config.storage.group_limits.max_encoded_bytes = MIB - 8;
            config.storage.fragment_bytes = MIB as u64;
            config.storage.wal_file_bytes = 8 * MIB as u64;
            config.storage.max_reference_metadata_bytes = 64 * MIB;
            config.max_pending_batches = PUTS;
            config.max_pending_bytes = 16 * MIB;
        },
        |_| {},
    )
}

/// Page bytes, frame bytes and page writes of `PUTS` confirmed puts.
fn write_puts(value_bytes: usize, callers: usize) -> (u64, u64, u64) {
    let fixture = fixture();
    let database = fixture.open();
    let metrics = database.core.live_metrics.as_ref().expect("live metrics");
    let before = metrics.snapshot().counts;
    thread::scope(|scope| {
        for caller in 0..callers {
            let database = &database;
            scope.spawn(move || {
                for put in 0..PUTS / callers {
                    let number = (put * callers + caller) as u64;
                    database
                        .write_batch(vec![Mutation::Put {
                            keyspace: KeySpace(0),
                            key: number.to_be_bytes().to_vec().into(),
                            value: vec![7; value_bytes].into(),
                        }])
                        .expect("put");
                }
            });
        }
    });
    // Every put is confirmed, so its page write was counted.
    let after = metrics.snapshot().counts;
    (
        after.leased_page_bytes - before.leased_page_bytes,
        after.leased_bytes - before.leased_bytes,
        after.leased_pages - before.leased_pages,
    )
}

/// Frames lie back to back, so concurrent small puts share page writes.
#[test]
fn concurrent_small_puts_share_page_writes() {
    let (page_bytes, frame_bytes, pages) = write_puts(100, 64);
    assert!(
        pages < PUTS as u64,
        "{PUTS} puts of 100 B made {pages} page writes ({page_bytes} page bytes, {frame_bytes} frame bytes)"
    );
}

#[test]
#[ignore = "prints the table of device bytes per put"]
fn packing_bytes_per_put() {
    println!("value callers page_bytes/put file_bytes/put pages/put");
    for value_bytes in VALUE_BYTES {
        for callers in CALLERS {
            let (page_bytes, frame_bytes, pages) = write_puts(value_bytes, callers);
            let per_put = |total: u64| total as f64 / PUTS as f64;
            println!(
                "{value_bytes} {callers} {:.0} {:.0} {:.3}",
                per_put(page_bytes),
                per_put(frame_bytes),
                per_put(pages),
            );
        }
    }
}
