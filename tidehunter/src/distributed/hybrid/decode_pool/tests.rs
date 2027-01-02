//! Tests for the fixed decode pool.
//!
//! These use the real member frame codec (`CrcFrame` plus the native entry
//! decoder) and no engine, so they are deterministic and cheap. Order is
//! asserted on distinguishable keys and values; the failure case corrupts one
//! member's payload so exactly that task must fail.

use super::*;
use crate::crc::CrcFrame;
use crate::db::WalEntry;
use crate::distributed::types::BatchVersion;
use crate::key_shape::{KeyShape, KeyShapeBuilder, KeySpace, KeyType};
use std::time::{Duration, Instant};

/// A one-keyspace shape with the uniform key the Sui crosswalk uses.
fn shape() -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("ordinary_application_data", 1, 1, KeyType::uniform(1));
    builder.build()
}

fn keyspace(shape: &KeyShape) -> KeySpace {
    shape
        .iter_ks()
        .next()
        .expect("the shape has one keyspace")
        .id()
}

/// One member frame holding a put of `key`/`value`.
fn member_frame(shape: &KeyShape, key: &[u8], value: &[u8]) -> Bytes {
    let entry = WalEntry::Record(
        keyspace(shape),
        Bytes::copy_from_slice(key),
        Bytes::copy_from_slice(value),
        false,
    );
    Bytes::copy_from_slice(CrcFrame::new(&entry).as_ref())
}

/// One task for member `index`, whose value is `value-{index}`.
fn task(shape: &KeyShape, index: usize) -> DecodeTask {
    let key = format!("k{index}");
    let value = format!("value-{index}");
    let frame = member_frame(shape, key.as_bytes(), value.as_bytes());
    DecodeTask {
        key: MemberKey::Indexed(Bytes::from_owner(key.into_bytes())),
        position: VersionPosition::from_parts(
            BatchVersion {
                epoch: 1,
                sequence: index as u64,
            },
            0,
            4096 * index as u64,
            u32::try_from(frame.len()).expect("the member frame fits an address length"),
            0,
        )
        .expect("valid test position"),
        frame,
    }
}

fn expected(index: usize) -> (Bytes, Bytes) {
    (
        Bytes::from_owner(format!("k{index}").into_bytes()),
        Bytes::from_owner(format!("value-{index}").into_bytes()),
    )
}

/// Every task decodes to its own value, in task order, whatever the completion
/// order of the chunks is.
#[test]
fn a_pooled_batch_decodes_every_member_in_task_order() {
    let shape = shape();
    let desc = shape.ks(keyspace(&shape));
    let pool = DecodePool::new();
    assert!(
        pool.worker_count() >= 1,
        "the pool starts at least one worker, got {}",
        pool.worker_count()
    );
    let members = 37;
    let tasks: Vec<DecodeTask> = (0..members).map(|index| task(&shape, index)).collect();
    let outcomes = pool.decode(desc, tasks);
    assert_eq!(
        outcomes.len(),
        members,
        "one outcome per task, got {}",
        outcomes.len()
    );
    for (index, outcome) in outcomes.into_iter().enumerate() {
        let member = outcome
            .unwrap_or_else(|error| panic!("member {index} failed to decode: {error}"))
            .unwrap_or_else(|| panic!("member {index} decoded to a tombstone"));
        assert_eq!(
            member,
            expected(index),
            "member {index} decodes to its own key and value"
        );
    }
}

/// Batches narrower than the pool start at different workers, so one held
/// worker does not stop them all.
#[test]
fn narrow_batches_spread_over_the_workers() {
    let pool = DecodePool::with_workers(4);
    let shape = shape();
    let desc = shape.ks(keyspace(&shape));
    pool.hooks.gate.hold();
    let (shape, pool) = (&shape, &pool);
    std::thread::scope(|scope| {
        // Each two-member batch hands one member to a worker.
        for batch in 0..2 {
            scope.spawn(move || {
                let tasks = vec![task(shape, batch * 2), task(shape, batch * 2 + 1)];
                let outcomes = pool.decode(desc, tasks);
                assert_eq!(outcomes.len(), 2, "batch {batch} decodes");
            });
        }
        let deadline = Instant::now() + WAIT;
        while pool.hooks.gate.entered() < 2 {
            if Instant::now() >= deadline {
                pool.hooks.gate.release();
                panic!("two narrow batches queued behind one worker");
            }
            std::thread::yield_now();
        }
        pool.hooks.gate.release();
    });
}

/// A late zeroed page is refused on the pool as on the caller's thread.
#[test]
fn a_zeroed_member_is_refused_on_the_pool() {
    let shape = shape();
    let desc = shape.ks(keyspace(&shape));
    let pool = DecodePool::new();
    let mut tasks: Vec<DecodeTask> = (0..4).map(|index| task(&shape, index)).collect();
    tasks[2].frame = Bytes::from(vec![0u8; tasks[2].frame.len()]);
    let mut outcomes = pool.decode(desc, tasks);
    let error = outcomes
        .remove(2)
        .expect_err("a zeroed member cannot decode");
    assert!(error.message().contains("length disagrees"), "{error}");
    assert!(outcomes.iter().all(Result::is_ok), "the neighbours decode");
}

/// A corrupt member fails its own task only; the neighbour tasks still decode
/// and the error names the position of the corrupted task.
#[test]
fn a_decode_failure_is_attributed_to_its_slot() {
    let shape = shape();
    let desc = shape.ks(keyspace(&shape));
    let pool = DecodePool::new();
    let members = 16;
    let corrupt = 5;
    let mut tasks: Vec<DecodeTask> = (0..members).map(|index| task(&shape, index)).collect();
    let position = tasks[corrupt].position;
    let mut damaged = Vec::from(tasks[corrupt].frame.as_ref());
    let last = damaged.len() - 1;
    damaged[last] ^= 0xFF;
    tasks[corrupt].frame = Bytes::from_owner(damaged);
    let outcomes = pool.decode(desc, tasks);
    assert_eq!(outcomes.len(), members, "every task keeps its outcome");
    for (index, outcome) in outcomes.into_iter().enumerate() {
        if index == corrupt {
            let error = outcome.expect_err("the corrupted member cannot decode");
            assert!(
                error.message().contains("member record CRC mismatch"),
                "the error names the failed check: {error}"
            );
            assert!(
                error.message().contains(&format!(
                    "version {}:{}",
                    position.batch().epoch,
                    position.batch().sequence
                )),
                "the error names the corrupted task's position: {error}"
            );
        } else {
            assert!(
                outcome.is_ok_and(|member| member.is_some()),
                "member {index} still decodes"
            );
        }
    }
}

/// Two concurrent batches keep their own results; one batch's chunk count does
/// not leak into the other's.
#[test]
fn concurrent_batches_do_not_share_results() {
    let shape = shape();
    let desc = shape.ks(keyspace(&shape));
    let pool = DecodePool::new();
    std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            let tasks: Vec<DecodeTask> = (0..24).map(|index| task(&shape, index)).collect();
            pool.decode(desc, tasks)
        });
        let second = scope.spawn(|| {
            let tasks: Vec<DecodeTask> = (100..124).map(|index| task(&shape, index)).collect();
            pool.decode(desc, tasks)
        });
        for (handle, base) in [(first, 0usize), (second, 100usize)] {
            let outcomes = handle.join().expect("a decode thread does not panic");
            assert_eq!(outcomes.len(), 24, "each batch keeps its own member count");
            for (offset, outcome) in outcomes.into_iter().enumerate() {
                let index = base + offset;
                assert_eq!(
                    outcome.expect("the member decodes").expect("a put member"),
                    expected(index),
                    "member {index} answers from its own batch"
                );
            }
        }
    });
}

/// A page at or above the break-even takes the pooled path; a smaller one
/// decodes on the caller.
#[test]
fn worth_pooling_follows_the_measured_payload_break_even() {
    assert!(
        !worth_pooling(POOL_MIN_PAYLOAD_BYTES - 1),
        "a page below the break-even decodes inline"
    );
    assert!(!worth_pooling(0), "an empty payload decodes inline");
    assert!(
        worth_pooling(POOL_MIN_PAYLOAD_BYTES),
        "a page at the break-even pools"
    );
}

/// The one patience bound of this module: how long a test waits for progress
/// that must happen.
const WAIT: Duration = Duration::from_secs(10);

/// The input queue holds two batches per unit of pool size. With four workers,
/// eight full-width batches queue behind the four chunks the workers took, a
/// producer never waits for them, and the next producer blocks (`Wait`) until a
/// worker frees a slot.
///
/// The workers are held at the gate, so no batch can complete and the queue is
/// the only thing that moves. A narrower queue fails the first progress wait
/// (the ninth batch cannot be submitted), which is the behaviour this test
/// guards.
#[test]
fn a_full_pool_queue_blocks_the_next_producer_until_a_worker_frees_a_slot() {
    const WORKERS: usize = 4;
    let pool = DecodePool::with_workers(WORKERS);
    assert_eq!(
        pool.worker_count(),
        WORKERS,
        "the pool starts the four workers this test names"
    );
    let shape = shape();
    let desc = shape.ks(keyspace(&shape));
    let finished = AtomicUsize::new(0);
    pool.hooks.gate.hold();
    let shape = &shape;
    let pool = &pool;
    let finished = &finished;
    std::thread::scope(|scope| {
        // One full-width batch takes one chunk into each worker, and the
        // workers park there. The queue is now empty behind them. Each
        // producer decodes one more member itself.
        scope.spawn(move || {
            let tasks: Vec<DecodeTask> = (0..=WORKERS).map(|member| task(shape, member)).collect();
            let outcomes = pool.decode(desc, tasks);
            assert_eq!(outcomes.len(), WORKERS + 1, "the first batch decodes");
            finished.fetch_add(1, Ordering::Release);
        });
        let deadline = Instant::now() + WAIT;
        while pool.hooks.gate.entered() < WORKERS {
            if Instant::now() >= deadline {
                pool.hooks.gate.release();
                panic!(
                    "only {} of {WORKERS} workers reached the gate",
                    pool.hooks.gate.entered()
                );
            }
            std::thread::yield_now();
        }
        // Two batches per worker queue behind the held chunks: eight more.
        for batch in 1..=QUEUED_BATCHES_PER_POOL_SIZE * WORKERS {
            scope.spawn(move || {
                let base = 100 * batch;
                let tasks: Vec<DecodeTask> = (0..=WORKERS)
                    .map(|member| task(shape, base + member))
                    .collect();
                let outcomes = pool.decode(desc, tasks);
                assert_eq!(outcomes.len(), WORKERS + 1, "batch {batch} decodes");
                finished.fetch_add(1, Ordering::Release);
            });
        }
        let queued = QUEUED_BATCHES_PER_POOL_SIZE * WORKERS + 1;
        let deadline = Instant::now() + WAIT;
        while pool.hooks.submitted.load(Ordering::Acquire) < queued {
            if Instant::now() >= deadline {
                pool.hooks.gate.release();
                panic!(
                    "the pool queued {} of {queued} batches: two batches per worker must fit",
                    pool.hooks.submitted.load(Ordering::Relaxed)
                );
            }
            std::thread::yield_now();
        }
        // The workers are released before a failed check: the scope joins its
        // producers, which wait for them.
        let full = pool.hooks.gate.full();
        if full != 0 {
            pool.hooks.gate.release();
            panic!("two batches per worker queue without a waiting producer, {full} waited");
        }
        // The tenth batch finds every queue full and waits for a slot.
        scope.spawn(move || {
            let tasks: Vec<DecodeTask> = (0..=WORKERS)
                .map(|member| task(shape, 10_000 + member))
                .collect();
            let outcomes = pool.decode(desc, tasks);
            assert_eq!(
                outcomes.len(),
                WORKERS + 1,
                "the waiting producer's batch decodes"
            );
            finished.fetch_add(1, Ordering::Release);
        });
        let deadline = Instant::now() + WAIT;
        while pool.hooks.gate.full() == 0 {
            if Instant::now() >= deadline {
                pool.hooks.gate.release();
                panic!("a full pool queue must block the next producer");
            }
            std::thread::yield_now();
        }
        let early = finished.load(Ordering::Acquire);
        pool.hooks.gate.release();
        assert_eq!(early, 0, "no batch completes while the workers are held");
    });
    assert_eq!(
        finished.load(Ordering::Acquire),
        QUEUED_BATCHES_PER_POOL_SIZE * WORKERS + 2,
        "every batch completes after the queue drains"
    );
}
