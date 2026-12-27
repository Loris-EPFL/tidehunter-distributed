//! Crash sweep with cleanup on: a seeded data set, a striped relocation pass
//! stopped at each of its boundaries with writes there, a process crash or a
//! power cut of one owner, a reopen, and a further pass. No value may be lost
//! or wrong: everything is durable before each crash.

use super::*;
use std::collections::HashMap;

/// Cells of keyspace "a": four mutexes of four cells.
const CELLS: u64 = 16;
const KEYS_PER_CELL: u64 = 12;

/// Where one round stops its pass.
#[derive(Clone, Copy, Debug)]
enum Stop {
    /// Between a copy and its re-point.
    Copied,
    /// A cell's blob is written and the cell does not name it yet.
    CellFlush(usize),
    /// The covering store fails at a durable step.
    Store(SnapshotBoundary),
    /// The covering store is durable and the starts adopted, nothing retired.
    Prune,
    /// One stripe stored and retired, the next not started.
    Stripe,
    /// The pass completes.
    Never,
}

const STOPS: [Stop; 11] = [
    Stop::Copied,
    Stop::CellFlush(1),
    Stop::CellFlush(7),
    Stop::Store(SnapshotBoundary::AfterFlush),
    Stop::Store(SnapshotBoundary::AfterIndexSync),
    Stop::Store(SnapshotBoundary::AfterDurableTarget),
    Stop::Store(SnapshotBoundary::AfterDrain),
    Stop::Prune,
    Stop::Stripe,
    Stop::Never,
    Stop::CellFlush(14),
];

/// SplitMix64: a seed gives the same round on every run.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % bound
    }
}

fn sweep_key(random: &mut Random) -> u64 {
    (random.below(CELLS) << 60) | random.below(KEYS_PER_CELL)
}

/// The value byte of each key the database must hold, `None` once deleted.
type Model = HashMap<u64, Option<u8>>;

/// `writes` puts and, one in eight, deletes, certified on their owners.
fn mutate(db: &Db, model: &mut Model, random: &mut Random, writes: u64) {
    for _ in 0..writes {
        let sequence = sweep_key(random);
        let owner = random.below(2) as u32;
        if random.below(8) == 0 {
            on_owner(owner, || {
                db.remote_for_test().write_batch(vec![
                    crate::distributed::codec::Mutation::Delete {
                        keyspace: db.ks("a"),
                        key: key(sequence).into(),
                    },
                ])
            })
            .expect("delete");
            model.insert(sequence, None);
        } else {
            let byte = random.below(251) as u8;
            put_on(db, owner, sequence, byte);
            model.insert(sequence, Some(byte));
        }
    }
    flush_durable(db);
}

fn verify(db: &Db, model: &Model, context: &str) {
    for (&sequence, &expected) in model {
        let value = value_of(db, sequence);
        assert_eq!(
            value.as_deref().map(|value| (value[0], value.len())),
            expected.map(|byte| (byte, VALUE)),
            "{context}: key {sequence:#x}"
        );
    }
}

/// Runs one pass up to `stop`, calls `at_stop` there, and hands back what the
/// caller needs to take crash images while the pass is stopped.
fn round(seed: u64, stop: Stop, lost: Option<usize>) {
    let context = format!("seed {seed}, {stop:?}, lost {lost:?}");
    let mut random = Random(seed);
    let mut fixture =
        fixture_with_owners(2, many_cell_shape(), 128 * KIB as usize, 256 * KIB as usize);
    fixture.config.index.relocation_stripe_bytes = FILE;
    let db = open(&fixture);
    let mut model = Model::new();
    mutate(&db, &mut model, &mut random, CELLS * KEYS_PER_CELL * 3);
    stop_marker(&db);
    flush_durable(&db);
    let epoch = serving_epoch(&db);
    let (entered, parked) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel::<()>(1);
    let core = db.remote_for_test().write_core();
    match stop {
        Stop::Copied => {
            core.test_hooks.lock().relocation_copy_pause = Some((
                {
                    let (copied, seen) = std::sync::mpsc::sync_channel(1);
                    let entered = entered.clone();
                    std::thread::spawn(move || {
                        if seen.recv().is_ok() {
                            let _ = entered.send(());
                        }
                    });
                    copied
                },
                resume,
            ));
        }
        Stop::CellFlush(nth) => {
            let resume = parking_lot::Mutex::new(Some(resume));
            let flushes = std::sync::atomic::AtomicUsize::new(0);
            let entered = entered.clone();
            core.table
                .large_table()
                .fp
                .0
                .write()
                .fp_relocation_flush_before_completion =
                crate::failpoints::FailPoint::from_fn(move || {
                    // Relaxed: only the relocation thread counts.
                    if flushes.fetch_add(1, Ordering::Relaxed) + 1 == nth
                        && let Some(resume) = resume.lock().take()
                    {
                        let _ = entered.send(());
                        let _ = resume.recv_timeout(WAIT);
                    }
                });
        }
        Stop::Prune => core.test_hooks.lock().relocation_prune_interruption = true,
        Stop::Stripe => core.test_hooks.lock().relocation_stripe_interruption = true,
        Stop::Store(_) | Stop::Never => {}
    }
    let (finished, outcome) = std::sync::mpsc::sync_channel(1);
    let pass_db = Arc::clone(&db);
    let relocation = std::thread::spawn(move || {
        if let Stop::Store(boundary) = stop {
            inject_snapshot_fault(boundary);
        }
        let result = pass_db
            .remote_for_test()
            .relocation_pass(false, &AtomicBool::new(false));
        let failed = result.is_err();
        // Also wakes a round whose stop the pass did not reach.
        let _ = entered.try_send(());
        let _ = finished.send(failed);
    });
    parked
        .recv_timeout(WAIT)
        .unwrap_or_else(|_| panic!("{context}: the pass neither stopped nor ended"));
    // A round whose pass does not reach its stop tests nothing.
    match stop {
        Stop::Copied | Stop::CellFlush(_) => assert!(
            outcome.try_recv().is_err(),
            "{context}: the pass ended before its stop"
        ),
        Stop::Store(_) | Stop::Prune | Stop::Stripe | Stop::Never => assert_eq!(
            outcome.recv_timeout(WAIT),
            Ok(!matches!(stop, Stop::Never)),
            "{context}: whether the pass failed"
        ),
    }
    mutate(&db, &mut model, &mut random, CELLS * 2);
    let (db, _) = crash(&mut fixture, epoch, lost, move || {
        let _ = release.send(());
        relocation.join().expect("relocation thread");
        // A pass stopped by an injected failure may leave it failed; the
        // images are taken.
        let _ = db.wait_for_background_threads_to_finish();
    });
    verify(&db, &model, &context);
    // The next cleanup reclaims from what the images hold.
    mutate(&db, &mut model, &mut random, CELLS * KEYS_PER_CELL);
    stop_marker(&db);
    flush_durable(&db);
    pass(&db);
    verify(&db, &model, &format!("{context}, after a further pass"));
    db.wait_for_background_threads_to_finish().unwrap();
}

/// `TH_CLEANUP_SEEDS` rounds from `TH_CLEANUP_SEED` over every stop, each with
/// a process crash and with a power cut of one owner.
#[test]
#[ignore = "long crash sweep with cleanup on; TH_CLEANUP_SEED=1 TH_CLEANUP_SEEDS=20"]
fn cleanup_crash_sweep() {
    let number = |name, default: u64| {
        std::env::var(name).map_or(default, |value| value.parse().expect("a number"))
    };
    let first = number("TH_CLEANUP_SEED", 1);
    let seeds = number("TH_CLEANUP_SEEDS", 2);
    for seed in first..first + seeds {
        for (at, stop) in STOPS.into_iter().enumerate() {
            let owner = (seed as usize + at) % 2;
            for lost in [None, Some(owner)] {
                let started = std::time::Instant::now();
                round(seed, stop, lost);
                eprintln!("{stop:?} lost {lost:?}: {:?}", started.elapsed());
            }
        }
        eprintln!("cleanup crash sweep: seed {seed} done");
    }
}
