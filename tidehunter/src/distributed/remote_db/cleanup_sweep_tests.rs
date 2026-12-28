//! Crash sweep with cleanup on: a seeded data set, a relocation pass stopped
//! at each of its boundaries with writes there, a process crash or a power cut
//! of one owner, a reopen, and a further pass. No certified value may be lost
//! or wrong; writes left unsynced at a power cut may be gone, but leave the
//! value they replaced.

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
    /// Writes while the covering store runs, which leaves young cells dirty;
    /// the store then retires files and the crash comes after it.
    Written,
    /// The first stripe's list misses one survivor: the pass completes and
    /// that stream keeps its start, then the crash comes.
    Unlisted,
}

const STOPS: [Stop; 13] = [
    Stop::Written,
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
    Stop::Unlisted,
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

/// The value bytes each key may hold, `None` for deleted: its certified state,
/// and the writes since that no owner was asked to sync.
type Model = HashMap<u64, Vec<Option<u8>>>;

/// `writes` puts and, one in eight, deletes; `certify` syncs them on their
/// owners.
fn mutate(
    db: &Db,
    model: &mut Model,
    random: &mut Random,
    owners: usize,
    writes: u64,
    certify: bool,
) {
    let mut written = Vec::new();
    for _ in 0..writes {
        let sequence = sweep_key(random);
        let owner = random.below(owners as u64) as u32;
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
            written.push((sequence, None));
        } else {
            let byte = random.below(251) as u8;
            put_on(db, owner, sequence, byte);
            written.push((sequence, Some(byte)));
        }
    }
    for (sequence, value) in written {
        model
            .entry(sequence)
            .or_insert_with(|| vec![None])
            .push(value);
    }
    if certify {
        flush_durable(db);
        for allowed in model.values_mut() {
            allowed.drain(..allowed.len() - 1);
        }
    }
}

/// Reads every key and keeps what was read as its certified state.
fn verify(db: &Db, model: &mut Model, context: &str) {
    for (&sequence, allowed) in model {
        let value = value_of(db, sequence).map(|value| {
            assert_eq!(value.len(), VALUE, "{context}: key {sequence:#x}");
            value[0]
        });
        assert!(
            allowed.contains(&value),
            "{context}: key {sequence:#x} reads {value:?}, expected one of {allowed:?}"
        );
        allowed.clear();
        allowed.push(value);
    }
}

/// One pass stopped at `stop` with writes there, synced if `certify`, then a
/// crash of the coordinator and, with `lost`, a power cut of that owner.
fn round(seed: u64, owners: usize, stop: Stop, lost: Option<usize>, certify: bool) {
    let context =
        format!("seed {seed}, {owners} owners, {stop:?}, lost {lost:?}, certified {certify}");
    let mut random = Random(seed);
    let every = Arc::new(AtomicBool::new(true));
    let shape = many_cell_shape_stopping(Arc::clone(&every));
    let mut fixture = fixture_with_owners(owners, shape, 128 * KIB as usize, 256 * KIB as usize);
    // One stripe for `Written`: a later stripe would write the young cells.
    if !matches!(stop, Stop::Written) {
        fixture.config.index.relocation_stripe_bytes = FILE;
    }
    let db = open(&fixture);
    let mut model = Model::new();
    // Each owner gets the writes of one of two: a pass reclaims whole files of
    // an owner's stream, so a stream below one file gives it nothing to do.
    mutate(
        &db,
        &mut model,
        &mut random,
        owners,
        CELLS * KEYS_PER_CELL * 3 * owners as u64 / 2,
        true,
    );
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
        Stop::Unlisted => core.test_hooks.lock().relocation_forget_survivor = true,
        Stop::Prune => core.test_hooks.lock().relocation_prune_interruption = true,
        Stop::Stripe => core.test_hooks.lock().relocation_stripe_interruption = true,
        Stop::Store(_) | Stop::Never | Stop::Written => {}
    }
    let storing = matches!(stop, Stop::Written).then(|| core.table.pause_next_pass());
    let (finished, outcome) = std::sync::mpsc::sync_channel(1);
    let pass_db = Arc::clone(&db);
    let relocation = std::thread::spawn(move || {
        if let Stop::Store(boundary) = stop {
            inject_snapshot_fault(boundary);
        }
        let result = pass_db
            .remote_for_test()
            .relocation_pass(false, &AtomicBool::new(false));
        // Whether it stored, or that it failed. Sent before the wake below, so
        // that a round woken by a pass that ended sees its outcome.
        let _ = finished.send(
            result
                .map(|report| report.stored_target.is_some())
                .map_err(drop),
        );
        // Also wakes a round whose stop the pass did not reach.
        let _ = entered.try_send(());
    });
    // A round whose pass does not reach its stop tests nothing.
    if let Some((parked, resume)) = storing {
        parked.recv_timeout(WAIT).expect("the covering store parks");
        mutate(&db, &mut model, &mut random, owners, CELLS * 2, certify);
        resume.send(()).expect("resume the store");
        assert_eq!(
            outcome.recv_timeout(WAIT),
            Ok(Ok(true)),
            "{context}: the pass failed or stored nothing"
        );
        assert!(
            core.table.large_table().dirty_cells_for_test() > 0,
            "{context}: the store left no written cell dirty"
        );
    } else {
        parked
            .recv_timeout(WAIT)
            .unwrap_or_else(|_| panic!("{context}: the pass neither stopped nor ended"));
        match stop {
            Stop::Copied | Stop::CellFlush(_) => assert!(
                outcome.try_recv().is_err(),
                "{context}: the pass ended before its stop"
            ),
            _ => assert_eq!(
                outcome.recv_timeout(WAIT),
                Ok(if matches!(stop, Stop::Never | Stop::Unlisted) {
                    Ok(true)
                } else {
                    Err(())
                }),
                "{context}: the whole pass stores, a stopped one fails"
            ),
        }
        if matches!(stop, Stop::Unlisted) {
            let unmet = core.table.metrics().relocation_unmet_survivors.get();
            eprintln!("{context}: {unmet} unmet survivor blocked its stream");
            assert_eq!(unmet, 1, "{context}: premise: the stream is blocked");
        }
        // A store that fails after it drained the owner queues stops the
        // database, so no write follows it.
        if matches!(stop, Stop::Store(SnapshotBoundary::AfterDrain)) {
            let next = core.snapshot_table();
            assert!(next.is_err(), "{context}: a further store: {next:?}");
        } else {
            mutate(&db, &mut model, &mut random, owners, CELLS * 2, certify);
        }
    }
    // Read at the open after the crash: the further pass reclaims every stream.
    fixture.config.index.relocation_max_reclaim_pct = 100;
    let (db, _) = crash(&mut fixture, epoch, lost, move || {
        let _ = release.send(());
        relocation.join().expect("relocation thread");
        // A pass stopped by an injected failure may leave it failed; the
        // images are taken.
        let _ = db.wait_for_background_threads_to_finish();
    });
    verify(&db, &mut model, &context);
    // The next cleanup, with the Stop moved above everything: every value the
    // images hold leaves the stream the crash ended, and its files go. Work
    // that a view, a start or a cut wrong after recovery would hide stays.
    mutate(
        &db,
        &mut model,
        &mut random,
        owners,
        CELLS * KEYS_PER_CELL,
        true,
    );
    // A pass reclaims whole files of an owner's two streams, the crashed one
    // first. With more than a file in each new stream, all of the crashed one
    // is within reach. Keys outside the model, so that no old value dies.
    for write in 0..FILE / VALUE as u64 + 8 {
        for owner in 0..owners as u32 {
            put_on(&db, owner, PAD_BASE + write % 4, 1);
        }
    }
    // Relaxed: the pass below starts after this.
    every.store(false, Ordering::Relaxed);
    let mut batch = db.write_batch();
    batch.write(db.ks("s"), key(LAST_STOP), fill_value(LAST_STOP));
    batch.commit().expect("write the last Stop");
    flush_durable(&db);
    let held = addresses_in(&db, &model, epoch);
    assert!(
        !held.is_empty(),
        "{context}: premise: values in the crashed stream"
    );
    let report = pass(&db);
    assert!(
        report.stored_target.is_some(),
        "{context}: the further pass stored nothing: {report:?}"
    );
    verify(&db, &mut model, &format!("{context}, after a further pass"));
    let stayed = addresses_in(&db, &model, epoch);
    assert!(stayed.is_empty(), "{context}: not moved: {stayed:?}");
    for address in held {
        let (owner, file) = (address.partition as usize, address.offset / FILE);
        assert!(
            !owner_wal_exists(&fixture, owner, epoch, file),
            "{context}: owner {owner} keeps file {file} of epoch {epoch}: {report:?}"
        );
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// Where the live values of the model's keys are in the streams of `epoch`.
fn addresses_in(db: &Db, model: &Model, epoch: u64) -> Vec<PhysicalValueAddress> {
    let table = db.remote_for_test().hybrid_table();
    model
        .keys()
        .filter_map(|&sequence| {
            let position = table
                .get(db.ks("a"), &key(sequence), newest_cut())
                .expect("lookup")?;
            let address = position
                .resolve_address(table.locations())
                .expect("the indexed position resolves");
            (address.segment_generation == epoch).then_some(address)
        })
        .collect()
}

/// `TH_CLEANUP_SEEDS` rounds from `TH_CLEANUP_SEED` over every stop, each with
/// a process crash, a power cut of one owner after its writes are synced and
/// one with writes still unsynced. `TH_CLEANUP_OWNERS` owners, 2 by default.
#[test]
#[ignore = "long crash sweep with cleanup on; TH_CLEANUP_SEED=1 TH_CLEANUP_SEEDS=20"]
fn cleanup_crash_sweep() {
    let number = |name, default: u64| {
        std::env::var(name).map_or(default, |value| value.parse().expect("a number"))
    };
    let first = number("TH_CLEANUP_SEED", 1);
    let seeds = number("TH_CLEANUP_SEEDS", 1);
    let owners = number("TH_CLEANUP_OWNERS", 2) as usize;
    assert!((1..=16).contains(&owners), "TH_CLEANUP_OWNERS");
    for seed in first..first + seeds {
        for (at, stop) in STOPS.into_iter().enumerate() {
            let owner = (seed as usize + at) % owners;
            for (lost, certify) in [(None, true), (Some(owner), true), (Some(owner), false)] {
                let started = std::time::Instant::now();
                round(seed, owners, stop, lost, certify);
                eprintln!(
                    "{stop:?} lost {lost:?} certified {certify}: {:?}",
                    started.elapsed()
                );
            }
        }
        eprintln!("cleanup crash sweep: seed {seed} done");
    }
}
