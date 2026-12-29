//! Behavioral tests of the shared frontier/syncer and the native contract, plus a
//! seeded crash model of the recovery invariant (checkpoints reference only synced
//! positions). Every wait follows a signal (a channel, a frontier counter, or a
//! test-only barrier of the frontier) up to `PROGRESS_CAP`; no check relies on a sleep.

use super::frontier::{FlushTarget, Frontier, FrontierError, Syncer, flush_all};
use crate::distributed::test_bounds::PROGRESS_CAP;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

// The only time cap of this module: a hang guard for waits on a signal, never a premise.
const LIMIT: Duration = PROGRESS_CAP;

fn soon_instant() -> Instant {
    Instant::now() + LIMIT
}

/// A deadline that already passed. A wait that cannot succeed parks once and returns
/// `Timeout`; the outcome holds for any time, because the test itself holds the
/// precondition (a stalled fsync).
fn expired() -> Option<Instant> {
    Some(Instant::now())
}

fn soon() -> Option<Instant> {
    Some(Instant::now() + LIMIT)
}

/// A frontier that syncs only on demand (flush, stop).
fn lazy(start: u64) -> Arc<Frontier> {
    Frontier::new(start, u64::MAX).unwrap()
}

/// A syncer whose every fsync blocks until the test releases it.
struct Stalled {
    _syncer: Syncer,
    /// Receives the target of each fsync when it begins.
    entered: Receiver<u64>,
    /// One message lets one fsync return `Ok`.
    release: Sender<()>,
}

fn stalled(frontier: &Arc<Frontier>) -> Stalled {
    let (entered_tx, entered) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let syncer = Syncer::spawn("test-syncer", Arc::clone(frontier), move |end| {
        entered_tx.send(end).ok();
        // A dropped `release` sender lets shutdown proceed.
        release_rx.recv().ok();
        Ok(end)
    })
    .unwrap();
    Stalled {
        _syncer: syncer,
        entered,
        release,
    }
}

fn recording(frontier: &Arc<Frontier>) -> (Syncer, Arc<Mutex<Vec<u64>>>) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&calls);
    let syncer = Syncer::spawn("test-syncer", Arc::clone(frontier), move |end| {
        sink.lock().unwrap().push(end);
        Ok(end)
    })
    .unwrap();
    (syncer, calls)
}

#[test]
fn publish_appended_covers_the_range_from_the_frontier() {
    let f = lazy(64);
    f.publish_appended(100, 3).unwrap();
    f.publish_appended(160, 2).unwrap();
    let (appended, synced) = f.points();
    assert_eq!((appended.end, appended.batches), (160, 5));
    assert_eq!((synced.end, synced.batches), (64, 0));
}

#[test]
fn an_end_not_above_the_frontier_is_refused() {
    let f = lazy(0);
    f.publish_appended(20, 1).unwrap();
    assert_eq!(f.publish_appended(20, 1), Err(FrontierError::Behind));
    assert_eq!(f.publish_appended(10, 1), Err(FrontierError::Behind));
    let (appended, _) = f.points();
    assert_eq!((appended.end, appended.batches), (20, 1));
}

#[test]
fn a_zero_fragment_size_is_rejected() {
    assert_eq!(
        Frontier::new(0, 0).err(),
        Some(FrontierError::InvalidConfig)
    );
}

#[test]
fn flush_waits_for_everything_appended_before_it() {
    let f = lazy(0);
    let stall = stalled(&f);
    f.publish_appended(10, 1).unwrap();

    let first = {
        let f = Arc::clone(&f);
        thread::spawn(move || f.finish_flush(f.begin_flush()?, soon()))
    };
    assert_eq!(stall.entered.recv_timeout(LIMIT), Ok(10));
    // `flush_waits` counts only waits that blocked. The first flusher may still be between
    // `begin_flush` and its wait; release the fsync only once it is parked.
    f.wait_parked_flush_waits(1, soon_instant());

    // Appended after the first flush began, before the second one begins.
    f.publish_appended(20, 1).unwrap();
    let ticket = f.begin_flush().unwrap();
    assert_eq!(ticket, 20);

    // The fsync of 0..10 finishes. The second flush must not be satisfied by it.
    stall.release.send(()).unwrap();
    assert_eq!(first.join().unwrap(), Ok(10));
    assert_eq!(stall.entered.recv_timeout(LIMIT), Ok(20));
    assert_eq!(
        f.finish_flush(ticket, expired()),
        Err(FrontierError::Timeout)
    );
    // The timed-out wait parked (count 2). Park the finishing wait (count 3) before the
    // fsync of 0..20 is released, for the same reason as the first one.
    let second = {
        let f = Arc::clone(&f);
        thread::spawn(move || f.finish_flush(ticket, soon()))
    };
    f.wait_parked_flush_waits(3, soon_instant());
    stall.release.send(()).unwrap();
    assert_eq!(second.join().unwrap(), Ok(20));

    let stats = f.stats();
    assert_eq!(stats.flush_requests, 2);
    assert_eq!(stats.flush_waits, 3, "two finished waits and one timed out");
    assert_eq!(f.synced(), 20);
}

#[test]
fn flush_of_a_synced_owner_returns_without_waiting() {
    let f = lazy(500);
    let (syncer, calls) = recording(&f);
    let now = Some(Instant::now());
    assert_eq!(f.finish_flush(f.begin_flush().unwrap(), now), Ok(500));
    assert!(calls.lock().unwrap().is_empty());
    syncer.shutdown().unwrap();
}

#[test]
fn only_waits_that_park_are_counted() {
    let f = lazy(0);
    // Already reached: the wait returns from its lock-free check.
    assert_eq!(f.wait_flush(0, soon()), Ok(0));

    // Not reached, but the frontier already failed: the locked path returns before it
    // parks, so these calls did not block and are not counted.
    f.publish_appended(10, 1).unwrap();
    f.fail("test failure");
    assert_eq!(f.wait_flush(10, soon()), Err(FrontierError::Failed));
    assert_eq!(f.wait_flush(10, soon()), Err(FrontierError::Failed));

    let stats = f.stats();
    assert_eq!(stats.flush_waits, 0);
    assert_eq!(
        (stats.flush_wait_ns, stats.flush_wait_max_ns),
        (0, 0),
        "unparked flush waits are not counted"
    );
}

#[test]
fn one_fsync_covers_everything_completed_meanwhile() {
    let f = lazy(0);
    let stall = stalled(&f);
    f.publish_appended(10, 1).unwrap();
    f.request_sync().unwrap();
    assert_eq!(stall.entered.recv_timeout(LIMIT), Ok(10));

    // Nine more batches complete while the first fsync is stalled.
    for i in 1..10u64 {
        f.publish_appended(i * 10 + 10, 1).unwrap();
    }
    let ticket = f.begin_flush().unwrap();
    assert_eq!(ticket, 100);
    stall.release.send(()).unwrap();
    assert_eq!(stall.entered.recv_timeout(LIMIT), Ok(100));
    stall.release.send(()).unwrap();
    assert_eq!(f.finish_flush(ticket, soon()), Ok(100));

    let stats = f.stats();
    assert_eq!(stats.fsync_calls, 2);
    assert_eq!(stats.fsync_batches, 10);
    assert_eq!(stats.fsync_bytes, 100);
    assert_eq!(stats.max_batches_per_fsync, 9);
    assert_eq!(
        stats.peak_lag_bytes, 90,
        "lag at the start of the second fsync"
    );
    assert_eq!((stats.lag_bytes, stats.lag_batches), (0, 0));
    assert_eq!(stats.lag_age, Duration::ZERO);
}

#[test]
fn lag_counters_report_unsynced_bytes_batches_and_age() {
    // A chosen age, added to the time of the read. No wait: `stats_at` takes the time.
    const AGE: Duration = Duration::from_millis(5);
    let f = lazy(0);
    // The frontier takes `unsynced_since` inside the publish, so it lies in `before..=after`.
    let before = Instant::now();
    f.publish_appended(30, 2).unwrap();
    let after = Instant::now();
    let read_at = after + AGE;
    let stats = f.stats_at(read_at);
    assert_eq!((stats.lag_bytes, stats.lag_batches), (30, 2));
    let upper = read_at.duration_since(before);
    assert!(
        stats.lag_age >= AGE && stats.lag_age <= upper,
        "lag age {:?} outside {AGE:?}..={upper:?}",
        stats.lag_age
    );
}

#[test]
fn native_cadence_syncs_when_a_fragment_is_finalized() {
    let f = Frontier::new(0, 100).unwrap();
    let (syncer, calls) = recording(&f);
    let baseline = f.undue_rounds();
    f.publish_appended(50, 1).unwrap();
    // The syncer evaluated its cadence with these 50 bytes pending and found nothing
    // due; only now is "nothing synced" a statement about the syncer, not about a late one.
    f.wait_undue_rounds_above(baseline, soon_instant());
    assert!(
        calls.lock().unwrap().is_empty(),
        "synced inside the first fragment"
    );
    assert_eq!(
        f.synced(),
        0,
        "inside the first fragment nothing is due, however old"
    );
    assert_eq!(
        f.completion_wakes(),
        0,
        "an append inside a fragment wakes nothing"
    );
    f.publish_appended(130, 1).unwrap();
    // The boundary at 100 was crossed. One fsync covers the whole appended frontier.
    f.wait_synced_passive(130, soon_instant()).unwrap();
    assert_eq!(*calls.lock().unwrap(), vec![130]);
    let baseline = f.undue_rounds();
    f.publish_appended(190, 1).unwrap();
    assert_eq!(f.completion_wakes(), 1, "only the boundary woke the syncer");
    f.wait_undue_rounds_above(baseline, soon_instant());
    assert_eq!(f.synced(), 130, "the open fragment stays unsynced");
    syncer.shutdown().unwrap();
}

#[test]
fn checkpoint_capture_requests_a_sync_and_cuts_at_the_synced_frontier() {
    // Native cadence, open fragment: nothing is synced until the capture asks.
    let f = lazy(0);
    let (syncer, _) = recording(&f);
    let baseline = f.undue_rounds();
    f.publish_appended(40, 2).unwrap();
    f.wait_undue_rounds_above(baseline, soon_instant());
    assert_eq!(f.synced(), 0);
    let ticket = f.begin_flush().unwrap();
    let cut = f.finish_flush(ticket, soon()).unwrap();
    assert!(cut >= ticket && cut == f.synced());
    assert_eq!(cut, 40);
    syncer.shutdown().unwrap();
}

#[test]
fn shutdown_drains_with_one_final_fsync() {
    let f = lazy(0);
    let (syncer, calls) = recording(&f);
    f.publish_appended(64, 2).unwrap();
    syncer.shutdown().unwrap();
    assert_eq!(f.synced(), 64);
    assert_eq!(*calls.lock().unwrap(), vec![64]);
    assert_eq!(f.publish_appended(100, 1), Err(FrontierError::Stopped));
    assert_eq!(f.wait_flush(64, Some(Instant::now())), Ok(64));
    assert_eq!(
        f.wait_flush(100, Some(Instant::now())),
        Err(FrontierError::Stopped)
    );
}

#[test]
fn dropping_the_syncer_drains_too() {
    let f = lazy(0);
    let (syncer, calls) = recording(&f);
    f.publish_appended(8, 1).unwrap();
    drop(syncer);
    assert_eq!(f.synced(), 8);
    assert_eq!(*calls.lock().unwrap(), vec![8]);
}

#[test]
fn a_frontier_accepts_one_syncer() {
    let f = lazy(0);
    let (syncer, _) = recording(&f);
    let second = Syncer::spawn("second", Arc::clone(&f), Ok);
    assert_eq!(
        second.err().map(|e| e.kind()),
        Some(io::ErrorKind::AlreadyExists)
    );
    syncer.shutdown().unwrap();
}

#[test]
fn failed_fsync_fails_every_waiter_and_never_advances_synced() {
    let f = lazy(0);
    let syncer = Syncer::spawn("failing", Arc::clone(&f), |_| {
        Err(io::Error::other("disk gone"))
    })
    .unwrap();
    f.publish_appended(10, 1).unwrap();
    let flushed = f.begin_flush().and_then(|end| f.finish_flush(end, soon()));
    assert_eq!(flushed, Err(FrontierError::Failed));
    assert_eq!(f.synced(), 0);
    assert_eq!(f.publish_appended(20, 1), Err(FrontierError::Failed));
    assert_eq!(f.request_sync(), Err(FrontierError::Failed));
    assert!(f.failure().unwrap().contains("fsync through 10"));
    assert_eq!(f.stats().fsync_failures, 1);
    assert_eq!(syncer.shutdown(), Err(FrontierError::Failed));
}

#[test]
fn syncer_panic_fails_the_frontier() {
    let f = lazy(0);
    let syncer = Syncer::spawn("panicking", Arc::clone(&f), |_| panic!("injected")).unwrap();
    f.publish_appended(10, 1).unwrap();
    let flushed = f.begin_flush().and_then(|end| f.finish_flush(end, soon()));
    assert_eq!(flushed, Err(FrontierError::Failed));
    assert_eq!(syncer.shutdown(), Err(FrontierError::Failed));
}

#[test]
fn synced_wait_times_out_while_the_fsync_is_stalled() {
    let f = lazy(0);
    let stall = stalled(&f);
    f.publish_appended(10, 1).unwrap();
    assert_eq!(f.wait_flush(10, expired()), Err(FrontierError::Timeout));
    assert_eq!(stall.entered.recv_timeout(LIMIT), Ok(10));
    stall.release.send(()).unwrap();
    assert_eq!(f.wait_flush(10, soon()), Ok(10));
}

#[test]
fn flush_all_starts_every_owner_before_waiting_for_any() {
    let owners: Vec<_> = (0..3).map(|_| lazy(0)).collect();
    let stalls: Vec<_> = owners.iter().map(stalled).collect();
    for (i, owner) in owners.iter().enumerate() {
        owner.publish_appended(10 * (i as u64 + 1), 1).unwrap();
    }
    let flushing = {
        let owners = owners.clone();
        thread::spawn(move || flush_all(&owners, soon()))
    };
    // All three fsyncs are in flight at once: none has been released yet.
    for (i, stall) in stalls.iter().enumerate() {
        assert_eq!(
            stall.entered.recv_timeout(LIMIT),
            Ok(10 * (i as u64 + 1)),
            "owner {i} was not started in parallel"
        );
    }
    assert!(!flushing.is_finished());
    for stall in &stalls {
        stall.release.send(()).unwrap();
    }
    let report = flushing.join().unwrap();
    assert_eq!(report.into_synced().unwrap(), vec![10, 20, 30]);
}

#[test]
fn flush_all_reports_each_owner_and_waits_for_the_healthy_ones() {
    let owners: Vec<_> = (0..3).map(|_| lazy(0)).collect();
    let syncers: Vec<_> = owners.iter().map(|o| recording(o).0).collect();
    for owner in &owners {
        owner.publish_appended(10, 1).unwrap();
    }
    owners[1].fail("injected");
    let report = flush_all(&owners, soon());
    assert_eq!(report.owners[0], Ok(10));
    assert_eq!(report.owners[1], Err(FrontierError::Failed));
    assert_eq!(report.owners[2], Ok(10));
    let error = report.into_synced().unwrap_err();
    assert_eq!((error.owner, error.error), (1, FrontierError::Failed));
    for syncer in syncers {
        let _ = syncer.shutdown();
    }
}

/// Writers append, one at a time as the owner log serializes them, while a
/// checkpoint reader samples the synced frontier. The simulated device updates its durable
/// end inside the fsync callback, before the frontier publishes it.
#[test]
fn concurrent_writers_keep_checkpoints_behind_the_device() {
    const WRITERS: u64 = 4;
    const PER_WRITER: u64 = 1500;
    let f = Frontier::new(0, 512).unwrap();
    let device = Arc::new(AtomicU64::new(0));
    let syncer = {
        let device = Arc::clone(&device);
        Syncer::spawn("device", Arc::clone(&f), move |end| {
            thread::yield_now();
            device.fetch_max(end, Ordering::SeqCst);
            Ok(end)
        })
        .unwrap()
    };
    let log_end = Arc::new(Mutex::new(0u64));
    let checkpoints = {
        let (f, device) = (Arc::clone(&f), Arc::clone(&device));
        thread::spawn(move || {
            let mut last = 0;
            while f.stats().appended.batches < WRITERS * PER_WRITER {
                let synced = f.synced();
                assert!(
                    synced <= device.load(Ordering::SeqCst),
                    "checkpoint beyond device"
                );
                assert!(synced >= last, "synced frontier moved back");
                last = synced;
                thread::yield_now();
            }
        })
    };
    let writers: Vec<_> = (0..WRITERS)
        .map(|w| {
            let (f, log_end) = (Arc::clone(&f), Arc::clone(&log_end));
            thread::spawn(move || {
                for i in 0..PER_WRITER {
                    let mut end = log_end.lock().unwrap();
                    *end += 1 + (i * 7 + w) % 61;
                    f.publish_appended(*end, 1).unwrap();
                    drop(end);
                    if i % 5 == 0 {
                        thread::yield_now();
                    }
                }
            })
        })
        .collect();
    for writer in writers {
        writer.join().unwrap();
    }
    checkpoints.join().unwrap();
    let total = *log_end.lock().unwrap();
    assert_eq!(f.finish_flush(f.begin_flush().unwrap(), soon()), Ok(total));
    assert_eq!(device.load(Ordering::SeqCst), total);
    let stats = f.stats();
    assert_eq!(stats.appended.batches, WRITERS * PER_WRITER);
    assert_eq!(stats.fsync_batches, WRITERS * PER_WRITER);
    assert!(
        stats.fsync_calls < WRITERS * PER_WRITER,
        "no group commit happened: {} fsyncs",
        stats.fsync_calls
    );
    syncer.shutdown().unwrap();
}

struct Xorshift(u64);

impl Xorshift {
    fn step(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.step() % bound
    }
}

/// Seeded single-threaded crash model of the recovery invariant. Steps interleave
/// appends, fsync capture, device persistence, and publication of the synced frontier
/// (the device can persist before the frontier publishes, so a crash between the two
/// keeps the device ahead, never behind). A coordinator checkpoint is the owner's synced
/// frontier at the time it is taken. After a crash that discards every unsynced byte,
/// each checkpoint must lie inside the device. The control uses the appended frontier
/// instead, as an acknowledge-before-barrier checkpoint would, and must violate the
/// invariant on some seed; otherwise the check would be vacuous.
#[test]
fn seeded_crash_model_checkpoints_reference_only_synced_positions() {
    let mut control_violations = 0u32;
    for seed in 1..=300u64 {
        let mut rng = Xorshift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let f = lazy(0);
        let mut next = 0u64;
        let mut capture = None;
        let mut device_durable = 0u64;
        let mut checkpoints = Vec::new();
        let mut control_checkpoints = Vec::new();
        for _ in 0..400 {
            match rng.below(6) {
                0..=2 => {
                    next += 1 + rng.below(64);
                    f.publish_appended(next, 1).unwrap();
                }
                3 if capture.is_none() && f.appended() > f.synced() => {
                    f.request_sync().unwrap();
                    capture = f.next_capture();
                    assert!(capture.is_some());
                }
                4 => {
                    if let Some(target) = capture {
                        device_durable = device_durable.max(target); // fsync reached the device
                    }
                    if rng.below(2) == 0
                        && let Some(target) = capture.take()
                    {
                        device_durable = device_durable.max(target);
                        f.finish_sync(target, target);
                    }
                }
                5 => {
                    checkpoints.push(f.synced());
                    control_checkpoints.push((f.appended(), device_durable));
                }
                _ => {}
            }
            assert!(f.synced() <= f.appended());
            assert_eq!(f.appended(), next, "seed {seed}");
            assert!(
                f.synced() <= device_durable,
                "seed {seed}: synced beyond device"
            );
        }
        // Crash: the device keeps `device_durable` bytes. Every checkpoint taken from the
        // synced frontier lies inside them.
        for checkpoint in checkpoints {
            assert!(
                checkpoint <= device_durable,
                "seed {seed}: checkpoint {checkpoint} lost"
            );
        }
        control_violations += u32::from(
            control_checkpoints
                .iter()
                .any(|(appended, durable)| appended > durable),
        );
    }
    assert!(
        control_violations > 0,
        "the appended-frontier control never violated the invariant"
    );
}

/// A barrier demand runs one round even with nothing appended above the synced
/// frontier, that round consumes the demand, and a later flush round is an
/// ordinary one.
#[test]
fn barrier_demand_runs_one_round_and_is_consumed() {
    let frontier = lazy(1000);
    let (rounds_tx, rounds) = mpsc::channel();
    let worker = Arc::clone(&frontier);
    let syncer = Syncer::spawn("barrier-demand", Arc::clone(&frontier), move |end| {
        let barrier = worker.take_barrier_demand().is_some();
        let _ = rounds_tx.send((end, barrier));
        Ok(end)
    })
    .unwrap();
    // Nothing is appended: the demand still runs one round, and that round is
    // the barrier round.
    assert_eq!(frontier.request_barrier_sync().unwrap(), (1000, 1));
    let (end, barrier) = rounds.recv_timeout(LIMIT).expect("the barrier round ran");
    assert_eq!(
        (end, barrier),
        (1000, true),
        "the demand must select the barrier policy"
    );
    // The next round is an ordinary one: the demand was consumed, not re-raised.
    frontier.publish_appended(1050, 1).unwrap();
    assert_eq!(frontier.request_sync().unwrap(), 1050);
    let (end, barrier) = rounds.recv_timeout(LIMIT).expect("the flush round ran");
    assert_eq!(
        (end, barrier),
        (1050, false),
        "one round consumes the demand"
    );
    drop(syncer);
}

/// A barrier raise carries an epoch, and the round that consumes the demand
/// serves every raise up to its take. The served high-water only moves
/// forward; a parked nudge waits for its own epoch to be served.
#[test]
fn barrier_epochs_track_raises_and_served_rounds() {
    let frontier = lazy(1000);
    assert_eq!(frontier.barriers_served(), 0);
    // Two raises before any round: the flag carries one demand, the count
    // carries both.
    let (target, first) = frontier.request_barrier_sync().unwrap();
    let (_, second) = frontier.request_barrier_sync().unwrap();
    assert_eq!((target, first, second), (1000, 1, 2));
    // The consuming round serves both raises: its take reads the count at
    // consume time.
    let epoch = frontier
        .take_barrier_demand()
        .expect("the demand is queued");
    assert_eq!(epoch, 2);
    frontier.note_barrier_served(epoch);
    assert_eq!(frontier.barriers_served(), 2);
    // A lower epoch never regresses the high-water.
    frontier.note_barrier_served(1);
    assert_eq!(frontier.barriers_served(), 2);
    // A round with no queued demand serves nothing.
    assert_eq!(frontier.take_barrier_demand(), None);
    // An unraised epoch stays unserved: a waiter for it keeps waiting.
    let (_, third) = frontier.request_barrier_sync().unwrap();
    assert_eq!(third, 3);
    assert!(frontier.barriers_served() < third);
}

/// A failed or ended syncer refuses a barrier demand instead of letting the
/// caller wait for a round that can never run.
#[test]
fn barrier_demand_refuses_a_failed_or_ended_syncer() {
    let failed = lazy(0);
    failed.fail("injected");
    assert_eq!(
        failed.request_barrier_sync(),
        Err(FrontierError::Failed),
        "a failed frontier can never run a barrier round"
    );

    let ended = lazy(0);
    let syncer = Syncer::spawn("ended-syncer", Arc::clone(&ended), Ok).unwrap();
    syncer.shutdown().unwrap();
    assert!(ended.syncer_exited(), "shutdown joins the syncer");
    assert_eq!(
        ended.request_barrier_sync(),
        Err(FrontierError::Stopped),
        "an ended syncer can never run a barrier round"
    );
}
