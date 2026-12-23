//! Shuttle models of the byte gate: no lost wake and no over-commit.

use shuttle::sync::Arc;
use shuttle::thread;
use std::time::{Duration, Instant};

use super::{Admit, ByteGate, OwnerBytes};
use crate::sync::{AtomicUsize, Ordering};

const ITERATIONS: usize = 1_000;
const SEED_GATE: u64 = 0x5eed_2011;
const SEED_CLOSE: u64 = 0x5eed_2012;
const LIMIT: usize = 100;

fn long_deadline() -> Instant {
    Instant::now() + Duration::from_secs(3_600)
}

/// Four readers of two owners, one above the limit. Every reader ends, so no
/// wake is lost, and the held bytes never pass the limit.
#[test]
fn the_gate_grants_every_waiter_within_the_limit() {
    shuttle::check_random_with_seed(
        || {
            let gate = Arc::new(ByteGate::new(2));
            let held = Arc::new(AtomicUsize::new(0));
            let reads: [&'static [OwnerBytes]; 4] =
                [&[(0, 60)], &[(0, 30)], &[(1, 500)], &[(1, 20), (0, 20)]];
            let readers: Vec<_> = reads
                .into_iter()
                .map(|bytes| {
                    let gate = Arc::clone(&gate);
                    let held = Arc::clone(&held);
                    thread::spawn(move || {
                        let admitted = gate.acquire(bytes, LIMIT, long_deadline());
                        assert!(matches!(admitted, Admit::Granted { .. }), "{admitted:?}");
                        let total = bytes.iter().map(|read| read.1).sum::<usize>().min(LIMIT);
                        let before = held.fetch_add(total, Ordering::SeqCst);
                        assert!(before + total <= LIMIT, "{before} + {total} held");
                        thread::yield_now();
                        held.fetch_sub(total, Ordering::SeqCst);
                        gate.release(bytes, LIMIT);
                    })
                })
                .collect();
            for reader in readers {
                reader.join().expect("reader completes");
            }
            assert_eq!(gate.used(), 0, "every byte is returned");
        },
        SEED_GATE,
        ITERATIONS,
    );
}

/// Close races a release and a waiter: the waiter ends either way.
#[test]
fn close_never_strands_a_waiter() {
    shuttle::check_random_with_seed(
        || {
            let gate = Arc::new(ByteGate::new(1));
            assert_eq!(
                gate.acquire(&[(0, LIMIT)], LIMIT, long_deadline()),
                Admit::Granted { waited: false }
            );
            let waiter = {
                let gate = Arc::clone(&gate);
                thread::spawn(move || gate.acquire(&[(0, 1)], LIMIT, long_deadline()))
            };
            let closer = {
                let gate = Arc::clone(&gate);
                thread::spawn(move || gate.close())
            };
            gate.release(&[(0, LIMIT)], LIMIT);
            closer.join().expect("closer completes");
            let admitted = waiter.join().expect("waiter completes");
            if matches!(admitted, Admit::Granted { .. }) {
                gate.release(&[(0, 1)], LIMIT);
            } else {
                assert_eq!(admitted, Admit::Closed);
            }
            assert_eq!(gate.used(), 0, "every byte is returned");
        },
        SEED_CLOSE,
        ITERATIONS,
    );
}
