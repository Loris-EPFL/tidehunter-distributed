//! Test build of the decode pool's hooks: hold the workers to fill the queues.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Hooks of one pool.
#[derive(Default)]
pub(super) struct Hooks {
    /// Hold on the worker loop, so a test can fill the queue and observe the
    /// `Wait` policy deterministically.
    pub(super) gate: Arc<DecodeGate>,
    /// Number of batches whose chunks were all submitted.
    pub(super) submitted: AtomicUsize,
}

impl Hooks {
    pub(super) fn chunk(&self) -> ChunkHooks {
        ChunkHooks {
            gate: Arc::clone(&self.gate),
        }
    }

    pub(super) fn batch_submitted(&self) {
        // Release: publish this submission before the batch waits.
        self.submitted.fetch_add(1, Ordering::Release);
    }
}

/// Hooks of one chunk.
pub(super) struct ChunkHooks {
    gate: Arc<DecodeGate>,
}

impl ChunkHooks {
    pub(super) fn queue_full(&self) {
        self.gate.full.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn dequeued(&self) {
        self.gate.enter();
    }
}

/// Lock order: `holding` is a leaf; the worker holds it across its park and the
/// test releases it, so a worker can never miss the release.
#[derive(Default)]
pub(super) struct DecodeGate {
    holding: parking_lot::Mutex<bool>,
    changed: parking_lot::Condvar,
    /// Workers that reached the gate.
    entered: AtomicUsize,
    /// Producers that found a full queue and had to wait for a slot.
    full: AtomicUsize,
}

impl DecodeGate {
    pub(super) fn hold(&self) {
        *self.holding.lock() = true;
    }

    pub(super) fn release(&self) {
        *self.holding.lock() = false;
        self.changed.notify_all();
    }

    /// Park after a dequeue while the test holds the pool.
    fn enter(&self) {
        // Release: publish this worker's arrival before it can park, so the
        // test that fills the queue observes it.
        self.entered.fetch_add(1, Ordering::Release);
        let mut holding = self.holding.lock();
        while *holding {
            self.changed.wait(&mut holding);
        }
    }

    pub(super) fn entered(&self) -> usize {
        self.entered.load(Ordering::Acquire)
    }

    pub(super) fn full(&self) -> usize {
        self.full.load(Ordering::Relaxed)
    }
}
