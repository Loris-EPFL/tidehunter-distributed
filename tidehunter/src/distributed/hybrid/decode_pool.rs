//! Fixed decode pool for batched value reads.
//!
//! A member decode is proportional to bytes: CRC-32 over the payload, the
//! native entry decode and the key binding. A page of many members must not run
//! those serially on the caller while the rest of the page has already arrived,
//! so a page large enough to be worth one handoff is decoded on this pool.
//!
//! Design order: actor-style workers over bounded channels. One fixed pool per
//! open database, created on the first page that needs it. Each worker owns one
//! bounded queue, so no lock stands between a producer and a worker, and a full
//! queue blocks the producer (`Wait`): the caller is the producer of its own
//! batch and waits for that batch anyway, so waiting here is backpressure, not
//! a lost wake-up.
//!
//! Bounds: each worker queue holds `QUEUED_BATCHES_PER_POOL_SIZE * workers`
//! chunks, one chunk of each of up to that many full-width batches, and a full
//! queue blocks its producer (`Wait`). The queues bound queued work, not the
//! number of live batches: a wide batch can keep chunks queued at one worker
//! after another worker took its chunk, so one-member batches can take the
//! freed slots. Live batches are bounded by concurrent callers instead, because
//! every pooled batch belongs to a caller that blocks until that batch
//! completes. Frames waiting for decode are not charged to the pending-read
//! budget, which is released when the batch request finishes; the decode window
//! is bounded by the per-call page bound (at most 256 members) times concurrent
//! callers, and its `Bytes` are slices of lane blocks lent outside the lane
//! budget.
//!
//! A batch is split into at most one contiguous chunk per worker plus one the
//! caller decodes itself while the workers run theirs, so a batch of one member
//! needs no handoff. A batch narrower than the pool starts at the next worker
//! in turn, so small batches do not queue behind one worker. A chunk writes
//! only its own range, and the caller concatenates the chunks in order, so
//! results publish in slot order whatever the completion order is. A chunk that
//! fails a member returns an error for that member only; the caller attributes
//! it to the slot that named the task.
//!
//! A worker catches a panic in one chunk, records its payload on that chunk's
//! batch and resumes the loop. The caller that owns the batch resumes the panic
//! on its own thread. This isolation exists only in unwind builds: release
//! builds use `panic = "abort"` (`.cargo/config.toml`), so there a worker panic
//! aborts the process. In both builds, corrupt member bytes are a typed
//! per-member decode error, never a panic. The pool is closed and joined with
//! the reader that owns it.

use super::read::{MemberKey, decode_entry_at};
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::storage::LocalDbError;
use crate::key_shape::KeySpaceDesc;
use minibytes::Bytes;
use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Instant;

/// A page decodes on the pool only at or above this payload.
///
/// One pooled page costs two cross-thread wakeups, about 8-10 us on the
/// coordinator. Inline decode costs about 100 ns per member plus about 35 ns
/// per KiB of payload. Measured on the campaign coordinator (4 pool workers,
/// best of five, ns per page, inline / pooled; measured while the caller only
/// waited, not again since it decodes one chunk itself):
///
/// ```text
/// value  8 members        16 members       32 members       64 members
/// 1 KiB  943 / 9290       1979 / 8366      4030 / 9534      8034 / 10764
/// 8 KiB  2751 / 7066      5268 / 11113     11165 / 10788    20995 / 14222
/// 64 KiB 17034 / 11126    33043 / 16050    65560 / 24986    131599 / 47152
/// ```
///
/// The pool wins from about 512 KiB of payload and loses below it: one handoff
/// dominates a page of small members (64 x 1 KiB is 1.3x slower pooled), and
/// 32 x 8 KiB is a wash, while 64 x 8 KiB and 8 x 64 KiB pay.
const POOL_MIN_PAYLOAD_BYTES: usize = 512 * 1024;

/// Fixed worker ceiling. Decode is a small CPU stage beside the transport, so a
/// quarter of the host parallelism, clamped, is enough and keeps the memory and
/// thread cost predictable.
const MAX_WORKERS: usize = 4;

/// Chunks one worker queue holds per unit of pool size, so its capacity is
/// `QUEUED_BATCHES_PER_POOL_SIZE * workers` chunks: one chunk of each of up to
/// that many full-width batches. This bounds queued work, not the number of
/// live batches (see the module docs); a full queue blocks the producer
/// (`Wait`).
const QUEUED_BATCHES_PER_POOL_SIZE: usize = 2;

/// One member to decode: the key it must carry, the position that must match
/// it, and the fetched frame.
pub(super) struct DecodeTask {
    pub(super) key: MemberKey<Bytes>,
    pub(super) position: VersionPosition,
    pub(super) frame: Bytes,
}

/// A decoded member: `None` is a tombstone.
pub(super) type DecodedMember = Option<(Bytes, Bytes)>;

/// One member's outcome. An error names the member it belongs to.
pub(super) type DecodeOutcome = Result<DecodedMember, LocalDbError>;

/// One chunk's outcomes, in task order.
type ChunkOutcomes = Vec<DecodeOutcome>;

/// Whether a page with `payload_bytes` of member payload is worth one handoff
/// to the pool. See [`POOL_MIN_PAYLOAD_BYTES`] for the measured break-even.
pub(super) fn worth_pooling(payload_bytes: usize) -> bool {
    payload_bytes >= POOL_MIN_PAYLOAD_BYTES
}

/// The fixed pool. Dropping it closes every queue and joins every worker.
pub(super) struct DecodePool {
    /// One bounded queue per worker, in worker order. Per-worker capacity is
    /// `QUEUED_BATCHES_PER_POOL_SIZE * workers` chunks, one chunk of each of up
    /// to that many full-width batches; a full queue blocks the producer
    /// (`Wait`), because the producer is the caller of the batch and waits for
    /// that batch anyway. Clearing this vector on drop ends every worker loop.
    /// Empty when no worker could be spawned; the owner then decodes inline.
    senders: Vec<mpsc::SyncSender<Chunk>>,
    workers: Vec<JoinHandle<()>>,
    /// First worker of the next batch narrower than the pool. A load-spreading
    /// hint only, so `Relaxed`.
    next_worker: AtomicUsize,
    /// Test-only hold on the worker loop, so a test can fill the queue and
    /// observe the `Wait` policy deterministically.
    #[cfg(test)]
    gate: Arc<DecodeGate>,
    /// Test-only count of batches whose chunks were all submitted.
    #[cfg(test)]
    submitted: AtomicUsize,
}

impl DecodePool {
    /// Start the pool. A worker that cannot be spawned is left out; a pool
    /// with no workers reports `worker_count == 0` and the reader decodes
    /// inline.
    pub(super) fn new() -> Self {
        let workers = thread::available_parallelism()
            .map_or(1, |parallelism| parallelism.get() / 4)
            .clamp(1, MAX_WORKERS);
        Self::with_workers(workers)
    }

    /// Start exactly `workers` workers. `new` names the count from the host;
    /// the tests name it so the queue bound is exercised deterministically.
    fn with_workers(workers: usize) -> Self {
        let queue_chunks = QUEUED_BATCHES_PER_POOL_SIZE * workers;
        let mut senders = Vec::with_capacity(workers);
        let mut handles = Vec::with_capacity(workers);
        for index in 0..workers {
            let (sender, receiver) = mpsc::sync_channel(queue_chunks);
            match thread::Builder::new()
                .name(format!("wal-decode-{index}"))
                .spawn(move || run(receiver))
            {
                Ok(handle) => {
                    senders.push(sender);
                    handles.push(handle);
                }
                Err(_) => break,
            }
        }
        Self {
            senders,
            workers: handles,
            next_worker: AtomicUsize::new(0),
            #[cfg(test)]
            gate: Arc::new(DecodeGate::default()),
            #[cfg(test)]
            submitted: AtomicUsize::new(0),
        }
    }

    pub(super) fn worker_count(&self) -> usize {
        self.senders.len()
    }

    /// Decode every task and return one outcome per task, in task order, with
    /// the summed wait from submission to a worker starting each chunk.
    ///
    /// A chunk whose worker is gone is decoded on the caller instead, so a lost
    /// worker degrades the batch and never fails it.
    pub(super) fn decode(
        &self,
        desc: &KeySpaceDesc,
        tasks: Vec<DecodeTask>,
    ) -> (Vec<DecodeOutcome>, u64) {
        let workers = self.senders.len();
        let members = tasks.len();
        // One chunk per worker and the caller's own, the last one.
        let chunk_count = (workers + 1).min(members);
        // An empty pool (no worker could be spawned) or a batch of at most one
        // member decodes on the caller: the pool is a handoff, never a
        // requirement of the read.
        if workers == 0 || chunk_count <= 1 {
            return (decode_tasks(desc, &tasks), 0);
        }
        let handed_over = chunk_count - 1;
        let first = if handed_over < workers {
            self.next_worker.fetch_add(handed_over, Ordering::Relaxed)
        } else {
            0
        };
        let batch = Arc::new(BatchCompletion::new(chunk_count));
        let mut tasks = tasks.into_iter();
        for part in 0..handed_over {
            let sender = &self.senders[first.wrapping_add(part) % workers];
            // Contiguous ranges: chunk `part` takes its share of the remainder
            // first, so every task is taken exactly once.
            let len = members / chunk_count + usize::from(part < members % chunk_count);
            let chunk = Chunk {
                desc: desc.clone(),
                tasks: tasks.by_ref().take(len).collect(),
                batch: Arc::clone(&batch),
                part,
                queued_at: Instant::now(),
                #[cfg(test)]
                gate: Arc::clone(&self.gate),
            };
            deliver(sender, chunk, &batch);
        }
        #[cfg(test)]
        // Release: publish this submission before the batch waits.
        self.submitted.fetch_add(1, Ordering::Release);
        // A panic here unwinds the caller; the workers own their tasks and
        // only fill the batch they share.
        let own: Vec<DecodeTask> = tasks.collect();
        batch.finish(handed_over, decode_tasks(desc, &own));
        let wait_ns = batch.wait_for_all();
        (batch.take_outcomes(), wait_ns)
    }
}

impl Drop for DecodePool {
    fn drop(&mut self) {
        // Closing every sender ends each worker's receive loop. A worker panic
        // was already recorded on the batch that caused it and resumed on that
        // caller in an unwind build; at shutdown no caller is left to report
        // it. A release build aborts at the panic itself.
        self.senders.clear();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

/// One contiguous range of one batch, owned by one worker.
struct Chunk {
    desc: KeySpaceDesc,
    tasks: Vec<DecodeTask>,
    batch: Arc<BatchCompletion>,
    part: usize,
    queued_at: Instant,
    /// Test-only hold shared with the worker loop.
    #[cfg(test)]
    gate: Arc<DecodeGate>,
}

/// Hand one chunk to its worker.
///
/// A full queue is backpressure, not loss: the producer is the caller of its
/// own batch and waits for that batch anyway (`Wait`), so it blocks for a slot.
/// A worker that is gone degrades only its own range to a decode on the caller.
fn deliver(sender: &mpsc::SyncSender<Chunk>, chunk: Chunk, batch: &Arc<BatchCompletion>) {
    match sender.try_send(chunk) {
        Ok(()) => {}
        Err(mpsc::TrySendError::Full(chunk)) => {
            #[cfg(test)]
            chunk.gate.note_full();
            match sender.send(chunk) {
                Ok(()) => {}
                Err(mpsc::SendError(chunk)) => decode_here(batch, chunk),
            }
        }
        Err(mpsc::TrySendError::Disconnected(chunk)) => decode_here(batch, chunk),
    }
}

/// Decode one chunk on the caller because its worker is gone. `finish` still
/// acknowledges the part, so the batch cannot stall.
fn decode_here(batch: &BatchCompletion, chunk: Chunk) {
    let outcomes = decode_tasks(&chunk.desc, &chunk.tasks);
    batch.finish(chunk.part, outcomes);
}

/// Test-only hold on the worker loop.
///
/// Lock order: `holding` is a leaf; the worker holds it across its park and
/// the test releases it, so a worker can never miss the release.
#[cfg(test)]
#[derive(Default)]
struct DecodeGate {
    holding: parking_lot::Mutex<bool>,
    changed: parking_lot::Condvar,
    /// Workers that reached the gate.
    entered: AtomicUsize,
    /// Producers that found a full queue and had to wait for a slot.
    full: AtomicUsize,
}

#[cfg(test)]
impl DecodeGate {
    fn hold(&self) {
        *self.holding.lock() = true;
    }

    fn release(&self) {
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

    fn entered(&self) -> usize {
        self.entered.load(Ordering::Acquire)
    }

    fn note_full(&self) {
        self.full.fetch_add(1, Ordering::Relaxed);
    }

    fn full(&self) -> usize {
        self.full.load(Ordering::Relaxed)
    }
}

/// Per-batch completion: result parts, the first panic, and the wait.
///
/// Lock order: `parts` and `panic` are leaves and are never held together with
/// each other or with `wait`. A worker takes `parts` alone and then `wait`
/// alone when it is the last completion; the caller takes `wait` alone to park
/// and then `parts` alone to collect.
struct BatchCompletion {
    parts: parking_lot::Mutex<Vec<Option<ChunkOutcomes>>>,
    panic: parking_lot::Mutex<Option<Box<dyn Any + Send>>>,
    queue_wait_ns: AtomicU64,
    pending: AtomicUsize,
    wait: parking_lot::Mutex<()>,
    changed: parking_lot::Condvar,
}

impl BatchCompletion {
    fn new(parts: usize) -> Self {
        Self {
            parts: parking_lot::Mutex::new((0..parts).map(|_| None).collect()),
            panic: parking_lot::Mutex::new(None),
            queue_wait_ns: AtomicU64::new(0),
            pending: AtomicUsize::new(parts),
            wait: parking_lot::Mutex::new(()),
            changed: parking_lot::Condvar::new(),
        }
    }

    /// Record the first panic of this batch; it is resumed on the caller in an
    /// unwind build.
    fn record_panic(&self, payload: Box<dyn Any + Send>) {
        let mut panic = self.panic.lock();
        if panic.is_none() {
            *panic = Some(payload);
        }
    }

    /// Publish one finished part and release a waiting caller when it is last.
    fn finish(&self, part: usize, outcomes: ChunkOutcomes) {
        if let Some(slot) = self.parts.lock().get_mut(part) {
            *slot = Some(outcomes);
        }
        self.complete();
    }

    fn complete(&self) {
        // AcqRel: publish this part's results before the last completion
        // releases the caller that reads them.
        if self.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            // Take the wait lock so a caller between its pending load and
            // park cannot miss this wake.
            let _wait = self.wait.lock();
            self.changed.notify_all();
        }
    }

    /// Wait for every part, resume a recorded panic, and return the summed
    /// queue wait.
    fn wait_for_all(&self) -> u64 {
        let mut wait = self.wait.lock();
        while self.pending.load(Ordering::Acquire) != 0 {
            self.changed.wait(&mut wait);
        }
        drop(wait);
        if let Some(payload) = self.panic.lock().take() {
            resume_unwind(payload);
        }
        self.queue_wait_ns.load(Ordering::Relaxed)
    }

    /// Take the results in part order, which is task order.
    fn take_outcomes(&self) -> Vec<DecodeOutcome> {
        let mut outcomes = Vec::new();
        for part in self.parts.lock().iter_mut() {
            if let Some(part) = part.take() {
                outcomes.extend(part);
            }
        }
        outcomes
    }
}

/// One worker loop: receive a chunk, decode it, publish it.
fn run(receiver: mpsc::Receiver<Chunk>) {
    while let Ok(chunk) = receiver.recv() {
        // Test-only: park here so a test can fill the queue before any decode
        // runs.
        #[cfg(test)]
        chunk.gate.enter();
        chunk.batch.queue_wait_ns.fetch_add(
            u64::try_from(chunk.queued_at.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        match catch_unwind(AssertUnwindSafe(|| decode_tasks(&chunk.desc, &chunk.tasks))) {
            Ok(outcomes) => chunk.batch.finish(chunk.part, outcomes),
            Err(payload) => {
                chunk.batch.record_panic(payload);
                chunk.batch.complete();
            }
        }
    }
}

fn decode_tasks(desc: &KeySpaceDesc, tasks: &[DecodeTask]) -> Vec<DecodeOutcome> {
    tasks
        .iter()
        .map(|task| decode_entry_at(desc, task.key.borrowed(), task.position, &task.frame))
        .collect()
}

#[cfg(test)]
mod tests;
