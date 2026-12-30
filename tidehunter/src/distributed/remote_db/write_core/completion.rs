use super::hooks::{ExtentMerges, FormedGroups};
use crate::distributed::storage::{DurableBatch, LocalDbError};
use crate::distributed::tcp::Receipts;
use smallvec::SmallVec;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::core::WriteCore;
use std::sync::{OnceLock, Weak};

/// The weak binding prevents a worker from keeping its shutdown owner alive.
/// Durability is still decided only by the existing ordered transport release.
pub(in crate::distributed::remote_db) struct CoreCompletion {
    core: OnceLock<Weak<WriteCore>>,
}

impl CoreCompletion {
    pub(in crate::distributed::remote_db) fn unbound() -> Self {
        Self {
            core: OnceLock::new(),
        }
    }

    pub(in crate::distributed::remote_db) fn bind(&self, core: &Arc<WriteCore>) {
        // Open owns this binding and cannot admit any batch before it returns.
        assert!(
            self.core.set(Arc::downgrade(core)).is_ok(),
            "write completion bound exactly once during open"
        );
    }
}

impl AppendCompletion for CoreCompletion {
    fn durable(&self, owner: u32, batches: Harvested) {
        // The engine gone: every caller's outcome is already installed.
        if let Some(core) = self.core.get().and_then(Weak::upgrade) {
            core.on_durable(owner, batches);
        }
    }

    fn failed(&self, owner: u32, sequences: &[u64], error: LocalDbError) {
        if let Some(core) = self.core.get().and_then(Weak::upgrade) {
            core.on_append_failed(owner, sequences, error);
        }
    }
}
/// What one worker's queued and in-flight groups hold. Relaxed counters: they
/// carry no payload, generation, publication or wakeup ordering.
#[derive(Default)]
#[repr(align(64))]
pub(crate) struct WorkerAccounting {
    pub(crate) bytes: AtomicUsize,
    pub(crate) groups: AtomicUsize,
    /// Empty outside tests. Pushed by the forming worker only; tests read it
    /// after durability.
    pub(crate) formed_groups: FormedGroups,
    /// Empty outside tests.
    pub(crate) extent_merges: ExtentMerges,
}

/// One frame's `(sequence, receipt)` pairs, inline for a lone put.
pub(crate) type Harvested = SmallVec<[(u64, DurableBatch); 1]>;

/// The sole owner-worker completion route. Production uses a Weak<WriteCore>;
/// an owner never publishes after that core has gone away.
pub(crate) trait AppendCompletion: Send + Sync {
    /// Hands one frame's receipts to publication.
    fn durable(&self, owner: u32, batches: Harvested);
    fn failed(&self, owner: u32, sequences: &[u64], error: LocalDbError);
}

/// Correlation retained through the transport's contiguous completion prefix.
/// This is worker-local work, never an input on the bounded control channel.
pub(crate) struct GroupCompletion {
    owner: u32,
    /// Inline for a lone put.
    sequences: SmallVec<[u64; 1]>,
    completion: Arc<dyn AppendCompletion>,
    charge: usize,
    accounting: Arc<WorkerAccounting>,
}

impl GroupCompletion {
    pub(crate) fn new(
        owner: u32,
        sequences: SmallVec<[u64; 1]>,
        completion: Arc<dyn AppendCompletion>,
        charge: usize,
        accounting: Arc<WorkerAccounting>,
    ) -> Self {
        // These counters bound worker-local queued plus active transport work.
        // Only this worker changes them, including GroupCompletion::drop.
        accounting.bytes.fetch_add(charge, Ordering::Relaxed);
        let groups = accounting.groups.fetch_add(1, Ordering::Relaxed) + 1;
        accounting.formed_groups.record(&sequences, groups);
        Self {
            owner,
            sequences,
            completion,
            charge,
            accounting,
        }
    }

    pub(crate) fn send(
        mut self,
        result: Result<Receipts, LocalDbError>,
    ) -> Result<(), LocalDbError> {
        match result {
            Ok(receipts)
                if receipts.len() == self.sequences.len()
                    && receipts
                        .iter()
                        .zip(&self.sequences)
                        .all(|(receipt, sequence)| {
                            receipt.appended().version().sequence == *sequence
                        }) =>
            {
                self.completion
                    .durable(self.owner, self.sequences.drain(..).zip(receipts).collect());
                Ok(())
            }
            Ok(_) => {
                self.completion.failed(
                    self.owner,
                    &self.sequences,
                    LocalDbError::new("owner completion differs from queued generations"),
                );
                Err(LocalDbError::new(
                    "owner completion differs from queued generations",
                ))
            }
            Err(error) => {
                self.completion.failed(self.owner, &self.sequences, error);
                Ok(())
            }
        }
    }
}

impl Drop for GroupCompletion {
    fn drop(&mut self) {
        // Returning transport credit orders no publication data. The worker
        // cannot form its next group until this callback/drop has completed.
        self.accounting
            .bytes
            .fetch_sub(self.charge, Ordering::Relaxed);
        self.accounting.groups.fetch_sub(1, Ordering::Relaxed);
    }
}
