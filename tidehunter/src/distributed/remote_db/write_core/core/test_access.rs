//! Exact test observations of the shared write state. Each helper takes at
//! most one lock at a time and never holds it across another call.

use super::super::hooks::TestRequest;
use super::super::publisher_actor::ControlMsg;
use super::*;
use std::sync::mpsc;

impl WriteCore {
    /// True when this epoch's version is published in its live slot, or has
    /// left the ring below the published floor.
    pub(in crate::distributed::remote_db) fn is_published(
        &self,
        version: crate::distributed::types::BatchVersion,
    ) -> bool {
        if version.epoch != self.epoch {
            return false;
        }
        if self.sequencer.generation(version.sequence) == Some(version.sequence) {
            return self.sequencer.resolution(version.sequence) == Some(Resolution::Published);
        }
        version.sequence < self.sequencer.reuse_next() && version.sequence < self.floor.value()
    }

    /// A fail-stop from here on records no confirmed version, as a crashed
    /// coordinator records none.
    pub(in crate::distributed::remote_db) fn forget_confirmed_for_test(&self) {
        self.confirmed_marked.store(true, Ordering::Relaxed);
    }

    /// The actor's authoritative frontier. Tests compare it with
    /// [`Self::published_floor`] to prove the two never diverge.
    pub(in crate::distributed::remote_db) fn published_next(&self) -> u64 {
        // A stopped actor: the floor is the frozen truth.
        self.with_publisher(|state| state.published_next)
            .unwrap_or_else(|_| self.floor.value())
    }

    /// The watermark a covered caller reads. Tests compare it with the
    /// authoritative value after publication settled, which is the only time a
    /// difference could matter.
    pub(in crate::distributed::remote_db) fn published_floor(&self) -> u64 {
        self.floor.value()
    }

    /// Runs `apply` on the actor's state and returns its result.
    pub(in crate::distributed::remote_db) fn with_publisher<T: Send + 'static>(
        &self,
        apply: impl FnOnce(&mut PublisherState) -> T + Send + 'static,
    ) -> Result<T, LocalDbError> {
        let slot = Arc::new(Mutex::new(None));
        let writer = Arc::clone(&slot);
        self.publisher.request(|reply: mpsc::SyncSender<()>| {
            ControlMsg::Test(TestRequest {
                apply: Box::new(move |state| {
                    *writer.lock() = Some(apply(state));
                }),
                reply,
            })
        })?;
        slot.lock()
            .take()
            .ok_or_else(|| LocalDbError::new("publication inspection returned no value"))
    }

    pub(in crate::distributed::remote_db) fn next_sequence(&self) -> u64 {
        self.sequencer.next()
    }

    pub(in crate::distributed::remote_db) fn control_owner<T: Send + 'static>(
        &self,
        owner: usize,
        operation: impl FnOnce(
            &mut crate::distributed::tcp::Client,
        ) -> Result<T, crate::distributed::tcp::TcpError>
        + Send
        + 'static,
    ) -> Result<T, LocalDbError> {
        crate::distributed::remote_db::receive(self.start_owner_control(owner, operation)?)
    }

    /// Allocated generations whose slot has not yet returned to the ring.
    pub(in crate::distributed::remote_db) fn retained_slots(&self) -> u64 {
        self.sequencer.retained()
    }

    /// Retained generations that are not yet PUBLISHED.
    pub(in crate::distributed::remote_db) fn unresolved_slots(&self) -> usize {
        (self.sequencer.reuse_next()..self.sequencer.next())
            .filter(|&sequence| !self.sequencer.resolved(sequence))
            .count()
    }

    /// Canonical encoded length of a READY or DURABLE generation whose
    /// publication payload has not yet been consumed by the publisher.
    /// Parallel publication consumes `publication` at the claim and carries
    /// the length in the slot's `pending` extent until the tracker's
    /// crossing consumes it, so both holders answer here.
    pub(in crate::distributed::remote_db) fn pending_encoded_len(
        &self,
        sequence: u64,
    ) -> Option<usize> {
        let data = self.sequencer.slot(sequence).data.lock();
        if self.sequencer.generation(sequence) != Some(sequence) {
            return None;
        }
        data.publication
            .as_ref()
            .map(|publication| publication.batch.encoded().len())
            .or_else(|| data.pending.as_ref().map(|pending| pending.encoded_len))
    }

    /// True once a worker has done all it does for this generation: it is
    /// PUBLISHED, or DURABLE and handed to its waiting caller, held behind a
    /// `DropCells` range, or held by `hold_publication`.
    pub(in crate::distributed::remote_db) fn publication_settled(&self, sequence: u64) -> bool {
        if self.sequencer.resolved(sequence) {
            return true;
        }
        self.sequencer.resolution(sequence) == Some(Resolution::Durable)
            && (self.sequencer.slot(sequence).data.lock().handoff
                || self.range.holds(sequence)
                || self.test_hooks.lock().hold_publication == Some(sequence))
    }

    /// Wait until every allocated generation has returned its slot and every
    /// per-window and per-publication Admission charge has been released.
    /// Publication finalization runs after the published floor is notified, so
    /// a drain alone does not order these releases.
    pub(in crate::distributed::remote_db) fn wait_settled(&self) -> Result<(), LocalDbError> {
        // The slot credits settle only through the tracker's cursor crossings,
        // and the pass wakes are batched behind the cursor backlog. A settle
        // wait is a cold consumer of those credits: register as a waiter
        // (harvesters wake the tracker on every publish until the guard drops),
        // wake on entry, and re-wake on each short park slice, so a single
        // wake can never strand the wait.
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        let deadline = std::time::Instant::now() + self.config.timeout;
        loop {
            let slice_end =
                deadline.min(std::time::Instant::now() + std::time::Duration::from_millis(50));
            let settled = self.admission.wait_charges(slice_end, |charges| {
                self.sequencer.reuse_next() == self.sequencer.next()
                    && charges.requests == 0
                    && charges.bytes == 0
                    && charges.slots == 0
                    && charges.partition_batches == 0
                    && charges.partition_records == 0
            });
            if settled {
                return Ok(());
            }
            if std::time::Instant::now() >= deadline {
                return Err(LocalDbError::new(
                    "write core did not settle before deadline",
                ));
            }
            self.publisher.wake();
        }
    }
}
