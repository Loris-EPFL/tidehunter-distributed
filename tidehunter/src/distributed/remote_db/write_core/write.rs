use super::super::{
    CompleteBatch, LocalDbError, Mutation, WriteTimelineSample, WriteTimelineStage, WriteWait,
    elapsed,
};
use super::core::WriteCore;
use super::owner_queue::OwnerQueue;
use super::publisher_actor::ColdWaiterGuard;
use super::range::DropScope;
use super::sequencer::{Resolution, SlotPublication};
use super::stream_room::Full;
use crate::distributed::codec::ValidatedMutations;
use crate::distributed::nvmeof::live_metrics::LiveTimingStage;
use crate::distributed::reference_directory::ReferenceDirectory;
use crate::distributed::remote_db::concurrent::{OwnerCharge, WriteCredit, WriteGrant};
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use crate::distributed::write_timeline::WriteBlockStage;
use crate::lock_metrics;
use crate::wal::position::IndexCut;
use smallvec::SmallVec;
use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

struct Allocation {
    sequence: u64,
    owner_sequence: u64,
}

/// Consecutive plans whose per-partition totals fit one fresh reference
/// directory, with their admission bytes.
struct Segment {
    plans: std::ops::Range<usize>,
    bytes: usize,
}

struct Planned<'a> {
    validated: ValidatedMutations<'a>,
    owner: usize,
    bytes: usize,
    allocation: Option<Allocation>,
    publication: Option<SlotPublication>,
}

impl Planned<'_> {
    /// What this plan holds of its owner's share.
    fn owner_charge(&self) -> OwnerCharge {
        OwnerCharge {
            owner: self.owner,
            batches: 1,
            records: self.validated.mutations().len(),
            bytes: self.bytes,
        }
    }

    /// The admission charge of this plan's version.
    fn charge(&self) -> WriteGrant {
        WriteGrant {
            requests: 1,
            bytes: self.bytes,
            slots: 1,
            owner: Some(self.owner_charge()),
        }
    }
}

/// Caller ownership, not a reply channel. Drop releases only generations this
/// invocation allocated.
pub(in crate::distributed::remote_db) struct QueuedWindow<'a> {
    core: &'a WriteCore,
    versions: SmallVec<[BatchVersion; 1]>,
    owned: SmallVec<[u64; 1]>,
    /// The batch of a relocation copy, whose one caller reads the member
    /// positions from it.
    relocated: Option<Arc<CompleteBatch>>,
    /// When the batches were queued for their owner; the caller's outcome
    /// deadline runs from here.
    submitted: Instant,
    /// Whether drop must give up the caller's claim on the slots: only a caller
    /// that applies its own batch has one, until it received the outcome.
    abandon: bool,
    _credit: WriteCredit<'a>,
}

impl Drop for QueuedWindow<'_> {
    fn drop(&mut self) {
        for &sequence in &self.owned {
            if self.abandon {
                self.core
                    .publisher
                    .abandon_window_sequence(self.core, sequence);
            }
            // release_sequence fail-stops the core on an accounting violation.
            let _ = self.core.release_sequence(sequence);
        }
    }
}

enum AllocationResult {
    Allocated,
    /// Another fresh `DropCells` slot still holds the publication barrier.
    RangeBusy,
    Closed(LocalDbError),
}

/// The next owner draw of this thread: a mix (splitmix64) of a count the thread
/// keeps for itself, from its own start, so a write picks its owners without
/// writing a line that another writer touches.
pub(super) fn next_owner_draw() -> u64 {
    static THREADS: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        // Relaxed: the starts only need to differ.
        static COUNT: Cell<u64> = Cell::new(THREADS.fetch_add(1, Ordering::Relaxed) << 40);
    }
    let count = COUNT.get();
    COUNT.set(count.wrapping_add(1));
    let mut mixed = count.wrapping_add(0x9E37_79B9_7F4A_7C15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    mixed ^ (mixed >> 31)
}

/// The two candidate owners of `draw`, different when there are two owners: the
/// first from its high half, the step to the second from its low half.
pub(super) fn candidate_owners(draw: u64, owners: usize) -> (usize, usize) {
    if owners < 2 {
        return (0, 0);
    }
    let first = (draw >> 32) as usize % owners;
    let step = draw as u32 as usize % (owners - 1);
    (first, (first + 1 + step) % owners)
}

/// What one admitted window carries. A `DropCells` member needs the publication
/// barrier and a relocated-copy batch needs the format-5 header; both are
/// admitted alone by their dedicated entry points.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WindowKind {
    Point,
    DropCells,
    Relocated,
}

impl WriteCore {
    pub(in crate::distributed::remote_db) fn write(
        self: &Arc<Self>,
        mutations: Vec<Mutation>,
        sample: Option<WriteTimelineSample>,
    ) -> Result<BatchVersion, LocalDbError> {
        if mutations.is_empty() {
            self.ensure_writable()?;
            return Ok(BatchVersion::NONE);
        }
        let inputs = [mutations];
        let started = statistic_clock();
        // Sampled leased put stages: the caller's admission (entry to the
        // window READY) and its wait for the owner append and publication. The
        // token is taken here, once, so exactly `limit` puts are timed and each
        // holds its own decision for the whole call; a spent budget costs one
        // relaxed load and records nothing.
        let staged = self
            .publication_counters
            .as_deref()
            .filter(|counters| counters.select_write_stage());
        let admission_started = staged.map(|_| Instant::now());
        let mut queued = self.enqueue_window(
            &inputs,
            true,
            true,
            sample,
            WindowKind::Point,
            staged.is_some(),
            started,
        )?;
        // The outcome deadline starts when the frame is submitted (the READY
        // handoff inside enqueue_window), not at call start: admission time
        // cannot eat the outcome budget. It is the effective outcome timeout,
        // which covers one live frame timeout: until that deadline the
        // transport still owns the I/O, so the caller must not call the outcome
        // unknown.
        let deadline = queued.submitted + self.outcome_timeout;
        // Already expired: the resolution wait below fails at its first
        // predicate check, which is how a real deadline behaves once it passes.
        // Tests use this to time a caller out without a delay.
        #[cfg(test)]
        let deadline = if std::mem::take(&mut self.test_hooks.lock().expire_next_write_deadline) {
            queued.submitted
        } else {
            deadline
        };
        if let (Some(started), Some(counters)) = (admission_started, staged) {
            counters.record_timing(LiveTimingStage::LeasedPutAdmission, elapsed(started), 1);
        }
        let version = *queued
            .versions
            .first()
            .ok_or_else(|| LocalDbError::new("write allocated no version"))?;
        #[cfg(test)]
        {
            let hook = self.test_hooks.lock().before_wait.take();
            if let Some((entered, resume)) = hook {
                let _ = entered.try_send(());
                let _ = resume.recv();
            }
        }
        let result = self.publisher.wait_owning_caller(
            self,
            version,
            &inputs[0],
            deadline,
            self.config.ack_spin(),
            self.publication_counters.as_deref(),
        );
        // An error may leave the claim behind, so drop still looks.
        queued.abandon &= result.is_err();
        #[cfg(test)]
        {
            // One-shot: the outcome is resolved but this caller has not yet
            // released its slot. A dropped resume sender also unblocks.
            let pause = self.test_hooks.lock().before_release.take();
            if let Some((entered, resume)) = pause {
                let _ = entered.try_send(());
                let _ = resume.recv();
            }
        }
        // The slot and credit are released. A native acknowledgement means the
        // batch's own outcome is installed after its index insert; the sampled
        // put's acknowledgement stage is this caller's return. The encode,
        // submit and completion stages come from the frame that carries this
        // put's batch, so all of them describe the same put.
        drop(queued);
        let ack_started = staged.map(|_| Instant::now());
        if let (Some(started), Some(counters)) = (ack_started, staged) {
            counters.record_timing(LiveTimingStage::LeasedPutAck, elapsed(started), 1);
        }
        // Publication keeps no large caller buffer: the index and the value
        // cache keep a key or value `Bytes` of the caller only when its buffer
        // is at most 128 bytes larger (`into_owned`). Release the inputs.
        drop(inputs);
        if let Some(started) = started {
            self.stats
                .storage_wait_ns
                .fetch_add(elapsed(started), Ordering::Relaxed);
        }
        // The installed slot outcome wins: a fail-stop after Published must
        // not turn this caller's own Ok version into a second error.
        result
    }

    /// Submit one singleton `DropCells` batch and wait for its publication.
    /// The slot holds the global publication barrier from allocation until it
    /// is published; WAL admission and the shared write gate stay open. Point
    /// windows can never carry this member.
    pub(in crate::distributed::remote_db) fn write_drop_cells(
        self: &Arc<Self>,
        mutation: Mutation,
    ) -> Result<BatchVersion, LocalDbError> {
        if !matches!(mutation, Mutation::DropCells { .. }) {
            return Err(LocalDbError::new(
                "write_drop_cells requires a DropCells member",
            ));
        }
        let inputs = [vec![mutation]];
        let queued = self.enqueue_window(
            &inputs,
            true,
            false,
            None,
            WindowKind::DropCells,
            false,
            statistic_clock(),
        )?;
        let version = *queued
            .versions
            .first()
            .ok_or_else(|| LocalDbError::new("write allocated no version"))?;
        let deadline = queued.submitted + self.outcome_timeout;
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        self.sequencer.wait(version, deadline)
    }

    /// Submits one batch of relocated copies; [`Self::finish_relocated`] waits
    /// for it. The publisher applies it, so several can be in flight. Without
    /// `block`, `None` when admission has no room now.
    ///
    /// The sequence and the ring slot of a submitted batch return only when its
    /// caller finishes it, so a caller that holds one must not `block`.
    ///
    /// The batch takes an allocator version and publishes in order like any
    /// other, so the cut cells advance over it, but it inserts nothing into the
    /// index (`NativePublicationRouting::publish`) and replay skips it
    /// (`CompleteBatch::is_relocated`).
    pub(in crate::distributed::remote_db) fn submit_relocated(
        self: &Arc<Self>,
        mutations: Vec<Mutation>,
        block: bool,
    ) -> Result<Option<QueuedWindow<'_>>, LocalDbError> {
        match self.enqueue_window(
            &[mutations],
            block,
            false,
            None,
            WindowKind::Relocated,
            false,
            statistic_clock(),
        ) {
            Ok(queued) => Ok(Some(queued)),
            Err(error) if !block && error.kind() == std::io::ErrorKind::WouldBlock => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Waits for the publication of a submitted relocation copy, returning its
    /// version, the owner address of its batch frame and the batch as written.
    pub(in crate::distributed::remote_db) fn finish_relocated(
        &self,
        mut queued: QueuedWindow<'_>,
    ) -> Result<(BatchVersion, PhysicalValueAddress, Arc<CompleteBatch>), LocalDbError> {
        let version = *queued
            .versions
            .first()
            .ok_or_else(|| LocalDbError::new("write allocated no version"))?;
        let version = self.publisher.wait_owning_caller(
            self,
            version,
            // A relocated batch indexes nothing.
            &[],
            queued.submitted + self.outcome_timeout,
            self.config.ack_spin(),
            self.publication_counters.as_deref(),
        )?;
        queued.abandon = false;
        // The slot is owned until `queued` drops, so its durable receipt is
        // still the one this batch published under.
        let address = self
            .durable_receipt(version.sequence)
            .map(|receipt| receipt.appended().address())
            .ok_or_else(|| LocalDbError::unknown(version, "relocation copy lost its receipt"))?;
        // Relocation is maintenance, not an acknowledgement: it must not
        // re-point after a fail-stop.
        self.ensure_healthy()
            .map_err(|error| LocalDbError::unknown(version, error))?;
        let batch = queued
            .relocated
            .take()
            .ok_or_else(|| LocalDbError::unknown(version, "relocation copy lost its batch"))?;
        Ok((version, address, batch))
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn submit(
        self: &Arc<Self>,
        mutations: Vec<Mutation>,
    ) -> Result<BatchVersion, LocalDbError> {
        if mutations.is_empty() {
            self.ensure_writable()?;
            return Ok(BatchVersion::NONE);
        }
        let inputs = [mutations];
        let queued = self.enqueue_window(
            &inputs,
            false,
            false,
            None,
            WindowKind::Point,
            false,
            statistic_clock(),
        )?;
        queued
            .versions
            .first()
            .copied()
            .ok_or_else(|| LocalDbError::new("write allocated no version"))
    }

    /// Admits the window in input order without acknowledging durability.
    /// Validation rejects the whole window before any allocation. The window is
    /// admitted in consecutive segments, one per run of one owner within its
    /// share (see `partition_segments`); later segments wait for their owner's
    /// credit. An error in a later segment leaves the earlier segments
    /// admitted: it carries the window's first allocated version as
    /// `uncertain_version` (an uncertain prefix, as admission pressure did).
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn submit_many(
        self: &Arc<Self>,
        inputs: &[Vec<Mutation>],
    ) -> Result<Vec<BatchVersion>, LocalDbError> {
        self.ensure_writable()?;
        if inputs.is_empty() {
            return Ok(Vec::new());
        }
        let mut queued = self.enqueue_window(
            inputs,
            false,
            false,
            None,
            WindowKind::Point,
            false,
            statistic_clock(),
        )?;
        Ok(std::mem::take(&mut queued.versions).into_vec())
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_window<'a>(
        self: &'a Arc<Self>,
        inputs: &[Vec<Mutation>],
        block: bool,
        caller_applies: bool,
        sample: Option<WriteTimelineSample>,
        kind: WindowKind,
        sampled: bool,
        entered: Option<Instant>,
    ) -> Result<QueuedWindow<'a>, LocalDbError> {
        let first_allocated = Cell::new(None);
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.enqueue_window_inner(
                inputs,
                block,
                caller_applies,
                sample,
                kind,
                &first_allocated,
                sampled,
                entered,
            )
        })) {
            Ok(result) => result,
            Err(_) => {
                let error = match first_allocated.get() {
                    Some(version) => {
                        LocalDbError::unknown(version, "write caller panicked; recovery required")
                    }
                    None => LocalDbError::new("write caller panicked; recovery required"),
                };
                self.fail(copy_error(&error));
                Err(error)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_window_inner<'a>(
        self: &'a Arc<Self>,
        inputs: &[Vec<Mutation>],
        block: bool,
        caller_applies: bool,
        sample: Option<WriteTimelineSample>,
        kind: WindowKind,
        first_allocated: &Cell<Option<BatchVersion>>,
        sampled: bool,
        entered: Option<Instant>,
    ) -> Result<QueuedWindow<'a>, LocalDbError> {
        let drop_cells = kind == WindowKind::DropCells;
        self.ensure_writable()?;
        if inputs.len() > self.admission.bounds().unfinished {
            return Err(LocalDbError::new("write exceeds admission request budget"));
        }
        // A DropCells member needs the publication barrier: only the
        // dedicated entry point admits it, alone in its window.
        if inputs.iter().any(|mutations| {
            mutations
                .iter()
                .any(|mutation| matches!(mutation, Mutation::DropCells { .. }))
        }) != drop_cells
            || (drop_cells && inputs.len() != 1)
        {
            return Err(LocalDbError::new(
                "DropCells must be the only member in a batch",
            ));
        }
        if let Some(sample) = sample {
            self.write_timeline
                .event(sample, WriteTimelineStage::ValidationStart);
        }
        let mut plans = SmallVec::<[Planned<'_>; 1]>::with_capacity(inputs.len());
        for mutations in inputs {
            let validated = if kind == WindowKind::Relocated {
                CompleteBatch::validated_relocated(
                    &self.shape,
                    mutations,
                    self.config.storage.batch_limits,
                )
            } else {
                CompleteBatch::validated_mutations(
                    &self.shape,
                    mutations,
                    self.config.storage.batch_limits,
                )
            }
            .map_err(LocalDbError::component)?;
            // Only a single write chooses by load; a window of several inputs
            // keeps the first owner drawn for each.
            let (first, second) = self.owner_candidates();
            let owner = if inputs.len() == 1 {
                self.less_loaded_owner(first, second)
            } else {
                first
            };
            let owner = self.owner_with_room(owner, kind != WindowKind::Point)?;
            // Two complete-batch metadata vectors (slot and owner, each with
            // the member CRCs) and the reduced keys publication derives. Values
            // have only the caller input and one canonical encoding.
            let credit = validated
                .encoded_len()
                .checked_mul(2)
                .and_then(|n| n.checked_add(validated.routing_heap_bound()))
                .and_then(|n| {
                    n.checked_add(mutations.len().checked_mul(
                        2 * (std::mem::size_of::<Mutation>()
                            + std::mem::size_of::<crate::distributed::types::RecordDescriptor>()
                            + std::mem::size_of::<u32>()),
                    )?)
                })
                .and_then(|n| n.checked_add(2048))
                .ok_or_else(|| LocalDbError::new("write admission byte overflow"))?;
            plans.push(Planned {
                validated,
                owner,
                bytes: credit,
                allocation: None,
                publication: None,
            });
        }
        // One read ends the preparation and starts the admission budget.
        let prepared_at = Instant::now();
        let preparation_ns = entered.map_or(0, |entered| nanos_between(entered, prepared_at));
        {
            // Relaxed: diagnostic counters, no decision reads them.
            self.stats.authority_windows.fetch_add(1, Ordering::Relaxed);
            self.stats
                .authority_batches
                .fetch_add(inputs.len() as u64, Ordering::Relaxed);
            self.stats
                .routing_ns
                .fetch_add(preparation_ns, Ordering::Relaxed);
        }
        let segments = self.partition_segments(&plans)?;
        let mut queued = None;
        let mut preparation_ns = Some(preparation_ns);
        for (index, segment) in segments.into_iter().enumerate() {
            // A finished segment releases only its own generations; publication
            // returns its partition charges independently of this caller.
            drop(queued.take());
            // Later segments wait for earlier segments' partition charges.
            let prefix = first_allocated.get();
            let result = self.enqueue_segment(
                &mut plans[segment.plans],
                segment.bytes,
                block || index > 0,
                sample,
                first_allocated,
                preparation_ns.take().unwrap_or(0),
                drop_cells,
                kind != WindowKind::Point,
                caller_applies,
                sampled,
                if index == 0 {
                    prepared_at
                } else {
                    Instant::now()
                },
            );
            queued = Some(match (result, prefix) {
                (Ok(segment), _) => segment,
                // Earlier segments are admitted: never report a no-effect error.
                (Err(error), Some(version)) if error.uncertain_version.is_none() => {
                    return Err(LocalDbError::unknown(version, error));
                }
                (Err(error), _) => return Err(error),
            });
        }
        let mut queued = queued.ok_or_else(|| LocalDbError::new("write window has no segment"))?;
        queued.versions.reserve(plans.len());
        for plan in &plans {
            let allocation = plan
                .allocation
                .as_ref()
                .ok_or_else(|| LocalDbError::new("write window lost its version"))?;
            queued.versions.push(BatchVersion {
                epoch: self.epoch,
                sequence: allocation.sequence,
            });
        }
        #[cfg(test)]
        self.report_progress();
        Ok(queued)
    }

    /// The candidate owners of the next batch this thread plans.
    fn owner_candidates(&self) -> (usize, usize) {
        #[cfg(test)]
        if let Some(pinned) = owner_pin::next_pinned() {
            return pinned;
        }
        candidate_owners(next_owner_draw(), self.clients.len())
    }

    /// `owner`, or the next owner whose stream has room. `cold` batches
    /// (relocation copies, cell drops) free space and keep a smaller reserve.
    fn owner_with_room(&self, owner: usize, cold: bool) -> Result<usize, LocalDbError> {
        let owners = self.clients.len();
        let mut hit = Full::Bytes;
        (0..owners)
            .map(|step| (owner + step) % owners)
            .find(|&candidate| {
                // Relaxed: a hint; the reserve covers a stale read.
                let end = self.clients[candidate].granted_end.load(Ordering::Relaxed);
                match self.room.full(candidate, end, cold) {
                    Some(limit) => {
                        hit = limit;
                        false
                    }
                    None => true,
                }
            })
            .ok_or_else(|| {
                let full = LocalDbError::with_kind(
                    std::io::ErrorKind::StorageFull,
                    self.room.full_error(hit),
                );
                // A refused copy ends the relocation pass; it must not stop
                // the database, which still serves reads.
                if cold { full.defer_relocation() } else { full }
            })
    }

    /// Two choices: `first`, or `second` when it has fewer unfinished batches,
    /// so a slow owner gets less new work. A tie keeps `first`.
    fn less_loaded_owner(&self, first: usize, second: usize) -> usize {
        let load = |owner: usize| self.admission.unfinished_of(owner);
        if load(second) < load(first) {
            second
        } else {
            first
        }
    }

    /// Splits the planned window, in input order, into consecutive segments of
    /// one owner that each fit its share, its byte share and one fresh
    /// reference directory.
    fn partition_segments(
        &self,
        plans: &[Planned<'_>],
    ) -> Result<SmallVec<[Segment; 1]>, LocalDbError> {
        let bounds = self.admission.bounds();
        let max_batches = self.config.storage.max_batches_per_partition.min(1024);
        let max_bytes = self.config.storage.max_reference_metadata_bytes;
        let mut segments = SmallVec::<[Segment; 1]>::new();
        // Charges of the open segment.
        let (mut start, mut batches, mut records, mut bytes) = (0, 0usize, 0usize, 0usize);
        for (index, plan) in plans.iter().enumerate() {
            let charge = plan.owner_charge();
            let fits = |batches: usize, records: usize, bytes: usize| {
                batches <= bounds.share
                    && bytes <= bounds.owner_bytes
                    && ReferenceDirectory::check_fresh_total_capacity(
                        max_batches,
                        max_bytes,
                        batches,
                        records,
                    )
                    .is_ok()
            };
            if index > start
                && (plan.owner != plans[start].owner
                    || !fits(
                        batches.saturating_add(charge.batches),
                        records.saturating_add(charge.records),
                        bytes.saturating_add(charge.bytes),
                    ))
            {
                segments.push(Segment {
                    plans: start..index,
                    bytes,
                });
                (start, batches, records, bytes) = (index, 0, 0, 0);
            }
            batches = batches.saturating_add(charge.batches);
            records = records.saturating_add(charge.records);
            bytes = bytes
                .checked_add(charge.bytes)
                .ok_or_else(|| LocalDbError::new("write admission byte overflow"))?;
        }
        segments.push(Segment {
            plans: start..plans.len(),
            bytes,
        });
        let total = segments
            .iter()
            .try_fold(0usize, |total, segment| total.checked_add(segment.bytes));
        // A window larger than the whole budget is refused before any
        // segment allocates.
        if segments.len() > 1 && total.is_none_or(|total| total > self.config.max_pending_bytes) {
            return Err(LocalDbError::new("write exceeds admission byte budget"));
        }
        Ok(segments)
    }

    /// Grant, allocate, encode and mark READY one segment. Versions are
    /// resolved by the window after its last segment.
    #[allow(clippy::too_many_arguments)]
    fn enqueue_segment<'a>(
        self: &'a Arc<Self>,
        plans: &mut [Planned<'_>],
        bytes: usize,
        block: bool,
        sample: Option<WriteTimelineSample>,
        first_allocated: &Cell<Option<BatchVersion>>,
        preparation_ns: u64,
        drop_cells: bool,
        cold: bool,
        caller_applies: bool,
        sampled: bool,
        since: Instant,
    ) -> Result<QueuedWindow<'a>, LocalDbError> {
        // The absolute deadline bounds repeated contention with another fresh
        // range and the admission credit wait, on the admission budget: a slow
        // owner parks callers here (backpressure) instead of failing their
        // outcome wait.
        let deadline = since + self.config.effective_admission_timeout();
        let requests = plans.len();
        loop {
            self.ensure_writable()?;
            let mut grant = WriteGrant {
                requests,
                bytes,
                slots: requests,
                ..WriteGrant::default()
            };
            // Each new version charges its owner until its terminal state.
            for plan in plans.iter() {
                if !grant.add_owner(plan.owner_charge()) {
                    return Err(LocalDbError::new(
                        "a write segment names two owners or overflows",
                    ));
                }
            }
            if let Some(sample) = sample {
                self.write_timeline
                    .event(sample, WriteTimelineStage::AdmissionWaitStarted);
            }
            // The admission slot budget returns only through the tracker's
            // cursor crossings (return_slots). When the ring nears capacity,
            // wake the tracker before the reserve can block: a writer at the
            // gating cursor forces the pass that frees the slots instead of
            // waiting on a sleeping tracker. Two atomic loads; it fires only
            // in the last `cursor_wake_k` slots of the ring, never per write
            // at low concurrency.
            let live = self.sequencer.next() - self.sequencer.reuse_next();
            if live + self.publisher.cursor_wake_k() as u64 >= self.sequencer.capacity() as u64 {
                self.publisher.wake();
            }
            let block_started = self.write_timeline.block_started();
            let credit = self
                .admission
                .reserve_grant(grant, block, || self.ensure_writable())?;
            self.write_timeline.block_finished(
                WriteBlockStage::AdmissionCredit,
                block_started,
                requests,
            );
            if let Some(sample) = sample {
                self.write_timeline
                    .event(sample, WriteTimelineStage::AdmissionAcquired);
            }
            let mut queued = QueuedWindow {
                core: self,
                versions: SmallVec::with_capacity(requests),
                owned: SmallVec::with_capacity(requests),
                relocated: None,
                submitted: since,
                abandon: caller_applies,
                _credit: credit,
            };
            // The plans need no work here: the sparse-view budget is a standing
            // reservation held by the publisher since open.
            #[cfg(test)]
            {
                let pause = self.test_hooks.lock().after_grant.take();
                if let Some((entered, resume)) = pause {
                    let _ = entered.try_send(());
                    resume.recv_timeout(self.config.timeout).map_err(|_| {
                        LocalDbError::new("write allocation test pause disconnected")
                    })?;
                }
            }
            // The owner was chosen before the wait for this grant, and the
            // writers granted since may have filled its stream. Look again
            // before a version names it: a refused extent fails the database.
            let owner = plans[0].owner;
            let open = self.owner_with_room(owner, cold)?;
            if open != owner {
                drop(queued);
                for plan in plans.iter_mut() {
                    plan.owner = open;
                }
                continue;
            }
            let owners: SmallVec<[(usize, &OwnerQueue); 2]> = plans
                .iter()
                .map(|plan| (plan.owner, self.clients[plan.owner].queue.as_ref()))
                .collect();
            // Option D: the owner-ordering stage is the caller's own allocation
            // in the owner-order critical section.
            if let Some(sample) = sample {
                self.write_timeline
                    .event(sample, WriteTimelineStage::OwnerEnqueueStarted);
            }
            let allocate_started = statistic_clock();
            let block_started = self.write_timeline.block_started();
            // A fresh DropCells allocation holds the range gate outside its
            // short allocate transaction and installs the barrier before it
            // releases, so no higher batch with a row in the dropped cells can
            // publish ahead of it. Order:
            // range gate → owner order; it never takes Admission while
            // holding the gate, and the publication actor takes the gate alone,
            // never while it holds an index, owner or slot lock.
            let mut range_allocation = drop_cells.then(|| self.range.allocate());
            // One owner-order section allocates every member of the segment.
            let allocated = OwnerQueue::with_owners(&owners, |owners| {
                if let Err(error) = self.ensure_writable() {
                    return Ok(AllocationResult::Closed(error));
                }
                if range_allocation
                    .as_ref()
                    .is_some_and(|allocation| allocation.busy())
                {
                    return Ok(AllocationResult::RangeBusy);
                }
                for plan in plans.iter_mut() {
                    queued._credit.hand_to_slot(&plan.charge());
                    let (owner_sequence, sequence) = owners
                        .reserve(plan.owner, || self.sequencer.draw())
                        .ok_or_else(|| LocalDbError::new("allocation lost its locked owner"))?;
                    if first_allocated.get().is_none() {
                        first_allocated.set(Some(BatchVersion {
                            epoch: self.epoch,
                            sequence,
                        }));
                    }
                    queued.owned.push(sequence);
                    plan.allocation = Some(Allocation {
                        sequence,
                        owner_sequence,
                    });
                    if let Some(allocation) = range_allocation.as_mut() {
                        // The busy check above ran under the same gate, so
                        // this always installs. The call is unconditional:
                        // `debug_assert!` around a side effect would skip it
                        // entirely in a release build, leaving the range
                        // unbarriered and letting a higher sequence publish
                        // ahead of the drop.
                        let scope = match plan.validated.mutations() {
                            [
                                Mutation::DropCells {
                                    keyspace,
                                    first_cell,
                                    last_cell,
                                },
                            ] => Some(DropScope {
                                keyspace: *keyspace,
                                first: first_cell.clone(),
                                last: last_cell.clone(),
                            }),
                            _ => None,
                        };
                        let installed = allocation.install(sequence, scope);
                        debug_assert!(installed, "a fresh range lost the barrier it reserved");
                    }
                }
                Ok(AllocationResult::Allocated)
            });
            drop(range_allocation);
            #[cfg(test)]
            {
                let pause = self.test_hooks.lock().before_initialise.take();
                if let Some((drawn, resume)) = pause {
                    let _ = drawn.try_send(());
                    let _ = resume.recv();
                }
            }
            // Outside the owner order: a drawn sequence owns its slot and its
            // queue entry. Run whatever `allocated` says, so no drawn sequence
            // stays without a slot.
            for plan in plans.iter() {
                let Some(allocation) = &plan.allocation else {
                    continue;
                };
                // The ring slot returns at the prefix crossing.
                let charge = WriteGrant {
                    slots: 0,
                    ..plan.charge()
                };
                self.sequencer.initialise(
                    allocation.sequence,
                    self.config.storage.database,
                    self.epoch,
                    charge,
                );
                self.clients[plan.owner]
                    .queue
                    .announce(allocation.owner_sequence);
            }
            #[cfg(test)]
            assert!(
                !std::mem::take(&mut self.test_hooks.lock().panic_in_allocation),
                "injected allocation panic"
            );
            self.write_timeline.block_finished(
                WriteBlockStage::Allocate,
                block_started,
                plans.len(),
            );
            // One read ends the allocation and starts the encoding.
            let allocated_at = allocate_started.map(|started| {
                let now = Instant::now();
                self.stats
                    .authority_admit_ns
                    .fetch_add(nanos_between(started, now), Ordering::Relaxed);
                now
            });
            match allocated {
                Ok(AllocationResult::RangeBusy) => {
                    drop(queued);
                    self.wait_range_barrier(deadline)?;
                    if Instant::now() >= deadline {
                        return Err(LocalDbError::new("write admission deadline expired"));
                    }
                    continue;
                }
                Ok(AllocationResult::Allocated) => {
                    if let Some(sample) = sample {
                        self.write_timeline
                            .event(sample, WriteTimelineStage::OwnerDequeued);
                    }
                }
                Ok(AllocationResult::Closed(error)) => return Err(error),
                Err(error) => {
                    self.fail(copy_error(&error));
                    return Err(match first_allocated.get() {
                        Some(version) => LocalDbError::unknown(version, error),
                        None => error,
                    });
                }
            }
            {
                self.stats
                    .admitted_batches
                    .fetch_add(queued.owned.len() as u64, Ordering::Relaxed);
                self.stats
                    .concurrent_admitted
                    .fetch_add(requests as u64, Ordering::Relaxed);
            }
            self.write_timeline
                .wait_enter(WriteWait::AdmittedToAppendEnqueue, queued.owned.len());
            #[cfg(test)]
            self.report_progress();
            #[cfg(test)]
            {
                let (pause, panic_after) = {
                    let mut hooks = self.test_hooks.lock();
                    (
                        hooks.before_preparation.take(),
                        hooks.panic_after_concurrent_admissions,
                    )
                };
                if let Some((entered, resume)) = pause {
                    let _ = entered.try_send(());
                    resume
                        .recv_timeout(self.config.timeout)
                        .map_err(|_| LocalDbError::new("write encoding test pause disconnected"))?;
                }
                if panic_after.is_some_and(|limit| {
                    self.stats.concurrent_admitted.load(Ordering::Relaxed) >= limit
                }) {
                    panic!("injected caller allocation panic");
                }
            }
            let block_started = self.write_timeline.block_started();
            let encoding = (|| {
                // Every caller-caused encoding rejection (operation count,
                // encoded size, unknown or destroyed keyspace, key length,
                // routing shape, DropCells singleton) was checked by
                // `validated_mutations`/`validated_relocated` before allocation
                // above. Remaining encode errors are internal contract
                // violations on an already-validated batch and fail-stop rather
                // than leaving an allocated hole.
                // Encode the whole validated window before any owner READY.
                for plan in plans.iter_mut() {
                    let Some(allocation) = &plan.allocation else {
                        continue;
                    };
                    #[cfg(test)]
                    if self
                        .test_hooks
                        .lock()
                        .fail_prepared_sequence
                        .take_if(|sequence| *sequence == allocation.sequence)
                        .is_some()
                    {
                        return Err(LocalDbError::new("injected caller encoding failure"));
                    }
                    let version = BatchVersion {
                        epoch: self.epoch,
                        sequence: allocation.sequence,
                    };
                    // One batch per put, shared by the slot, the owner queue
                    // and the frame that carries it.
                    let batch = Arc::new(
                        plan.validated
                            .encode(self.config.storage.database, version)
                            .map_err(LocalDbError::component)?,
                    );
                    if let Some(sample) = sample {
                        self.write_timeline
                            .batch(sample, batch.id().operation, version);
                    }
                    self.write_timeline.batch_event(
                        version,
                        WriteTimelineStage::Prepared,
                        None,
                        None,
                    );
                    let last_mutation = batch
                        .mutation_version(batch.mutations().len() - 1)
                        .ok_or_else(|| LocalDbError::new("empty admitted batch"))?;
                    plan.publication = Some(SlotPublication {
                        batch,
                        last_mutation,
                    });
                }
                Ok::<(), LocalDbError>(())
            })();
            self.write_timeline.block_finished(
                WriteBlockStage::Encode,
                block_started,
                queued.owned.len(),
            );
            {
                // The encoded batches are queued for their owner from here.
                queued.submitted = Instant::now();
                let encoded_ns = allocated_at.map_or(0, |at| nanos_between(at, queued.submitted));
                // Relaxed: diagnostic counters, no decision reads them.
                self.stats
                    .validation_ns
                    .fetch_add(preparation_ns + encoded_ns, Ordering::Relaxed);
                self.stats.prepare_calls.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .prepare_ns
                    .fetch_add(encoded_ns, Ordering::Relaxed);
            }
            if let Err(error) = encoding {
                self.write_timeline
                    .wait_leave(WriteWait::AdmittedToAppendEnqueue, queued.owned.len());
                self.fail(copy_error(&error));
                return Err(match first_allocated.get() {
                    Some(version) => LocalDbError::unknown(version, error),
                    None => error,
                });
            }
            let block_started = self.write_timeline.block_started();
            let enqueue = (|| {
                for plan in plans.iter_mut() {
                    let Some(allocation) = &plan.allocation else {
                        continue;
                    };
                    self.ensure_healthy()?;
                    let publication = plan.publication.take().ok_or_else(|| {
                        LocalDbError::new("encoded allocation lost its publication payload")
                    })?;
                    let batch = Arc::clone(&publication.batch);
                    if batch.is_relocated() {
                        queued.relocated = Some(Arc::clone(&batch));
                    }
                    let slot = self.sequencer.slot(allocation.sequence);
                    {
                        let mut data = slot.data.lock();
                        data.last_mutation = Some(publication.last_mutation);
                        data.publication = Some(publication);
                        data.caller_applies = caller_applies;
                        data.waiting = caller_applies;
                        // Slot READY and its publication payload precede owner READY.
                        // CAS cannot overwrite a concurrent fail-stop UNKNOWN state.
                        self.sequencer.transition(
                            allocation.sequence,
                            Resolution::Allocated,
                            Resolution::Ready,
                        )?;
                        slot.done.notify_all();
                    }
                    self.write_timeline.batch_event(
                        batch.version(),
                        WriteTimelineStage::Admitted,
                        None,
                        None,
                    );
                    // The owner-queue READY handoff replaces the authority's append enqueue.
                    self.write_timeline.batch_event(
                        batch.version(),
                        WriteTimelineStage::AppendEnqueueStarted,
                        Some(self.config.endpoints[plan.owner].partition),
                        None,
                    );
                    // Enter before READY: the worker's dequeue leave cannot precede it.
                    self.write_timeline
                        .wait_enter(WriteWait::OwnerEnqueueToDequeue, 1);
                    // One wake per READY handoff to a parked worker. A worker that
                    // was not parked rechecks its queue before it parks.
                    let woke = self.clients[plan.owner].queue.ready(
                        allocation.owner_sequence,
                        allocation.sequence,
                        batch,
                        sampled,
                    );
                    if let Some(at) = woke {
                        self.wake_owner(plan.owner, at)?;
                    }
                    self.write_timeline
                        .wait_wake(WriteWait::OwnerEnqueueToDequeue, woke.is_none());
                }
                Ok::<(), LocalDbError>(())
            })();
            self.write_timeline
                .wait_leave(WriteWait::AdmittedToAppendEnqueue, queued.owned.len());
            if let Err(error) = enqueue {
                self.fail(copy_error(&error));
                return Err(match first_allocated.get() {
                    Some(version) => LocalDbError::unknown(version, error),
                    None => error,
                });
            }
            self.write_timeline.block_finished(
                WriteBlockStage::OwnerQueue,
                block_started,
                queued.owned.len(),
            );
            return Ok(queued);
        }
    }
}

/// A clock read that only feeds statistics, taken while a profile is armed.
fn statistic_clock() -> Option<Instant> {
    lock_metrics::armed().then(Instant::now)
}

fn nanos_between(from: Instant, to: Instant) -> u64 {
    u64::try_from(to.duration_since(from).as_nanos()).unwrap_or(u64::MAX)
}

/// Preserve the exact message and uncertain version of a fail-stop cause.
pub(in crate::distributed::remote_db) fn copy_error(error: &LocalDbError) -> LocalDbError {
    let mut copy = LocalDbError::new(error.message());
    copy.uncertain_version = error.uncertain_version;
    copy
}

/// Test-only owner choice for the batches the current thread plans.
#[cfg(test)]
pub(in crate::distributed::remote_db) mod owner_pin;
