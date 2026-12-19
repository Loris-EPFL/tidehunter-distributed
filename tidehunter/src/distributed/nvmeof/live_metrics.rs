//! Per-client counters for live NVMe payloads. Snapshots are weakly consistent
//! while operations run; benchmark phase deltas must be taken after quiescence.
//! Only connection setup and evidence collection take registry locks.
use super::LiveTargetStats;
use super::NvmeofTransport;
use crate::distributed::group::LIVE_BLOCK_SIZE;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const MAX_PRODUCERS: usize = 1 << 20;
const MAX_ROUTES: usize = 1024;
const MAX_FENCES: usize = 1024;

/// Buckets of `LiveNvmeCounts::leased_frame_member_buckets`: 1, 2, 3-4, 5-8,
/// 9-16, 17-32, 33-64, 65-128, 129-256, 257-512, >512 members.
pub(crate) const FRAME_MEMBER_BUCKETS: usize = 11;
/// Buckets of `LiveNvmeCounts::leased_frame_batch_buckets`: 1, 2, 3-4, 5-8,
/// 9-16, >16 batches.
pub(crate) const FRAME_BATCH_BUCKETS: usize = 6;
/// Buckets of `LiveNvmeCounts::leased_frame_last_block_buckets`: the exact
/// multiple, then 1..=512, 513..=1024, ..., 3585..=4095 bytes.
pub(crate) const FRAME_LAST_BLOCK_BUCKETS: usize = 9;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveNamespaceIdentity {
    pub namespace_path: PathBuf,
    pub controller_instance: u32,
    pub nqn: String,
    pub uuid: [u8; 16],
    pub nsid: u32,
    pub bytes: u64,
    pub block_size: u32,
    /// What the connect-time geometry check read from the controller. `None`
    /// for a local-file fixture that has no kernel controller.
    #[serde(default)]
    pub(crate) controller: Option<LiveControllerEvidence>,
}

/// Sysfs facts of one connected controller, recorded after its queue geometry
/// was verified. The sysfs device is shared by every sysfs entry: only the
/// pair of device and inode names one controller directory.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct LiveControllerEvidence {
    pub(crate) queue_count: u32,
    pub(crate) sqsize: u32,
    /// The keep-alive timeout the connect requested, in seconds.
    #[serde(default)]
    pub(crate) keep_alive_tmo: u32,
    pub(crate) sysfs_device: u64,
    pub(crate) sysfs_inode: u64,
}

/// Native member identity from an authenticated writable reservation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveWriterRoute {
    pub epoch: u64,
    pub file_index: u64,
    #[serde(default)]
    pub file_identity: Option<super::live_target::LiveFileIdentity>,
}

/// Record only after opening and verifying the actual kernel namespace.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LiveRouteEvidence {
    pub transport: NvmeofTransport,
    pub address: String,
    pub service: u16,
    pub host_nqn: String,
    pub host_id: [u8; 16],
    pub namespace_identity: LiveNamespaceIdentity,
    #[serde(default)]
    pub writer: Option<LiveWriterRoute>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveFenceEvidence {
    pub partition: u32,
    pub authority_epoch: u64,
    pub target: LiveTargetStats,
}

// `sum` fields add across producers; `max` fields keep the largest value (a
// gauge peak, not an additive count).
macro_rules! counter_fields {
    (sum: $($(#[$attr:meta])* $name:ident),+ $(,)?; max: $($peak:ident),+ $(,)?; hist: $($(#[$hattr:meta])* $hist:ident [$buckets:expr]),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
        #[serde(default)]
        pub struct LiveNvmeCounts {
            $($(#[$attr])* pub $name: u64,)+
            $(pub $peak: u64,)+
            $($(#[$hattr])* pub $hist: [u64; $buckets],)+
        }

        #[repr(align(64))]
        #[derive(Default)]
        pub struct LiveNvmeCounters {
            $($(#[$attr])* $name: AtomicU64,)+
            $($peak: AtomicU64,)+
            $($(#[$hattr])* $hist: [AtomicU64; $buckets],)+
            pub(crate) write_stages: Arc<WriteStageGate>,
        }

        impl LiveNvmeCounters {
            /// Copy of every counter of this producer. Evidence readers and
            /// tests take deltas from it; the snapshot is not a barrier.
            pub fn counts(&self) -> LiveNvmeCounts {
                self.snapshot()
            }

            fn snapshot(&self) -> LiveNvmeCounts {
                LiveNvmeCounts {
                    $($name: self.$name.load(Ordering::Relaxed),)+
                    $($peak: self.$peak.load(Ordering::Relaxed),)+
                    $($hist: self.$hist.each_ref().map(|cell| cell.load(Ordering::Relaxed)),)+
                }
            }
        }

        impl LiveNvmeCounts {
            fn add(&mut self, other: Self) {
                $(self.$name = self.$name.saturating_add(other.$name);)+
                $(self.$peak = self.$peak.max(other.$peak);)+
                $(for (into, from) in self.$hist.iter_mut().zip(other.$hist.iter()) {
                    *into = into.saturating_add(*from);
                })+
            }
        }
    };
}

/// Sample budget for the leased put stage timers. Not exported: it gates
/// instrumentation only, so a spent budget costs one relaxed load per stage
/// check and no clock.
///
/// The budget is spent by the caller at write entry, so exactly `limit` puts
/// are sampled and each carries its own token for the rest of the call. The
/// token rides the put's batch through the owner-queue handoff (see
/// `GroupCompletion::sampled`), so the frame that submits that batch is the
/// cohort of the put: encode, submit and completion all come from the frame of
/// the same put that admission and acknowledgement come from. The owner worker
/// never samples on its own.
#[derive(Default)]
pub(crate) struct WriteStageGate {
    puts: AtomicU64,
}

impl WriteStageGate {
    fn arm(&self, limit: u64) {
        // Relaxed: arming happens at a quiescent benchmark boundary.
        self.puts.store(limit, Ordering::Relaxed);
    }
    /// Consume one put; `false` once the budget is spent.
    fn take(&self) -> bool {
        self.puts.load(Ordering::Relaxed) != 0
            && self
                .puts
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
    }
}

counter_fields!(
    sum:
    completed_read_ops,
    completed_read_bytes,
    completed_write_ops,
    completed_write_bytes,
    failed_write_ops,
    short_write_ops,
    short_write_bytes,
    lease_exchanges,
    leased_frames,
    leased_eventfd_unavailable,
    /// Waits on the acknowledgement path: at least one leased frame in flight.
    leased_worker_waits,
    /// Timed-out waits on the acknowledgement path: at least one leased frame in flight.
    leased_worker_wait_timeouts,
    /// Waits whose CQE was already posted when the worker checked: no park.
    leased_worker_spin_hits,
    /// Waits whose pre-park spin the expected-completion gate turned off: the
    /// oldest flight was further from its predicted CQE than the spin budget.
    leased_worker_spin_skips,
    /// Poll slices one parked acknowledgement wait spent, one syscall each. A
    /// wait call is hard-capped at 20 slices (`LEASED_WAIT_POLLS`).
    leased_worker_wait_polls,
    /// Worker inbox spins that observed a READY owner-queue entry before
    /// parking, and spins whose budget expired with nothing ready. Both stay
    /// zero unless the inbox spin budget opts in.
    leased_inbox_spin_hits,
    leased_inbox_spin_skips,
    leased_flushes,
    /// Flush submission to local CQE harvest; includes worker wake delay.
    leased_flush_ns,
    leased_flush_samples,
    leased_flush_covered_frames,
    /// Leased frame bytes made durable by submitted namespace flushes.
    leased_flush_bytes,
    read_lane_pin_failures,
    /// Lane grants whose opened block device has queue/io_poll=0, so the grant
    /// used an interrupt ring instead of IOPOLL. Expected 0 on a GCP owner.
    lane_poll_unsupported_grants,
    /// Reads that survived a verified controller loss: the lane requeued the
    /// members, evicted the dead lease and re-issued the same bytes on a new
    /// controller (completion requeue, reconnect after a lost namespace open,
    /// or an inline decline handed to the lane).
    read_controller_resumes,
    leased_bytes,
    /// Exact encoded length of released leased frames before block rounding:
    /// `leased_bytes` minus this is the block padding the layout added.
    leased_frame_encoded_bytes,
    /// Sum of user key and value bytes carried by the members of released
    /// leased frames. Framing overhead is `leased_frame_encoded_bytes` minus
    /// this, and total amplification is `leased_bytes` over this.
    leased_payload_bytes,
    /// Bytes submitted in packed page writes to the owner namespace: the write
    /// amplification numerator, distinct from `leased_bytes` (exact file bytes
    /// of released frames). This is not the owner block-device delta.
    leased_page_bytes,
    /// Whole-page writes issued by packed mode. One flush may cover several
    /// frames, so this is not the frame count.
    leased_pages,
    /// Page writes issued while another page write of the same extent was in
    /// flight: distinct pages overlapped, design §17.2.
    leased_packed_overlapped_writes,
    /// Packed-mode frames whose page flush was deferred by the accumulation
    /// policy: the owner queue was non-empty and fewer than one page of bytes
    /// was unwritten. One event per deferred frame.
    leased_packed_page_deferrals,
    /// Total time from those frame appends until the page write covering each
    /// frame's last byte was submitted, in nanoseconds.
    leased_packed_page_deferral_ns,
    /// Packed-mode frames whose flush was due but an in-flight page write of
    /// the same extent blocked it (page overlap or the in-flight bound). One
    /// event per blocked frame.
    leased_packed_page_overlap_waits,
    /// Total time from those frame appends until the covering page write was
    /// submitted, in nanoseconds.
    leased_packed_page_overlap_wait_ns,
    leased_skip_markers,
    extents_leased,
    adoption_async_exchanges,
    adoption_sync_exchanges,
    adoption_history_full_settles,
    /// Post-submit to validated reply harvest; includes harvest delay.
    adoption_async_ns,
    adoption_async_samples,
    adoption_settle_ns,
    adoption_settle_samples,
    fua_writes,
    /// Submission return to local CQE harvest; includes worker wake delay; not device time.
    leased_write_ns,
    /// Samples of submission return to local CQE harvest; includes worker wake delay; not device time.
    leased_write_samples,
    // The five stages of one sampled put: caller admission, frame encode, WAL
    // append submission, owner completion and the caller's acknowledgement.
    // Every one of them comes from the same put's token, so they share one
    // population. Armed by `arm_write_stages`.
    /// Caller admission: write entry to the window READY (validation, credit
    /// reservation, allocation and slot encode).
    leased_put_admission_ns,
    leased_put_admission_samples,
    /// Frame encode and copy: the leased group build before any submission.
    leased_put_encode_ns,
    leased_put_encode_samples,
    /// WAL append submission: build complete to submission return (lease or
    /// extent step, receipts, io_uring submit).
    leased_put_submit_ns,
    leased_put_submit_samples,
    /// Owner completion of the sampled put's frame: submission return to the
    /// local CQE harvest (the `leased_write` span of this put's frame).
    leased_put_completion_ns,
    leased_put_completion_samples,
    /// Caller acknowledgement: the sampled put's wait for the published prefix
    /// to cover it, after its frame completed and published.
    leased_put_ack_ns,
    leased_put_ack_samples,
    /// Sampled readable ack: wait until this put's own batch published. Zero
    /// means the batch was already published when the wait began.
    leased_put_readable_own_ns,
    leased_put_readable_own_samples,
    /// Sampled readable ack: wait after the put's own batch published for an
    /// earlier unresolved batch (the head-of-line component). Own plus prefix
    /// is the whole readable wait.
    leased_put_readable_prefix_ns,
    leased_put_readable_prefix_samples,
    extent_switch_ns,
    extent_switch_samples,
    lease_reserve_ns,
    lease_namespace_sync_ns,
    lease_publish_ns,
    lease_profile_samples,
    adopt_owner_ns,
    adopt_close_scan_ns,
    adopt_close_scan_bytes,
    adopt_profile_samples,
    extent_preleases,
    extent_switch_waits,
    leased_failed_writes,
    leased_short_writes,
    leased_timed_out_writes,
    leased_full_writes,
    recovery_read_ops,
    recovery_read_bytes,
    metadata_requests,
    namespace_connects,
    unknown_writes,
    errors,
    queue_ns,
    queue_samples,
    submit_ns,
    submit_samples,
    cq_ns,
    cq_samples,
    control_ns,
    control_samples,
    validation_ns,
    validation_samples,
    publication_ns,
    publication_samples,
    namespace_setup_ns,
    namespace_setup_samples,
    /// Residual WAL grant resolves: ResolveLiveRecords for a miss before a
    /// subsystem grant or a file pin exists. Count and time only those.
    grant_resolve_ns,
    grant_resolve_samples,
    read_io_ns,
    read_io_samples,
    /// Inline read flight: submission to its terminal CQE harvest.
    read_io_inline_ns,
    read_io_inline_samples,
    // Lane in-flight occupancy, sampled at every flight submission: requests
    // and member operations in flight right after the submission.
    lane_inflight_samples,
    lane_inflight_request_sum,
    lane_inflight_op_sum,
    // CQE observed to result delivered to the caller (validation included).
    delivery_ns,
    delivery_samples,
    // Blocking controller connect (kernel fabrics create and verification) and
    // idle-controller eviction (delete), excluding pool waits.
    controller_connect_ns,
    controller_connect_samples,
    controller_disconnect_ns,
    controller_disconnect_samples,
    // Lane file-grant cache.
    grant_hits,
    grant_misses,
    grant_evictions,
    // Member bytes delivered as slices of the I/O block instead of a copy.
    copy_bytes_avoided,
    /// Read CQEs that returned `EIO` and were resubmitted.
    read_eio_retries,
    /// Read operations that still returned `EIO` after every retry.
    read_eio_exhausted,
    /// Write CQEs that returned `EIO` and were rewritten.
    write_eio_retries,
    /// Write operations that still failed after every page rewrite.
    write_eio_exhausted,
    /// Complete batches carried by released leased frames (batches per frame).
    leased_frame_batches,
    /// io_uring submit system calls of the write queue (frames per submission).
    write_submit_calls,
    /// io_uring enter calls on the read path: submit, wait, or a polled reap
    /// with nothing queued. The inline read merges its submit and its wait into
    /// one enter, so enters per completed read falls from two to one.
    read_enters,
    /// Owner-worker group drains that took a batch or stopped at a nonempty
    /// head (empty polls excluded), and the batches they took.
    owner_drains,
    owner_drain_batches,
    /// Why each drain stopped: queue head empty, head ALLOCATED, ordered control
    /// or snapshot bound, group geometry limit, transport credit or occupancy.
    owner_drain_stop_empty,
    owner_drain_stop_allocated,
    owner_drain_stop_fence,
    owner_drain_stop_limit,
    owner_drain_stop_credit,
    /// Leased frame submissions with spare frame capacity that left READY
    /// batches behind (owner-queue head or unmerged queued groups), and those
    /// batches: the packing opportunity.
    leased_submit_ready_left,
    leased_submit_ready_left_batches,
    /// The same for frames that were full (geometry or count limit): not a
    /// packing opportunity.
    leased_submit_ready_left_full,
    leased_submit_ready_left_full_batches,
    /// Submissions of a group that an earlier attempt deferred for credit.
    leased_deferred_submits,
    /// Write-resume episodes (W1): every attempt past the decision checks, the
    /// attempts that rewrote at least one frame, the frames they rewrote, and
    /// the attempts a decision check refused.
    resume_attempts,
    resume_rewrites,
    resume_frames,
    resume_refused,
    /// Refused or failed resume attempts by the step that observed the cause:
    /// session rebuild, extent probe, data rewrite, declaration, queue reopen,
    /// and the final bound check. The infallible retain reset has no slot.
    resume_failed_step_session,
    resume_failed_step_probe,
    resume_failed_step_data,
    resume_failed_step_declare,
    resume_failed_step_reopen,
    resume_failed_step_bound,
    // The publication actor: hand-off to watermark lag, its busy time, its
    // inbox depth peak, and the caller's floor wait. These replace the publisher
    // mutex wait/hold split, which named a lock that no longer exists.
    /// Receipt hand-off to the watermark store for the pass that published it.
    publication_lag_ns,
    publication_lag_samples,
    /// Wall time of one publication pass on the actor thread.
    actor_busy_ns,
    actor_busy_samples,
    /// Publication passes the actor ran.
    actor_passes,
    /// Control messages the actor took during its pre-park spin.
    actor_spin_hits,
    /// Pre-park spins that found nothing and fell back to the blocking control
    /// receive.
    actor_parks,
    /// Frames the owner worker published inline instead of handing them to
    /// the actor.
    inline_installs,
    /// Receipt messages an inline pass drained from the inboxes in addition
    /// to its own frame message (the combined inline pass).
    inline_drained_messages,
    /// Flat-combining retries that took the publication lock and ran the
    /// combined drain, and retries that found the lock still held at their
    /// budget and left the burst to the actor.
    publication_combine_hits,
    publication_combine_gives_up,
    /// Inline attempts refused because a receipt was already queued.
    inline_fallback_queue_nonempty,
    /// Inline attempts refused because the actor held the publication lock for
    /// its service turn.
    inline_fallback_actor_draining,
    /// Inline attempts refused because another inline pass held the
    /// publication lock.
    inline_fallback_lock_busy,
    /// Inline attempts refused because the frame was not at the publication
    /// frontier (a hole or an unreceived earlier frame).
    inline_fallback_not_frontier,
    /// Deepest per-owner receipt inbox backlog observed at a hand-off (gauge
    /// peak; a delta is the largest depth in the window, not a sum).
    max_publication_queue_depth,
    /// Caller wait on the published floor (a covered call is not sampled).
    floor_wait_ns,
    floor_wait_samples,
    /// Floor waits that parked on a shard instead of finding the watermark
    /// already covering them.
    floor_wait_parks,
    /// Caller ack spins that observed the slot outcome installed before
    /// parking, and spins whose budget expired so the caller parked. Both stay
    /// zero unless the ack spin budget opts in.
    leased_ack_spin_hits,
    leased_ack_spin_skips,
    /// Member values (mutations) carried by one sealed leased frame (sum and
    /// sealed-frame count; the ratio is values per frame, the packing evidence)
    /// and the widest frame of a producer.
    leased_seal_members,
    leased_seal_samples,
    max_leased_seal_members,
    /// Leased frames in flight right after a submission (sum and samples; the
    /// ratio is the mean window occupancy `p`).
    leased_slots_in_flight,
    leased_slots_in_flight_samples,
    max_leased_slots_in_flight,
    /// Member copies handed to a copy lane, and members the ordering thread
    /// copied itself because its lane was full, stopped, absent, or could not
    /// finish before the frame had to be sealed.
    leased_copy_lane_jobs,
    leased_copy_inline,
    /// Asynchronous adoption requests that waited before submission: first
    /// refused intent (an in-flight round or a busy control slot) to the
    /// submitted request.
    adoption_queue_wait_ns,
    adoption_queue_wait_samples,
    /// Adoption intents whose first submission was refused.
    adoption_queue_deferrals,
    /// Frames one asynchronous adoption request's `through` frontier covers, and
    /// the number of such requests: the coalescing proof.
    adoption_frontier_frames,
    adoption_frontier_samples,
    /// Checkpoint or lifecycle control requests that waited for a pending
    /// asynchronous adoption, and that wait (closing-extent plus round).
    control_adoption_waits,
    control_adoption_wait_ns,
    /// Acknowledged writes that waited for the published prefix to cover them.
    wait_readable_ns,
    wait_readable_samples,
    /// Native visibility: live point resolutions that re-resolved or parked on
    /// the insert gate because a batch insert overlapped them.
    native_fence_reresolves,
    /// Native visibility: one batch's member loop duration (the hold a live
    /// reader waits for) and the batches measured, a clock pair per batch.
    native_insert_hold_ns,
    native_insert_hold_samples,
    /// Native visibility: time a live read actually parked on the insert gate,
    /// and the parks measured. A failed fast path is the only park.
    native_insert_park_ns,
    native_insert_park_samples,
    /// Native visibility: acknowledged writes that skipped the published-floor
    /// wait (the slot outcome is the acknowledgement).
    native_ack_waits_avoided,
    /// Parallel publication: bounded claim CAS losses — a harvester found
    /// the generation already claimed or resolved and did nothing.
    parallel_claim_contentions,
    /// One harvested frame's `publish_one` wall time (sum and sample count;
    /// the ratio is the mean per-frame publication cost on the harvester).
    parallel_publish_one_ns,
    parallel_publish_one_samples,
    /// One tracker pass's lag: the sequencer window above the cursor at the
    /// pass (sum and sample count; the cursor trails the harvester by this).
    parallel_tracker_lag,
    parallel_tracker_lag_samples;
    max:
    // Peak over each producer's lifetime; aggregation keeps the largest peak.
    max_leased_in_flight,
    // Most leased frames one namespace flush covered: frames per flush, peak.
    max_leased_flush_covered_frames,
    lane_inflight_request_max,
    lane_inflight_op_max,
    // Deepest per-slot dependent mailbox observed at a gate registration
    // (parallel publication), peak.
    max_parallel_dependents;
    hist:
    // Shape of released leased frames, one increment per frame (no allocation,
    // fixed buckets). Bucket boundaries are documented on the mapping
    // functions below.
    /// Members per released leased frame.
    leased_frame_member_buckets [FRAME_MEMBER_BUCKETS],
    /// Batches per released leased frame.
    leased_frame_batch_buckets [FRAME_BATCH_BUCKETS],
    /// Fill of the last 4 KiB block of a released frame in the block layout:
    /// exact multiple, then 1..=512, ..., 3585..=4095. Packed frames keep no
    /// such fill, so they do not increment this histogram.
    leased_frame_last_block_buckets [FRAME_LAST_BLOCK_BUCKETS],
);

/// A zero event count is a real count. A timing with zero samples is unavailable,
/// not a zero-latency observation. These sums are not percentile populations.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LiveNvmeStats {
    #[serde(flatten)]
    pub counts: LiveNvmeCounts,
    /// Always-on lock evidence of the whole process (see `lock_metrics`): the
    /// same five numbers per lock class as the publisher split, flattened so a
    /// boundary snapshot, a measurement delta and a scrape read one shape.
    #[serde(flatten)]
    pub(crate) locks: crate::lock_metrics::LockSnapshot,
    pub routes: Vec<LiveRouteEvidence>,
    pub fences: Vec<LiveFenceEvidence>,
    pub route_evidence_dropped: u64,
    pub fence_evidence_dropped: u64,
}

#[derive(Clone, Copy)]
pub enum LiveTimingStage {
    Queue,
    Submit,
    Completion,
    Control,
    Validation,
    Publication,
    NamespaceSetup,
    GrantResolve,
    ReadIo,
    /// An inline read flight, timed from its submission to its CQE harvest.
    ReadIoInline,
    Delivery,
    ControllerConnect,
    ControllerDisconnect,
    LeasedWrite,
    /// Caller admission of one sampled leased put.
    LeasedPutAdmission,
    /// Leased frame encode and copy of one sampled put.
    LeasedPutEncode,
    /// WAL append submission of one sampled put.
    LeasedPutSubmit,
    /// Owner completion of the sampled put's frame.
    LeasedPutCompletion,
    /// Caller acknowledgement of the sampled put, after publication.
    LeasedPutAck,
    /// Readable ack of one sampled put: until its own batch published.
    LeasedPutReadableOwn,
    /// Readable ack of one sampled put: earlier prefix after it published.
    LeasedPutReadablePrefix,
    ExtentSwitch,
    AdoptionAsync,
    AdoptionSettle,
}

#[derive(Clone, Copy)]
pub(crate) enum LiveWriteFailure {
    Failed,
    Short,
    TimedOut,
    Full,
}

/// Why one owner-worker drain of the READY owner queue stopped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OwnerDrainStop {
    /// The next owner-queue entry is not allocated yet.
    Empty,
    /// The next entry is allocated but its caller has not made it READY.
    Allocated,
    /// The next entry lies at or after an ordered control or snapshot bound.
    Fence,
    /// The next READY batch exceeds group, reference or frame geometry.
    Limit,
    /// Transport byte credit or owner append occupancy is exhausted.
    Credit,
}

/// Why the owner worker's inline publication attempt fell back to the actor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InlineFallback {
    /// A receipt was already queued. The combined inline pass drains the
    /// inbox instead of falling back, so the current path no longer records
    /// this reason; the variant and its exported counter remain for artifacts
    /// recorded before the change.
    #[allow(dead_code)]
    QueueNonempty,
    /// The actor held the publication lock for its service turn.
    ActorDraining,
    /// Another inline pass held the publication lock.
    LockBusy,
    /// The frame was not at the publication frontier. The combined inline
    /// pass publishes beyond the frontier as the actor's pass does, so the
    /// current path no longer records this reason; kept as above.
    #[allow(dead_code)]
    NotFrontier,
}

impl LiveNvmeCounters {
    pub(crate) fn record_lease_profile(&self, profile: super::super::tcp::LeaseProfile) {
        // Relaxed: owner-local timing evidence publishes no stream state.
        self.lease_reserve_ns
            .fetch_add(profile.reserve_ns, Ordering::Relaxed);
        self.lease_namespace_sync_ns
            .fetch_add(profile.namespace_sync_ns, Ordering::Relaxed);
        self.lease_publish_ns
            .fetch_add(profile.publish_ns, Ordering::Relaxed);
        self.lease_profile_samples.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_adopt_profile(&self, profile: super::super::tcp::AdoptProfile) {
        // Relaxed: owner-local timing evidence publishes no stream state.
        self.adopt_owner_ns
            .fetch_add(profile.adopt_ns, Ordering::Relaxed);
        self.adopt_close_scan_ns
            .fetch_add(profile.close_scan_ns, Ordering::Relaxed);
        self.adopt_close_scan_bytes
            .fetch_add(profile.close_scan_bytes, Ordering::Relaxed);
        self.adopt_profile_samples.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_leased_write_failure(&self, failure: LiveWriteFailure) {
        let counter = match failure {
            LiveWriteFailure::Failed => &self.leased_failed_writes,
            LiveWriteFailure::Short => &self.leased_short_writes,
            LiveWriteFailure::TimedOut => &self.leased_timed_out_writes,
            LiveWriteFailure::Full => &self.leased_full_writes,
        };
        // Relaxed: independent failure evidence, not DMA ownership publication.
        counter.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_lease_exchange(&self) {
        // Relaxed: evidence only, not control-slot synchronization.
        self.lease_exchanges.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_leased_frame(&self, bytes: u64, batches: u64) {
        // Relaxed: these independent evidence counters publish no stream state.
        self.leased_frames.fetch_add(1, Ordering::Relaxed);
        self.leased_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.leased_frame_batches
            .fetch_add(batches, Ordering::Relaxed);
    }
    /// One released leased frame's shape: its exact encoded length, the user
    /// bytes its members carry, its member and batch counts, and, in the block
    /// layout, the fill of its last block. `last_block_fill` is `None` for a
    /// packed frame, which has no block-rounded tail.
    pub(crate) fn record_leased_frame_evidence(
        &self,
        encoded_bytes: u64,
        payload_bytes: u64,
        members: u64,
        batches: u64,
        last_block_fill: Option<u64>,
    ) {
        // Relaxed: these independent evidence counters publish no stream state.
        self.leased_frame_encoded_bytes
            .fetch_add(encoded_bytes, Ordering::Relaxed);
        self.leased_payload_bytes
            .fetch_add(payload_bytes, Ordering::Relaxed);
        self.leased_frame_member_buckets[Self::frame_member_bucket(members)]
            .fetch_add(1, Ordering::Relaxed);
        self.leased_frame_batch_buckets[Self::frame_batch_bucket(batches)]
            .fetch_add(1, Ordering::Relaxed);
        if let Some(fill) = last_block_fill {
            self.leased_frame_last_block_buckets[Self::frame_last_block_bucket(fill)]
                .fetch_add(1, Ordering::Relaxed);
        }
    }
    /// Bucket of `members` in [`FRAME_MEMBER_BUCKETS`]. A frame always carries
    /// at least one member (a batch is never empty), so zero names the first
    /// bucket for a misuse that the constructor already rejects.
    pub(crate) fn frame_member_bucket(members: u64) -> usize {
        match members.max(1) {
            1 => 0,
            2 => 1,
            3..=4 => 2,
            5..=8 => 3,
            9..=16 => 4,
            17..=32 => 5,
            33..=64 => 6,
            65..=128 => 7,
            129..=256 => 8,
            257..=512 => 9,
            _ => 10,
        }
    }
    /// Bucket of `batches` in [`FRAME_BATCH_BUCKETS`].
    pub(crate) fn frame_batch_bucket(batches: u64) -> usize {
        match batches.max(1) {
            1 => 0,
            2 => 1,
            3..=4 => 2,
            5..=8 => 3,
            9..=16 => 4,
            _ => 5,
        }
    }
    /// Bucket of the last-block fill in [`FRAME_LAST_BLOCK_BUCKETS`]: zero is
    /// the exact multiple, otherwise the 512-byte bucket that holds it.
    pub(crate) fn frame_last_block_bucket(fill: u64) -> usize {
        debug_assert!(
            fill < LIVE_BLOCK_SIZE as u64,
            "a last-block fill is below one block: {fill}"
        );
        if fill == 0 {
            0
        } else {
            ((fill - 1) / 512) as usize + 1
        }
    }
    pub(crate) fn record_write_submit_calls(&self, calls: u64) {
        // Relaxed: syscall evidence, not SQE ownership publication.
        self.write_submit_calls.fetch_add(calls, Ordering::Relaxed);
    }
    pub(crate) fn record_read_enters(&self, enters: u64) {
        // Relaxed: syscall evidence, not SQE ownership publication.
        self.read_enters.fetch_add(enters, Ordering::Relaxed);
    }
    pub(crate) fn record_owner_drain(&self, batches: u64, stop: OwnerDrainStop) {
        let counter = match stop {
            OwnerDrainStop::Empty => &self.owner_drain_stop_empty,
            OwnerDrainStop::Allocated => &self.owner_drain_stop_allocated,
            OwnerDrainStop::Fence => &self.owner_drain_stop_fence,
            OwnerDrainStop::Limit => &self.owner_drain_stop_limit,
            OwnerDrainStop::Credit => &self.owner_drain_stop_credit,
        };
        // Relaxed: worker-local evidence; queue order is published by its own atomics.
        self.owner_drains.fetch_add(1, Ordering::Relaxed);
        self.owner_drain_batches
            .fetch_add(batches, Ordering::Relaxed);
        counter.fetch_add(1, Ordering::Relaxed);
    }
    /// One frame submission that left `batches` READY batches unsubmitted.
    pub(crate) fn record_submit_ready_left(&self, batches: u64, frame_full: bool) {
        if batches != 0 {
            let (frames, left) = if frame_full {
                (
                    &self.leased_submit_ready_left_full,
                    &self.leased_submit_ready_left_full_batches,
                )
            } else {
                (
                    &self.leased_submit_ready_left,
                    &self.leased_submit_ready_left_batches,
                )
            };
            // Relaxed: packing evidence only.
            frames.fetch_add(1, Ordering::Relaxed);
            left.fetch_add(batches, Ordering::Relaxed);
        }
    }
    pub(crate) fn record_deferred_submit(&self) {
        // Relaxed: evidence only.
        self.leased_deferred_submits.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_max_leased_in_flight(&self, count: u64) {
        // Relaxed: this peak is evidence, not publication of flight state.
        self.max_leased_in_flight
            .fetch_max(count, Ordering::Relaxed);
    }
    pub(crate) fn record_leased_eventfd_unavailable(&self) {
        // Relaxed: this count does not publish queue ownership.
        self.leased_eventfd_unavailable
            .fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_leased_worker_wait(&self, timed_out: bool) {
        // Relaxed: independent wait evidence, not queue-state publication.
        self.leased_worker_waits.fetch_add(1, Ordering::Relaxed);
        if timed_out {
            self.leased_worker_wait_timeouts
                .fetch_add(1, Ordering::Relaxed);
        }
    }
    pub(crate) fn record_leased_worker_spin_hit(&self) {
        // Relaxed: independent wait evidence, not queue-state publication.
        self.leased_worker_spin_hits.fetch_add(1, Ordering::Relaxed);
    }
    /// The expected-completion gate refused the pre-park spin.
    pub(crate) fn record_leased_worker_spin_skip(&self) {
        // Relaxed: independent wait evidence, not queue-state publication.
        self.leased_worker_spin_skips
            .fetch_add(1, Ordering::Relaxed);
    }
    /// The worker inbox spin found a READY owner-queue entry: it drained
    /// without parking. The opt-in inbox spin path lands with the cell that
    /// uses it; the exported counter stays zero otherwise.
    #[allow(dead_code)] // The counter is exported now, the spin path lands next.
    pub(crate) fn record_leased_inbox_spin_hit(&self) {
        // Relaxed: independent wait evidence, not inbox-state publication.
        self.leased_inbox_spin_hits.fetch_add(1, Ordering::Relaxed);
    }
    /// The worker inbox spin budget expired with nothing ready: it parked.
    #[allow(dead_code)] // The counter is exported now, the spin path lands next.
    pub(crate) fn record_leased_inbox_spin_skip(&self) {
        // Relaxed: independent wait evidence, not inbox-state publication.
        self.leased_inbox_spin_skips.fetch_add(1, Ordering::Relaxed);
    }
    /// The poll slices one parked wait spent. Each slice is one `ppoll` call.
    pub(crate) fn record_leased_worker_wait_polls(&self, polls: u64) {
        // Relaxed: independent wait evidence, not queue-state publication.
        self.leased_worker_wait_polls
            .fetch_add(polls, Ordering::Relaxed);
    }
    pub(crate) fn record_leased_flush(&self, covered_frames: u64, covered_bytes: u64) {
        // Relaxed: evidence counters publish no durability state.
        self.leased_flushes.fetch_add(1, Ordering::Relaxed);
        self.leased_flush_covered_frames
            .fetch_add(covered_frames, Ordering::Relaxed);
        self.leased_flush_bytes
            .fetch_add(covered_bytes, Ordering::Relaxed);
        self.max_leased_flush_covered_frames
            .fetch_max(covered_frames, Ordering::Relaxed);
    }
    pub(crate) fn record_leased_flush_completion(&self, ns: u64) {
        // Relaxed: local observation times do not publish the durable prefix.
        self.leased_flush_ns.fetch_add(ns, Ordering::Relaxed);
        self.leased_flush_samples.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_read_lane_pin_failure(&self) {
        // Relaxed: diagnostic evidence, not lane-state publication.
        self.read_lane_pin_failures.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_lane_poll_unsupported_grant(&self) {
        // Relaxed: capability evidence from one opened block device.
        self.lane_poll_unsupported_grants
            .fetch_add(1, Ordering::Relaxed);
    }
    /// One packed page write: `bytes` is the range submitted to the owner
    /// namespace, a whole number of exported blocks. It is not a device delta.
    pub fn record_leased_page(&self, bytes: u64) {
        // Relaxed: amplification evidence, not a stream ordering barrier.
        self.leased_pages.fetch_add(1, Ordering::Relaxed);
        self.leased_page_bytes.fetch_add(bytes, Ordering::Relaxed);
    }
    /// One packed page write issued while another was in flight: the bytes of
    /// a fresh page and the rewrite of an older one overlapped in time.
    pub fn record_leased_page_overlap(&self) {
        // Relaxed: evidence only, not a stream ordering barrier.
        self.leased_packed_overlapped_writes
            .fetch_add(1, Ordering::Relaxed);
    }
    /// Packed frames whose page flush the accumulation policy deferred, and the
    /// summed append-to-covering-flush delay.
    pub(crate) fn record_leased_packed_page_deferrals(&self, events: u64, ns: u64) {
        // Relaxed: diagnostic evidence, never a stream ordering barrier.
        self.leased_packed_page_deferrals
            .fetch_add(events, Ordering::Relaxed);
        self.leased_packed_page_deferral_ns
            .fetch_add(ns, Ordering::Relaxed);
    }
    /// Packed frames whose flush an in-flight page write blocked, and the
    /// summed append-to-covering-flush delay.
    pub(crate) fn record_leased_packed_page_overlap_waits(&self, events: u64, ns: u64) {
        // Relaxed: diagnostic evidence, never a stream ordering barrier.
        self.leased_packed_page_overlap_waits
            .fetch_add(events, Ordering::Relaxed);
        self.leased_packed_page_overlap_wait_ns
            .fetch_add(ns, Ordering::Relaxed);
    }
    pub fn record_leased_skip(&self) {
        // Relaxed: evidence only, not a stream ordering barrier.
        self.leased_skip_markers.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_extent_lease(&self) {
        // Relaxed: evidence only, not an allocation publication.
        self.extents_leased.fetch_add(1, Ordering::Relaxed);
    }
    /// One write-resume attempt that reached the reconnect (W1).
    pub(crate) fn record_resume_attempt(&self) {
        // Relaxed: evidence only, not a stream ordering barrier.
        self.resume_attempts.fetch_add(1, Ordering::Relaxed);
    }
    /// One resume that rewrote `frames` retained frames.
    pub(crate) fn record_resume_rewrite(&self, frames: u64) {
        // Relaxed: evidence only; the CQEs establish completion.
        self.resume_rewrites.fetch_add(1, Ordering::Relaxed);
        self.resume_frames.fetch_add(frames, Ordering::Relaxed);
    }
    /// One resume refused by a decision check or by its budget.
    pub(crate) fn record_resume_refused(&self) {
        // Relaxed: evidence only, not a failure publication.
        self.resume_refused.fetch_add(1, Ordering::Relaxed);
    }
    /// One resume attempt that failed in `step` (1-based, in resume order;
    /// step 2, the retain reset, is infallible and has no slot).
    pub(crate) fn record_resume_failed_step(&self, step: u8) {
        let counter = match step {
            1 => &self.resume_failed_step_session,
            3 => &self.resume_failed_step_probe,
            4 => &self.resume_failed_step_data,
            5 => &self.resume_failed_step_declare,
            6 => &self.resume_failed_step_reopen,
            7 => &self.resume_failed_step_bound,
            _ => return,
        };
        // Relaxed: evidence only, not a failure publication.
        counter.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_extent_prelease(&self) {
        // Relaxed: grant evidence, not publication of the writer state.
        self.extent_preleases.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn record_extent_switch_wait(&self) {
        // Relaxed: independent stall evidence, not control-slot synchronization.
        self.extent_switch_waits.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_adoption(&self, synchronous: bool) {
        let counter = if synchronous {
            &self.adoption_sync_exchanges
        } else {
            &self.adoption_async_exchanges
        };
        // Relaxed: evidence only, not control-slot synchronization.
        counter.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_adoption_history_full_settle(&self) {
        // Relaxed: success evidence only, not prefix-history publication.
        self.adoption_history_full_settles
            .fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_fua_write(&self) {
        // Relaxed: evidence only; the CQE establishes completion.
        self.fua_writes.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_read(&self, operations: u64, bytes: u64) {
        self.completed_read_ops
            .fetch_add(operations, Ordering::Relaxed);
        self.completed_read_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }
    pub fn record_write(&self, operations: u64, bytes: u64) {
        self.completed_write_ops
            .fetch_add(operations, Ordering::Relaxed);
        self.completed_write_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }
    /// Terminal CQE evidence, independent of the coordinator's earlier timeout.
    pub(crate) fn record_terminal_write_outcomes(&self, failed: u64, short: u64, short_bytes: u64) {
        // Relaxed: terminal event counts are evidence, not CQE publication.
        self.failed_write_ops.fetch_add(failed, Ordering::Relaxed);
        // Relaxed: terminal event counts are evidence, not CQE publication.
        self.short_write_ops.fetch_add(short, Ordering::Relaxed);
        // Relaxed: byte counts are evidence, not DMA ownership transfer.
        self.short_write_bytes
            .fetch_add(short_bytes, Ordering::Relaxed);
    }
    pub fn record_recovery_read(&self, operations: u64, bytes: u64) {
        self.recovery_read_ops
            .fetch_add(operations, Ordering::Relaxed);
        self.recovery_read_bytes.fetch_add(bytes, Ordering::Relaxed);
    }
    pub fn record_metadata_request(&self) {
        self.metadata_requests.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_namespace_connect(&self) {
        self.namespace_connects.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_unknown_write(&self) {
        self.unknown_writes.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }
    /// One flight submission: requests and member operations in flight right
    /// after it. Sum and sample count give the mean; the peaks are gauges.
    pub fn record_lane_inflight(&self, requests: u64, operations: u64) {
        self.lane_inflight_samples.fetch_add(1, Ordering::Relaxed);
        self.lane_inflight_request_sum
            .fetch_add(requests, Ordering::Relaxed);
        self.lane_inflight_op_sum
            .fetch_add(operations, Ordering::Relaxed);
        self.lane_inflight_request_max
            .fetch_max(requests, Ordering::Relaxed);
        self.lane_inflight_op_max
            .fetch_max(operations, Ordering::Relaxed);
    }
    pub fn record_grant_hit(&self) {
        self.grant_hits.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_grant_miss(&self) {
        self.grant_misses.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_grant_eviction(&self) {
        self.grant_evictions.fetch_add(1, Ordering::Relaxed);
    }
    /// One read that a verified controller loss could not fail: it is re-issued
    /// on a reconnected controller. Not `read_retries`, which is the
    /// submission-time `TimedOut` retry.
    pub fn record_read_controller_resume(&self) {
        self.read_controller_resumes.fetch_add(1, Ordering::Relaxed);
    }
    pub fn record_copy_bytes_avoided(&self, bytes: u64) {
        self.copy_bytes_avoided.fetch_add(bytes, Ordering::Relaxed);
    }
    pub fn record_read_eio(&self, retries: u64, exhausted: u64) {
        // Relaxed: event counts are evidence, not publication.
        self.read_eio_retries.fetch_add(retries, Ordering::Relaxed);
        self.read_eio_exhausted
            .fetch_add(exhausted, Ordering::Relaxed);
    }
    pub fn record_write_eio(&self, retries: u64, exhausted: u64) {
        // Relaxed: event counts are evidence, not publication.
        self.write_eio_retries.fetch_add(retries, Ordering::Relaxed);
        self.write_eio_exhausted
            .fetch_add(exhausted, Ordering::Relaxed);
    }
    pub fn record_timing(&self, stage: LiveTimingStage, nanoseconds: u64, samples: u64) {
        let (sum, count) = match stage {
            LiveTimingStage::LeasedWrite => (&self.leased_write_ns, &self.leased_write_samples),
            LiveTimingStage::LeasedPutAdmission => (
                &self.leased_put_admission_ns,
                &self.leased_put_admission_samples,
            ),
            LiveTimingStage::LeasedPutEncode => {
                (&self.leased_put_encode_ns, &self.leased_put_encode_samples)
            }
            LiveTimingStage::LeasedPutSubmit => {
                (&self.leased_put_submit_ns, &self.leased_put_submit_samples)
            }
            LiveTimingStage::LeasedPutCompletion => (
                &self.leased_put_completion_ns,
                &self.leased_put_completion_samples,
            ),
            LiveTimingStage::LeasedPutAck => {
                (&self.leased_put_ack_ns, &self.leased_put_ack_samples)
            }
            LiveTimingStage::LeasedPutReadableOwn => (
                &self.leased_put_readable_own_ns,
                &self.leased_put_readable_own_samples,
            ),
            LiveTimingStage::LeasedPutReadablePrefix => (
                &self.leased_put_readable_prefix_ns,
                &self.leased_put_readable_prefix_samples,
            ),
            LiveTimingStage::ExtentSwitch => (&self.extent_switch_ns, &self.extent_switch_samples),
            LiveTimingStage::AdoptionAsync => {
                (&self.adoption_async_ns, &self.adoption_async_samples)
            }
            LiveTimingStage::AdoptionSettle => {
                (&self.adoption_settle_ns, &self.adoption_settle_samples)
            }
            LiveTimingStage::Queue => (&self.queue_ns, &self.queue_samples),
            LiveTimingStage::Submit => (&self.submit_ns, &self.submit_samples),
            LiveTimingStage::Completion => (&self.cq_ns, &self.cq_samples),
            LiveTimingStage::Control => (&self.control_ns, &self.control_samples),
            LiveTimingStage::Validation => (&self.validation_ns, &self.validation_samples),
            LiveTimingStage::Publication => (&self.publication_ns, &self.publication_samples),
            LiveTimingStage::NamespaceSetup => {
                (&self.namespace_setup_ns, &self.namespace_setup_samples)
            }
            LiveTimingStage::GrantResolve => (&self.grant_resolve_ns, &self.grant_resolve_samples),
            LiveTimingStage::ReadIo => (&self.read_io_ns, &self.read_io_samples),
            LiveTimingStage::ReadIoInline => {
                (&self.read_io_inline_ns, &self.read_io_inline_samples)
            }
            LiveTimingStage::Delivery => (&self.delivery_ns, &self.delivery_samples),
            LiveTimingStage::ControllerConnect => (
                &self.controller_connect_ns,
                &self.controller_connect_samples,
            ),
            LiveTimingStage::ControllerDisconnect => (
                &self.controller_disconnect_ns,
                &self.controller_disconnect_samples,
            ),
        };
        sum.fetch_add(nanoseconds, Ordering::Relaxed);
        count.fetch_add(samples, Ordering::Relaxed);
    }

    /// Consume one sampled put; `false` once the put budget is spent. The
    /// caller holds the decision for the whole put, and it travels with the
    /// put's batch to the frame that submits it.
    pub(crate) fn select_write_stage(&self) -> bool {
        self.write_stages.take()
    }

    /// One publication pass: its wall time and one pass counted.
    pub(crate) fn record_actor_busy(&self, busy_ns: u64) {
        // Relaxed: evidence only, nothing orders against it.
        self.actor_busy_ns.fetch_add(busy_ns, Ordering::Relaxed);
        self.actor_busy_samples.fetch_add(1, Ordering::Relaxed);
        self.actor_passes.fetch_add(1, Ordering::Relaxed);
    }

    /// One receipt message's hand-off to watermark interval.
    pub(crate) fn record_publication_lag(&self, lag_ns: u64) {
        // Relaxed: evidence only.
        self.publication_lag_ns.fetch_add(lag_ns, Ordering::Relaxed);
        self.publication_lag_samples.fetch_add(1, Ordering::Relaxed);
    }

    /// One parallel-publication bounded claim the CAS lost: another
    /// publisher already claimed or resolved the generation.
    pub(crate) fn record_claim_contention(&self) {
        // Relaxed: evidence only, nothing orders against it.
        self.parallel_claim_contentions
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One publication's `publish_one` wall time: the harvester's
    /// `publish_sequence` call or the tracker pass publishing one sequence.
    /// A frame may publish several sequences, so samples are per sequence.
    pub(crate) fn record_publish_one(&self, elapsed_ns: u64) {
        // Relaxed: evidence only.
        self.parallel_publish_one_ns
            .fetch_add(elapsed_ns, Ordering::Relaxed);
        self.parallel_publish_one_samples
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One tracker pass's lag: the sequencer window above the cursor.
    pub(crate) fn record_tracker_lag(&self, lag: u64) {
        // Relaxed: evidence only.
        self.parallel_tracker_lag.fetch_add(lag, Ordering::Relaxed);
        self.parallel_tracker_lag_samples
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One dependent-mailbox depth: the per-slot dependent list a gate
    /// registration grew (gauge peak; a delta is the largest depth in the
    /// window, not a sum).
    pub(crate) fn record_dependent_mailbox(&self, depth: u64) {
        // Relaxed: a gauge peak, not an event sum.
        self.max_parallel_dependents
            .fetch_max(depth, Ordering::Relaxed);
    }

    /// The per-owner receipt backlog at a hand-off: a gauge peak.
    pub(crate) fn record_publication_queue_depth(&self, depth: u64) {
        // Relaxed: a gauge peak, not an event sum.
        self.max_publication_queue_depth
            .fetch_max(depth, Ordering::Relaxed);
    }

    /// One caller wait on the published floor: its duration, and whether it
    /// parked instead of finding the watermark already covering it.
    pub(crate) fn record_floor_wait(&self, waited_ns: u64, parked: u64) {
        // Relaxed: evidence only, not a publication barrier.
        self.floor_wait_ns.fetch_add(waited_ns, Ordering::Relaxed);
        self.floor_wait_samples.fetch_add(1, Ordering::Relaxed);
        self.floor_wait_parks.fetch_add(parked, Ordering::Relaxed);
    }
    /// The caller ack spin found the slot outcome installed: no park. The
    /// opt-in ack spin path lands with the cell that uses it; the exported
    /// counter stays zero otherwise.
    #[allow(dead_code)] // The counter is exported now, the spin path lands next.
    pub(crate) fn record_leased_ack_spin_hit(&self) {
        // Relaxed: independent wait evidence, not slot-state publication.
        self.leased_ack_spin_hits.fetch_add(1, Ordering::Relaxed);
    }
    /// The caller ack spin budget expired: it parked on the slot.
    #[allow(dead_code)] // The counter is exported now, the spin path lands next.
    pub(crate) fn record_leased_ack_spin_skip(&self) {
        // Relaxed: independent wait evidence, not slot-state publication.
        self.leased_ack_spin_skips.fetch_add(1, Ordering::Relaxed);
    }

    /// One control message the actor took during its pre-park spin.
    pub(crate) fn record_actor_spin_hit(&self) {
        // Relaxed: evidence only.
        self.actor_spin_hits.fetch_add(1, Ordering::Relaxed);
    }

    /// One pre-park spin that found nothing and fell back to the blocking
    /// control receive.
    pub(crate) fn record_actor_park(&self) {
        // Relaxed: evidence only.
        self.actor_parks.fetch_add(1, Ordering::Relaxed);
    }

    /// One frame published by the inline fast path instead of the actor.
    pub(crate) fn record_inline_install(&self) {
        // Relaxed: evidence only.
        self.inline_installs.fetch_add(1, Ordering::Relaxed);
    }

    /// Receipt messages an inline pass drained from the inboxes in addition
    /// to its own frame message.
    pub(crate) fn record_inline_drained(&self, messages: u64) {
        // Relaxed: evidence only, not a publication barrier.
        self.inline_drained_messages
            .fetch_add(messages, Ordering::Relaxed);
    }

    /// One flat-combining retry that took the publication lock and ran the
    /// combined drain.
    pub(crate) fn record_combine_hit(&self) {
        // Relaxed: evidence only.
        self.publication_combine_hits
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One flat-combining retry that found the publication lock held at its
    /// budget and left the burst to the actor.
    pub(crate) fn record_combine_give_up(&self) {
        // Relaxed: evidence only.
        self.publication_combine_gives_up
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One inline publication attempt refused, by the check that refused it.
    pub(crate) fn record_inline_fallback(&self, reason: InlineFallback) {
        let counter = match reason {
            InlineFallback::QueueNonempty => &self.inline_fallback_queue_nonempty,
            InlineFallback::ActorDraining => &self.inline_fallback_actor_draining,
            InlineFallback::LockBusy => &self.inline_fallback_lock_busy,
            InlineFallback::NotFrontier => &self.inline_fallback_not_frontier,
        };
        // Relaxed: evidence only.
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Test observation: frames the inline fast path published.
    #[cfg(test)]
    pub(crate) fn inline_install_count(&self) -> u64 {
        // Relaxed: the counter is evidence, not a barrier.
        self.inline_installs.load(Ordering::Relaxed)
    }

    /// Test observation: receipt messages the inline fast path drained.
    #[cfg(test)]
    pub(crate) fn inline_drained_count(&self) -> u64 {
        // Relaxed: the counter is evidence, not a barrier.
        self.inline_drained_messages.load(Ordering::Relaxed)
    }

    /// Test observation: flat-combining retries that published the burst.
    #[cfg(test)]
    pub(crate) fn combine_hit_count(&self) -> u64 {
        // Relaxed: the counter is evidence, not a barrier.
        self.publication_combine_hits.load(Ordering::Relaxed)
    }

    /// Test observation: flat-combining retries that gave up at their budget.
    #[cfg(test)]
    pub(crate) fn combine_give_up_count(&self) -> u64 {
        // Relaxed: the counter is evidence, not a barrier.
        self.publication_combine_gives_up.load(Ordering::Relaxed)
    }

    /// One sealed leased frame: its member count (the mutation values it
    /// carries, the packing evidence) and the flights in flight after the
    /// submission (the window occupancy `p`). Exactly one call per sealed frame:
    /// `leased_seal_samples` counts frames, not submissions.
    pub(crate) fn record_leased_frame_shape(&self, members: u64, flights: u64) {
        // Relaxed: independent evidence counters, no payload ordering.
        self.leased_seal_members
            .fetch_add(members, Ordering::Relaxed);
        self.leased_seal_samples.fetch_add(1, Ordering::Relaxed);
        self.max_leased_seal_members
            .fetch_max(members, Ordering::Relaxed);
        self.leased_slots_in_flight
            .fetch_add(flights, Ordering::Relaxed);
        self.leased_slots_in_flight_samples
            .fetch_add(1, Ordering::Relaxed);
        self.max_leased_slots_in_flight
            .fetch_max(flights, Ordering::Relaxed);
    }

    /// One frame's member copies: how many a lane took and how many the
    /// ordering thread filled inline. The ratio is the copy-lane hit rate.
    pub(crate) fn record_leased_copy_jobs(&self, lane_jobs: u64, inline_jobs: u64) {
        // Relaxed: worker-local evidence, no payload ordering.
        self.leased_copy_lane_jobs
            .fetch_add(lane_jobs, Ordering::Relaxed);
        self.leased_copy_inline
            .fetch_add(inline_jobs, Ordering::Relaxed);
    }

    /// One asynchronous adoption request that waited for the exclusive control
    /// slot before submission.
    pub(crate) fn record_adoption_queue_wait(&self, waited_ns: u64) {
        // Relaxed: evidence only, not control-slot synchronization.
        self.adoption_queue_wait_ns
            .fetch_add(waited_ns, Ordering::Relaxed);
        self.adoption_queue_wait_samples
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One adoption intent whose first submission was refused.
    pub(crate) fn record_adoption_queue_deferral(&self) {
        // Relaxed: evidence only, not control-slot synchronization.
        self.adoption_queue_deferrals
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One submitted asynchronous adoption request and the frames its `through`
    /// frontier covers. The ratio proves the request coalesces a bounded prefix
    /// instead of one request per frame.
    pub(crate) fn record_adoption_frontier(&self, frames: usize) {
        // Relaxed: evidence only, not control-slot synchronization.
        self.adoption_frontier_frames
            .fetch_add(frames as u64, Ordering::Relaxed);
        self.adoption_frontier_samples
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One checkpoint or lifecycle control request that waited for a pending
    /// asynchronous adoption. The wait starts after the in-flight frame drain
    /// and covers the closing-extent wait and the adoption round only.
    pub(crate) fn record_control_adoption_wait(&self, waited_ns: u64) {
        // Relaxed: evidence only, not control-slot synchronization.
        self.control_adoption_waits.fetch_add(1, Ordering::Relaxed);
        self.control_adoption_wait_ns
            .fetch_add(waited_ns, Ordering::Relaxed);
    }

    /// Test observation: live resolutions that re-resolved or parked on the
    /// insert gate. Relaxed; nothing orders against it.
    #[cfg(test)]
    pub(crate) fn native_fence_reresolve_count(&self) -> u64 {
        self.native_fence_reresolves.load(Ordering::Relaxed)
    }

    /// Test observation: acknowledgements that skipped the floor wait.
    #[cfg(test)]
    pub(crate) fn native_ack_wait_avoided_count(&self) -> u64 {
        self.native_ack_waits_avoided.load(Ordering::Relaxed)
    }

    /// Test observation: one batch's member loop duration, and the samples.
    #[cfg(test)]
    pub(crate) fn native_insert_hold_ns(&self) -> u64 {
        self.native_insert_hold_ns.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn native_insert_hold_samples(&self) -> u64 {
        self.native_insert_hold_samples.load(Ordering::Relaxed)
    }

    /// Test observation: live reads that decided to park on the insert gate
    /// (recorded when the gate's fast path failed, before the blocking read).
    #[cfg(test)]
    pub(crate) fn native_insert_park_samples(&self) -> u64 {
        self.native_insert_park_samples.load(Ordering::Relaxed)
    }

    /// One live resolution that re-resolved or parked on the insert gate
    /// because a native-visibility batch insert overlapped it.
    pub(crate) fn record_native_fence_reresolve(&self) {
        // Relaxed: evidence only, not a visibility barrier.
        self.native_fence_reresolves.fetch_add(1, Ordering::Relaxed);
    }

    /// One native-visibility batch's member loop: its duration and a sample.
    pub(crate) fn record_native_insert_hold(&self, held_ns: u64) {
        // Relaxed: per-batch evidence, no ordering against publication.
        self.native_insert_hold_ns
            .fetch_add(held_ns, Ordering::Relaxed);
        self.native_insert_hold_samples
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One live read that is about to block on the insert gate. Recorded
    /// before the blocking read so the count observes the park even while it
    /// waits; the duration follows in [`Self::record_native_insert_park_wait`].
    pub(crate) fn record_native_insert_park_start(&self) {
        // Relaxed: evidence only, not a visibility barrier.
        self.native_insert_park_samples
            .fetch_add(1, Ordering::Relaxed);
    }

    /// The wait of the park recorded by [`Self::record_native_insert_park_start`].
    pub(crate) fn record_native_insert_park_wait(&self, waited_ns: u64) {
        // Relaxed: evidence only, not a visibility barrier.
        self.native_insert_park_ns
            .fetch_add(waited_ns, Ordering::Relaxed);
    }

    /// One acknowledged write whose acknowledgement needed no published-floor
    /// wait because `native` visibility installs the outcome after its insert.
    pub(crate) fn record_native_ack_wait_avoided(&self) {
        // Relaxed: evidence only, not a visibility barrier.
        self.native_ack_waits_avoided
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One acknowledged write that waited for the published prefix to cover it.
    pub(crate) fn record_wait_readable(&self, waited_ns: u64) {
        // Relaxed: evidence only, not a publication barrier.
        self.wait_readable_ns
            .fetch_add(waited_ns, Ordering::Relaxed);
        self.wait_readable_samples.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct Registry {
    producers: Vec<Arc<LiveNvmeCounters>>,
    routes: Vec<LiveRouteEvidence>,
    fences: Vec<LiveFenceEvidence>,
    route_evidence_dropped: u64,
    fence_evidence_dropped: u64,
}

/// Retains closed-client counters for this database lifetime, so reconnect or
/// cache eviction cannot erase already observed phase activity.
#[derive(Default)]
pub struct LiveNvmeMetrics {
    registry: Mutex<Registry>,
    /// One leased put stage budget for every producer, current and future.
    write_stages: Arc<WriteStageGate>,
}

impl LiveNvmeMetrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Arm the leased put stage sample budget for every producer of this
    /// database. The coordinator samples a put on its own counters and the
    /// owner worker times the same put's stages on its client's counters, so
    /// the budget must be shared, not per producer.
    pub(crate) fn arm_write_stages(&self, limit: u64) {
        self.write_stages.arm(limit);
    }

    pub fn register(&self) -> std::io::Result<Arc<LiveNvmeCounters>> {
        let mut registry = self.registry.lock();
        if registry.producers.len() == MAX_PRODUCERS {
            return Err(std::io::Error::other(
                "live NVMe metrics producer capacity exhausted",
            ));
        }
        let counters = Arc::new(LiveNvmeCounters {
            write_stages: Arc::clone(&self.write_stages),
            ..LiveNvmeCounters::default()
        });
        registry.producers.push(Arc::clone(&counters));
        Ok(counters)
    }

    pub fn record_route(&self, route: LiveRouteEvidence) {
        let mut registry = self.registry.lock();
        if registry.routes.contains(&route) {
            return;
        }
        if registry.routes.len() == MAX_ROUTES {
            registry.route_evidence_dropped = registry.route_evidence_dropped.saturating_add(1);
        } else {
            registry.routes.push(route);
        }
    }

    pub fn record_fence(&self, evidence: LiveFenceEvidence) {
        let mut registry = self.registry.lock();
        if registry.fences.len() == MAX_FENCES {
            registry.fence_evidence_dropped = registry.fence_evidence_dropped.saturating_add(1);
        } else {
            registry.fences.push(evidence);
        }
    }

    pub fn snapshot(&self) -> LiveNvmeStats {
        let registry = self.registry.lock();
        let mut counts = LiveNvmeCounts::default();
        for producer in &registry.producers {
            counts.add(producer.snapshot());
        }
        LiveNvmeStats {
            counts,
            locks: crate::lock_metrics::snapshot(),
            routes: registry.routes.clone(),
            fences: registry.fences.clone(),
            route_evidence_dropped: registry.route_evidence_dropped,
            fence_evidence_dropped: registry.fence_evidence_dropped,
        }
    }

    /// Sum of blocking controller connect time across all producers.
    pub fn controller_connect_ns(&self) -> u64 {
        let registry = self.registry.lock();
        registry
            .producers
            .iter()
            .map(|producer| producer.snapshot().controller_connect_ns)
            .fold(0u64, u64::saturating_add)
    }
}

#[cfg(test)]
mod tests;
