//! Pull-only aggregate live NVMe metrics. Namespace identities are evidence,
//! never metric labels. CQ time includes the kernel, fabric, target and storage.
use super::live_metrics::{
    FRAME_BATCH_BUCKETS, FRAME_LAST_BLOCK_BUCKETS, FRAME_MEMBER_BUCKETS, LiveNvmeMetrics,
    LiveNvmeStats,
};
use crate::lock_metrics;
use prometheus::core::{Collector, Desc};
use prometheus::proto::{Counter, Gauge, Metric, MetricFamily, MetricType};
use std::collections::HashMap;
use std::sync::Arc;

#[cfg(test)]
mod tests;

/// Prometheus names of `LiveNvmeCounts::leased_frame_member_buckets`, in
/// bucket order: 1, 2, 3-4, 5-8, 9-16, 17-32, 33-64, 65-128, 129-256,
/// 257-512, >512 members per released frame.
const FRAME_MEMBER_BUCKET_METRICS: [&str; FRAME_MEMBER_BUCKETS] = [
    "leased_frame_members_1_total",
    "leased_frame_members_2_total",
    "leased_frame_members_3_4_total",
    "leased_frame_members_5_8_total",
    "leased_frame_members_9_16_total",
    "leased_frame_members_17_32_total",
    "leased_frame_members_33_64_total",
    "leased_frame_members_65_128_total",
    "leased_frame_members_129_256_total",
    "leased_frame_members_257_512_total",
    "leased_frame_members_gt_512_total",
];
/// Prometheus names of `LiveNvmeCounts::leased_frame_batch_buckets`, in bucket
/// order: 1, 2, 3-4, 5-8, 9-16, >16 batches per released frame.
const FRAME_BATCH_BUCKET_METRICS: [&str; FRAME_BATCH_BUCKETS] = [
    "leased_frame_batches_1_total",
    "leased_frame_batches_2_total",
    "leased_frame_batches_3_4_total",
    "leased_frame_batches_5_8_total",
    "leased_frame_batches_9_16_total",
    "leased_frame_batches_gt_16_total",
];
/// Prometheus names of `LiveNvmeCounts::leased_frame_last_block_buckets`, in
/// bucket order: the exact multiple, then 1..=512, ..., 3585..=4095 bytes.
const FRAME_LAST_BLOCK_BUCKET_METRICS: [&str; FRAME_LAST_BLOCK_BUCKETS] = [
    "leased_frame_last_block_exact_total",
    "leased_frame_last_block_1_512_total",
    "leased_frame_last_block_513_1024_total",
    "leased_frame_last_block_1025_1536_total",
    "leased_frame_last_block_1537_2048_total",
    "leased_frame_last_block_2049_2560_total",
    "leased_frame_last_block_2561_3072_total",
    "leased_frame_last_block_3073_3584_total",
    "leased_frame_last_block_3585_4095_total",
];

fn fields(s: &LiveNvmeStats) -> Vec<(&'static str, u64, bool, &'static str)> {
    let c = s.counts;
    let mut values = vec![
        (
            "lease_exchanges_total",
            c.lease_exchanges,
            false,
            "Initial extent lease control exchanges",
        ),
        (
            "leased_frames_total",
            c.leased_frames,
            false,
            "Completed leased frames",
        ),
        (
            "leased_worker_waits_total",
            c.leased_worker_waits,
            false,
            "Waits on the acknowledgement path: at least one leased frame in flight",
        ),
        (
            "leased_worker_spin_hits_total",
            c.leased_worker_spin_hits,
            false,
            "Acknowledgement waits that found a completion already posted and did not park",
        ),
        (
            "leased_worker_spin_skips_total",
            c.leased_worker_spin_skips,
            false,
            "Acknowledgement waits whose pre-park spin the expected-completion gate turned off",
        ),
        (
            "leased_inbox_spin_hits_total",
            c.leased_inbox_spin_hits,
            false,
            "Worker inbox spins that found a READY owner-queue entry and did not park",
        ),
        (
            "leased_inbox_spin_skips_total",
            c.leased_inbox_spin_skips,
            false,
            "Worker inbox spins whose budget expired with nothing ready, so the worker parked",
        ),
        (
            "leased_worker_wait_timeouts_total",
            c.leased_worker_wait_timeouts,
            false,
            "Timed-out waits on the acknowledgement path: at least one leased frame in flight",
        ),
        (
            "leased_worker_wait_polls_total",
            c.leased_worker_wait_polls,
            false,
            "ppoll slices spent by parked acknowledgement waits, one syscall each, at most 20 per wait",
        ),
        (
            "leased_flushes_total",
            c.leased_flushes,
            false,
            "Submitted namespace flushes",
        ),
        (
            "leased_flush_seconds_total",
            c.leased_flush_ns,
            false,
            "Flush submission to local CQE harvest, including worker wake delay",
        ),
        (
            "leased_flush_samples_total",
            c.leased_flush_samples,
            false,
            "Successful namespace flush observations",
        ),
        (
            "leased_flush_covered_frames_total",
            c.leased_flush_covered_frames,
            false,
            "Non-FUA frames captured by submitted namespace flushes",
        ),
        (
            "leased_flush_bytes_total",
            c.leased_flush_bytes,
            false,
            "Leased frame bytes made durable by submitted namespace flushes",
        ),
        (
            "leased_flush_covered_frames_max",
            c.max_leased_flush_covered_frames,
            true,
            "Most non-FUA frames one submitted namespace flush captured",
        ),
        (
            "read_lane_pin_failures_total",
            c.read_lane_pin_failures,
            false,
            "Read lane affinity failures",
        ),
        (
            "leased_bytes_total",
            c.leased_bytes,
            false,
            "Completed leased frame bytes",
        ),
        (
            "leased_frame_encoded_bytes_total",
            c.leased_frame_encoded_bytes,
            false,
            "Exact encoded length of released leased frames before block rounding",
        ),
        (
            "leased_payload_bytes_total",
            c.leased_payload_bytes,
            false,
            "User key and value bytes carried by released leased frames",
        ),
        (
            "leased_page_bytes_total",
            c.leased_page_bytes,
            false,
            "Bytes submitted in packed page writes to the owner namespace (write amplification numerator)",
        ),
        (
            "leased_pages_total",
            c.leased_pages,
            false,
            "Whole-page writes issued by packed mode",
        ),
        (
            "leased_packed_overlapped_writes_total",
            c.leased_packed_overlapped_writes,
            false,
            "Packed page writes issued while another page write of the extent was in flight",
        ),
        (
            "leased_packed_page_deferrals_total",
            c.leased_packed_page_deferrals,
            false,
            "Packed frames whose page flush was deferred by the accumulation policy",
        ),
        (
            "leased_packed_page_deferral_seconds_total",
            c.leased_packed_page_deferral_ns,
            false,
            "Time from packed frames deferred by accumulation to the covering page write submission",
        ),
        (
            "leased_packed_page_overlap_waits_total",
            c.leased_packed_page_overlap_waits,
            false,
            "Packed frames whose flush was blocked by an in-flight page write of the extent",
        ),
        (
            "leased_packed_page_overlap_wait_seconds_total",
            c.leased_packed_page_overlap_wait_ns,
            false,
            "Time from packed frames blocked by an in-flight page write to the covering page write submission",
        ),
        (
            "leased_skip_markers_total",
            c.leased_skip_markers,
            false,
            "Completed leased skip marker blocks",
        ),
        (
            "extents_leased_total",
            c.extents_leased,
            false,
            "Leased WAL extents",
        ),
        (
            "extent_preleases_total",
            c.extent_preleases,
            false,
            "Preleased WAL extents",
        ),
        (
            "extent_switch_waits_total",
            c.extent_switch_waits,
            false,
            "Extent switches waiting for lease-ahead",
        ),
        (
            "lease_profile_samples_total",
            c.lease_profile_samples,
            false,
            "Validated owner lease profiles",
        ),
        (
            "adopt_profile_samples_total",
            c.adopt_profile_samples,
            false,
            "Validated owner adoption profiles",
        ),
        (
            "adopt_close_scan_bytes_total",
            c.adopt_close_scan_bytes,
            false,
            "Owner close suffix bytes scanned",
        ),
        (
            "adoption_async_exchanges_total",
            c.adoption_async_exchanges,
            false,
            "Submitted asynchronous adoptions",
        ),
        (
            "adoption_sync_exchanges_total",
            c.adoption_sync_exchanges,
            false,
            "Synchronous adoption exchanges",
        ),
        (
            "adoption_history_full_settles_total",
            c.adoption_history_full_settles,
            false,
            "Successful settles forced by full leased prefix history",
        ),
        (
            "adoption_queue_wait_seconds_total",
            c.adoption_queue_wait_ns,
            false,
            "Adoption request queue seconds: first refused submission to the submitted request",
        ),
        (
            "adoption_queue_wait_samples_total",
            c.adoption_queue_wait_samples,
            false,
            "Asynchronous adoption requests that waited for the control slot",
        ),
        (
            "adoption_queue_deferrals_total",
            c.adoption_queue_deferrals,
            false,
            "Adoption intents that found the control slot busy",
        ),
        (
            "adoption_frontier_frames_total",
            c.adoption_frontier_frames,
            false,
            "Frames covered by submitted asynchronous adoption frontiers",
        ),
        (
            "adoption_frontier_samples_total",
            c.adoption_frontier_samples,
            false,
            "Submitted asynchronous adoption requests carrying a frame count",
        ),
        (
            "control_adoption_waits_total",
            c.control_adoption_waits,
            false,
            "Checkpoint or lifecycle control requests that waited for a pending adoption",
        ),
        (
            "control_adoption_wait_seconds_total",
            c.control_adoption_wait_ns,
            false,
            "Control request seconds waiting for a pending adoption: closing-extent wait plus adoption round",
        ),
        (
            "wait_readable_seconds_total",
            c.wait_readable_ns,
            false,
            "Acknowledged write to readable published prefix seconds",
        ),
        (
            "wait_readable_samples_total",
            c.wait_readable_samples,
            false,
            "Acknowledged writes that waited for the published prefix",
        ),
        (
            "native_fence_reresolves_total",
            c.native_fence_reresolves,
            false,
            "Live resolutions that re-resolved or parked because a native-visibility batch insert overlapped them",
        ),
        (
            "native_insert_hold_seconds_total",
            c.native_insert_hold_ns,
            false,
            "Native-visibility batch member-loop seconds, the hold a live reader waits for",
        ),
        (
            "native_insert_hold_samples_total",
            c.native_insert_hold_samples,
            false,
            "Native-visibility batches whose member-loop hold was timed",
        ),
        (
            "native_insert_park_seconds_total",
            c.native_insert_park_ns,
            false,
            "Native-visibility live reads' seconds parked on the insert gate",
        ),
        (
            "native_insert_park_samples_total",
            c.native_insert_park_samples,
            false,
            "Native-visibility live reads that parked on the insert gate",
        ),
        (
            "native_ack_waits_avoided_total",
            c.native_ack_waits_avoided,
            false,
            "Acknowledged writes that skipped the published-floor wait in native visibility",
        ),
        (
            "publication_lag_seconds_total",
            c.publication_lag_ns,
            false,
            "Receipt hand-off to watermark seconds, summed over published receipt messages",
        ),
        (
            "publication_lag_samples_total",
            c.publication_lag_samples,
            false,
            "Receipt messages whose hand-off to watermark interval was measured",
        ),
        (
            "actor_busy_seconds_total",
            c.actor_busy_ns,
            false,
            "Publication actor busy seconds over its passes",
        ),
        (
            "actor_busy_samples_total",
            c.actor_busy_samples,
            false,
            "Publication passes the actor timed",
        ),
        (
            "actor_passes_total",
            c.actor_passes,
            false,
            "Publication passes the actor ran",
        ),
        (
            "actor_spin_hits_total",
            c.actor_spin_hits,
            false,
            "Control messages the publication actor took during its pre-park spin",
        ),
        (
            "actor_parks_total",
            c.actor_parks,
            false,
            "Pre-park spins that found nothing and fell back to the blocking control receive",
        ),
        (
            "inline_installs_total",
            c.inline_installs,
            false,
            "Frames published inline by the owner worker without a receipt message",
        ),
        (
            "inline_fallback_queue_nonempty_total",
            c.inline_fallback_queue_nonempty,
            false,
            "Inline publication attempts refused because a receipt was queued",
        ),
        (
            "inline_fallback_actor_draining_total",
            c.inline_fallback_actor_draining,
            false,
            "Inline publication attempts refused because the actor held the publication lock for its turn",
        ),
        (
            "inline_fallback_lock_busy_total",
            c.inline_fallback_lock_busy,
            false,
            "Inline publication attempts refused because another inline pass held the publication lock",
        ),
        (
            "inline_fallback_not_frontier_total",
            c.inline_fallback_not_frontier,
            false,
            "Inline publication attempts refused because the frame was not at the publication frontier",
        ),
        (
            "publication_combine_hits_total",
            c.publication_combine_hits,
            false,
            "Flat-combining retries that took the publication lock and ran the combined drain",
        ),
        (
            "publication_combine_gives_up_total",
            c.publication_combine_gives_up,
            false,
            "Flat-combining retries that found the publication lock held at their budget and left the burst to the actor",
        ),
        (
            "publication_queue_depth_max",
            c.max_publication_queue_depth,
            true,
            "Deepest per-owner receipt inbox backlog observed at a hand-off",
        ),
        (
            "floor_wait_seconds_total",
            c.floor_wait_ns,
            false,
            "Caller seconds waiting on the published floor",
        ),
        (
            "floor_wait_samples_total",
            c.floor_wait_samples,
            false,
            "Caller waits on the published floor",
        ),
        (
            "floor_wait_parks_total",
            c.floor_wait_parks,
            false,
            "Floor waits that parked on a shard instead of finding the watermark covering them",
        ),
        (
            "leased_ack_spin_hits_total",
            c.leased_ack_spin_hits,
            false,
            "Caller ack spins that found the slot outcome installed and did not park",
        ),
        (
            "leased_ack_spin_skips_total",
            c.leased_ack_spin_skips,
            false,
            "Caller ack spins whose budget expired, so the caller parked on the slot",
        ),
        (
            "leased_seal_members_total",
            c.leased_seal_members,
            false,
            "Member values carried by sealed leased frames",
        ),
        (
            "leased_seal_samples_total",
            c.leased_seal_samples,
            false,
            "Sealed leased frames whose member count was recorded",
        ),
        (
            "leased_seal_members_max",
            c.max_leased_seal_members,
            true,
            "Widest sealed leased frame by member count",
        ),
        (
            "leased_slots_in_flight_total",
            c.leased_slots_in_flight,
            false,
            "Leased frames in flight summed over submissions",
        ),
        (
            "leased_slots_in_flight_samples_total",
            c.leased_slots_in_flight_samples,
            false,
            "Submissions whose in-flight count was recorded",
        ),
        (
            "leased_slots_in_flight_max",
            c.max_leased_slots_in_flight,
            true,
            "Deepest leased window occupancy after a submission",
        ),
        (
            "leased_copy_lane_jobs_total",
            c.leased_copy_lane_jobs,
            false,
            "Member copies handed to a leased copy lane",
        ),
        (
            "leased_copy_inline_total",
            c.leased_copy_inline,
            false,
            "Member copies the ordering thread filled: lane full, stopped, absent, or too late",
        ),
        (
            "resume_attempts_total",
            c.resume_attempts,
            false,
            "Write-resume attempts that reached the reconnect",
        ),
        (
            "resume_rewrites_total",
            c.resume_rewrites,
            false,
            "Write resumes that rewrote retained frames",
        ),
        (
            "resume_frames_total",
            c.resume_frames,
            false,
            "Retained frames rewritten by write resumes",
        ),
        (
            "resume_refused_total",
            c.resume_refused,
            false,
            "Write resumes refused by a decision check or by the budget",
        ),
        (
            "resume_failed_step_session_total",
            c.resume_failed_step_session,
            false,
            "Write-resume attempts that failed in the session rebuild",
        ),
        (
            "resume_failed_step_probe_total",
            c.resume_failed_step_probe,
            false,
            "Write-resume attempts that failed in the extent probe",
        ),
        (
            "resume_failed_step_data_total",
            c.resume_failed_step_data,
            false,
            "Write-resume attempts that failed in the data rewrite",
        ),
        (
            "resume_failed_step_declare_total",
            c.resume_failed_step_declare,
            false,
            "Write-resume attempts that failed in the adoption declaration",
        ),
        (
            "resume_failed_step_reopen_total",
            c.resume_failed_step_reopen,
            false,
            "Write-resume attempts that failed in the detached-queue reopen",
        ),
        (
            "resume_failed_step_bound_total",
            c.resume_failed_step_bound,
            false,
            "Write-resume attempts that failed the final budget or lease check",
        ),
        (
            "leased_failed_writes_total",
            c.leased_failed_writes,
            false,
            "Leased write failures excluding short, timeout and full outcomes",
        ),
        (
            "leased_short_writes_total",
            c.leased_short_writes,
            false,
            "Leased writes with a short terminal CQE",
        ),
        (
            "leased_timed_out_writes_total",
            c.leased_timed_out_writes,
            false,
            "Leased writes failing their I/O deadline",
        ),
        (
            "leased_full_writes_total",
            c.leased_full_writes,
            false,
            "Leased writes rejected by queue credit",
        ),
        (
            "fua_writes_total",
            c.fua_writes,
            false,
            "Admitted Data FUA writes including skip markers; not a terminal success count",
        ),
        (
            "failed_write_ops_total",
            c.failed_write_ops,
            false,
            "Negative terminal write CQEs including retirement after a timeout",
        ),
        (
            "short_write_ops_total",
            c.short_write_ops,
            false,
            "Short terminal write CQEs including retirement after a timeout",
        ),
        (
            "short_write_bytes_total",
            c.short_write_bytes,
            false,
            "Bytes reported by short write CQEs; not acknowledged bytes",
        ),
        (
            "completed_read_ops_total",
            c.completed_read_ops,
            false,
            "Completed live read operations",
        ),
        (
            "completed_read_bytes_total",
            c.completed_read_bytes,
            false,
            "Bytes completed by live read operations",
        ),
        (
            "completed_write_ops_total",
            c.completed_write_ops,
            false,
            "Completed live write operations",
        ),
        (
            "completed_write_bytes_total",
            c.completed_write_bytes,
            false,
            "Bytes completed by live write operations",
        ),
        (
            "recovery_read_ops_total",
            c.recovery_read_ops,
            false,
            "Completed live recovery read operations",
        ),
        (
            "recovery_read_bytes_total",
            c.recovery_read_bytes,
            false,
            "Bytes completed by live recovery reads",
        ),
        (
            "metadata_requests_total",
            c.metadata_requests,
            false,
            "Live metadata control requests",
        ),
        (
            "namespace_connects_total",
            c.namespace_connects,
            false,
            "New verified live controller connections",
        ),
        (
            "unknown_writes_total",
            c.unknown_writes,
            false,
            "Writes with unknown outcome",
        ),
        ("errors_total", c.errors, false, "Live data plane errors"),
    ];
    macro_rules! stage {
        ($name:literal, $ns:ident, $samples:ident, $help:literal $(,)?) => {
            values.push((concat!($name, "_seconds_total"), c.$ns, false, $help));
            values.push((
                concat!($name, "_samples_total"),
                c.$samples,
                false,
                "Timing samples; zero means unavailable",
            ));
        };
    }
    stage!(
        "leased_write",
        leased_write_ns,
        leased_write_samples,
        "Successful leased block writes including skips: submission return to local CQE harvest; includes worker wake delay; not device time; excludes failed writes and drain",
    );
    stage!(
        "leased_put_admission",
        leased_put_admission_ns,
        leased_put_admission_samples,
        "Sampled leased put caller admission: write entry to the window READY (validation, credit reservation, allocation, slot encode)",
    );
    stage!(
        "leased_put_encode",
        leased_put_encode_ns,
        leased_put_encode_samples,
        "Sampled leased put frame encode and copy: the leased group build",
    );
    stage!(
        "leased_put_submit",
        leased_put_submit_ns,
        leased_put_submit_samples,
        "Sampled leased put WAL append submission: build complete to submission return (lease or extent step, receipts, io_uring submit)",
    );
    stage!(
        "leased_put_completion",
        leased_put_completion_ns,
        leased_put_completion_samples,
        "Sampled leased put owner completion: its frame's submission return to the local CQE harvest",
    );
    stage!(
        "leased_put_ack",
        leased_put_ack_ns,
        leased_put_ack_samples,
        "Sampled leased put caller acknowledgement: wait for the published prefix to cover it, after its frame completed and published",
    );
    stage!(
        "leased_put_readable_own",
        leased_put_readable_own_ns,
        leased_put_readable_own_samples,
        "Sampled leased put readable ack until its own batch published; zero means it was already published when the wait began",
    );
    stage!(
        "leased_put_readable_prefix",
        leased_put_readable_prefix_ns,
        leased_put_readable_prefix_samples,
        "Sampled leased put readable ack after its own batch published, waiting for an earlier unresolved batch; own plus prefix is the readable wait",
    );
    stage!(
        "extent_switch",
        extent_switch_ns,
        extent_switch_samples,
        "Synchronous leased extent switch seconds including skip and adoption"
    );
    values.extend([
        (
            "lease_reserve_seconds_total",
            c.lease_reserve_ns,
            false,
            "Owner extent allocation seconds",
        ),
        (
            "lease_namespace_sync_seconds_total",
            c.lease_namespace_sync_ns,
            false,
            "Owner lease namespace persistence seconds",
        ),
        (
            "lease_publish_seconds_total",
            c.lease_publish_ns,
            false,
            "Owner lease export publication seconds",
        ),
        (
            "adopt_owner_seconds_total",
            c.adopt_owner_ns,
            false,
            "Owner adoption seconds including close scan",
        ),
        (
            "adopt_close_scan_seconds_total",
            c.adopt_close_scan_ns,
            false,
            "Owner close suffix scan seconds",
        ),
    ]);
    stage!(
        "adoption_async",
        adoption_async_ns,
        adoption_async_samples,
        "Successful asynchronous adoption post-submit to validated reply harvest seconds; includes harvest delay"
    );
    stage!(
        "adoption_settle",
        adoption_settle_ns,
        adoption_settle_samples,
        "Successful open-extent settle seconds including pending asynchronous adoption"
    );
    stage!(
        "queue",
        queue_ns,
        queue_samples,
        "Aggregate queue time in seconds"
    );
    stage!(
        "submit",
        submit_ns,
        submit_samples,
        "Aggregate submission time in seconds"
    );
    stage!(
        "cq",
        cq_ns,
        cq_samples,
        "Submission to observed CQ seconds; includes kernel, fabric, target and storage"
    );
    stage!(
        "control",
        control_ns,
        control_samples,
        "Aggregate metadata control time in seconds"
    );
    stage!(
        "validation",
        validation_ns,
        validation_samples,
        "Aggregate validation time in seconds"
    );
    stage!(
        "publication",
        publication_ns,
        publication_samples,
        "Aggregate publication time in seconds"
    );
    stage!(
        "namespace_setup",
        namespace_setup_ns,
        namespace_setup_samples,
        "Aggregate namespace setup time in seconds"
    );
    stage!(
        "grant_resolve",
        grant_resolve_ns,
        grant_resolve_samples,
        "Residual WAL grant resolve exchanges (miss before a subsystem grant or file pin exists) in seconds"
    );
    stage!(
        "read_io",
        read_io_ns,
        read_io_samples,
        "Aggregate read I/O wait time in seconds"
    );
    stage!(
        "read_io_inline",
        read_io_inline_ns,
        read_io_inline_samples,
        "Inline flight I/O stage in seconds: submitting enter return to that flight's CQE harvest; excludes CRC and decode"
    );
    stage!(
        "delivery",
        delivery_ns,
        delivery_samples,
        "Observed CQE to delivered, validated read result in seconds"
    );
    stage!(
        "controller_connect",
        controller_connect_ns,
        controller_connect_samples,
        "Blocking kernel controller connect and verification in seconds, excluding pool waits"
    );
    stage!(
        "controller_disconnect",
        controller_disconnect_ns,
        controller_disconnect_samples,
        "Blocking idle-controller eviction delete in seconds"
    );
    values.extend([
        (
            "lane_inflight_samples_total",
            c.lane_inflight_samples,
            false,
            "Lane in-flight occupancy samples, one per flight submission",
        ),
        (
            "lane_inflight_requests_sum_total",
            c.lane_inflight_request_sum,
            false,
            "Sum of requests in flight at each sample; divide by samples for the mean",
        ),
        (
            "lane_inflight_operations_sum_total",
            c.lane_inflight_op_sum,
            false,
            "Sum of member operations in flight at each sample; divide by samples for the mean",
        ),
        (
            "lane_inflight_requests_max",
            c.lane_inflight_request_max,
            true,
            "Largest requests in flight on any lane",
        ),
        (
            "lane_inflight_operations_max",
            c.lane_inflight_op_max,
            true,
            "Largest member operations in flight on any lane",
        ),
        (
            "grant_hits_total",
            c.grant_hits,
            false,
            "Live reads that found their file grant cached",
        ),
        (
            "grant_misses_total",
            c.grant_misses,
            false,
            "Live reads that had to resolve and open a file grant",
        ),
        (
            "grant_evictions_total",
            c.grant_evictions,
            false,
            "Steady-state cached subsystem grants evicted by the per-lane grant capacity",
        ),
        (
            "lane_poll_unsupported_grants_total",
            c.lane_poll_unsupported_grants,
            false,
            "Lane grants whose block device has queue/io_poll=0 and used the interrupt ring",
        ),
        (
            "copy_bytes_avoided_total",
            c.copy_bytes_avoided,
            false,
            "Member bytes delivered as slices of the I/O block instead of a copy",
        ),
        (
            "read_eio_retries_total",
            c.read_eio_retries,
            false,
            "Read CQEs that returned EIO and were resubmitted",
        ),
        (
            "read_eio_exhausted_total",
            c.read_eio_exhausted,
            false,
            "Read operations that still returned EIO after every retry",
        ),
        (
            "write_eio_retries_total",
            c.write_eio_retries,
            false,
            "Write CQEs that returned EIO and were rewritten",
        ),
        (
            "write_eio_exhausted_total",
            c.write_eio_exhausted,
            false,
            "Write operations that still failed after every rewrite",
        ),
        (
            "leased_frame_batches_total",
            c.leased_frame_batches,
            false,
            "Complete batches in released leased frames",
        ),
        (
            "write_submit_calls_total",
            c.write_submit_calls,
            false,
            "Write-queue io_uring enter calls that consumed an SQE",
        ),
        (
            "read_enters_total",
            c.read_enters,
            false,
            "Read-path io_uring enter calls: submit, wait or polled reap",
        ),
        (
            "owner_drains_total",
            c.owner_drains,
            false,
            "Owner-worker drains of the READY owner queue",
        ),
        (
            "owner_drain_batches_total",
            c.owner_drain_batches,
            false,
            "Batches taken by owner-worker drains",
        ),
        (
            "owner_drain_stop_empty_total",
            c.owner_drain_stop_empty,
            false,
            "Drains stopped at an unallocated owner-queue entry",
        ),
        (
            "owner_drain_stop_allocated_total",
            c.owner_drain_stop_allocated,
            false,
            "Drains stopped at an ALLOCATED owner-queue head",
        ),
        (
            "owner_drain_stop_fence_total",
            c.owner_drain_stop_fence,
            false,
            "Drains stopped at an ordered control or snapshot bound",
        ),
        (
            "owner_drain_stop_limit_total",
            c.owner_drain_stop_limit,
            false,
            "Drains stopped by group, reference or frame geometry",
        ),
        (
            "owner_drain_stop_credit_total",
            c.owner_drain_stop_credit,
            false,
            "Drains stopped by transport byte credit or append occupancy",
        ),
        (
            "leased_submit_ready_left_total",
            c.leased_submit_ready_left,
            false,
            "Leased frame submissions that left READY batches unsubmitted",
        ),
        (
            "leased_submit_ready_left_batches_total",
            c.leased_submit_ready_left_batches,
            false,
            "READY batches left unsubmitted at leased frame submissions",
        ),
        (
            "leased_submit_ready_left_full_total",
            c.leased_submit_ready_left_full,
            false,
            "Full leased frames submitted while READY batches remained",
        ),
        (
            "leased_submit_ready_left_full_batches_total",
            c.leased_submit_ready_left_full_batches,
            false,
            "READY batches left behind full leased frames",
        ),
        (
            "leased_deferred_submits_total",
            c.leased_deferred_submits,
            false,
            "Submissions of a leased group deferred earlier for credit",
        ),
    ]);
    for (name, bucket) in FRAME_MEMBER_BUCKET_METRICS
        .iter()
        .zip(c.leased_frame_member_buckets.iter())
    {
        values.push((
            *name,
            *bucket,
            false,
            "Released leased frames by member-count bucket",
        ));
    }
    for (name, bucket) in FRAME_BATCH_BUCKET_METRICS
        .iter()
        .zip(c.leased_frame_batch_buckets.iter())
    {
        values.push((
            *name,
            *bucket,
            false,
            "Released leased frames by batch-count bucket",
        ));
    }
    for (name, bucket) in FRAME_LAST_BLOCK_BUCKET_METRICS
        .iter()
        .zip(c.leased_frame_last_block_buckets.iter())
    {
        values.push((
            *name,
            *bucket,
            false,
            "Released block-layout leased frames by last-block fill bucket",
        ));
    }
    // Each evidence entry contains cumulative per-owner counters. Use only the
    // latest snapshot per partition, not the sum of overlapping snapshots.
    let mut latest = HashMap::new();
    for fence in &s.fences {
        latest.insert(fence.partition, &fence.target);
    }
    let mut namespace = 0u64;
    let mut drains = 0u64;
    let mut fences = 0u64;
    let mut seconds = 0u64;
    let mut exposed = 0u64;
    let mut readonly = 0u64;
    let mut write_protect = 0u64;
    let mut write_protect_seconds = 0u64;
    let mut errors = 0u64;
    let mut fixtures = 0u64;
    for target in latest.values() {
        if target.fixture_only {
            fixtures += 1;
            continue;
        }
        namespace = namespace.saturating_add(target.owned_namespace_count);
        drains = drains.saturating_add(target.disable_drain_successes);
        fences = fences.saturating_add(target.fence_count);
        seconds = seconds.saturating_add(target.disable_drain_time_ns);
        write_protect = write_protect.saturating_add(target.write_protect_successes);
        write_protect_seconds = write_protect_seconds.saturating_add(target.write_protect_time_ns);
        exposed = exposed.saturating_add(target.namespaces_exposed);
        readonly = readonly.saturating_add(target.readonly_commission_successes);
        errors = errors.saturating_add(target.errors);
    }
    values.extend([
        (
            "target_observed_partitions",
            latest.len() as u64,
            true,
            "Partitions represented by recorded fence evidence",
        ),
        (
            "target_fixture_partitions",
            fixtures,
            true,
            "Fixture-only target evidence, excluded from kernel counters",
        ),
        (
            "target_owned_namespaces",
            namespace,
            true,
            "Namespaces at latest recorded target snapshot, not a live probe",
        ),
        (
            "target_exposed_total",
            exposed,
            false,
            "Namespaces exposed at latest recorded kernel target snapshots",
        ),
        (
            "target_disable_drain_total",
            drains,
            false,
            "Successful disable/drains at latest recorded kernel target snapshots",
        ),
        (
            "target_disable_drain_seconds_total",
            seconds,
            false,
            "Time spent in successful target disable/drains",
        ),
        (
            "target_write_protect_total",
            write_protect,
            false,
            "Successful namespace write protections at latest recorded kernel target snapshots",
        ),
        (
            "target_write_protect_seconds_total",
            write_protect_seconds,
            false,
            "Time spent in successful namespace write protections",
        ),
        (
            "target_readonly_commission_total",
            readonly,
            false,
            "Successful read-only commissions at latest target snapshots",
        ),
        (
            "target_fence_total",
            fences,
            false,
            "Target fence operations at latest recorded target snapshots",
        ),
        (
            "target_errors_total",
            errors,
            false,
            "Errors at latest recorded kernel target snapshots",
        ),
        (
            "route_evidence_dropped_total",
            s.route_evidence_dropped,
            false,
            "Route evidence entries dropped due to bounded capacity",
        ),
        (
            "fence_evidence_dropped_total",
            s.fence_evidence_dropped,
            false,
            "Fence evidence entries dropped due to bounded capacity",
        ),
        (
            "namespace_watch_degraded_total",
            crate::distributed::nvmeof::live_connect::namespace_watch_degraded_total(),
            false,
            "Namespace resolutions that fell back from kernel uevents to bounded sysfs rescans",
        ),
    ]);
    // Always-on lock evidence of the whole process: one row per class and part,
    // named exactly as the JSON delta fields, so a scrape and an artifact rank
    // the same locks.
    lock_metrics::visit(&s.locks, &mut |name, value| {
        values.push((
            name,
            value,
            false,
            "Lock acquisitions, contention, blocking wait and sampled hold (process-global)",
        ));
    });
    values
}

struct LiveCollector {
    descs: Vec<Desc>,
    metrics: Arc<LiveNvmeMetrics>,
}
impl Collector for LiveCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }
    fn collect(&self) -> Vec<MetricFamily> {
        self.descs
            .iter()
            .zip(fields(&self.metrics.snapshot()))
            .map(|(desc, (name, raw, gauge, _))| {
                let value = if name.ends_with("_seconds_total") {
                    raw as f64 / 1_000_000_000.0
                } else {
                    raw as f64
                };
                let mut metric = Metric::default();
                let mut family = MetricFamily::default();
                family.set_name(desc.fq_name.clone());
                family.set_help(desc.help.clone());
                if gauge {
                    let mut data = Gauge::default();
                    data.set_value(value);
                    metric.set_gauge(data);
                    family.set_field_type(MetricType::GAUGE);
                } else {
                    let mut data = Counter::default();
                    data.set_value(value);
                    metric.set_counter(data);
                    family.set_field_type(MetricType::COUNTER);
                }
                family.set_metric(vec![metric]);
                family
            })
            .collect()
    }
}

pub(crate) fn register(
    registry: &prometheus::Registry,
    metrics: Arc<LiveNvmeMetrics>,
) -> Result<(), prometheus::Error> {
    let descs = fields(&LiveNvmeStats::default())
        .into_iter()
        .map(|(name, _, _, help)| {
            Desc::new(
                format!("tidehunter_nvmeof_live_{name}"),
                help.to_owned(),
                vec![],
                HashMap::new(),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    registry.register(Box::new(LiveCollector { descs, metrics }))
}
