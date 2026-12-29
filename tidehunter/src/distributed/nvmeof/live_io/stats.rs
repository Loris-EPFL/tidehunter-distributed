/// Times are cumulative nanoseconds. Namespace flushes use barrier counters.
///
/// `Copy` because a read folds the whole block into its lane totals at every
/// progress call; a copy is one `memcpy` and needs no clone path.
#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct LiveIoStats {
    pub read_requests: u64,
    pub write_requests: u64,
    pub read_operations: u64,
    pub write_operations: u64,
    pub requested_read_bytes: u64,
    pub requested_write_bytes: u64,
    pub completed_read_bytes: u64,
    pub completed_write_bytes: u64,
    pub completed_read_ops: u64,
    pub completed_write_ops: u64,
    pub submissions: u64,
    pub completions: u64,
    pub errors: u64,
    pub timeouts: u64,
    pub cancellations: u64,
    pub queue_ns: u128,
    pub submit_ns: u128,
    pub submit_to_cq_ns: u128,
    pub barrier_count: u64,
    pub barrier_ns: u128,
    /// Member bytes delivered as slices of the I/O block instead of a copy.
    #[serde(default)]
    pub copy_bytes_avoided: u64,
    /// Read members served in addition to the first member of each SQE.
    #[serde(default)]
    pub merged_members: u64,
    #[serde(default)]
    pub read_sqes_saved: u64,
    /// Terminal negative write CQEs, independent of acknowledgement eligibility.
    #[serde(default)]
    pub failed_write_ops: u64,
    /// Terminal nonnegative write CQEs shorter than the submitted buffer.
    #[serde(default)]
    pub short_write_ops: u64,
    /// Bytes reported by short write CQEs; acknowledgement is still unknown.
    #[serde(default)]
    pub short_write_bytes: u64,
    /// io_uring enter calls that consumed at least one SQE.
    #[serde(default)]
    pub submit_calls: u64,
    /// Every io_uring enter this queue issued: a submit or a wait. The inline
    /// read path merges its submit and its wait into one enter, so this counter
    /// is where that saving is visible.
    #[serde(default)]
    pub enters: u64,
    /// The kernel reports `IORING_FEAT_EXT_ARG`, so a timed enter can wait.
    /// Filled once at creation.
    #[serde(default)]
    pub ring_ext_arg: bool,
    /// The queue's namespace descriptors are in the ring's registered file
    /// table, so submissions name an index and skip the kernel's per-operation
    /// `fget`/`fput`. False when registration was refused; the queue then
    /// submits plain descriptors.
    #[serde(default)]
    pub file_ring_registered: bool,
    /// Read CQEs that returned `EIO` and were resubmitted (see
    /// [`READ_EIO_RETRIES`]).
    #[serde(default)]
    pub read_eio_retries: u64,
    /// Read operations that still returned `EIO` after every retry.
    #[serde(default)]
    pub read_eio_exhausted: u64,
    /// Write CQEs that returned `EIO` and were resubmitted (see
    /// `RETRY_PAGE`).
    #[serde(default)]
    pub write_eio_retries: u64,
    /// Write operations that still returned `EIO`, or failed a page rewrite,
    /// after every retry.
    #[serde(default)]
    pub write_eio_exhausted: u64,
}

/// The counters of [`LiveIoStats`] the write path compares across a submission
/// or a harvest pass, so it does not copy the whole block for each write.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WriteStats {
    pub(crate) submit_calls: u64,
    pub(crate) submissions: u64,
    pub(crate) completions: u64,
    pub(crate) queue_ns: u128,
    pub(crate) submit_ns: u128,
    pub(crate) submit_to_cq_ns: u128,
    pub(crate) timeouts: u64,
    pub(crate) completed_write_ops: u64,
    pub(crate) completed_write_bytes: u64,
    pub(crate) failed_write_ops: u64,
    pub(crate) short_write_ops: u64,
    pub(crate) short_write_bytes: u64,
    pub(crate) write_eio_retries: u64,
    pub(crate) write_eio_exhausted: u64,
}

impl From<&LiveIoStats> for WriteStats {
    fn from(stats: &LiveIoStats) -> Self {
        Self {
            submit_calls: stats.submit_calls,
            submissions: stats.submissions,
            completions: stats.completions,
            queue_ns: stats.queue_ns,
            submit_ns: stats.submit_ns,
            submit_to_cq_ns: stats.submit_to_cq_ns,
            timeouts: stats.timeouts,
            completed_write_ops: stats.completed_write_ops,
            completed_write_bytes: stats.completed_write_bytes,
            failed_write_ops: stats.failed_write_ops,
            short_write_ops: stats.short_write_ops,
            short_write_bytes: stats.short_write_bytes,
            write_eio_retries: stats.write_eio_retries,
            write_eio_exhausted: stats.write_eio_exhausted,
        }
    }
}

/// Read-path counters since a recorded baseline.
///
/// The lane keeps one baseline per ring and folds the delta into its totals at
/// every progress call. The delta is a few words, so the fold does not clone
/// the whole statistics block. It carries every field the lane read path
/// publishes: the completed read totals, the lent-byte total, and the three
/// stage timings the lane records from these counters.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ReadIoDelta {
    /// Any submission, completion or lent-byte change since the baseline.
    pub(crate) active: bool,
    pub(crate) operations: u64,
    pub(crate) bytes: u64,
    pub(crate) copy_bytes_avoided: u64,
    pub(crate) submissions: u64,
    pub(crate) completions: u64,
    pub(crate) enters: u64,
    /// Nanoseconds, clamped to `u64` as the counter records them.
    pub(crate) queue_ns: u64,
    pub(crate) submit_ns: u64,
    pub(crate) submit_to_cq_ns: u64,
    pub(crate) read_eio_retries: u64,
    pub(crate) read_eio_exhausted: u64,
}

impl LiveIoStats {
    /// Read-path counters since `before`.
    pub(crate) fn read_delta(&self, before: &Self) -> ReadIoDelta {
        let ns = |value: u128| value.min(u64::MAX as u128) as u64;
        ReadIoDelta {
            active: self.submissions != before.submissions
                || self.completions != before.completions
                || self.enters != before.enters
                || self.copy_bytes_avoided != before.copy_bytes_avoided
                || self.read_eio_retries != before.read_eio_retries
                || self.read_eio_exhausted != before.read_eio_exhausted,
            operations: self
                .completed_read_ops
                .saturating_sub(before.completed_read_ops),
            bytes: self
                .completed_read_bytes
                .saturating_sub(before.completed_read_bytes),
            copy_bytes_avoided: self
                .copy_bytes_avoided
                .saturating_sub(before.copy_bytes_avoided),
            submissions: self.submissions.saturating_sub(before.submissions),
            completions: self.completions.saturating_sub(before.completions),
            enters: self.enters.saturating_sub(before.enters),
            queue_ns: ns(self.queue_ns.saturating_sub(before.queue_ns)),
            submit_ns: ns(self.submit_ns.saturating_sub(before.submit_ns)),
            submit_to_cq_ns: ns(self.submit_to_cq_ns.saturating_sub(before.submit_to_cq_ns)),
            read_eio_retries: self
                .read_eio_retries
                .saturating_sub(before.read_eio_retries),
            read_eio_exhausted: self
                .read_eio_exhausted
                .saturating_sub(before.read_eio_exhausted),
        }
    }
}
