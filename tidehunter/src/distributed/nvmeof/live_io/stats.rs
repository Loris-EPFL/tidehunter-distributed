/// Completed work and failures of one queue since it was built. The fields
/// under `cfg(test)` are events that only the tests observe.
///
/// `Copy` because a read folds the whole block into its lane totals at every
/// progress call; a copy is one `memcpy` and needs no clone path.
#[derive(Clone, Copy, Debug, Default)]
pub struct LiveIoStats {
    pub completed_read_bytes: u64,
    pub completed_write_bytes: u64,
    pub completed_read_ops: u64,
    pub completed_write_ops: u64,
    pub timeouts: u64,
    /// Terminal negative write CQEs, independent of acknowledgement eligibility.
    pub failed_write_ops: u64,
    /// Terminal nonnegative write CQEs shorter than the submitted buffer.
    pub short_write_ops: u64,
    /// Read CQEs that returned `EIO` and were resubmitted (see
    /// [`READ_EIO_RETRIES`]).
    pub read_eio_retries: u64,
    /// Read operations that still returned `EIO` after every retry.
    pub read_eio_exhausted: u64,
    /// Write CQEs that returned `EIO` and were resubmitted (see
    /// `RETRY_PAGE`).
    pub write_eio_retries: u64,
    /// Write operations that still returned `EIO`, or failed a page rewrite,
    /// after every retry.
    pub write_eio_exhausted: u64,
    #[cfg(test)]
    pub write_requests: u64,
    #[cfg(test)]
    pub read_operations: u64,
    #[cfg(test)]
    pub submissions: u64,
    #[cfg(test)]
    pub completions: u64,
    #[cfg(test)]
    pub errors: u64,
    #[cfg(test)]
    pub cancellations: u64,
    /// Member bytes delivered as slices of the I/O block instead of a copy.
    #[cfg(test)]
    pub copy_bytes_avoided: u64,
    /// Read members served in addition to the first member of each SQE.
    #[cfg(test)]
    pub merged_members: u64,
    /// io_uring enter calls that consumed at least one SQE.
    #[cfg(test)]
    pub submit_calls: u64,
    /// Every io_uring enter this queue issued: a submit or a wait. The inline
    /// read path merges its submit and its wait into one enter.
    #[cfg(test)]
    pub enters: u64,
}

/// The counters of [`LiveIoStats`] the write path compares across a submission
/// or a harvest pass, so it does not copy the whole block for each write.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WriteStats {
    pub(crate) timeouts: u64,
    pub(crate) completed_write_ops: u64,
    pub(crate) completed_write_bytes: u64,
    pub(crate) failed_write_ops: u64,
    pub(crate) short_write_ops: u64,
    pub(crate) write_eio_retries: u64,
    pub(crate) write_eio_exhausted: u64,
}

impl From<&LiveIoStats> for WriteStats {
    fn from(stats: &LiveIoStats) -> Self {
        Self {
            timeouts: stats.timeouts,
            completed_write_ops: stats.completed_write_ops,
            completed_write_bytes: stats.completed_write_bytes,
            failed_write_ops: stats.failed_write_ops,
            short_write_ops: stats.short_write_ops,
            write_eio_retries: stats.write_eio_retries,
            write_eio_exhausted: stats.write_eio_exhausted,
        }
    }
}

/// Read-path counters since a recorded baseline.
///
/// The lane keeps one baseline per ring and folds the delta into its totals at
/// every progress call. The delta is a few words, so the fold does not clone
/// the whole statistics block.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ReadIoDelta {
    pub(crate) operations: u64,
    pub(crate) bytes: u64,
    pub(crate) read_eio_retries: u64,
    pub(crate) read_eio_exhausted: u64,
}

/// The events only the tests observe: a production build counts none.
#[cfg_attr(not(test), allow(unused_variables))]
impl LiveIoStats {
    /// One enter that consumed `requests` request SQEs.
    pub(super) fn note_enter(&mut self, requests: u64) {
        #[cfg(test)]
        {
            self.enters += 1;
            self.submissions += requests;
            self.submit_calls += u64::from(requests != 0);
        }
    }

    pub(super) fn note_completion(&mut self) {
        #[cfg(test)]
        {
            self.completions += 1;
        }
    }

    pub(super) fn note_error(&mut self) {
        #[cfg(test)]
        {
            self.errors += 1;
        }
    }

    pub(super) fn note_cancellation(&mut self) {
        #[cfg(test)]
        {
            self.cancellations += 1;
        }
    }

    pub(super) fn note_lent(&mut self, bytes: u64) {
        #[cfg(test)]
        {
            self.copy_bytes_avoided += bytes;
        }
    }

    /// One admitted request of `operations` SQEs that serve `members` members.
    pub(super) fn note_request(&mut self, write: bool, operations: u64, members: u64) {
        #[cfg(test)]
        if write {
            self.write_requests += 1;
        } else {
            self.read_operations += operations;
            self.merged_members += members - operations;
        }
    }
}

impl LiveIoStats {
    /// Read-path counters since `before`.
    pub(crate) fn read_delta(&self, before: &Self) -> ReadIoDelta {
        ReadIoDelta {
            operations: self
                .completed_read_ops
                .saturating_sub(before.completed_read_ops),
            bytes: self
                .completed_read_bytes
                .saturating_sub(before.completed_read_bytes),
            read_eio_retries: self
                .read_eio_retries
                .saturating_sub(before.read_eio_retries),
            read_eio_exhausted: self
                .read_eio_exhausted
                .saturating_sub(before.read_eio_exhausted),
        }
    }
}
