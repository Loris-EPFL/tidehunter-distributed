//! Events the data plane reports so that tests can observe them or decide their
//! outcome. In a production build the hook type is zero-sized and every method
//! does nothing; test builds replace this file.

use super::*;

#[derive(Default)]
pub(super) struct Hooks;

impl Hooks {
    /// A wake-poll CQE was reaped.
    #[inline]
    pub(super) fn wake_completion(&mut self) {}

    /// The outcome that replaces the enter of `submit_and_wait_reads`, if any.
    #[inline]
    pub(super) fn waiting_enter(&mut self, _ring: &mut Ring) -> Option<io::Result<usize>> {
        None
    }

    /// The outcome that replaces the enter of `wait`, if any.
    #[inline]
    pub(super) fn wait_enter(&mut self) -> Option<io::Result<usize>> {
        None
    }

    /// The outcome that replaces a submitting enter, if any.
    #[inline]
    pub(super) fn submit_enter(&self) -> Option<io::Result<usize>> {
        None
    }

    /// Runs before a queue buffer is taken.
    #[inline]
    pub(super) fn buffer(&mut self) -> Result<(), LiveIoError> {
        Ok(())
    }

    /// Runs before an owned write buffer is taken.
    #[inline]
    pub(super) fn write_buffer(&mut self, _stats: &mut LiveIoStats) -> Result<(), LiveIoError> {
        Ok(())
    }

    /// Runs on the buffer of each operation before its SQE names it.
    #[inline]
    pub(super) fn fill(&self, _data: Option<&WriteData<'_>>, _buffer: &mut Buffer) {}

    /// A write of `len` bytes at `offset` is about to be queued.
    #[inline]
    pub(super) fn write_accepted(&mut self, _offset: u64, _len: usize) {}

    /// The deadline an accepted request is recorded with.
    #[inline]
    pub(super) fn deadline(&mut self, deadline: Instant) -> Instant {
        deadline
    }

    /// The kernel consumed the SQE of an operation.
    #[inline]
    pub(super) fn sqe_submitted(&self, _write: bool) {}

    /// Runs at the start of a progress pass.
    #[inline]
    pub(super) fn release_held(&mut self, _on_completion: &mut impl FnMut(LiveCompletion)) {}

    /// The result a CQE of `request` is handled with, for the command of `len`
    /// bytes at `offset`.
    #[inline]
    pub(super) fn completion_result(
        &mut self,
        _request: u64,
        _offset: u64,
        _len: u32,
        result: i32,
    ) -> i32 {
        result
    }

    /// A page of a failed write was queued again, from `buffer[at..at + len]`.
    #[inline]
    pub(super) fn write_retried(&mut self, _offset: u64, _buffer: &[u8], _at: usize, _len: u32) {}

    /// The last operation of `request` retired.
    #[inline]
    pub(super) fn request_retired(&mut self, _request: u64) {}

    /// The completion to hand to the caller now.
    #[inline]
    pub(super) fn hold(&mut self, completion: LiveCompletion) -> Option<LiveCompletion> {
        Some(completion)
    }
}
