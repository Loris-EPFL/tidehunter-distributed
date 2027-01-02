//! The hooks of test builds: what a test arms here, the data plane meets.

use super::*;

#[derive(Default)]
pub(super) struct Hooks {
    /// Wake-poll CQEs reaped so far.
    pub(super) wake_poll_completions: u64,
    /// Buffers that may still be taken before one is refused.
    pub(super) fail_buffer_after: Option<usize>,
    /// Result of the next harvested CQE, whatever request it belongs to.
    pub(super) next_completion_result: Option<i32>,
    /// Errno that fails the next submission before any SQE.
    pub(super) next_submit_result: Option<i32>,
    /// Errno that fails the next waiting enter like a submit the kernel
    /// refuses; the queued SQEs stay queued for a later progress call.
    pub(super) next_enter_result: Option<i32>,
    /// Errno that fails every later enter, which takes no entry.
    pub(super) refused_enters: Option<i32>,
    /// The next waiting enter takes this many entries, then fails with the
    /// errno.
    pub(super) partial_enter: Option<(u32, i32)>,
    /// `(offset, len)` of every accepted write, in submission order: a resume
    /// test proves where a rewrite landed.
    pub(super) submitted_writes: Vec<(u64, usize)>,
    /// `(offset, bytes)` of every page command a write retry submitted, in
    /// order: an `EIO` retry proves it rewrote the requested bytes at the
    /// requested offsets.
    pub(super) retried_writes: Vec<(u64, Vec<u8>)>,
    /// `(request, errno)` pairs whose every write CQE reports `errno`: a request
    /// the device keeps failing fails its page rewrites too.
    pub(super) failed_write_requests: Vec<(u64, i32)>,
    /// `(request, result)` overrides of single CQEs.
    pub(super) completion_results: Vec<(u64, i32)>,
    /// Page offsets a partly cached target has not cached: a command of more
    /// than one page that covers one of them fails with `EIO`.
    pub(super) cold_pages: Vec<u64>,
    /// A page whose every command fails with `EIO`.
    pub(super) dead_page: Option<u64>,
    /// Commands seen while `cold_pages` or `dead_page` are set.
    pub(super) commands_seen: usize,
    /// Requests whose completions are kept back.
    pub(super) held_ids: Vec<u64>,
    pub(super) held_completions: Vec<LiveCompletion>,
    /// Expire the next accepted request at submission time, after its SQEs are
    /// queued, so that its CQE is observed past the deadline.
    pub(super) expire_after_submit: bool,
}

impl Hooks {
    pub(super) fn wake_completion(&mut self) {
        self.wake_poll_completions += 1;
    }

    pub(super) fn waiting_enter(&mut self, ring: &mut Ring) -> Option<io::Result<usize>> {
        let errno = match (self.partial_enter.take(), self.refused_enters) {
            (Some((count, errno)), _) => {
                if let Err(error) = ring.submit_first(count) {
                    return Some(Err(error));
                }
                errno
            }
            (None, Some(errno)) => errno,
            (None, None) => self.next_enter_result.take()?,
        };
        Some(Err(io::Error::from_raw_os_error(errno)))
    }

    pub(super) fn wait_enter(&mut self) -> Option<io::Result<usize>> {
        let errno = self.next_enter_result.take()?;
        Some(Err(io::Error::from_raw_os_error(errno)))
    }

    pub(super) fn submit_enter(&self) -> Option<io::Result<usize>> {
        self.refused_enters
            .map(|errno| Err(io::Error::from_raw_os_error(errno)))
    }

    pub(super) fn buffer(&mut self) -> Result<(), LiveIoError> {
        if let Some(left) = self.fail_buffer_after.as_mut() {
            if *left == 0 {
                self.fail_buffer_after = None;
                return Err(LiveIoError::Invalid("injected buffer failure"));
            }
            *left -= 1;
        }
        Ok(())
    }

    pub(super) fn write_buffer(&mut self, stats: &mut LiveIoStats) -> Result<(), LiveIoError> {
        if let Some(errno) = self.next_submit_result.take() {
            stats.errors += 1;
            return Err(LiveIoError::Io(io::Error::from_raw_os_error(errno)));
        }
        Ok(())
    }

    pub(super) fn fill(&self, data: Option<&WriteData<'_>>, buffer: &mut Buffer) {
        if let Some(WriteData::Borrowed(data)) = data {
            buffer.slice_mut().copy_from_slice(data);
        }
    }

    pub(super) fn write_accepted(&mut self, offset: u64, len: usize) {
        self.submitted_writes.push((offset, len));
    }

    pub(super) fn deadline(&mut self, deadline: Instant) -> Instant {
        if std::mem::take(&mut self.expire_after_submit) {
            Instant::now()
        } else {
            deadline
        }
    }

    pub(super) fn sqe_submitted(&self, write: bool) {
        // The data plane issues no flush.
        crate::failpoints::write_model::submitted(write, false);
    }

    pub(super) fn release_held(&mut self, on_completion: &mut impl FnMut(LiveCompletion)) {
        let mut index = 0;
        while index < self.held_completions.len() {
            if self.held_ids.contains(&self.held_completions[index].id) {
                index += 1;
            } else {
                on_completion(self.held_completions.remove(index));
            }
        }
    }

    pub(super) fn completion_result(
        &mut self,
        request: u64,
        offset: u64,
        len: u32,
        result: i32,
    ) -> i32 {
        if !self.cold_pages.is_empty() || self.dead_page.is_some() {
            self.commands_seen += 1;
            let end = offset + u64::from(len);
            let covers = |page: u64| page < end && offset < page + 4096;
            if self.dead_page.is_some_and(covers)
                || (len > 4096 && self.cold_pages.iter().any(|&page| covers(page)))
            {
                return -libc::EIO;
            }
        }
        if let Some((_, failed)) = self
            .failed_write_requests
            .iter()
            .find(|entry| entry.0 == request)
        {
            // A verdict that does not clear, so the page rewrites fail the same
            // way the original command did.
            *failed
        } else if let Some(index) = self
            .completion_results
            .iter()
            .position(|entry| entry.0 == request)
        {
            self.completion_results.swap_remove(index).1
        } else {
            self.next_completion_result.take().unwrap_or(result)
        }
    }

    pub(super) fn write_retried(&mut self, offset: u64, buffer: &[u8], at: usize, len: u32) {
        self.retried_writes
            .push((offset, buffer[at..at + len as usize].to_vec()));
    }

    pub(super) fn request_retired(&mut self, request: u64) {
        self.failed_write_requests
            .retain(|(failed, _)| *failed != request);
    }

    pub(super) fn hold(&mut self, completion: LiveCompletion) -> Option<LiveCompletion> {
        if self.held_ids.contains(&completion.id) {
            self.held_completions.push(completion);
            None
        } else {
            Some(completion)
        }
    }
}
