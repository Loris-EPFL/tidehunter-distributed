use super::*;

impl LiveIo {
    /// Watch the worker wake eventfd with a ring poll request.
    ///
    /// A producer writes this descriptor, so its poll CQE
    /// ends a blocked `io_uring_enter(GETEVENTS)` exactly as a frame CQE does.
    /// The descriptor is deliberately *not* registered as the ring completion
    /// eventfd in this mode: that signal would make the poll fire on its own
    /// CQEs. One-shot poll, re-armed after every completion; the eventfd is
    /// level-triggered, so a write that races the re-arm still fires.
    ///
    /// A refused descriptor falls back to registering the completion eventfd,
    /// which the caller's wake-poll path uses instead.
    pub(crate) fn register_worker_wake(&mut self, fd: RawFd) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: fcntl F_GETFD reads descriptor flags and touches no memory.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            if flags < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        self.wake_fd = Some(fd);
        self.wake_poll_enabled = true;
        self.wake_poll_armed = false;
        if self.push_wake_poll() {
            return Ok(());
        }
        self.wake_poll_enabled = false;
        self.ring.register_eventfd(fd)
    }

    /// Stop watching the worker wake; the caller releases the descriptor. The
    /// poll removal is queued so teardown does not leave the request armed.
    pub(crate) fn clear_worker_wake(&mut self) {
        self.cancel_wake_poll();
        self.wake_fd = None;
    }

    /// Queue one one-shot poll on the worker wake. False leaves the SQ as it
    /// was (full), and the next progress pass retries.
    pub(super) fn push_wake_poll(&mut self) -> bool {
        let Some(fd) = self.wake_fd else {
            return false;
        };
        // SAFETY: the eventfd stays open for as long as this queue owns the
        // wake, and the poll entry names no buffer. The kernel holds its own
        // file reference for the request.
        let pushed = unsafe { self.ring.push(&[(Sqe::PollAdd { fd }, WAKE_USER_DATA)]) };
        if pushed {
            self.queued.push_back(WAKE_USER_DATA);
            self.wake_poll_armed = true;
        }
        pushed
    }

    /// Put the one-shot poll back after its CQE. Called at the end of every
    /// progress pass, so a consumed wake is re-armed before the next wait and
    /// the next enter submits it with its other SQEs.
    pub(super) fn ensure_wake_poll(&mut self) {
        if self.wake_poll_enabled && !self.wake_poll_armed && !self.closed {
            let _ = self.push_wake_poll();
        }
    }

    /// Remove the wake poll at teardown, or when the caller takes the
    /// descriptor back. A full SQ drops the removal; dropping the ring cancels
    /// the request.
    pub(super) fn cancel_wake_poll(&mut self) {
        if self.wake_poll_enabled && self.wake_poll_armed {
            // SAFETY: the remove entry names the poll request's user data and
            // no buffer.
            let pushed = unsafe {
                self.ring.push(&[(
                    Sqe::PollRemove {
                        target: WAKE_USER_DATA,
                    },
                    WAKE_CANCEL_USER_DATA,
                )])
            };
            if pushed {
                self.queued.push_back(WAKE_CANCEL_USER_DATA);
            }
        }
        self.wake_poll_enabled = false;
        self.wake_poll_armed = false;
    }

    /// Consume the wake poll's CQE. It is not a frame completion: drain the
    /// eventfd once and let the next progress pass re-arm the poll.
    pub(super) fn handle_wake_completion(&mut self, result: i32) {
        self.wake_poll_armed = false;
        self.hooks.wake_completion();
        if !self.wake_poll_enabled {
            return;
        }
        if result < 0 {
            // A kernel without poll support, or a canceled request, must not
            // spin. Fall back to the completion eventfd and the caller's poll;
            // the clamp still bounds a silent ring.
            self.wake_poll_enabled = false;
            if !self.closed
                && -result != libc::ECANCELED
                && let Some(fd) = self.wake_fd
            {
                let _ = self.ring.register_eventfd(fd);
            }
            return;
        }
        if let Some(fd) = self.wake_fd {
            let mut value = 0u64;
            // SAFETY: value is writable for eight bytes and fd is the worker's
            // open eventfd.
            let read = unsafe { libc::read(fd, (&mut value as *mut u64).cast(), 8) };
            if read < 0 {
                let error = io::Error::last_os_error();
                if !matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) {
                    // A descriptor that cannot be drained would make the
                    // level-triggered poll fire forever; stop watching it and
                    // leave the clamp (and the completion-eventfd poll) as the
                    // bounds.
                    self.wake_poll_enabled = false;
                    if !self.closed {
                        let _ = self.ring.register_eventfd(fd);
                    }
                }
            }
        }
    }
}
