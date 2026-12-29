use super::*;

impl LiveIo {
    pub fn begin_shutdown(&mut self) {
        self.closed = true;
        self.shutdown_at.get_or_insert_with(Instant::now);
        // Remove the wake poll so teardown does not leave it armed. The
        // cancellation CQE is drained by `progress` and is not a request.
        self.cancel_wake_poll();
        // Submit the removal (and any queued request) now; with no request
        // left to drain, `shutdown` would otherwise only drop the ring.
        let _ = self.flush_submissions();
    }

    pub fn progress(&mut self) -> Result<Vec<LiveCompletion>, LiveIoError> {
        let mut out = Vec::new();
        self.progress_with(|completion| out.push(completion))?;
        Ok(out)
    }

    /// Appends completions to the caller's reusable buffer.
    pub(crate) fn progress_into(
        &mut self,
        out: &mut Vec<LiveCompletion>,
    ) -> Result<usize, LiveIoError> {
        let before = out.len();
        self.progress_with(|completion| out.push(completion))?;
        Ok(out.len() - before)
    }

    pub(crate) fn progress_with(
        &mut self,
        on_completion: impl FnMut(LiveCompletion),
    ) -> Result<(), LiveIoError> {
        self.progress_observed(None, on_completion)
    }

    /// The progress pass right after [`Self::submit_and_wait_reads`]: the
    /// enter's return is when its completions are seen, so this pass reads no
    /// clock of its own for them.
    pub(crate) fn progress_after_enter(
        &mut self,
        on_completion: impl FnMut(LiveCompletion),
    ) -> Result<(), LiveIoError> {
        let observed = self.enter_returned.take();
        self.progress_observed(observed, on_completion)
    }

    pub(super) fn progress_observed(
        &mut self,
        observed: Option<Instant>,
        mut on_completion: impl FnMut(LiveCompletion),
    ) -> Result<(), LiveIoError> {
        let clock = || observed.unwrap_or_else(Instant::now);
        self.hooks.release_held(&mut on_completion);
        self.ensure_wake_poll();
        let _ = self.flush_submissions();
        // Frame CQEs, one wake-poll CQE and one poll-remove CQE can be present
        // in one pass. The wake entries are handled here and are not requests.
        let limit = self.operations.len() + 2;
        let mut resubmitted = false;
        for _ in 0..limit {
            let Some((user_data, result)) = self.ring.next_completion() else {
                break;
            };
            if user_data == WAKE_USER_DATA {
                self.handle_wake_completion(result);
                continue;
            }
            if user_data == WAKE_CANCEL_USER_DATA {
                continue;
            }
            let Some(op) = self.operations.remove(&user_data) else {
                eprintln!("live io: CQE {user_data} has no operation");
                std::process::abort()
            };
            let Operation {
                request,
                members,
                mut buffer,
                write,
                owned,
                queued: _,
                submitted,
                retry,
            } = op;
            let Some(req) = self.requests.get_mut(&request) else {
                eprintln!("live io: operation names missing request {request}");
                std::process::abort()
            };
            let result = self.hooks.completion_result(request, result);
            let errno = if write {
                // A successful write clears the record, so the value always
                // names the latest write's outcome and never an older failure.
                let errno = (result < 0).then_some(-result);
                self.last_write_errno = errno;
                errno
            } else {
                None
            };
            self.stats.completions += 1;
            if let Some(started) = submitted {
                let in_flight = clock().saturating_duration_since(started).as_nanos();
                self.stats.submit_to_cq_ns += in_flight;
                if req.flush {
                    self.stats.barrier_ns += in_flight;
                }
            }
            let mut result = result;
            // A retry never outlives the request: past its deadline or after a
            // cancel the existing error path decides. A flush has no retry. An
            // abandoned write queue issues no new command: the reaper drains it
            // while a resume may already rewrite the same bytes on a new queue.
            // Asked only after an error, so a success reads no clock.
            let (cancelled, deadline) = (req.cancelled_at.is_some(), req.deadline);
            let may_retry = || !cancelled && clock() < deadline && !(write && self.closed);
            // Only the operation's own kind counts the retry, so a write's
            // pages never move the read counters and the reverse.
            let failed_fd = retry.as_ref().map(|retry| retry.target.file);
            let (retries, exhausted) = if write {
                (
                    &mut self.stats.write_eio_retries,
                    &mut self.stats.write_eio_exhausted,
                )
            } else {
                (
                    &mut self.stats.read_eio_retries,
                    &mut self.stats.read_eio_exhausted,
                )
            };
            let next = match retry {
                Some(retry) => match retry.paged {
                    None if result == -libc::EIO && may_retry() => {
                        *retries += 1;
                        Some(Retry {
                            paged: Some(0),
                            ..retry
                        })
                    }
                    Some(done) => {
                        let (_, page) = retry.next_page(done);
                        if result == page as i32 {
                            let done = done + page;
                            if done == retry.len {
                                // Every page arrived: the operation is complete.
                                result = retry.len as i32;
                                None
                            } else if may_retry() {
                                Some(Retry {
                                    paged: Some(done),
                                    ..retry
                                })
                            } else {
                                result = -libc::EIO;
                                None
                            }
                        } else {
                            *exhausted += 1;
                            None
                        }
                    }
                    None => None,
                },
                None => None,
            };
            if let Some(retry) = next {
                let (at, page) = retry.next_page(retry.paged.unwrap_or(0));
                let offset = retry.offset + at as u64;
                let entry = if write {
                    Sqe::Write {
                        fd: retry.target.file,
                        buf: buffer.slice()[at..].as_ptr(),
                        len: page,
                        offset,
                        fixed_file: retry.target.fixed_file,
                    }
                } else {
                    Sqe::Read {
                        fd: retry.target.file,
                        buf: buffer.slice_mut()[at..].as_mut_ptr(),
                        len: page,
                        offset,
                        fixed_file: retry.target.fixed_file,
                    }
                };
                // SAFETY: the SQE names one page of `buffer`, which moves back
                // into `operations` below and stays there until this token's
                // next terminal CQE; a read page is the kernel's to fill and a
                // write page holds the same bytes the first command sent, which
                // only the kernel reads. The file target is the one the first
                // submission used; detach runs only after the grant is idle, and
                // even a concurrent fixed-file update leaves this request holding
                // its file through the kernel's old resource-node reference until
                // this terminal CQE (same path for sparse and dense fallback).
                // This token's previous SQE has completed, so the submission
                // queue has a free entry.
                if unsafe { self.ring.push(&[(entry, user_data)]) } {
                    resubmitted = true;
                    if write {
                        self.hooks.write_retried(offset, buffer.slice(), at, page);
                    }
                    // The next enter consumes this SQE; its token must be
                    // queued so submission accounting finds the operation.
                    self.queued.push_back(user_data);
                    self.operations.insert(
                        user_data,
                        Operation {
                            request,
                            members,
                            buffer,
                            write,
                            owned,
                            queued: Instant::now(),
                            submitted: None,
                            retry: Some(retry),
                        },
                    );
                    continue;
                }
                if write {
                    self.stats.write_eio_exhausted += 1;
                } else {
                    self.stats.read_eio_exhausted += 1;
                }
                result = -libc::EIO;
            }
            let complete = usize::try_from(result).is_ok_and(|n| n == buffer.len);
            if !complete {
                self.stats.errors += 1;
                if write && !req.flush {
                    if result < 0 {
                        eprintln!(
                            "live namespace write CQE failed: errno={}, error={}",
                            -result,
                            io::Error::from_raw_os_error(-result)
                        );
                        self.stats.failed_write_ops += 1;
                    } else if usize::try_from(result).is_ok_and(|n| n < buffer.len) {
                        self.stats.short_write_ops += 1;
                        self.stats.short_write_bytes += result as u64;
                    }
                }
                if req.error.is_none() {
                    req.failed_fd = failed_fd;
                    req.error = Some(if write {
                        LiveIoError::UnknownWrite
                    } else if result < 0 {
                        LiveIoError::Io(io::Error::from_raw_os_error(-result))
                    } else {
                        LiveIoError::Io(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "short namespace read",
                        ))
                    });
                }
            } else if req.flush {
                // Fsync returns zero and transfers no bytes.
            } else if write {
                self.stats.completed_write_bytes += buffer.len as u64;
                self.stats.completed_write_ops += 1;
            } else {
                self.stats.completed_read_bytes += buffer.len as u64;
                self.stats.completed_read_ops += 1;
            }
            // A terminal success is data in hand. The deadline bounds how long
            // the caller waits for an outstanding I/O; it does not discard a
            // CQE that arrived. Lending here releases the block only when every
            // slice of it drops, so a late observer never sees it refilled.
            if complete && !write && req.cancelled_at.is_none() {
                // Lend the block: it leaves the byte budget until it returns.
                self.allocated_bytes -= buffer.data.len();
                let whole = Bytes::from_owner(MemberBuffer {
                    buffer: Some(buffer),
                    lane: self.lane.clone(), // Shared return lane outlives retained slices.
                });
                for member in members {
                    self.stats.copy_bytes_avoided += member.len as u64;
                    req.records[member.index] =
                        Some(whole.slice(member.start..member.start + member.len));
                }
            } else if owned {
                // The CQE retired the device reference: only now may the
                // allocation serve another frame.
                self.write_pool.release(buffer);
            } else if !req.flush {
                Self::return_buffer(
                    &mut self.pool,
                    &mut self.retained_bytes,
                    &mut self.allocated_bytes,
                    self.max_retain_bytes,
                    buffer,
                );
            }
            req.remaining -= 1;
            if req.remaining == 0 {
                let Some(mut req) = self.requests.remove(&request) else {
                    eprintln!("live io: request {request} retired twice");
                    std::process::abort()
                };
                self.hooks.request_retired(request);
                self.used_bytes -= req.charge;
                // A read whose every CQE reports success is a success even when
                // the queue observes it after the deadline: the deadline bounds
                // the wait, not the data. Writes and flushes keep the late rule
                // because an acknowledgement time is part of their contract.
                let read_complete =
                    !req.write && !req.flush && req.error.is_none() && req.cancelled_at.is_none();
                let timed_out = !read_complete && clock() >= req.deadline;
                if timed_out {
                    self.stats.timeouts += 1;
                }
                if req.cancelled_at.is_some() {
                    self.stats.cancellations += 1;
                }
                let failed_fd = req.failed_fd;
                let result = if let Some(e) = req.error.take() {
                    Err(e)
                } else if req.write && (timed_out || req.cancelled_at.is_some()) {
                    Err(LiveIoError::UnknownWrite)
                } else if req.cancelled_at.is_some() {
                    Err(LiveIoError::Cancelled)
                } else if timed_out {
                    Err(LiveIoError::Timeout)
                } else if req.flush {
                    Ok(LiveIoResult::Flushed)
                } else if req.write {
                    Ok(LiveIoResult::Written)
                } else {
                    match req.records.into_iter().collect::<Option<Vec<_>>>() {
                        Some(records) => Ok(LiveIoResult::Reads(records)),
                        None => Err(LiveIoError::Invalid("missing read result")),
                    }
                };
                let completion = LiveCompletion {
                    id: request,
                    completed_at: clock(),
                    result,
                    errno,
                    failed_fd,
                };
                if let Some(completion) = self.hooks.hold(completion) {
                    on_completion(completion);
                }
            }
        }
        // A consumed wake leaves the one-shot poll unarmed. Queue it now, while
        // this pass still owns the ring: the next wait's enter submits it in
        // the same syscall, and the level-triggered eventfd closes the gap.
        self.ensure_wake_poll();
        if resubmitted {
            // Hand the resubmitted reads to the kernel now; a waiter that
            // only reaps would otherwise never see them complete.
            let _ = self.flush_submissions();
        }
        if !self.operations.is_empty() {
            let now = clock();
            let expired = |at: Instant| {
                now.checked_duration_since(at)
                    .is_some_and(|d| d >= DRAIN_TIMEOUT)
            };
            if self.fatal_at.is_some_and(expired)
                || self.shutdown_at.is_some_and(expired)
                || self
                    .requests
                    .values()
                    .any(|r| expired(r.deadline) || r.cancelled_at.is_some_and(expired))
            {
                eprintln!(
                    "live io: {} operations did not retire within the drain bound",
                    self.operations.len()
                );
                std::process::abort();
            }
        }
        Ok(())
    }

    /// Drains accepted operations and returns their completions; caller must
    /// retain them rather than interpreting a drained write as durable.
    pub fn shutdown(&mut self) -> Result<Vec<LiveCompletion>, LiveIoError> {
        self.begin_shutdown();
        let mut completed = Vec::new();
        while !self.operations.is_empty() {
            completed.extend(self.progress()?);
            if !self.operations.is_empty() {
                std::thread::sleep(Duration::from_micros(50));
            }
        }
        Ok(completed)
    }
}
