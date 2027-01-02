//! What one frame CQE does: queue the next command of a failed range, or retire
//! the operation and, with the last one, complete its request.

use super::*;

/// The step after a CQE of an operation.
enum Step {
    /// Submit the next command of the range.
    Next(Retry),
    /// The operation is terminal with this result.
    End { result: i32, page_failed: bool },
}

/// Decides what follows `result`. `may_retry` is asked only after an error, so a
/// success reads no clock.
fn after_cqe(retry: Retry, write: bool, result: i32, may_retry: impl Fn() -> bool) -> Step {
    let end = |result| Step::End {
        result,
        page_failed: false,
    };
    let Some(done) = retry.paged else {
        return if result == -libc::EIO && may_retry() {
            // A read of more than one page starts below its length, so the failed
            // command is not repeated; a one-page read is repeated once.
            let below = (retry.len.next_power_of_two() / 2).max(RETRY_PAGE as u32);
            Step::Next(Retry {
                paged: Some(0),
                piece: piece_at(retry.offset).min(below),
                ..retry
            })
        } else {
            end(result)
        };
    };
    let (_, len) = retry.next_command(write, done);
    if result != len as i32 {
        // A read piece that failed or came back short is read again in halves,
        // down to a piece inside one page.
        let halve = !write
            && len > RETRY_PAGE as u32
            && (result == -libc::EIO || (0..len as i32).contains(&result));
        return if !halve {
            Step::End {
                result,
                page_failed: true,
            }
        } else if may_retry() {
            Step::Next(Retry {
                piece: len.next_power_of_two() / 2,
                ..retry
            })
        } else {
            end(-libc::EIO)
        };
    }
    let done = done + len;
    if done == retry.len {
        // Every command arrived: the operation is complete.
        end(retry.len as i32)
    } else if may_retry() {
        Step::Next(Retry {
            paged: Some(done),
            piece: piece_at(retry.offset + u64::from(done)),
            ..retry
        })
    } else {
        end(-libc::EIO)
    }
}

impl LiveIo {
    /// Handles the CQE of the operation `token`. Returns true when it queued a
    /// command of the range again.
    pub(super) fn complete_operation(
        &mut self,
        token: u64,
        result: i32,
        clock: &impl Fn() -> Instant,
        on_completion: &mut impl FnMut(LiveCompletion),
    ) -> bool {
        let Some(op) = self.operations.remove(&token) else {
            eprintln!("live io: CQE {token} has no operation");
            std::process::abort()
        };
        let Some(req) = self.requests.get(&op.request) else {
            eprintln!("live io: operation names missing request {}", op.request);
            std::process::abort()
        };
        let (cancelled, deadline) = (req.cancelled_at.is_some(), req.deadline);
        let (offset, len) = op.retry.current(op.write);
        let result = self
            .hooks
            .completion_result(op.request, offset, len, result);
        let errno = if op.write {
            // A successful write clears the record, so the value always names
            // the latest write's outcome and never an older failure.
            let errno = (result < 0).then_some(-result);
            self.last_write_errno = errno;
            errno
        } else {
            None
        };
        self.stats.note_completion();
        // A retry never outlives the request: past its deadline or after a
        // cancel the error path decides. An abandoned write queue issues no new
        // command: the reaper drains it while a resume may already rewrite the
        // same bytes on a new queue.
        let closed_write = op.write && self.closed;
        let may_retry = || !cancelled && clock() < deadline && !closed_write;
        let write = op.write;
        let first_failure = op.retry.paged.is_none();
        let (op, result) = match after_cqe(op.retry, write, result, may_retry) {
            Step::End {
                result,
                page_failed,
            } => {
                if page_failed {
                    self.count_exhausted_retry(write);
                }
                (op, result)
            }
            Step::Next(retry) => {
                if first_failure {
                    if write {
                        self.stats.write_eio_retries += 1;
                    } else {
                        self.stats.read_eio_retries += 1;
                    }
                }
                let Some(op) = self.resubmit(token, op, retry) else {
                    return true;
                };
                self.count_exhausted_retry(write);
                (op, -libc::EIO)
            }
        };
        self.retire_operation(op, result, errno, clock, on_completion);
        false
    }

    fn count_exhausted_retry(&mut self, write: bool) {
        if write {
            self.stats.write_eio_exhausted += 1;
        } else {
            self.stats.read_eio_exhausted += 1;
        }
    }

    /// Queues the next command of `op` under the same token. A full submission
    /// queue hands the operation back.
    fn resubmit(&mut self, token: u64, mut op: Operation, retry: Retry) -> Option<Operation> {
        let (at, len) = retry.next_command(op.write, retry.paged.unwrap_or(0));
        let offset = retry.offset + at as u64;
        let entry = if op.write {
            Sqe::Write {
                fd: retry.target.file,
                buf: op.buffer.slice()[at..].as_ptr(),
                len,
                offset,
                fixed_file: retry.target.fixed_file,
            }
        } else {
            Sqe::Read {
                fd: retry.target.file,
                buf: op.buffer.slice_mut()[at..].as_mut_ptr(),
                len,
                offset,
                fixed_file: retry.target.fixed_file,
            }
        };
        // SAFETY: the SQE names part of `op.buffer`, which moves back into
        // `operations` below and stays there until this token's next terminal
        // CQE; a read's part is the kernel's to fill and a write page holds the
        // same bytes the first command sent, which only the kernel reads. No
        // other command of the operation is outstanding. The file target is the
        // one the first submission used, held open as for it.
        if !unsafe { self.ring.push(&[(entry, token)]) } {
            return Some(op);
        }
        if op.write {
            self.hooks.write_retried(offset, op.buffer.slice(), at, len);
        }
        // The next enter consumes this SQE; its token must be queued so that
        // submission accounting finds the operation.
        self.queued.push_back(token);
        self.operations.insert(
            token,
            Operation {
                submitted: None,
                retry,
                ..op
            },
        );
        None
    }

    /// Accounts a terminal operation to its request, takes back or lends its
    /// buffer, and completes the request with its last operation.
    fn retire_operation(
        &mut self,
        op: Operation,
        result: i32,
        errno: Option<i32>,
        clock: &impl Fn() -> Instant,
        on_completion: &mut impl FnMut(LiveCompletion),
    ) {
        let Operation {
            request,
            members,
            buffer,
            write,
            owned,
            retry,
            ..
        } = op;
        let Some(req) = self.requests.get_mut(&request) else {
            eprintln!("live io: operation names missing request {request}");
            std::process::abort()
        };
        let complete = usize::try_from(result).is_ok_and(|n| n == buffer.len);
        if !complete {
            self.stats.note_error();
            if write {
                if result < 0 {
                    self.stats.failed_write_ops += 1;
                } else if usize::try_from(result).is_ok_and(|n| n < buffer.len) {
                    self.stats.short_write_ops += 1;
                }
            }
            if req.error.is_none() {
                req.failed_fd = Some(retry.target.file);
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
        } else if write {
            self.stats.completed_write_bytes += buffer.len as u64;
            self.stats.completed_write_ops += 1;
        } else {
            self.stats.completed_read_bytes += buffer.len as u64;
            self.stats.completed_read_ops += 1;
        }
        // A terminal success is data in hand. The deadline bounds how long the
        // caller waits for an outstanding I/O; it does not discard a CQE that
        // arrived. Lending here releases the block only when every slice of it
        // drops, so a late observer never sees it refilled.
        if complete && !write && req.cancelled_at.is_none() {
            // Lend the block: it leaves the byte budget until it returns.
            self.allocated_bytes -= buffer.data.len();
            let whole = Bytes::from_owner(MemberBuffer {
                buffer: Some(buffer),
                lane: self.lane.clone(), // Shared return lane outlives retained slices.
            });
            for member in members {
                self.stats.note_lent(member.len as u64);
                req.records[member.index] =
                    Some(whole.slice(member.start..member.start + member.len));
            }
        } else if owned {
            // The CQE retired the device reference: only now may the allocation
            // serve another frame.
            self.write_pool.release(buffer);
        } else {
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
            self.finish_request(request, errno, clock, on_completion);
        }
    }

    fn finish_request(
        &mut self,
        id: u64,
        errno: Option<i32>,
        clock: &impl Fn() -> Instant,
        on_completion: &mut impl FnMut(LiveCompletion),
    ) {
        let Some(mut req) = self.requests.remove(&id) else {
            eprintln!("live io: request {id} retired twice");
            std::process::abort()
        };
        self.hooks.request_retired(id);
        self.used_bytes -= req.charge;
        // A read whose every CQE reports success is a success even when the
        // queue observes it after the deadline: the deadline bounds the wait,
        // not the data. Writes keep the late rule because an acknowledgement
        // time is part of their contract.
        let read_complete = !req.write && req.error.is_none() && req.cancelled_at.is_none();
        // One reading: the instant judged is the instant reported.
        let completed_at = clock();
        let timed_out = !read_complete && completed_at >= req.deadline;
        if timed_out {
            self.stats.timeouts += 1;
        }
        if req.cancelled_at.is_some() {
            self.stats.note_cancellation();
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
        } else if req.write {
            Ok(LiveIoResult::Written)
        } else {
            match req.records.into_iter().collect::<Option<Vec<_>>>() {
                Some(records) => Ok(LiveIoResult::Reads(records)),
                None => Err(LiveIoError::Invalid("missing read result")),
            }
        };
        let completion = LiveCompletion {
            id,
            completed_at,
            result,
            errno,
            failed_fd,
        };
        if let Some(completion) = self.hooks.hold(completion) {
            on_completion(completion);
        }
    }
}
