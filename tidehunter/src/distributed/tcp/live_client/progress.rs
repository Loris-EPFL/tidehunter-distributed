use super::*;

/// EWMA shift of one leased write span: alpha is 1/8.
///
/// The span a frame owes (submission return to CQE harvest) is stable inside
/// one cell: 23.9-25.9 us at concurrency 1 and 41.6-42.1 us at concurrency 16
/// across three ABBA pairs (NativeResidual report, section 2). An estimate
/// that follows a change in eight frames is accurate enough to predict the
/// next completion, and it does not inherit one slow frame.
pub(super) const LEASED_WRITE_SPAN_EWMA_SHIFT: u32 = 3;

/// Fold one measured leased write span into the EWMA.
///
/// Integer arithmetic keeps the budget comparison exact for sub-microsecond
/// spans. Alpha is `1/8` ([`LEASED_WRITE_SPAN_EWMA_SHIFT`]), so one outlier
/// moves the estimate by an eighth of its distance from the history.
pub(super) fn leased_write_span_ewma(previous: Option<u64>, sample: u64) -> u64 {
    let Some(previous) = previous else {
        return sample;
    };
    let delta = previous.abs_diff(sample) >> LEASED_WRITE_SPAN_EWMA_SHIFT;
    if sample >= previous {
        previous.saturating_add(delta)
    } else {
        previous.saturating_sub(delta)
    }
}

impl super::Client {
    pub(crate) fn progress_leased_flights(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        let result = self.progress_leased_flights_inner(released);
        if result.is_err() {
            self.live_write_failed = true;
            self.live_leased.data_failed = true;
        }
        result
    }

    /// Harvest completions, resuming once when the queue or a frame reports a
    /// transient break (W1). A resumed pass returns `Ok`, so the wrapper never
    /// poisons the writer for a break the resume healed.
    pub(super) fn progress_leased_flights_inner(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        let mut resumes = 0u32;
        loop {
            match self.progress_leased_flights_once(released) {
                Err(error) => {
                    let Some(kind) = self.break_kind(&error) else {
                        return Err(error);
                    };
                    if resumes >= resume::MAX_RESUME_ATTEMPTS {
                        return Err(error);
                    }
                    resumes += 1;
                    // A kept queue is a probe of the owner's health: if its
                    // window passes without a CQE the next expiry reports a
                    // data break, which stops the database (design 7.3).
                    self.live_leased.probe_unhealed = kind == BreakKind::Session;
                    self.record_original_break(kind, "progress_flights", &error);
                    self.resume_after_break(kind)?;
                }
                other => return other,
            }
        }
    }

    pub(super) fn progress_leased_flights_once(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        use crate::distributed::nvmeof::live_io::LiveIoResult;
        use crate::distributed::nvmeof::live_metrics::LiveWriteFailure;
        self.ensure_leased_healthy()?;
        if self.live_leased.slots.is_empty() && self.live_leased.packed.inflight.is_empty() {
            // A wake CQE can remain here: the ring poll fires on producer and
            // writes even with no frame in flight. It can make one
            // wait return immediately; the next non-empty pass reaps it. A
            // page write can outlive every slot it covers, and its own CQE
            // still has to be harvested.
            return Ok(());
        }
        // The pre-harvest probe and the trailing probes take separate samples:
        // a flight that expires during the harvest must fail this pass, before
        // it advances the prefix or replies for another flight.
        let now = Instant::now();
        if self
            .live_leased
            .slots
            .iter()
            .find(|slot| !slot.completed && slot_has_flight(&self.live_leased.packed, slot))
            .is_some_and(|slot| now >= slot.deadline)
            || packed_write_deadline(&self.live_leased.packed).is_some_and(|at| now >= at)
        {
            if let Some(counters) = &self.live_counters {
                counters.record_leased_write_failure(LiveWriteFailure::TimedOut);
                counters.record_unknown_write();
            }
            // A deadline is a probe, not a verdict: the owner may be overloaded,
            // so the first one keeps the queue and grants one more window. An
            // expiry while `probe_unhealed` is set means that window passed
            // without a single CQE, so the queue does not progress: the data
            // class stops the database (design 7.3).
            return Err(if self.live_leased.probe_unhealed {
                super::TcpError::with_kind(
                    std::io::ErrorKind::ConnectionAborted,
                    "leased write deadline expired after a probe completed no frame",
                )
            } else {
                super::TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "leased write deadline expired",
                )
            });
        }
        let writer = self
            .live_writer
            .as_mut()
            .ok_or_else(|| super::TcpError::new("live queue missing"))?;
        let before = writer
            .failed_accounting
            .as_ref()
            .map_or_else(|| writer.io.write_stats(), |accounting| accounting.before);
        self.live_leased.completions.clear();
        let progress = writer.io.progress_into(&mut self.live_leased.completions);
        let after = writer.io.write_stats();
        // Publish a rewrite that spanned this pass now. The failed CQE of the
        // first pass delivers no completion, so a per-pass statistics delta
        // would lose the increment; the queue's own baseline cannot.
        if let Some(counters) = &self.live_counters
            && (after.write_eio_retries != writer.write_eio_published.0
                || after.write_eio_exhausted != writer.write_eio_published.1)
        {
            counters.record_write_eio(
                after
                    .write_eio_retries
                    .saturating_sub(writer.write_eio_published.0),
                after
                    .write_eio_exhausted
                    .saturating_sub(writer.write_eio_published.1),
            );
            writer.write_eio_published = (after.write_eio_retries, after.write_eio_exhausted);
        }
        if let Err(error) = progress {
            if let Some(counters) = &self.live_counters {
                counters.record_leased_write_failure(LiveWriteFailure::Failed);
                counters.record_unknown_write();
            }
            let errno = writer.io.last_write_errno();
            let lost = writer.pinned_controller_lost(&error);
            return Err(resume::classify_io_error(error, errno, lost));
        }
        // The latest completed write's errno, read once under the queue borrow:
        // a lost controller is transient, a rejected or short write is not.
        let write_errno = writer.io.last_write_errno();
        // One answer for every unknown-write verdict of this pass, and only
        // when the errno is ambiguous: a completed write with another errno
        // never pays for the controller probe.
        let write_lost = write_errno.is_some_and(super::is_lost_io_errno)
            && writer.pinned_controller_lost(
                &crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
            );
        let harvested = !self.live_leased.completions.is_empty();
        if harvested {
            // A CQE proves the kept queue still progresses, so a deadline that
            // expires later is a fresh probe, not an escalation (design 7.3).
            self.live_leased.probe_unhealed = false;
            // Publish counts before the completion loop: an error completion
            // returns early, and the terminal counters must still account for
            // the write the kernel retired. Timing stays on the success-only
            // path below so failed writes add no latency samples.
            let completed_ops = after
                .completed_write_ops
                .saturating_sub(before.completed_write_ops);
            let completed_bytes = after
                .completed_write_bytes
                .saturating_sub(before.completed_write_bytes);
            if let Some(accounting) = &mut writer.failed_accounting {
                accounting
                    .counters
                    .record_write(completed_ops, completed_bytes);
                accounting.counters.record_write_eio(
                    after
                        .write_eio_retries
                        .saturating_sub(writer.write_eio_published.0),
                    after
                        .write_eio_exhausted
                        .saturating_sub(writer.write_eio_published.1),
                );
                writer.write_eio_published = (after.write_eio_retries, after.write_eio_exhausted);
                accounting.counters.record_terminal_write_outcomes(
                    after
                        .failed_write_ops
                        .saturating_sub(before.failed_write_ops),
                    after.short_write_ops.saturating_sub(before.short_write_ops),
                    after
                        .short_write_bytes
                        .saturating_sub(before.short_write_bytes),
                );
                accounting.before = after;
            } else if let Some(counters) = &self.live_counters {
                counters.record_write(completed_ops, completed_bytes);
            }
        }
        let mut packed_completed = false;
        for completion in self.live_leased.completions.drain(..) {
            if self
                .live_leased
                .packed
                .inflight
                .iter()
                .any(|write| write.id == completion.id)
            {
                if !matches!(completion.result, Ok(LiveIoResult::Written)) {
                    if let Some(counters) = &self.live_counters {
                        let failure = if after.timeouts > before.timeouts {
                            LiveWriteFailure::TimedOut
                        } else if after.short_write_ops > before.short_write_ops {
                            LiveWriteFailure::Short
                        } else {
                            LiveWriteFailure::Failed
                        };
                        counters.record_leased_write_failure(failure);
                        counters.record_unknown_write();
                    }
                    // The page write failed: its bytes are unknown, so no
                    // frame it covers may be released. A page-write retry holds
                    // this id until its last page finishes, so a failed CQE
                    // never frees the page early.
                    self.live_leased.packed.abort(completion.id);
                    let errno = completion.errno;
                    let lost = writer.completion_controller_lost(errno);
                    return Err(resume::classify_io_error(
                        crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
                        errno,
                        lost,
                    ));
                }
                let Some(completed) = self.live_leased.packed.complete(completion.id) else {
                    continue;
                };
                packed_completed = true;
                // The write's own page range `[start, end)` proves the bytes of
                // its pages; a frame is complete only when every byte of it is
                // covered, so a frame that crosses from a page an older write
                // still owes into this fresh page waits for both (design
                // §17.4). Completions may arrive in any order, so the sweep
                // marks every slot the completed union now covers, never only
                // the ones below this write's fill point.
                let frontier = self.live_leased.packed.written_end;
                self.live_leased.packed.trim_to(frontier)?;
                for slot in self.live_leased.slots.iter_mut() {
                    // A slot with no frame bytes is a skip marker: it owes its
                    // own CQE and no page write covers it.
                    if !slot.completed
                        && slot.frame_len != 0
                        && PackedPages::covers(&self.live_leased.packed, slot.start, slot.end)
                    {
                        slot.completed = true;
                        let elapsed = completion
                            .completed_at
                            .saturating_duration_since(slot.submitted_at)
                            .as_nanos()
                            .min(u64::MAX as u128) as u64;
                        self.live_leased.leased_write_span_ewma_ns = Some(leased_write_span_ewma(
                            self.live_leased.leased_write_span_ewma_ns,
                            elapsed,
                        ));
                        if let Some(counters) = &self.live_counters {
                            counters.record_timing(LiveTimingStage::LeasedWrite, elapsed, 1);
                        }
                    }
                }
                debug_assert!(
                    self.live_leased.packed.inflight.iter().all(|write| {
                        completed.end <= write.start || write.end <= completed.start
                    }),
                    "two packed page writes of one page overlapped: [{}, {})",
                    completed.start,
                    completed.end,
                );
                WriterHooks::boundary("leased_frame_completed");
                continue;
            }
            let Some(slot) = self.live_leased.slots.find_mut(completion.id) else {
                if let Some(counters) = &self.live_counters {
                    counters.record_leased_write_failure(LiveWriteFailure::Failed);
                    counters.record_unknown_write();
                }
                // The queue lost this frame's completion: a lost controller is
                // transient, a rejected or short write is not.
                return Err(resume::classify_io_error(
                    crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
                    write_errno,
                    write_lost,
                ));
            };
            if !matches!(completion.result, Ok(LiveIoResult::Written)) {
                if let Some(counters) = &self.live_counters {
                    let failure = if after.timeouts > before.timeouts {
                        LiveWriteFailure::TimedOut
                    } else if after.short_write_ops > before.short_write_ops {
                        LiveWriteFailure::Short
                    } else {
                        LiveWriteFailure::Failed
                    };
                    counters.record_leased_write_failure(failure);
                    counters.record_unknown_write();
                }
                // Classify with this completion's own errno: a pass that
                // reaps several writes clears the queue-level record on each
                // success, so the pass value may belong to a later frame.
                let errno = completion.errno;
                let lost = writer.completion_controller_lost(errno);
                return Err(resume::classify_io_error(
                    crate::distributed::nvmeof::live_io::LiveIoError::UnknownWrite,
                    errno,
                    lost,
                ));
            }
            let elapsed = completion
                .completed_at
                .saturating_duration_since(slot.submitted_at)
                .as_nanos()
                .min(u64::MAX as u128) as u64;
            self.live_leased.leased_write_span_ewma_ns = Some(leased_write_span_ewma(
                self.live_leased.leased_write_span_ewma_ns,
                elapsed,
            ));
            if let Some(counters) = &self.live_counters {
                counters.record_timing(LiveTimingStage::LeasedWrite, elapsed, 1);
            }
            slot.completed = true;
            WriterHooks::boundary("leased_frame_completed");
        }
        // One post-harvest sample serves the trailing flight and flush probes.
        // Holding a flush past its deadline never releases a frame, because
        // only a successful flush advances `flushed_through_seq`.
        let harvested_at = Instant::now();
        if self
            .live_leased
            .slots
            .iter()
            .find(|slot| !slot.completed && slot_has_flight(&self.live_leased.packed, slot))
            .is_some_and(|slot| harvested_at >= slot.deadline)
            || packed_write_deadline(&self.live_leased.packed).is_some_and(|at| harvested_at >= at)
        {
            if let Some(counters) = &self.live_counters {
                counters.record_leased_write_failure(LiveWriteFailure::TimedOut);
                counters.record_unknown_write();
            }
            return Err(super::TcpError::with_kind(
                std::io::ErrorKind::TimedOut,
                "leased write deadline expired",
            ));
        }
        if harvested && let Some(counters) = &self.live_counters {
            record_write_timing(counters, &before, &after);
        }
        // Release every completed slot when its own completion lands. Native
        // completion is already durable. The ring keeps the slot until the
        // contiguous front passes it, so adoption and written_end stay
        // contiguous.
        let slots_len = self.live_leased.slots.slots.len();
        let release_seq = self.live_leased.slots.release_seq;
        let next_seq = self.live_leased.slots.next_seq;
        let counters = self.live_counters.as_ref();
        let slots = &mut self.live_leased.slots;
        let released_members = &mut self.live_leased.released_members;
        for seq in release_seq..next_seq {
            let Ok(index) = usize::try_from(seq % slots_len as u64) else {
                continue;
            };
            let Some(slot) = slots.slots.get_mut(index).and_then(Option::as_mut) else {
                continue;
            };
            if slot.released {
                continue;
            }
            if !slot.completed {
                // The next extent is reachable only through this tail marker:
                // recovery stops at a missing one, so no frame behind it is
                // confirmed first. Frames of one extent do not wait.
                if slot.frame_len == 0 {
                    break;
                }
                continue;
            }
            slot.released = true;
            if slot.frame_len == 0 {
                continue;
            }
            let id = slot.id;
            if let Some(counters) = counters {
                counters.record_leased_frame(slot.frame_len as u64, slot.receipts.len() as u64);
                counters.record_leased_frame_evidence(
                    slot.encoded_len as u64,
                    slot.payload_bytes,
                    slot.frame_members,
                    slot.receipts.len() as u64,
                    None,
                );
            }
            released.push((id, std::mem::take(&mut slot.receipts)));
            if !slot.members.is_empty() {
                released_members.push((id, std::mem::take(&mut slot.members)));
            }
            WriterHooks::boundary("leased_receipt_released");
        }
        loop {
            let Some(front) = self.live_leased.slots.front() else {
                break;
            };
            if !front.released {
                break;
            }
            let Some(extent) = extent_mut(
                &mut self.live_leased.current,
                &mut self.live_leased.closing,
                front.token,
            ) else {
                break;
            };
            if extent.written_end != front.start {
                break;
            }
            // Prefix order within one grant: this loop is the only owner of
            // written_end, and it stops at the first incomplete front.
            extent.written_end = front.end;
            extent.acknowledged = front.prefix;
            self.live_leased.slots.drop_front();
        }
        // Keep the baseline while the queue still owns a terminal completion:
        // a late CQE harvested by the drain must publish its completed write.
        if self.live_leased.slots.is_empty() && writer.io.outstanding() == 0 {
            writer.failed_accounting = None;
        }
        if packed_completed && self.live_leased.packed.can_flush(self.packed_page_inflight) {
            // A completed page write is the event that unblocks the next rewrite
            // (a frame appended into its last page, or the in-flight bound).
            // Flush now instead of waiting for another worker turn to reach a
            // flush site.
            self.flush_packed_page()?;
        }
        Ok(())
    }

    pub(crate) fn drain_leased_flights(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        let result = (|| {
            while !self.live_leased.slots.is_empty() || !self.live_leased.packed.inflight.is_empty()
            {
                // A packed frame waits in its page until the flush policy
                // fires. A drain is a lifecycle event, so flush the open page
                // before waiting: otherwise its slots could never complete.
                if self.live_leased.packed.can_flush(self.packed_page_inflight) {
                    self.flush_packed_page()?;
                }
                match self.wait_leased_flights() {
                    Ok(()) => {}
                    Err(error) => match self.break_kind(&error) {
                        // A lost queue cannot deliver the CQE the wait asks
                        // for: a data break stops the database.
                        Some(kind) => {
                            // A kept queue is a probe; its window decides
                            // whether the next break is a data break (design
                            // 7.3).
                            self.live_leased.probe_unhealed = kind == BreakKind::Session;
                            self.record_original_break(kind, "drain_flights", &error);
                            self.resume_after_break(kind)?;
                        }
                        None => return Err(error),
                    },
                }
                self.progress_leased_flights(released)?;
            }
            Ok(())
        })();
        if result.is_err() {
            self.live_write_failed = true;
            self.live_leased.data_failed = true;
        }
        result
    }
}
