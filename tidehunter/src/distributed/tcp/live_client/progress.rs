//! Harvest of the write completions and release of the frames they cover.

use super::*;
use crate::distributed::nvmeof::live_io::{LiveCompletion, LiveIoError, LiveIoResult, WriteStats};
use crate::distributed::nvmeof::live_metrics::{LiveNvmeCounters, LiveWriteFailure};

/// EWMA shift of one leased write span: alpha is 1/8.
///
/// The span a frame owes (submission return to CQE harvest) is stable under a
/// steady load, so an estimate that follows a change in eight frames predicts
/// the next completion and does not inherit one slow frame.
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

/// Record the span of one completed frame.
fn record_write_span(
    ewma: &mut Option<u64>,
    counters: Option<&Arc<LiveNvmeCounters>>,
    completed_at: Instant,
    submitted_at: Instant,
) {
    let elapsed = completed_at.saturating_duration_since(submitted_at);
    let elapsed = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
    *ewma = Some(leased_write_span_ewma(*ewma, elapsed));
    if let Some(counters) = counters {
        counters.record_timing(LiveTimingStage::LeasedWrite, elapsed, 1);
    }
}

/// What one harvest pass saw, for the completions it delivered.
struct Harvest {
    /// The queue's write statistics before and after the pass.
    before: WriteStats,
    after: WriteStats,
    /// The latest completed write's errno.
    write_errno: Option<i32>,
    /// Whether `write_errno` names a lost controller.
    write_lost: bool,
}

impl Harvest {
    /// The counter class of a failed write of this pass.
    fn failure(&self) -> LiveWriteFailure {
        if self.after.timeouts > self.before.timeouts {
            LiveWriteFailure::TimedOut
        } else if self.after.short_write_ops > self.before.short_write_ops {
            LiveWriteFailure::Short
        } else {
            LiveWriteFailure::Failed
        }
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
    /// transient break. A resumed pass returns `Ok`, so the wrapper never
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
                    // data break, which stops the database.
                    self.live_leased.probe_unhealed = kind == BreakKind::Session;
                    self.record_original_break(kind, "progress_flights", &error);
                    self.resume_after_break(kind)?;
                }
                other => return other,
            }
        }
    }

    /// One pass: harvest, apply each completion, release what completed.
    fn progress_leased_flights_once(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        self.ensure_leased_healthy()?;
        if self.live_leased.slots.is_empty() && self.live_leased.packed.inflight.is_empty() {
            // A wake CQE can remain here: the ring poll fires on producer
            // writes even with no frame in flight. It can make one wait return
            // immediately; the next non-empty pass reaps it. A page write can
            // outlive every slot it covers, and its own CQE still has to be
            // harvested.
            return Ok(());
        }
        // The check before the harvest and the one after it take separate
        // samples: a flight that expires during the harvest must fail this
        // pass, before it advances the prefix or replies for another flight.
        if self.leased_flight_expired(Instant::now()) {
            // A deadline is a probe, not a verdict: the owner may be overloaded,
            // so the first one keeps the queue and grants one more window. An
            // expiry while `probe_unhealed` is set means that window passed
            // without a single CQE, so the queue does not progress: the data
            // class stops the database.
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
        let harvest = self.harvest_write_completions()?;
        let harvested = !self.live_leased.completions.is_empty();
        let packed_completed = self.apply_write_completions(&harvest)?;
        if self.leased_flight_expired(Instant::now()) {
            return Err(super::TcpError::with_kind(
                std::io::ErrorKind::TimedOut,
                "leased write deadline expired",
            ));
        }
        if harvested && let Some(counters) = &self.live_counters {
            record_write_timing(counters, &harvest.before, &harvest.after);
        }
        self.release_completed_slots(released);
        self.advance_written_end();
        // Keep the baseline while the queue still owns a terminal completion:
        // a late CQE harvested by the drain must publish its completed write.
        if self.live_leased.slots.is_empty()
            && let Some(writer) = self.live_writer.as_mut()
            && writer.io.outstanding() == 0
        {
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

    /// Whether the oldest flight or a page write passed its deadline, counted
    /// as a timeout of unknown outcome.
    fn leased_flight_expired(&self, now: Instant) -> bool {
        let packed = &self.live_leased.packed;
        let expired = self
            .live_leased
            .slots
            .iter()
            .find(|slot| !slot.completed && slot_has_flight(packed, slot))
            .is_some_and(|slot| now >= slot.deadline)
            || packed_write_deadline(packed).is_some_and(|at| now >= at);
        if expired {
            self.record_write_failure(LiveWriteFailure::TimedOut);
        }
        expired
    }

    fn record_write_failure(&self, failure: LiveWriteFailure) {
        if let Some(counters) = &self.live_counters {
            counters.record_leased_write_failure(failure);
            counters.record_unknown_write();
        }
    }

    /// Drive the queue once into `completions` and publish the write counts of
    /// the pass.
    fn harvest_write_completions(&mut self) -> Result<Harvest, super::TcpError> {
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
            && (after.write_eio_retries, after.write_eio_exhausted) != writer.write_eio_published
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
            let errno = writer.io.last_write_errno();
            let lost = writer.pinned_controller_lost(&error);
            self.record_write_failure(LiveWriteFailure::Failed);
            return Err(resume::classify_io_error(error, errno, lost));
        }
        // Read once under the queue borrow: a lost controller is transient, a
        // rejected or short write is not. The controller probe is paid only
        // when the errno is ambiguous.
        let write_errno = writer.io.last_write_errno();
        let write_lost = write_errno.is_some_and(super::is_lost_io_errno)
            && writer.pinned_controller_lost(&LiveIoError::UnknownWrite);
        if !self.live_leased.completions.is_empty() {
            // A CQE proves the kept queue still progresses, so a deadline that
            // expires later is a fresh probe, not an escalation.
            self.live_leased.probe_unhealed = false;
            // Publish counts before the completions are applied: an error
            // completion returns early, and the terminal counters must still
            // account for the write the kernel retired. Timing stays on the
            // success path so failed writes add no latency samples.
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
        Ok(Harvest {
            before,
            after,
            write_errno,
            write_lost,
        })
    }

    /// Mark the slots the harvested completions cover. Returns whether a page
    /// write completed. A failed completion stops the pass.
    fn apply_write_completions(&mut self, harvest: &Harvest) -> Result<bool, super::TcpError> {
        let mut completions = std::mem::take(&mut self.live_leased.completions);
        let applied = completions
            .drain(..)
            .try_fold(false, |packed_completed, completion| {
                let is_page = self
                    .live_leased
                    .packed
                    .inflight
                    .iter()
                    .any(|write| write.id == completion.id);
                if is_page {
                    Ok(self.complete_page_write(completion, harvest)? || packed_completed)
                } else {
                    self.complete_frame_write(completion, harvest)?;
                    Ok(packed_completed)
                }
            });
        self.live_leased.completions = completions;
        applied
    }

    fn complete_page_write(
        &mut self,
        completion: LiveCompletion,
        harvest: &Harvest,
    ) -> Result<bool, super::TcpError> {
        if !matches!(completion.result, Ok(LiveIoResult::Written)) {
            self.record_write_failure(harvest.failure());
            // The page write failed: its bytes are unknown, so no frame it
            // covers may be released. A page-write retry holds this id until
            // its last page finishes, so a failed CQE never frees the page
            // early.
            self.live_leased.packed.abort(completion.id);
            return Err(self.failed_completion_error(completion.errno));
        }
        let Some(completed) = self.live_leased.packed.complete(completion.id) else {
            return Ok(false);
        };
        // The write's own page range `[start, end)` proves the bytes of its
        // pages; a frame is complete only when every byte of it is covered, so
        // a frame that crosses from a page an older write still owes into this
        // fresh page waits for both. Completions may arrive in any order, so
        // the sweep marks every slot the completed union now covers, never only
        // the ones below this write's fill point.
        let leased = &mut self.live_leased;
        let frontier = leased.packed.written_end;
        leased.packed.trim_to(frontier)?;
        for slot in leased.slots.iter_mut() {
            // A slot with no frame bytes is a skip marker: it owes its own CQE
            // and no page write covers it.
            if !slot.completed && slot.frame_len != 0 && leased.packed.covers(slot.start, slot.end)
            {
                slot.completed = true;
                record_write_span(
                    &mut leased.leased_write_span_ewma_ns,
                    self.live_counters.as_ref(),
                    completion.completed_at,
                    slot.submitted_at,
                );
            }
        }
        debug_assert!(
            leased
                .packed
                .inflight
                .iter()
                .all(|write| completed.end <= write.start || write.end <= completed.start),
            "two packed page writes of one page overlapped: [{}, {})",
            completed.start,
            completed.end,
        );
        WriterHooks::boundary("leased_frame_completed");
        Ok(true)
    }

    /// The completion of a write that is not a page write: a tail marker.
    fn complete_frame_write(
        &mut self,
        completion: LiveCompletion,
        harvest: &Harvest,
    ) -> Result<(), super::TcpError> {
        let leased = &mut self.live_leased;
        let Some(slot) = leased.slots.find_mut(completion.id) else {
            self.record_write_failure(LiveWriteFailure::Failed);
            // The queue lost this frame's completion: a lost controller is
            // transient, a rejected or short write is not.
            return Err(resume::classify_io_error(
                LiveIoError::UnknownWrite,
                harvest.write_errno,
                harvest.write_lost,
            ));
        };
        if !matches!(completion.result, Ok(LiveIoResult::Written)) {
            self.record_write_failure(harvest.failure());
            // Classify with this completion's own errno: a pass that reaps
            // several writes clears the queue-level record on each success, so
            // the pass value may belong to a later frame.
            return Err(self.failed_completion_error(completion.errno));
        }
        record_write_span(
            &mut leased.leased_write_span_ewma_ns,
            self.live_counters.as_ref(),
            completion.completed_at,
            slot.submitted_at,
        );
        slot.completed = true;
        WriterHooks::boundary("leased_frame_completed");
        Ok(())
    }

    fn failed_completion_error(&self, errno: Option<i32>) -> super::TcpError {
        let lost = self
            .live_writer
            .as_ref()
            .is_some_and(|writer| writer.completion_controller_lost(errno));
        resume::classify_io_error(LiveIoError::UnknownWrite, errno, lost)
    }

    /// Release every completed slot as its own completion lands. A completed
    /// write is durable under the native contract. The ring keeps the slot
    /// until the contiguous front passes it, so adoption and `written_end` stay
    /// contiguous.
    fn release_completed_slots(&mut self, released: &mut Vec<(u64, Receipts)>) {
        let counters = self.live_counters.as_ref();
        let released_members = &mut self.live_leased.released_members;
        let ring = &mut self.live_leased.slots;
        let len = ring.slots.len() as u64;
        for seq in ring.release_seq..ring.next_seq {
            let Some(slot) = ring.slots[(seq % len) as usize].as_mut() else {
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
    }

    /// Move each extent's written end over the released front of the ring.
    fn advance_written_end(&mut self) {
        while let Some(front) = self.live_leased.slots.front() {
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
            // Prefix order within one grant: this is the only writer of
            // `written_end`, and it stops at the first incomplete front.
            extent.written_end = front.end;
            extent.acknowledged = front.prefix;
            self.live_leased.slots.drop_front();
        }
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
                            // whether the next break is a data break.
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
