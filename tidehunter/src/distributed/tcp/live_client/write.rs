use super::*;

impl super::Client {
    /// Exact encoded length, user payload bytes and member count of one owned
    /// frame.
    pub(super) fn frame_shape(group: &crate::distributed::group::LiveFrame) -> (usize, u64, u64) {
        use crate::distributed::codec::Mutation;
        let mut payload_bytes = 0u64;
        let mut members = 0u64;
        for batch in group.batches() {
            members = members.saturating_add(batch.mutations().len() as u64);
            for mutation in batch.mutations() {
                payload_bytes = match mutation {
                    Mutation::Put { key, value, .. } => {
                        payload_bytes.saturating_add((key.len() + value.len()) as u64)
                    }
                    Mutation::Delete { key, .. } => payload_bytes.saturating_add(key.len() as u64),
                    Mutation::DropCells { .. } => payload_bytes,
                };
            }
        }
        (group.len(), payload_bytes, members)
    }

    /// Submit one assembled frame. A queue that cannot be opened for a transient
    /// reason is resumed once (W1): no byte of the frame is on the device yet, so
    /// the retry seals the same bytes into the fresh queue. A failed submission
    /// lost the queue, which the resume refuses.
    ///
    /// Returns the flight id and the two instants of the accepted attempt.
    pub(super) fn submit_leased_frame(
        &mut self,
        offset: u64,
        len: usize,
        queue_empty: bool,
        seal: &mut FrameSeal<'_>,
    ) -> Result<(u64, Instant, Instant), super::TcpError> {
        self.ensure_leased_healthy()?;
        let mut attempt = 1u32;
        loop {
            // Binding the queue verifies the opened namespace and controller.
            // A controller the kernel stopped is a data break like a failed
            // submission, so it takes the same resume before any frame exists.
            if let Err(error) = self.ensure_leased_queue() {
                if attempt < resume::MAX_RESUME_ATTEMPTS && self.break_kind(&error).is_some() {
                    attempt += 1;
                    self.live_leased.probe_unhealed = false;
                    self.record_original_break(BreakKind::Data, "bind_queue", &error);
                    self.resume_after_open_break()?;
                    continue;
                }
                return Err(error);
            }
            let config = self
                .live_config
                .as_ref()
                .ok_or_else(|| super::TcpError::new("live config missing"))?;
            let deadline = Instant::now() + std::time::Duration::from_millis(config.io_timeout_ms);
            let id = self
                .live_leased
                .next_flight_id
                .checked_add(1)
                .ok_or_else(|| super::TcpError::new("leased flight ID exhausted"))?;
            let _ = (config, queue_empty);
            let write = FrameWrite {
                id,
                offset,
                len,
                deadline,
            };
            // Phase 2 self-fence: the lease is the authority on the right to
            // write. It is read directly before the write, because a resume or
            // a queue bind that retried its connect consumes the window. One
            // `Acquire` load, and the loop runs once on the unresumed path.
            self.check_lease()?;
            match self.write_frame(write, seal) {
                Ok(()) => {
                    let submitted_at = Instant::now();
                    self.live_leased.next_flight_id = id;
                    // This queue owes the frame's CQE, so a later rebind must
                    // wait for the flight deque again.
                    self.live_leased.queue_detached = false;
                    return Ok((id, deadline, submitted_at));
                }
                Err(error) => {
                    if attempt < resume::MAX_RESUME_ATTEMPTS && self.break_kind(&error).is_some() {
                        // A failed submission lost the queue itself: a data
                        // break, which the resume refuses with the joined error.
                        self.live_leased.probe_unhealed = false;
                        self.record_original_break(BreakKind::Data, "submit_frame", &error);
                        self.resume_after_break(BreakKind::Data)?;
                    }
                    return Err(error);
                }
            }
        }
    }

    /// One write of one encoded frame into the queue's DMA buffer. The caller
    /// owns the flight bookkeeping; this step only classifies its own errors so
    /// a lost controller stays distinguishable from a rejected command.
    pub(super) fn write_frame(
        &mut self,
        write: FrameWrite,
        seal: &mut FrameSeal<'_>,
    ) -> Result<(), super::TcpError> {
        use crate::distributed::nvmeof::live_io::{LiveIoError, LiveSubmitOutcome};
        use crate::distributed::nvmeof::live_metrics::LiveWriteFailure;
        let FrameWrite {
            id,
            offset,
            len,
            deadline,
        } = write;
        let before = {
            let writer = self
                .live_writer
                .as_mut()
                .ok_or_else(|| super::TcpError::new("live queue missing"))?;
            self.live_leased.hooks.before_write(&mut writer.io);
            writer.io.write_stats()
        };
        // The admission failure below classifies with the same probe as a
        // completion. Borrow the lease field instead of the queue: a disjoint
        // field borrow costs nothing on the frame path, and the probe runs only
        // on a failure.
        let mut buffer = {
            let writer = self
                .live_writer
                .as_mut()
                .ok_or_else(|| super::TcpError::new("live queue missing"))?;
            let lease = writer.lease.as_ref();
            let override_lost = writer.hooks.controller_lost();
            match writer.io.write_buffer(len) {
                Ok(buffer) => buffer,
                Err(error) => {
                    if let Some(counters) = &self.live_counters {
                        counters.record_leased_write_failure(match error {
                            LiveIoError::Full => LiveWriteFailure::Full,
                            _ => LiveWriteFailure::Failed,
                        });
                    }
                    // Buffer admission carries no device errno of its own, but
                    // the queue can refuse the write because its namespace is
                    // gone: the test seam and a dead gendisk report `EIO`
                    // here. The probe still decides the ambiguous class; every
                    // other error is admission backpressure.
                    let lost = lost_controller(&error, None, lease, override_lost);
                    return Err(resume::classify_io_error(error, None, lost));
                }
            }
        };
        // The page bytes and the held frames go into the owned buffer.
        let sealed = match seal {
            FrameSeal::Page { base } => self.live_leased.packed.write_into(*base, &mut buffer),
            FrameSeal::Skip { lead } => {
                let (below, marker) = buffer.split_at_mut(lead.len());
                below.copy_from_slice(lead);
                marker.fill(0);
                marker[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
                Ok(())
            }
        };
        sealed.inspect_err(|_| {
            if let Some(counters) = &self.live_counters {
                counters.record_leased_write_failure(LiveWriteFailure::Failed);
            }
        })?;
        // The buffer owns its allocation, so submitting it hands that
        // allocation to the queue without borrowing the queue here.
        let writer = self
            .live_writer
            .as_mut()
            .ok_or_else(|| super::TcpError::new("live queue missing"))?;
        self.live_leased
            .hooks
            .override_completion(&mut writer.io, id);
        let outcome = buffer.submit_write_buffer(&mut writer.io, id, offset, deadline);
        match outcome {
            Ok(LiveSubmitOutcome::Submitted) => {}
            outcome => {
                if let Some(counters) = &self.live_counters {
                    counters.record_leased_write_failure(match &outcome {
                        Ok(LiveSubmitOutcome::Full) | Err(LiveIoError::Full) => {
                            LiveWriteFailure::Full
                        }
                        Err(LiveIoError::Timeout) => LiveWriteFailure::TimedOut,
                        _ => LiveWriteFailure::Failed,
                    });
                }
                let errno = writer.io.last_write_errno();
                return Err(match outcome {
                    Err(error) => {
                        let lost = writer.pinned_controller_lost(&error);
                        resume::classify_io_error(error, errno, lost)
                    }
                    _ => super::TcpError::new("live leased write admission full"),
                });
            }
        }
        self.live_leased.hooks.write_submitted(
            &mut writer.io,
            id,
            offset,
            len,
            matches!(seal, FrameSeal::Skip { .. }),
        );
        if writer.failed_accounting.is_none()
            && let Some(counters) = &self.live_counters
        {
            writer.failed_accounting = Some(FailedWriteAccounting {
                before,
                counters: counters.clone(),
            });
        }
        self.live_leased
            .hooks
            .delay_write(self.live_config.as_ref());
        Ok(())
    }

    /// Write the 4 KiB tail marker of the extent that is about to stop taking
    /// frames, so the owner's scan can bridge the unused tail.
    ///
    /// The marker consumes the block at the extent's reservation front, above
    /// every frame already in flight, so it is reserved with the same cursor
    /// CAS and released in the same prefix order. It does not wait for those
    /// frames: waiting would serialize a rollover that the slot ring makes
    /// safe, and the marker cannot overtake a frame below it.
    pub(crate) fn write_leased_skip(&mut self) -> Result<(), super::TcpError> {
        let Some(current) = self.live_leased.current.as_ref() else {
            return Ok(());
        };
        if current.cursor() == current.lease.extent.end {
            return Ok(());
        }
        // Peek, do not reserve: the owner consumes the marker as a tail skip
        // beyond the written prefix (`validate_live_extent_close`), not as a
        // declared frame boundary. Advancing the reservation front past it
        // would make every `cursor()`-derived declaration cover a block the
        // owner cannot parse as a frame. No later frame can take these bytes:
        // the extent stops accepting them at the switch that follows.
        let cursor = current.cursor();
        let token = current.lease.extent.token;
        let prefix = current.reserved;
        // Packed frames may end inside a page. The marker is a whole block, so
        // it starts at the next page boundary (design §15.4); everything
        // between the written prefix and that boundary is the zero padding of
        // the last page write.
        let mut marker = crate::distributed::group::packed::page_ceil(cursor);
        // The last page of the extent has no next page: the marker follows the
        // last frame in it, and the page is written again with the same frame
        // bytes. Frames are 8-aligned and the extent ends on a page, so the
        // header fits. No page write is in flight here.
        let mut lead = Vec::new();
        if marker >= current.lease.extent.end {
            marker = crate::distributed::group::packed::page_floor(cursor);
            let len = usize::try_from(cursor - marker)
                .map_err(|_| super::TcpError::new("tail marker offset overflows"))?;
            lead = vec![0; len];
            self.live_leased.packed.write_into(marker, &mut lead)?;
        }
        let offset = marker % current.lease.extent.segment.bytes;
        let (id, deadline, submitted_at) =
            self.submit_leased_frame(offset, 4096, true, &mut FrameSeal::Skip { lead: &lead })?;
        self.live_leased.slots.push(Slot {
            id,
            token,
            start: cursor,
            end: cursor,
            prefix,
            receipts: Receipts::new(),
            members: LeasedMembers::new(),
            deadline,
            submitted_at,
            completed: false,
            released: false,
            frame_len: 0,
            encoded_len: 0,
            payload_bytes: 0,
            frame_members: 0,
        })?;
        // The common rollover has no other frame in flight: reap the marker now,
        // as the pre-slot implementation did, so a failed or timed-out marker
        // poisons the submission itself and the owner reads the tail only after
        // the marker landed. The sink is safe because this is the only slot and
        // a skip carries no receipts. With frames in flight the marker takes
        // its place in the release order instead and is reaped by the worker.
        //
        if self.live_leased.slots.len() == 1 {
            self.drain_leased_flights(&mut Vec::new())?;
        }
        if let Some(counters) = &self.live_counters {
            counters.record_leased_skip();
        }
        Ok(())
    }

    /// Prepares this writer for the last writes of a fail-stop. `false`: its
    /// data path is not known to be sound, so it writes nothing more. No
    /// control exchange of those writes outlives `by`.
    pub(crate) fn begin_stop_writes(&mut self, by: Instant) -> bool {
        if self.live_leased.hooks.crashed() {
            return false;
        }
        if self.live_leased.data_failed
            || self.live_leased.queue_detached
            || self.live_leased.undrained.is_some()
            || self.live_writer_closing
            || !self.live_nvme_configured()
        {
            return false;
        }
        self.live_write_failed = false;
        // A resume reconnects a control session and can take as long as the
        // restart of the owner it waits for.
        self.resume_writes = false;
        self.live_leased.stop_by = Some(by);
        self.reactor.control_cap = Some(by.saturating_duration_since(Instant::now()));
        true
    }

    /// Poisons the writer again after its last writes.
    pub(crate) fn end_stop_writes(&mut self) {
        self.live_write_failed = true;
        self.live_leased.stop_by = None;
        self.reactor.control_cap = None;
    }

    pub(crate) fn take_refused_group(&mut self) -> Option<crate::distributed::group::FrameBatches> {
        self.live_leased.refused.take()
    }
}
