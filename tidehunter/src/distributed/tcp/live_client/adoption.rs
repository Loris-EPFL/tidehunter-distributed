use super::*;

/// Frames one asynchronous adoption request coalesces before submission. One
/// owner round validates and publishes this many, so the request and the round
/// have the same bound.
pub(super) const ADOPTION_COALESCE_FRAMES: usize =
    crate::distributed::storage::ADOPTION_ROUND_FRAMES;

/// Bytes one asynchronous adoption request coalesces before submission. Seals,
/// fences, closes and checkpoints adopt synchronously (`adopt_leased_sync`), so
/// a lifecycle event never waits for this threshold.
pub(super) const ADOPTION_COALESCE_BYTES: u64 = 4 * 1024 * 1024;

impl super::Client {
    /// Install the distinct-page bound of the pack layout (design §17.2). The
    /// caller passes `target_inflight` when the document sets it, else the
    /// §19.2 default of two; zero is meaningless and clamped to one.
    pub(crate) fn set_packed_page_inflight(&mut self, limit: usize) {
        self.packed_page_inflight = limit.max(1);
    }

    pub(crate) fn install_leased_extent(
        &mut self,
        leased: super::LiveLeased,
    ) -> Result<(), super::TcpError> {
        if !self.valid_live_extent(&leased, leased.extent.segment.epoch) {
            self.live_write_failed = true;
            return Err(super::TcpError::new(
                "leased extent geometry or identity differs",
            ));
        }
        if let Some(counters) = &self.live_counters {
            counters.record_lease_profile(leased.profile);
        }
        self.live_leased.install(leased, &self.expected);
        // Ask for the successor now, ahead of the switch.
        self.submit_leased_adoption(true)?;
        Ok(())
    }

    pub(super) fn check_leased_adoption(
        &mut self,
        pending: PendingAdoption,
        reply: &super::LiveAdopted,
    ) -> Result<(), super::TcpError> {
        let previous = match pending.target {
            PendingTarget::Current => self.live_leased.current.as_ref(),
            PendingTarget::Closing => self.live_leased.closing.as_ref(),
            PendingTarget::Prelease => None,
        }
        .map_or(0, |extent| extent.adopted.end);
        let extent = match pending.target {
            PendingTarget::Current => self.live_leased.current.as_mut(),
            PendingTarget::Closing => self.live_leased.closing.as_mut(),
            PendingTarget::Prelease => None,
        };
        let result = extent
            .ok_or_else(|| super::TcpError::new("adoption without extent"))?
            .validate_adoption(pending, reply);
        if result.is_err() {
            self.live_write_failed = true;
        }
        if result.is_ok() {
            let adopted_end = reply.adoption.adopted_end;
            if adopted_end > previous {
                // A frame the owner adopted proves the last resume healed the
                // path, so a later flap starts from a fresh budget.
                self.live_leased.resume_consecutive = 0;
            }
            if let Some(counters) = &self.live_counters {
                counters.record_adopt_profile(reply.profile);
            }
        }
        if result.is_ok() {
            self.live_leased
                .hooks
                .close_profile(pending.close, reply.profile);
        }
        result
    }

    pub(crate) fn leased_adoption_pending(&self) -> bool {
        self.live_leased.pending.is_some()
    }

    pub(super) fn ensure_leased_healthy(&self) -> Result<(), super::TcpError> {
        if self.live_write_failed {
            Err(super::TcpError::new("live writer authority is poisoned"))
        } else {
            Ok(())
        }
    }

    /// Retire a closing extent the owner closed. The harvest path and the
    /// resume's declaration both run this one bookkeeping.
    pub(super) fn recycle_closing(&mut self) -> Result<(), super::TcpError> {
        if let Some(closing) = self.live_leased.closing.as_ref()
            && self.live_leased.slots.has_token(closing.lease.extent.token)
        {
            return Err(super::TcpError::new(
                "closed extent still has frames in flight",
            ));
        }
        let closing = self
            .live_leased
            .closing
            .take()
            .ok_or_else(|| super::TcpError::new("closed extent missing"))?;
        let token = closing.lease.extent.token;
        self.live_leased.recycle(closing);
        self.live_leased
            .clear_pending_close(PendingTarget::Closing, token);
        Ok(())
    }

    /// Retire the current extent the owner closed. The final close of the
    /// shutdown drain targets `Current`, and a resume that re-issues its lost
    /// declaration runs the same bookkeeping as the synchronous close.
    pub(super) fn recycle_current(&mut self) -> Result<(), super::TcpError> {
        let Some(current) = self.live_leased.current.as_ref() else {
            return Err(super::TcpError::new("current extent missing"));
        };
        let token = current.lease.extent.token;
        if self.live_leased.slots.has_token(token) {
            return Err(super::TcpError::new(
                "closed extent still has frames in flight",
            ));
        }
        let Some(current) = self.live_leased.current.take() else {
            return Err(super::TcpError::new("current extent missing"));
        };
        self.live_leased.recycle(current);
        self.live_leased
            .clear_pending_close(PendingTarget::Current, token);
        Ok(())
    }

    /// Harvest only; the worker drives the shared reactor before this call.
    pub(crate) fn harvest_leased_adoption(&mut self) -> Result<bool, super::TcpError> {
        self.ensure_leased_healthy()?;
        let Some(pending) = self.live_leased.pending else {
            return Ok(false);
        };
        let extent = match pending.target {
            PendingTarget::Closing => self.live_leased.closing.as_ref(),
            PendingTarget::Current | PendingTarget::Prelease => self.live_leased.current.as_ref(),
        }
        .ok_or_else(|| super::TcpError::new("pending adoption without extent"))?;
        let (epoch, token, end) = (
            extent.lease.extent.segment.epoch,
            extent.lease.extent.token,
            extent.lease.extent.end,
        );
        let result = if pending.target == PendingTarget::Prelease {
            let Some(reply) = self.take_prelease_live_extent(epoch) else {
                return Ok(false);
            };
            reply.and_then(|leased| {
                if leased.extent.start != end {
                    return Err(super::TcpError::new(
                        "preleased extent identity or continuity differs",
                    ));
                }
                if let Some(counters) = &self.live_counters {
                    counters.record_lease_profile(leased.profile);
                    counters.record_extent_prelease();
                }
                let Some(leased) = self.live_leased.hooks.keep_prelease(leased) else {
                    return Ok(());
                };
                self.live_leased.note_grant(leased.extent.end);
                self.live_leased.next = Some(leased);
                Ok(())
            })
        } else {
            let Some(reply) = self.take_adopt_live_extent(token, pending.through, pending.close)
            else {
                return Ok(false);
            };
            reply.and_then(|reply| self.check_leased_adoption(pending, &reply))
        };
        self.live_leased.pending = None;
        let started = self.live_leased.pending_started.take();
        if result.is_err() {
            self.live_write_failed = true;
        }
        if result.is_ok() {
            WriterHooks::adoption(pending.target != PendingTarget::Prelease, false);
            if pending.target != PendingTarget::Prelease
                && let (Some(started), Some(counters)) = (started, &self.live_counters)
            {
                counters.record_timing(
                    LiveTimingStage::AdoptionAsync,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    1,
                );
            }
            if pending.target == PendingTarget::Closing && pending.close {
                self.recycle_closing()?;
            } else if pending.target != PendingTarget::Prelease {
                let extent = match pending.target {
                    PendingTarget::Current => self.live_leased.current.as_mut(),
                    PendingTarget::Closing => self.live_leased.closing.as_mut(),
                    PendingTarget::Prelease => None,
                }
                .ok_or_else(|| super::TcpError::new("adopted extent missing"))?;
                extent.declared_through = extent.declared_through.max(extent.adopted.end);
            }
        }
        if result.is_ok() {
            self.attach_next_file();
        }
        result.map(|()| true)
    }

    /// Called after delivering the frame receipts. A busy control slot is not an
    /// error: the next pass submits the accumulated prefix when it becomes free.
    /// `flush` submits the whole written prefix now; a lifecycle event (seal,
    /// fence, close, checkpoint) uses it so adoption never lags that event.
    /// The periodic write path passes `false` and coalesces a bounded prefix.
    pub(crate) fn submit_leased_adoption(&mut self, flush: bool) -> Result<(), super::TcpError> {
        self.ensure_leased_healthy()?;
        let Some(target) = self.adoption_target(flush) else {
            // Nothing is unadopted, so a queued intent is stale.
            self.live_leased.pending_intent = None;
            return Ok(());
        };
        if self.live_leased.pending.is_some() {
            // Adoption work is ready but the previous round still owns the
            // control slot: this request waits behind that owner round. A
            // prelease is a lease request, not an adoption, and is not counted.
            if target != PendingTarget::Prelease {
                self.arm_adoption_intent();
            }
            return Ok(());
        }
        let extent = match target {
            PendingTarget::Closing => self.live_leased.closing.as_ref(),
            PendingTarget::Current | PendingTarget::Prelease => self.live_leased.current.as_ref(),
        }
        .ok_or_else(|| super::TcpError::new("adoption work without an extent"))?;
        let close = target == PendingTarget::Closing;
        // The owner is never asked to read a range the coordinator has not
        // proven: `written_end` is that contiguous proven prefix.
        let through = extent.written_end;
        let (epoch, token) = (extent.lease.extent.segment.epoch, extent.lease.extent.token);
        let frames = if target == PendingTarget::Current {
            extent.adoption_backlog().0
        } else {
            0
        };
        let result = if target == PendingTarget::Prelease {
            self.submit_prelease_live_extent(epoch, token)
        } else {
            self.submit_adopt_live_extent(epoch, token, through, close)
        };
        match result {
            Ok(true) => {
                WriterHooks::adoption(target != PendingTarget::Prelease, true);
                let intent = self.live_leased.pending_intent.take();
                if let (Some(intent), Some(counters)) = (intent, &self.live_counters) {
                    counters.record_adoption_queue_wait(super::elapsed_ns(intent));
                }
                self.live_leased.pending_started = Some(Instant::now());
                self.live_leased.pending = Some(PendingAdoption {
                    through,
                    close,
                    target,
                });
                if target != PendingTarget::Prelease {
                    let extent = if target == PendingTarget::Closing {
                        self.live_leased.closing.as_mut()
                    } else {
                        self.live_leased.current.as_mut()
                    }
                    .ok_or_else(|| super::TcpError::new("submitted extent missing"))?;
                    extent.declared_through = through;
                }
                if let Some(counters) = &self.live_counters {
                    counters.record_metadata_request();
                    if target != PendingTarget::Prelease {
                        counters.record_adoption(false);
                    }
                    if frames != 0 {
                        counters.record_adoption_frontier(frames);
                    }
                }
                Ok(())
            }
            Ok(false) => {
                // The exclusive control slot is busy. Keep one intent per
                // adoption request, so the wait starts at the first refusal.
                if target != PendingTarget::Prelease {
                    self.arm_adoption_intent();
                }
                Ok(())
            }
            Err(error) => {
                self.live_leased.pending_intent = None;
                self.live_write_failed = true;
                Err(error)
            }
        }
    }

    /// The adoption this writer owes now: a closing extent first, then frames
    /// written past the declared frontier. `None` when nothing is unadopted, so
    /// an armed queue-wait intent is stale. A periodic request waits for
    /// `ADOPTION_COALESCE_FRAMES` frames or `ADOPTION_COALESCE_BYTES` bytes;
    /// `flush` drops that threshold for a lifecycle event.
    pub(super) fn adoption_target(&self, flush: bool) -> Option<PendingTarget> {
        if let Some(closing) = self.live_leased.closing.as_ref() {
            // A close declares the extent's written prefix. A slot still in
            // flight was submitted above that prefix, so the owner must not
            // retire the grant before the release walk proves it.
            if self.live_leased.slots.has_token(closing.lease.extent.token) {
                return None;
            }
            return Some(PendingTarget::Closing);
        }
        let current = self.live_leased.current.as_ref()?;
        if self.live_leased.next.is_none() {
            return Some(PendingTarget::Prelease);
        }
        let (frames, bytes) = current.adoption_backlog();
        if bytes == 0 {
            return None;
        }
        (flush || frames >= self.adoption_coalesce_frames() || bytes >= ADOPTION_COALESCE_BYTES)
            .then_some(PendingTarget::Current)
    }

    /// Frames a periodic adoption request waits for. Test builds may pin it.
    pub(super) fn adoption_coalesce_frames(&self) -> usize {
        self.live_leased
            .hooks
            .coalesce_frames()
            .unwrap_or(ADOPTION_COALESCE_FRAMES)
    }

    /// Starts the queue wait of one adoption request at its first refusal,
    /// whether the refusal came from an in-flight round or a busy control slot.
    pub(super) fn arm_adoption_intent(&mut self) {
        if self.live_leased.pending_intent.is_some() {
            return;
        }
        self.live_leased.pending_intent = Some(Instant::now());
        if let Some(counters) = &self.live_counters {
            counters.record_adoption_queue_deferral();
        }
    }

    pub(super) fn wait_leased_adoption(&mut self) -> Result<(), super::TcpError> {
        // The existing control slot has a deadline; progress enforces it.
        if let Some(by) = self.live_leased.stop_by {
            self.bound_control_reply(by);
        }
        while self.live_leased.pending.is_some() {
            self.progress_session()?;
            self.harvest_leased_adoption()?;
            if self.live_leased.pending.is_some() {
                self.pause_session_poll()?;
            }
        }
        Ok(())
    }

    pub(super) fn wait_closing_extent(
        &mut self,
        require_next: bool,
    ) -> Result<(), super::TcpError> {
        while self.live_leased.closing.is_some()
            || (require_next && self.live_leased.next.is_none())
        {
            // Every caller settles its frames first. A close cannot be
            // declared while one is in flight, so waiting here would never
            // make progress: name the invariant instead of spinning.
            if self
                .live_leased
                .closing
                .as_ref()
                .is_some_and(|closing| self.live_leased.slots.has_token(closing.lease.extent.token))
            {
                return Err(super::TcpError::new(
                    "closing extent still has frames in flight",
                ));
            }
            self.submit_leased_adoption(true)?;
            if let Some(by) = self.live_leased.stop_by {
                self.bound_control_reply(by);
            }
            self.progress_session()?;
            self.harvest_leased_adoption()?;
            if self.live_leased.closing.is_some()
                || (require_next && self.live_leased.next.is_none())
            {
                self.pause_session_poll()?;
            }
        }
        Ok(())
    }

    pub(super) fn adopt_leased_sync(&mut self, close: bool) -> Result<(), super::TcpError> {
        self.ensure_leased_healthy()?;
        self.wait_leased_adoption()?;
        let Some(current) = &self.live_leased.current else {
            return Ok(());
        };
        let (epoch, token) = (
            current.lease.extent.segment.epoch,
            current.lease.extent.token,
        );
        let through = current.written_end;
        let pending = PendingAdoption {
            through,
            close,
            target: PendingTarget::Current,
        };
        // Record the declaration before the request, so a lost reply leaves
        // exactly what a resume must re-issue.
        if close {
            self.live_leased.pending_close = Some(PendingClose {
                target: PendingTarget::Current,
                epoch,
                token,
                through,
            });
        }
        if let Some(counters) = &self.live_counters {
            counters.record_metadata_request();
            counters.record_adoption(true);
        }
        let reply = self.adopt_live_extent(epoch, token, through, close)?;
        self.check_leased_adoption(pending, &reply)?;
        WriterHooks::boundary("leased_adoption_completed");
        if let Some(current) = self.live_leased.current.as_mut() {
            current.declared_through = current.written_end;
        }
        if close && let Some(current) = self.live_leased.current.take() {
            self.live_leased.recycle(current);
        }
        if close {
            self.live_leased
                .clear_pending_close(PendingTarget::Current, token);
        }
        Ok(())
    }
}
