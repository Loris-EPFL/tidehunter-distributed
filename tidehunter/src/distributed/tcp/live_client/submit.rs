use super::*;

impl super::Client {
    pub(crate) fn submit_leased_group(
        &mut self,
        epoch: u64,
        batches: impl crate::distributed::group::IntoFrameBatches,
        queue_empty: bool,
    ) -> Result<LeasedSubmit, super::TcpError> {
        let batches = batches.into_frame_batches();
        let result = self.submit_leased_group_inner(epoch, batches, queue_empty);
        if result.is_err() {
            self.live_write_failed = true;
            // A control step hands its group back; any other refusal is about
            // this writer's own frames or queue.
            self.live_leased.data_failed |= self.live_leased.refused.is_none();
        }
        result
    }

    pub(super) fn submit_leased_group_inner(
        &mut self,
        epoch: u64,
        batches: crate::distributed::group::FrameBatches,
        queue_empty: bool,
    ) -> Result<LeasedSubmit, super::TcpError> {
        use crate::distributed::frame;
        use crate::distributed::group::LiveFrame;
        use crate::distributed::nvmeof::live_storage::extend_live_receipt_digest;
        self.ensure_leased_healthy()?;
        if self.live_writer_closing || !self.live_nvme_configured() {
            return Err(super::TcpError::new(
                "leased writer admission is closed or mode differs",
            ));
        }
        if batches.iter().any(|batch| batch.version().epoch != epoch) {
            return Err(super::TcpError::new(
                "leased batch epoch differs from stream",
            ));
        }
        // Adoption refuses a break of this order only after native
        // may have confirmed the frame, so refuse it before it is written.
        if let Some(first) = batches.first()
            && self
                .live_leased
                .framed
                .is_some_and(|last| (epoch, first.version().sequence) <= last)
        {
            self.live_write_failed = true;
            return Err(super::TcpError::new(
                "leased batch sequence is not above the last framed one; reopen required",
            ));
        }
        let last_framed = batches
            .last()
            .map(|batch| (epoch, batch.version().sequence));
        // Keep ownership of immutable members, but encode only in the queue buffer.
        let group = LiveFrame::new(batches, self.expected.group_limits)
            .map_err(super::TcpError::component)?;
        let frame_len = group.len();
        if frame_len as u64 > self.expected.fragment_bytes {
            return Err(super::TcpError::new("leased frame exceeds the fragment"));
        }
        if self.live_leased.slots.len() == self.leased_write_window()
            || self.live_leased.slots.is_full()
            || (!self.live_leased.slots.is_empty()
                && (self
                    .live_writer
                    .as_ref()
                    .is_some_and(|writer| !writer.io.has_credit(frame_len))
                    || self
                        .live_leased
                        .current
                        .as_ref()
                        .is_some_and(|current| current.prefixes.len() == PREFIX_HISTORY_LIMIT)))
        {
            return Ok(LeasedSubmit::Deferred(group.into_batches()));
        }
        if self
            .live_leased
            .current
            .as_ref()
            .is_some_and(|current| current.prefixes.len() == PREFIX_HISTORY_LIMIT)
        {
            if let Err(error) = self.settle_leased_extent(&mut Vec::new()) {
                self.live_leased.refused = Some(group.into_batches());
                return Err(error);
            }
            if let Some(counters) = &self.live_counters {
                counters.record_adoption_history_full_settle();
            }
        }
        if let Some(current) = &self.live_leased.current
            && current.lease.extent.segment.epoch != epoch
        {
            return Err(super::TcpError::new("leased extent epoch differs"));
        }
        if self.live_leased.current.is_none() {
            if let Some(counters) = &self.live_counters {
                counters.record_metadata_request();
                counters.record_lease_exchange();
            }
            // One identity for the call: the retry after a lost reply gets the
            // extent the owner already granted.
            let request: [u8; 16] = rand::random();
            let installed = self
                .leased_step(BreakKind::Session, "lease_extent", |client| {
                    client.live_leased.hooks.fail_lease()?;
                    let leased = client.lease_live_extent_as(epoch, request)?;
                    client.live_leased.hooks.lose_lease_reply(leased)
                })
                .and_then(|leased| {
                    self.leased_step(BreakKind::Session, "install_extent", |client| {
                        client.install_leased_extent(leased.clone())
                    })
                });
            if let Err(error) = installed {
                self.live_leased.refused = Some(group.into_batches());
                return Err(error);
            }
            if let Some(counters) = &self.live_counters {
                counters.record_extent_lease();
            }
        } else if self.live_leased.current.as_ref().is_some_and(|current| {
            // A decided packed rollover retires the grant even for a frame
            // that would still fit: appending it would move the settle
            // predicate while the switch waits for that predicate.
            current.rollover || frame_len as u64 > current.lease.extent.end - current.cursor()
        }) {
            // A packed page write outlives the frame that opened it: its slot
            // stays in the ring until the CQE, and bytes appended above the
            // written frontier are not on disk yet. Retiring the grant now
            // would rebind a queue that still owns DMA, and its tail marker
            // would sit above a hole the owner cannot scan. Write the open
            // page, then wait one harvest turn until nothing is owed. This is
            // a state predicate, never a delay: every deferred turn flushes.
            {
                self.flush_packed_page()?;
                let writing = !self.live_leased.packed.inflight.is_empty();
                let unwritten =
                    self.live_leased.packed.appended_end() > self.live_leased.packed.written_end;
                let owed = self.live_leased.current.as_ref().is_some_and(|current| {
                    self.live_leased.slots.has_token(current.lease.extent.token)
                });
                if writing || unwritten || owed {
                    if let Some(current) = self.live_leased.current.as_mut() {
                        current.rollover = true;
                    }
                    if let Some(counters) = &self.live_counters {
                        counters.record_extent_switch_wait();
                    }
                    return Ok(LeasedSubmit::Deferred(group.into_batches()));
                }
            }
            let started = std::time::Instant::now();
            if self.live_leased.closing.is_some() || self.live_leased.next.is_none() {
                if let Some(counters) = &self.live_counters {
                    counters.record_extent_switch_wait();
                }
                // No frame is in flight, so this thread can drive the prelease
                // or the previous close itself, exactly as the serial submit
                // did. With slots in flight the same step would need a harvest
                // this thread cannot do, so it defers and the worker's next
                // turn drives the adoption.
                if !self.live_leased.slots.is_empty() {
                    return Ok(LeasedSubmit::Deferred(group.into_batches()));
                }
                if let Err(error) = self.leased_step(BreakKind::Session, "wait_closing", |client| {
                    client.wait_closing_extent(true)
                }) {
                    self.live_leased.refused = Some(group.into_batches());
                    return Err(error);
                }
                if self.live_leased.closing.is_some() || self.live_leased.next.is_none() {
                    return Ok(LeasedSubmit::Deferred(group.into_batches()));
                }
            }
            let Some(next) = self.live_leased.next.take() else {
                return Err(super::TcpError::new("preleased extent missing"));
            };
            // A successor in another namespace or file cannot share the bound
            // queue: rebinding with closing frames still owed CQEs is not
            // allowed, so wait for the release walk to empty the ring.
            if !self
                .live_writer
                .as_ref()
                .is_some_and(|writer| writer.matches(&next.binding))
                && !self.live_leased.slots.is_empty()
            {
                self.live_leased.next = Some(next);
                if let Some(counters) = &self.live_counters {
                    counters.record_extent_switch_wait();
                }
                return Ok(LeasedSubmit::Deferred(group.into_batches()));
            }
            self.leased_step(BreakKind::Session, "extent_switch_skip", |client| {
                client.write_leased_skip()
            })?;
            let current = self
                .live_leased
                .current
                .take()
                .ok_or_else(|| super::TcpError::new("lease missing"))?;
            if next.extent.start != current.lease.extent.end {
                return Err(super::TcpError::new("next leased extent is not contiguous"));
            }
            self.live_leased.closing = Some(current);
            if let Some(pending) = self.live_leased.pending.as_mut() {
                // An adoption already in flight still belongs to the old
                // extent; its proof must never touch the new prefix ring.
                if pending.target == PendingTarget::Current {
                    pending.target = PendingTarget::Closing;
                }
            }
            self.live_leased.install(next, &self.expected);
            if let Some(counters) = &self.live_counters {
                counters.record_extent_lease();
                counters.record_timing(
                    crate::distributed::nvmeof::live_metrics::LiveTimingStage::ExtentSwitch,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    1,
                );
            }
            WriterHooks::boundary("leased_extent_switched");
            // The tail marker took the last free slot of the window. The new
            // grant is installed, so the retry only needs the next harvest;
            // submitting here would exceed the queue's bound write pool.
            if self.live_leased.slots.len() >= self.leased_write_window()
                || self.live_leased.slots.is_full()
            {
                return Ok(LeasedSubmit::Deferred(group.into_batches()));
            }
        }
        // Shape evidence of this frame, taken before the copies so it describes
        // exactly the bytes and members that are sealed.
        let (frame_encoded_len, frame_payload_bytes, frame_members) = Self::frame_shape(&group);
        let current = self
            .live_leased
            .current
            .as_ref()
            .ok_or_else(|| super::TcpError::new("lease missing"))?;
        let token = current.lease.extent.token;
        // Bytes before position: the frame is encoded and submitted at
        // the reservation front, and only its successful submission reserves
        // the range with one CAS. A resume that runs inside the submission
        // (a lost queue open or a rebind) therefore still sees `cursor()` as
        // the written prefix, not a range whose frame is still owed.
        let cursor = current.cursor();
        if frame_len as u64 > current.lease.extent.end - cursor {
            return Err(super::TcpError::new("frame does not fit granted extent"));
        }
        self.live_leased
            .hooks
            .frame_sealed(cursor, current.lease.extent.segment.bytes, frame_len);
        let end = cursor
            .checked_add(frame_len as u64)
            .ok_or_else(|| super::TcpError::new("leased write offset overflow"))?;
        let position = crate::WalPosition::new(cursor, frame_len as u32);
        let stream = frame::Stream {
            database: self.expected.inventory.database,
            partition: self.expected.partition,
            epoch,
        };
        let mut prefix = current.reserved;
        prefix.end = end;
        let mut receipts = Receipts::with_capacity(group.batches().len());
        let receipt_config = self
            .live_leased
            .receipt_config
            .as_ref()
            .ok_or_else(|| super::TcpError::new("leased receipt configuration missing"))?;
        for (batch, member_offset) in group.batches().iter().zip(group.batch_offsets()) {
            let position =
                crate::distributed::storage::member_position(position, member_offset, batch);
            let appended =
                crate::distributed::storage::receipt_for(receipt_config, batch, position);
            let receipt = self.check_receipt(
                batch,
                super::Receipt {
                    id: appended.id(),
                    version: appended.version(),
                    address: appended.address(),
                },
            )?;
            prefix.count = prefix
                .count
                .checked_add(1)
                .ok_or_else(|| super::TcpError::new("leased receipt count overflow"))?;
            receipts.push(receipt);
        }
        // Bind the queue before the prefix or this frame's slot exists. A rebind
        // refuses to replace a queue that still owns DMA, and the slot below is a
        // record for a page write that has not been submitted yet, so it must
        // never be the reason that check fires after a switch. A definitive
        // controller rejection here is resumed before any byte of this frame is
        // reserved or recorded.
        if let Err(error) = self.ensure_leased_queue() {
            self.resume_leased_queue_open(error, "bind_queue")?;
        }
        // The exact frame is appended at the reservation front, bytes before
        // position, and the page write is deferred until the flush policy
        // says so. The frame's slot is completed by that page write.
        let id = self
            .live_leased
            .next_flight_id
            .checked_add(1)
            .ok_or_else(|| super::TcpError::new("leased flight ID exhausted"))?;
        self.live_leased.next_flight_id = id;
        self.live_leased.framed = last_framed;
        let frame_crc = self.live_leased.packed.append(cursor, &group, &stream)?;
        prefix.digest = extend_live_receipt_digest(prefix.digest, frame_crc);
        self.live_leased.hooks.corrupt_digest(&mut prefix.digest);
        // Record before submission: owner self-adoption may observe a complete
        // frame before the initiator has harvested its CQE.
        self.live_leased
            .current
            .as_mut()
            .ok_or_else(|| super::TcpError::new("lease missing"))?
            .prefixes
            .push_back(prefix);
        let current = self
            .live_leased
            .current
            .as_mut()
            .ok_or_else(|| super::TcpError::new("lease missing"))?;
        match current.reserve(frame_len as u64) {
            Some(reserved) if reserved == cursor => {}
            _ => {
                return Err(super::TcpError::new(
                    "leased reservation moved under a single sealer",
                ));
            }
        }
        current.reserved = prefix;
        if let Some(queue) = self.live_leased.reservations.as_mut() {
            queue.extend(receipts.iter().map(|receipt| {
                let appended = receipt.appended();
                (appended.version(), appended.address())
            }));
        }
        let now = Instant::now();
        let io_timeout_ms = self
            .live_config
            .as_ref()
            .ok_or_else(|| super::TcpError::new("live config missing"))?
            .io_timeout_ms;
        let deadline = now + std::time::Duration::from_millis(io_timeout_ms);
        self.live_leased.slots.push(Slot {
            id,
            token,
            start: cursor,
            end,
            prefix,
            receipts,
            members: LeasedMembers::new(),
            deadline,
            submitted_at: now,
            completed: false,
            released: false,
            frame_len,
            encoded_len: frame_encoded_len,
            payload_bytes: frame_payload_bytes,
            frame_members,
        })?;
        if let Some(counters) = &self.live_counters {
            counters.record_max_leased_in_flight(self.live_leased.slots.len() as u64);
        }
        // The trigger counts the bytes no submission covers yet: bytes
        // below an in-flight write's fill point wait for its completion,
        // and a page's worth above it starts a fresh page write at once.
        let unwritten = self.live_leased.packed.unwritten_bytes();
        let flush_due =
            queue_empty || unwritten >= crate::distributed::group::packed::PACKED_PAGE_BYTES;
        if flush_due && self.live_leased.packed.can_flush(self.packed_page_inflight) {
            self.flush_packed_page()?;
        } else {
            // The frame's page write was not issued now. Attribute the wait
            // to the gate that stopped it: the accumulation policy or
            // an in-flight page write blocking a due flush. The flush
            // that submits this frame's last byte resolves it.
            let kind = if flush_due {
                PackedWaitKind::Overlap
            } else {
                PackedWaitKind::Accumulation
            };
            self.live_leased.packed_waits.push(PackedWait {
                end,
                started: now,
                kind,
            });
        }
        if let Some(counters) = &self.live_counters {
            // The one seal-shape sample of this frame, after the page write
            // this submission may have started: the flights count includes
            // it, as the worker's post-return sample did. The members are
            // the mutation values the frame sealed, not its batch count.
            counters
                .record_leased_frame_shape(frame_members, self.leased_frames_in_flight() as u64);
        }
        self.live_leased.corrupt_adoption_token();
        Ok(LeasedSubmit::Submitted(id))
    }
}
