use super::*;

impl Extent {
    /// The reservation front, read once. Only the assembler reserves today, so
    /// this is a plain read on the fast path.
    pub(super) fn cursor(&self) -> u64 {
        // Acquire pairs with the releasing CAS below and with any reader that
        // derives committed bytes from the reservation.
        self.wal_cursor.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Reserve `len` bytes at the front of this grant. `None` when the frame
    /// does not fit: the caller switches or defers, never rewinds (I2).
    ///
    /// Reads rely on it: an index position carries no CRC, so within a
    /// generation an offset is written with one record only. The reservation
    /// only advances, a resume rewrites no frame, and a data break with writes
    /// outstanding fail-stops (#601).
    pub(super) fn reserve(&self, len: u64) -> Option<u64> {
        let mut cursor = self.cursor();
        loop {
            let end = cursor.checked_add(len)?;
            if end > self.lease.extent.end {
                return None;
            }
            match self.wal_cursor.compare_exchange_weak(
                cursor,
                end,
                // AcqRel publishes the reservation and observes a competing
                // one; a failed attempt only needs the fresh value.
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            ) {
                Ok(_) => return Some(cursor),
                Err(actual) => cursor = actual,
            }
        }
    }
}

impl LeasedWriter {
    pub(super) fn note_grant(&self, end: u64) {
        // Relaxed: a hint that publishes no other data.
        self.granted_end
            .fetch_max(end, std::sync::atomic::Ordering::Relaxed);
    }

    pub(super) fn install(&mut self, leased: super::LiveLeased, expected: &super::PartitionConfig) {
        self.note_grant(leased.extent.end);
        // Client.expected is the immutable handshake identity. Retain one config
        // for shared receipt arithmetic, updating only the granted epoch/generation.
        let receipt_config = self.receipt_config.get_or_insert_with(|| expected.clone());
        receipt_config.inventory.epoch = leased.extent.segment.epoch;
        receipt_config.inventory.segment_generation = leased.extent.segment.generation;
        let start = leased.extent.start;
        let token = leased.extent.token;
        let prefixes = std::mem::take(&mut self.prefix_buffers[0]);
        self.prefix_buffers.swap(0, 1);
        self.current = Some(Extent {
            lease: leased,
            queue_bound: false,
            wal_cursor: std::sync::atomic::AtomicU64::new(start),
            written_end: start,
            acknowledged: LeasedPrefix {
                end: start,
                count: 0,
                digest: 0,
            },
            reserved: LeasedPrefix {
                end: start,
                count: 0,
                digest: 0,
            },
            adopted: LeasedPrefix {
                end: start,
                count: 0,
                digest: 0,
            },
            declared_through: start,
            rollover: false,
            prefixes,
        });
        self.packed.reset(token, start);
        // A new grant has its own byte offsets: prior pending waits belong to
        // the retired extent and are not counted.
        self.packed_waits.clear();
    }

    pub(super) fn recycle(&mut self, mut extent: Extent) {
        extent.prefixes.clear();
        let index = if self.prefix_buffers[0].capacity() == 0 {
            0
        } else {
            1
        };
        self.prefix_buffers[index] = extent.prefixes;
    }

    /// Forget the recorded close once `target`'s extent is retired. A close of
    /// another extent, or a stale token, never clears it.
    pub(super) fn clear_pending_close(&mut self, target: PendingTarget, token: [u8; 16]) {
        if self
            .pending_close
            .as_ref()
            .is_some_and(|pending| pending.target == target && pending.token == token)
        {
            self.pending_close = None;
        }
    }
}

/// The mutable grant `token` names. Split out of [`LeasedWriter`] so a caller
/// that still needs another field (the counters) does not borrow the whole
/// state.
pub(super) fn extent_mut<'a>(
    current: &'a mut Option<Extent>,
    closing: &'a mut Option<Extent>,
    token: [u8; 16],
) -> Option<&'a mut Extent> {
    if current
        .as_ref()
        .is_some_and(|extent| extent.lease.extent.token == token)
    {
        return current.as_mut();
    }
    closing
        .as_mut()
        .filter(|extent| extent.lease.extent.token == token)
}

impl Extent {
    /// Completed writes past the frontier of the last adoption request: the
    /// frames a coalesced request would cover and the bytes from that frontier
    /// to the written end. Frames still owing a receipt are not counted; they
    /// lie beyond `written_end` and the owner cannot adopt them yet.
    pub(super) fn adoption_backlog(&self) -> (usize, u64) {
        let frames = self
            .prefixes
            .iter()
            .rev()
            .take_while(|prefix| prefix.end > self.declared_through)
            .filter(|prefix| prefix.end <= self.written_end)
            .count();
        (
            frames,
            self.written_end.saturating_sub(self.declared_through),
        )
    }

    pub(super) fn validate_adoption(
        &mut self,
        pending: PendingAdoption,
        reply: &super::LiveAdopted,
    ) -> Result<(), super::TcpError> {
        let current = &self.lease;
        let adoption = &reply.adoption;
        let submitted_end = self.prefixes.back().map_or(self.adopted.end, |p| p.end);
        // A probe of the closing extent can meet a close the owner already
        // applied, whose reply died with the old session. That is the rollover
        // completing, not a mismatch, but only when the owner adopted the whole
        // prefix this coordinator wrote: anything less would retire an extent
        // that has frames the owner never adopted.
        let rollover_completed = adoption.closed && !pending.close;
        if adoption.token != current.extent.token
            || adoption.adopted_end < pending.through
            || adoption.adopted_end > submitted_end
            || adoption.adopted_end > current.extent.end
            || (adoption.closed != pending.close && !rollover_completed)
            || (rollover_completed
                && (pending.target != PendingTarget::Closing
                    || adoption.adopted_end != self.written_end))
        {
            return Err(super::TcpError::new(
                "leased adoption identity or frontier mismatch",
            ));
        }
        let prefix = if adoption.adopted_end == self.adopted.end {
            self.adopted
        } else {
            *self
                .prefixes
                .iter()
                .find(|p| p.end == adoption.adopted_end)
                .ok_or_else(|| {
                    super::TcpError::new("leased adoption is not a submitted frame boundary")
                })?
        };
        if adoption.receipt_count != prefix.count || adoption.receipt_digest != prefix.digest {
            return Err(super::TcpError::new(
                "leased adoption receipt count or digest mismatch",
            ));
        }
        while self.prefixes.front().is_some_and(|p| p.end <= prefix.end) {
            self.prefixes.pop_front();
        }
        self.adopted = prefix;
        if pending.close && !self.prefixes.is_empty() {
            return Err(super::TcpError::new(
                "closed extent has unadopted submitted frames",
            ));
        }
        Ok(())
    }
}
