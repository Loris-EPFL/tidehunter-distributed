use super::*;

/// A frame above this size is held for the page writes that cover it; a
/// smaller one is encoded into the page buffer.
pub(super) const HELD_FRAME_MIN: usize = 64 * 1024;

impl HeldFrame {
    pub(super) fn end(&self) -> u64 {
        self.at + self.len
    }
}

impl PackedPages {
    /// Index in `buffer[head..]` of the byte at `offset`, which `start` is at
    /// or below: the buffered bytes from `start` to it, held frames skipped.
    pub(super) fn index(&self, offset: u64) -> u64 {
        let held: u64 = self
            .held
            .iter()
            .map(|held| {
                held.end()
                    .min(offset)
                    .saturating_sub(held.at.max(self.start))
            })
            .sum();
        offset - self.start - held
    }

    pub(super) fn reset(&mut self, token: [u8; 16], start: u64) {
        self.token = token;
        self.start = start;
        self.head = 0;
        self.filled = 0;
        self.held.clear();
        self.appended_end = start;
        self.written_end = start;
        self.inflight.clear();
        self.done.clear();
        self.flushed_through = start;
    }

    /// Highest appended byte covered by submitted page writes with no
    /// unsubmitted hole below it. A submitted write copies its bytes at
    /// submission, so an in-flight write closes a wait before its CQE. A write
    /// above an uncovered hole does not advance the frontier past it.
    pub(super) fn submitted_frontier(&self) -> u64 {
        let mut frontier = self.written_end;
        for _ in 0..=self.done.len() + self.inflight.len() {
            let mut advanced = false;
            for &(start, end) in &self.done {
                if start <= frontier && end > frontier {
                    frontier = end;
                    advanced = true;
                }
            }
            for write in &self.inflight {
                if write.start <= frontier && write.through > frontier {
                    frontier = write.through;
                    advanced = true;
                }
            }
            if !advanced {
                break;
            }
        }
        frontier.min(self.appended_end)
    }

    /// Absolute offset at which the next frame starts.
    pub(super) fn appended_end(&self) -> u64 {
        self.appended_end
    }

    /// Append one exact frame at `cursor`. The caller has already reserved
    /// `cursor` in the extent, so the bytes here are exactly the bytes the
    /// reservation names. A frame up to `HELD_FRAME_MIN` is encoded here; a
    /// larger one is held instead. Returns the frame CRC.
    pub(super) fn append(
        &mut self,
        cursor: u64,
        frame: &crate::distributed::group::LiveFrame,
        stream: &crate::distributed::frame::Stream,
    ) -> Result<u32, super::TcpError> {
        if self.filled == 0 && self.held.is_empty() {
            if !cursor.is_multiple_of(crate::distributed::group::packed::PACKED_PAGE_BYTES) {
                return Err(super::TcpError::new(
                    "packed page buffer starts off a page boundary",
                ));
            }
            self.start = cursor;
        }
        if cursor != self.appended_end {
            return Err(super::TcpError::new(
                "packed append moved the write frontier",
            ));
        }
        let frame_end = cursor
            .checked_add(frame.len() as u64)
            .ok_or_else(|| super::TcpError::new("packed frame end overflow"))?;
        if frame.len() > HELD_FRAME_MIN {
            let crc = frame.crc(stream, cursor);
            self.held.push(HeldFrame {
                at: cursor,
                len: frame.len() as u64,
                frame: frame.clone(),
                crc,
            });
            self.appended_end = frame_end;
            return Ok(crc);
        }
        let at = self.filled;
        let end = at
            .checked_add(frame.len())
            .ok_or_else(|| super::TcpError::new("packed page buffer overflow"))?;
        // Zeroes only the growth past the high-water mark: the seal writes
        // every byte of the frame, padding included.
        if self.buffer.len() < end {
            self.buffer.resize(end, 0);
        }
        frame
            .encode_into(stream, cursor, &mut self.buffer[at..end])
            .map_err(super::TcpError::component)?;
        self.filled = end;
        self.appended_end = frame_end;
        Ok(crate::distributed::frame::header_crc(&self.buffer[at..]))
    }

    /// Fill `out` with the pages of the write at `base`: the appended bytes it
    /// covers, and zeros after them.
    pub(super) fn write_into(&self, base: u64, out: &mut [u8]) -> Result<(), super::TcpError> {
        let lost = || super::TcpError::new("packed page write is no longer buffered");
        if base < self.start {
            return Err(lost());
        }
        let through = self.appended_end.min(base + out.len() as u64);
        // The buffered bytes from `from` on, into `out`.
        let buffered = |from: u64, out: &mut [u8]| {
            let at = self.head + self.index(from) as usize;
            let bytes = self.buffer[..self.filled]
                .get(at..at + out.len())
                .ok_or_else(lost)?;
            out.copy_from_slice(bytes);
            Ok::<_, super::TcpError>(())
        };
        let local = |offset: u64| (offset - base) as usize;
        let mut next = base;
        for held in &self.held {
            let (from, to) = (held.at.max(base), held.end().min(through));
            if from >= to {
                continue;
            }
            buffered(next, &mut out[local(next)..local(from)])?;
            held.frame
                .encode_range_into(
                    held.at,
                    held.crc,
                    (from - held.at) as usize,
                    &mut out[local(from)..local(to)],
                )
                .map_err(super::TcpError::component)?;
            next = to;
        }
        if next < through {
            buffered(next, &mut out[local(next)..local(through)])?;
        }
        out[local(through)..].fill(0);
        Ok(())
    }

    /// The page range the next flush writes: whole pages covering the lowest
    /// appended byte not covered by a completed write, capped by the queue's
    /// write bound. `None` when nothing is uncovered or every such page
    /// overlaps an in-flight write, so a page is never written twice at the
    /// same time.
    ///
    /// A range above a covered interval may be written while a lower hole is
    /// blocked by an in-flight write; the two are disjoint pages. A hole below
    /// a higher in-flight write is writable as soon as its own page is free,
    /// even while that higher write still covers the appended frontier.
    pub(super) fn flush_range(&self, limit: usize, max_write: u64) -> Option<(u64, u64)> {
        if self.inflight.len() >= limit || self.written_end >= self.appended_end {
            return None;
        }
        let page = crate::distributed::group::packed::PACKED_PAGE_BYTES;
        let max_write = max_write / page * page;
        if max_write == 0 {
            return None;
        }
        let mut cursor = self.written_end;
        for &(done_start, done_end) in &self.done {
            if done_end <= cursor {
                continue;
            }
            if done_start > cursor {
                let gap_end = done_start.min(self.appended_end);
                if gap_end > cursor
                    && let Some(range) = self.writable_pages(
                        crate::distributed::group::packed::page_floor(cursor),
                        crate::distributed::group::packed::page_ceil(gap_end),
                        max_write,
                    )
                {
                    return Some(range);
                }
                if gap_end >= self.appended_end {
                    return None;
                }
            }
            cursor = cursor.max(done_end);
            if cursor >= self.appended_end {
                return None;
            }
        }
        if cursor < self.appended_end {
            return self.writable_pages(
                crate::distributed::group::packed::page_floor(cursor),
                crate::distributed::group::packed::page_ceil(self.appended_end),
                max_write,
            );
        }
        None
    }

    /// The lowest whole-page range inside `[start, end)` that overlaps no
    /// in-flight page write, capped at `max_write` bytes.
    pub(super) fn writable_pages(
        &self,
        mut start: u64,
        end: u64,
        max_write: u64,
    ) -> Option<(u64, u64)> {
        if start >= end {
            return None;
        }
        for _ in 0..=self.inflight.len() {
            if start >= end {
                return None;
            }
            let mut blocking: Option<(u64, u64)> = None;
            for write in &self.inflight {
                if write.start < end
                    && write.end > start
                    && blocking.is_none_or(|(low, _)| write.start < low)
                {
                    blocking = Some((write.start, write.end));
                }
            }
            let Some((blocked_start, blocked_end)) = blocking else {
                let limit = start.saturating_add(max_write).min(end);
                return (limit > start).then_some((start, limit));
            };
            if blocked_start > start {
                let limit = blocked_start.min(end).min(start.saturating_add(max_write));
                if limit > start {
                    return Some((start, limit));
                }
            }
            start = start.max(blocked_end);
        }
        None
    }

    /// Whether a flush can run now.
    pub(super) fn can_flush(&self, limit: usize) -> bool {
        self.flush_range(limit, u64::MAX).is_some()
    }

    /// Bytes above every submitted write's fill point. A new flush adds them;
    /// bytes below that point wait for an in-flight write's completion.
    pub(super) fn unwritten_bytes(&self) -> u64 {
        let covered = self
            .inflight
            .iter()
            .map(|write| write.through)
            .max()
            .unwrap_or(self.written_end)
            .max(self.written_end);
        self.appended_end.saturating_sub(covered)
    }

    /// Record one completed page write and advance the contiguous written
    /// frontier over every completed interval it now touches. Returns the entry
    /// that completed, or `None` when `id` is not in flight.
    pub(super) fn complete(&mut self, id: u64) -> Option<PackedPendingWrite> {
        let index = self.inflight.iter().position(|write| write.id == id)?;
        let entry = self.inflight.remove(index);
        let (mut low, mut high) = (entry.start, entry.through);
        let mut index = 0;
        while index < self.done.len() {
            let (done_start, done_through) = self.done[index];
            if done_through < low || done_start > high {
                index += 1;
            } else {
                low = low.min(done_start);
                high = high.max(done_through);
                // `done` stays sorted: `flush_range` and `covers` walk it in
                // order, so a removal must not move the last interval in front.
                self.done.remove(index);
            }
        }
        if low <= self.written_end {
            self.written_end = self.written_end.max(high);
        } else {
            self.done.push((low, high));
            self.done.sort_unstable();
        }
        Some(entry)
    }

    /// Whether every byte of `[start, end)` is covered by a completed page
    /// write. Intervals are disjoint and sorted, so one forward walk decides.
    pub(super) fn covers(&self, start: u64, end: u64) -> bool {
        let mut reach = start.max(self.written_end);
        for &(interval_start, interval_end) in &self.done {
            if interval_start > reach {
                break;
            }
            reach = reach.max(interval_end);
            if reach >= end {
                return true;
            }
        }
        reach >= end
    }

    /// Forget an in-flight write whose completion failed: its bytes are
    /// unknown, so no frame it covers may be released.
    pub(super) fn abort(&mut self, id: u64) {
        self.inflight.retain(|write| write.id != id);
    }

    /// Drop everything below the page that holds the contiguous written
    /// frontier. Bytes below it are on disk, and every flush copies its own
    /// bytes before submission, so no in-flight write needs the buffer.
    ///
    /// A held frame the written frontier passed is replaced by its bytes in
    /// that page, so a large value is not kept alive once it is on the owner.
    pub(super) fn trim_to(&mut self, frontier: u64) -> Result<(), super::TcpError> {
        let keep_from = crate::distributed::group::packed::page_floor(frontier);
        if keep_from > self.start {
            let drop = usize::try_from(self.index(keep_from)).unwrap_or(usize::MAX);
            self.head += drop.min(self.filled - self.head);
            self.start = keep_from;
            self.held.retain(|held| held.end() > keep_from);
            // Moving the rest only once the passed prefix is as long moves at
            // most one byte for each byte dropped.
            if self.head >= self.filled - self.head {
                self.buffer.copy_within(self.head..self.filled, 0);
                self.filled -= self.head;
                self.head = 0;
            }
        }
        while let Some(held) = self.held.first().filter(|held| held.end() <= frontier) {
            // It ends above `start`, or the retain above had dropped it.
            let from = held.at.max(self.start);
            let len = (held.end() - from) as usize;
            let at = self.head + self.index(from) as usize;
            let filled = self.filled + len;
            if self.buffer.len() < filled {
                self.buffer.resize(filled, 0);
            }
            self.buffer.copy_within(at..self.filled, at + len);
            held.frame
                .encode_range_into(
                    held.at,
                    held.crc,
                    (from - held.at) as usize,
                    &mut self.buffer[at..at + len],
                )
                .map_err(super::TcpError::component)?;
            self.filled = filled;
            self.held.remove(0);
        }
        Ok(())
    }
}

/// The earliest deadline of a packed page write the device still owes. A free
/// function so a caller can borrow `packed` beside the writer's mutable queue
/// borrow, exactly as `slot_has_flight` does.
pub(super) fn packed_write_deadline(packed: &PackedPages) -> Option<Instant> {
    packed.inflight.iter().map(|write| write.deadline).min()
}

/// Whether a slot's bytes have been handed to the device. A packed frame waits
/// in its page buffer until the flush policy fires; its deadline has not
/// started, so a wait must not probe it as a lost flight. Free function so the
/// slot walk can borrow `packed` beside the writer's mutable queue borrow.
pub(super) fn slot_has_flight(packed: &PackedPages, slot: &Slot) -> bool {
    slot.completed
        // A skip marker carries no frame bytes: it is its own submission and
        // waits for its own CQE, which no page write covers.
        || slot.frame_len == 0
        || slot.end <= packed.written_end
        || packed
            .inflight
            .iter()
            .any(|write| write.start < slot.end && slot.start < write.end)
}
