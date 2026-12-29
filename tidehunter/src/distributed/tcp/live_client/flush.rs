use super::*;

impl super::Client {
    /// Largest page write. It may not exceed the queue's owned write-buffer
    /// size, so a long run of frames that arrived while an earlier page write
    /// was in flight is split at page boundaries; the next flush continues from
    /// the same page, and the frame that straddles the split is completed by the
    /// later write. The queue also charges a write up to a page above its
    /// length against `max_inflight_bytes`, and one write must fit it alone.
    pub(super) fn page_write_limit(&self) -> Result<u64, super::TcpError> {
        let queue_bytes = self
            .live_config
            .as_ref()
            .map_or(usize::MAX, |config| config.max_inflight_bytes);
        Ok(self
            .leased_write_frame_bytes()?
            .min(queue_bytes.saturating_sub(4095) & !4095) as u64)
    }

    /// Largest page write one lease issues: the group byte limit plus the frame
    /// header, rounded up to a block and capped at `MAX_PAGE_WRITE_BYTES`,
    /// exactly as `RemoteDatabase::validate` bounds `max_inflight_bytes`. It
    /// sizes the owned DMA write pool.
    pub(super) fn leased_write_frame_bytes(&self) -> Result<usize, super::TcpError> {
        // A packed page write reproduces the last page's prefix and pads its
        // last page, so it can exceed the largest frame by two pages.
        let slack = 8 + 4095 + 2 * 4096;
        self.expected
            .group_limits
            .max_encoded_bytes
            .checked_add(slack)
            .map(|bytes| (bytes & !4095).min(LiveClientConfig::MAX_PAGE_WRITE_BYTES))
            .ok_or_else(|| super::TcpError::new("live frame size overflow"))
    }

    /// Write every appended packed byte the flush policy admits as whole pages,
    /// design §17.1-§17.2.
    ///
    /// The write starts strictly above the last page of every in-flight write
    /// of the extent and covers whole pages through the last appended byte.
    /// Its first page may already hold earlier frames, so their bytes are
    /// reproduced identically from the buffer (the native tier's
    /// acknowledgement needs no atomicity across the page, §16.2). A write of
    /// a fresh page above an in-flight write is legal; a write of a page an
    /// in-flight write covers is not, and the buffer keeps its bytes for the
    /// rewrite that follows that completion. The in-flight bound caps how many
    /// distinct pages overlap.
    pub(super) fn flush_packed_page(&mut self) -> Result<(), super::TcpError> {
        use crate::distributed::group::packed::PACKED_PAGE_BYTES;
        let max_write = self.page_write_limit()?;
        let Some((base, write_end)) = self
            .live_leased
            .packed
            .flush_range(self.packed_page_inflight, max_write)
        else {
            return Ok(());
        };
        debug_assert!(
            base.is_multiple_of(PACKED_PAGE_BYTES)
                && write_end.is_multiple_of(PACKED_PAGE_BYTES)
                && write_end > base,
            "packed flush is not a whole page range: [{base}, {write_end})"
        );
        let (segment_bytes, extent_end) = {
            let current = self
                .live_leased
                .current
                .as_ref()
                .ok_or_else(|| super::TcpError::new("leased extent missing"))?;
            (current.lease.extent.segment.bytes, current.lease.extent.end)
        };
        if write_end > extent_end {
            return Err(super::TcpError::new(
                "packed page write exceeds the granted extent",
            ));
        }
        let appended = self.live_leased.packed.appended_end();
        let write_len = usize::try_from(
            crate::distributed::group::packed::flush_len(base, write_end - 1).ok_or_else(|| {
                super::TcpError::new("packed page write length is not a page range")
            })?,
        )
        .map_err(|_| super::TcpError::new("packed page write length overflow"))?;
        // Without credit beside the writes in flight the page waits: their
        // completion brings the next flush. Alone it is submitted.
        if self
            .live_writer
            .as_ref()
            .is_some_and(|writer| writer.io.outstanding() != 0 && !writer.io.has_credit(write_len))
        {
            return Ok(());
        }
        debug_assert_eq!(
            write_len as u64,
            write_end - base,
            "a whole page range covers exactly its own bytes"
        );
        let through = appended.min(write_end);
        let offset = base % segment_bytes;
        let (id, deadline, submitted_at) =
            self.submit_leased_frame(offset, write_len, true, &mut FrameSeal::Page { base })?;
        let overlapped = !self.live_leased.packed.inflight.is_empty();
        self.live_leased.packed.inflight.push(PackedPendingWrite {
            id,
            start: base,
            end: write_end,
            through,
            deadline,
            submitted_at,
        });
        self.live_leased.packed.flushed_through = self.live_leased.packed.submitted_frontier();
        for slot in self.live_leased.slots.iter_mut() {
            // A frame of several writes is as late as its latest one.
            if !slot.completed && slot.start < write_end && slot.end > base {
                slot.deadline = deadline;
            }
        }
        let mut deferrals = 0u64;
        let mut deferral_ns = 0u64;
        let mut overlaps = 0u64;
        let mut overlap_ns = 0u64;
        let frontier = self.live_leased.packed.flushed_through;
        if !self.live_leased.packed_waits.is_empty() {
            let resolved_at = Instant::now();
            self.live_leased.packed_waits.retain(|wait| {
                if wait.end > frontier {
                    return true;
                }
                let ns = resolved_at
                    .saturating_duration_since(wait.started)
                    .as_nanos()
                    .min(u64::MAX as u128) as u64;
                match wait.kind {
                    PackedWaitKind::Accumulation => {
                        deferrals = deferrals.saturating_add(1);
                        deferral_ns = deferral_ns.saturating_add(ns);
                    }
                    PackedWaitKind::Overlap => {
                        overlaps = overlaps.saturating_add(1);
                        overlap_ns = overlap_ns.saturating_add(ns);
                    }
                }
                false
            });
        }
        if let Some(counters) = &self.live_counters {
            counters.record_leased_page(write_len as u64);
            if overlapped {
                counters.record_leased_page_overlap();
            }
            if deferrals != 0 {
                counters.record_leased_packed_page_deferrals(deferrals, deferral_ns);
            }
            if overlaps != 0 {
                counters.record_leased_packed_page_overlap_waits(overlaps, overlap_ns);
            }
        }
        // No trim here: the submission's own bytes are not on disk yet. The
        // completion that advances the contiguous frontier trims.
        Ok(())
    }
}
