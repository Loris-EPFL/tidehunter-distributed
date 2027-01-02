//! Closing a live extent and sealing the stream of an epoch.

use super::*;

impl PartitionLog {
    /// State owns the allocation guard throughout close. Lock order remains
    /// persistence -> state where both are needed; close takes state only to
    /// mark/revalidate ownership, never during suffix I/O. `closing` prevents
    /// mutation or regrant while the local file pin and buffer are borrowed.
    pub(super) fn close_live_extent(
        &self,
        token: [u8; 16],
        through: u64,
    ) -> Result<nvmeof::live_storage::LiveAdoption, StorageError> {
        let (file, start, end, bytes, mut buffer) = {
            let mut state = self.state.lock();
            if state.poison.is_some() {
                return Err(StorageError::Poisoned);
            }
            if state.is_sealing() {
                return Err(StorageError::Invalid("live stream is sealing"));
            }
            let open = state
                .open_live_extent
                .as_mut()
                .ok_or(StorageError::Invalid("no live extent"))?;
            if open.extent.token != token {
                return Err(StorageError::Invalid("foreign live extent"));
            }
            if open.closing {
                return Err(StorageError::LiveCloseInProgress);
            }
            if through != open.adoption.adopted_end {
                state.poison = Some(WriterPoison::IncompleteLiveFrame);
                return Err(StorageError::IncompleteLiveFrame);
            }
            open.closing = true;
            // Shared ownership pins the final inode during unlocked close I/O;
            // the state keeps its guard and cannot regrant this physical range.
            (
                Arc::clone(&open.allocation.file),
                open.extent.start,
                open.extent.end,
                open.extent.segment.bytes,
                std::mem::take(&mut open.buffer),
            )
        };
        self.hooks.close_suffix();
        // A never-bound extent closes with through=start and no coordinator
        // skip frame, but the WAL still needs its [255; 8] boundary marker for
        // sealing and replay. The owner has the file open and writes and syncs
        // the marker here before validating and acknowledging the close.
        let result = if through == start {
            let marker = crate::crc::CrcFrame::skip_marker();
            std::os::unix::fs::FileExt::write_all_at(&*file, marker.as_ref(), start % bytes)
                .and_then(|()| file.sync_data())
                .map_err(StorageError::Io)
                .and_then(|()| {
                    self.validate_live_extent_close(&file, &mut buffer, through, end, bytes)
                })
        } else {
            Self::validate_tail_padding(&file, &mut buffer, through, end, bytes).and_then(|()| {
                self.validate_live_extent_close(&file, &mut buffer, through, end, bytes)
            })
        };
        let mut state = self.state.lock();
        let open = state
            .open_live_extent
            .as_mut()
            .ok_or(StorageError::Poisoned)?;
        if open.extent.token != token || !open.closing || open.adoption.adopted_end != through {
            state.poison = Some(WriterPoison::Fatal);
            return Err(StorageError::Poisoned);
        }
        open.closing = false;
        open.buffer = retained(buffer);
        if let Err(error) = result {
            if state.poison.is_none() {
                state.poison = Some(if matches!(error, StorageError::IncompleteLiveFrame) {
                    WriterPoison::IncompleteLiveFrame
                } else {
                    WriterPoison::Fatal
                });
            }
            return Err(error);
        }
        if state.poison.is_some() {
            return Err(StorageError::Poisoned);
        }
        let mut open = state
            .open_live_extent
            .take()
            .ok_or(StorageError::Poisoned)?;
        open.adoption.closed = true;
        let summary = open.adoption;
        state.poison = Some(WriterPoison::Fatal);
        open.allocation
            .guard
            .release()
            .map_err(|error| StorageError::Unknown(WalError::Io(io::Error::other(error))))?;
        state.last_live_adoption = Some(summary.clone());
        state.open_live_extent = state.next_live_extent.take();
        state.poison = None;
        Ok(summary)
    }

    /// The rest of the closed prefix's last page is zeros, or,
    /// in the extent's last page, a skip marker right after the last frame and
    /// then zeros. Replay and recovery refuse anything else there, so the close
    /// refuses it before the file can be sealed.
    fn validate_tail_padding(
        file: &File,
        buffer: &mut Vec<u8>,
        through: u64,
        end: u64,
        bytes: u64,
    ) -> Result<(), StorageError> {
        let page_end = crate::distributed::group::packed::page_ceil(through);
        buffer.resize((page_end - through) as usize, 0);
        file.read_exact_at(buffer, through % bytes)?;
        let zeros = match buffer.strip_prefix(&[255; 8]) {
            Some(rest) if page_end >= end => rest,
            _ => buffer,
        };
        if !all_zero(zeros) {
            return Err(StorageError::IncompleteLiveFrame);
        }
        Ok(())
    }

    fn validate_live_extent_close(
        &self,
        file: &File,
        buffer: &mut Vec<u8>,
        through: u64,
        end: u64,
        bytes: u64,
    ) -> Result<(), StorageError> {
        // A packed prefix can end inside a page. The marker is a whole block,
        // so it starts at the next page boundary and the zero padding below it
        // is part of the last page write. At a block-aligned frontier the marker
        // starts right there.
        let marker = if through.is_multiple_of(BLOCK_BYTES) {
            through
        } else {
            crate::distributed::group::packed::page_ceil(through)
        };
        let mut cursor = marker;
        // At most ceil(extent remainder / 1 MiB) positional reads, with no
        // partition lock held. An extent is strictly smaller than 1 GiB.
        while cursor < end {
            let len = (end - cursor).min(1024 * 1024) as usize;
            buffer.resize(len, 0);
            file.read_exact_at(buffer, cursor % bytes)?;
            let first = cursor == marker;
            if (first && buffer[..8] != [255; 8]) || !all_zero(&buffer[if first { 8 } else { 0 }..])
            {
                return Err(StorageError::IncompleteLiveFrame);
            }
            cursor += len as u64;
        }
        Ok(())
    }

    pub fn seal_epoch(&self, authority: RequestAuthority) -> Result<(), StorageError> {
        self.seal_epoch_impl(authority, || {
            Err(StorageError::Invalid(
                "live WAL seal requires target revocation",
            ))
        })
    }

    /// The control service's exclusive FIFO barrier waits for stream requests,
    /// so its seal cannot overlap close. Direct API callers get the same
    /// exclusion from the state-owned sealing flag; closing is refused.
    pub fn seal_live_epoch(
        &self,
        authority: RequestAuthority,
        revoke_and_drain: impl FnOnce() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        self.seal_epoch_impl(authority, revoke_and_drain)
    }

    fn finish_live_extent_for_seal(&self) -> Result<(), StorageError> {
        // Revocation has drained external writes. Each retry discovers another
        // frame; the finite extent bounds progress.
        for _ in 0..2 * (self.config().fragment_bytes / BLOCK_BYTES + 2) {
            self.self_adopt_live_extent()?;
            let adopted = self.state.lock().appended_end;
            self.persist_scope()?;
            // Invariant: a persist that returns Ok covers every frame that was
            // appended when it started. Persistence is monotone and covers the
            // whole appended prefix, so
            // `durable_end` reaches `adopted`; a short persist is a defect, not
            // a seal state to recover from. The syncer is already retired: this
            // persist is the only barrier that makes the frames the seal just
            // adopted durable.
            let durable = self.state.lock().durable_end;
            debug_assert!(
                durable >= adopted,
                "the seal persist must cover {adopted} adopted bytes but covers {durable}"
            );
            let _persistence = self.persistence.lock();
            let mut state = self.state.lock();
            if state.poison.is_some() {
                return Err(StorageError::Poisoned);
            }
            let Some(mut open) = state.open_live_extent.take() else {
                return Ok(());
            };
            if open.closing {
                state.open_live_extent = Some(open);
                return Err(StorageError::Invalid("live extent is closing"));
            }
            let end = open.extent.end;
            match self.adopt_live_frame(&mut state, &mut open, end) {
                Ok(LiveFrameStep::End) => {
                    // Revocation has drained writes; a valid skip can bridge
                    // the current extent into the already granted next one.
                    drop(open);
                    state.open_live_extent = state.next_live_extent.take();
                    if state.open_live_extent.is_none() {
                        return Ok(());
                    }
                }
                Err(StorageError::IncompleteLiveFrame) => {
                    if state.next_live_extent.is_some() {
                        // Sealing excludes new writes/adoptions. The local
                        // allocation pins the inode during unlocked suffix I/O.
                        drop(state);
                        // The checks of a close: the adopted prefix's last
                        // page, then every page above it.
                        let suffix = Self::validate_tail_padding(
                            &open.allocation.file,
                            &mut open.buffer,
                            open.adoption.adopted_end,
                            end,
                            open.extent.segment.bytes,
                        )
                        .and_then(|()| {
                            self.validate_live_extent_close(
                                &open.allocation.file,
                                &mut open.buffer,
                                open.adoption.adopted_end,
                                end,
                                open.extent.segment.bytes,
                            )
                        });
                        let mut state = self.state.lock();
                        match suffix {
                            Ok(()) => {
                                drop(open);
                                state.open_live_extent = state.next_live_extent.take();
                                continue;
                            }
                            Err(StorageError::IncompleteLiveFrame) => {
                                let next = state
                                    .next_live_extent
                                    .as_ref()
                                    .ok_or(StorageError::Poisoned)?;
                                open.buffer.resize(LIVE_BLOCK_SIZE, 0);
                                if let Err(error) = next.allocation.file.read_exact_at(
                                    &mut open.buffer,
                                    next.extent.start % next.extent.segment.bytes,
                                ) {
                                    state.open_live_extent = Some(open);
                                    state.poison = Some(WriterPoison::Fatal);
                                    return Err(StorageError::Io(error));
                                }
                                if open.buffer.iter().any(|byte| *byte != 0) {
                                    state.open_live_extent = Some(open);
                                    state.poison = Some(WriterPoison::Fatal);
                                    return Err(StorageError::Invalid(
                                        "live frames beyond a torn extent tail",
                                    ));
                                }
                            }
                            Err(error) => {
                                state.open_live_extent = Some(open);
                                state.poison = Some(WriterPoison::Fatal);
                                return Err(error);
                            }
                        }
                        state.next_live_extent = None;
                    }
                    // An unwritten/torn tail with no later bytes is discarded.
                    drop(open);
                    return Ok(());
                }
                Ok(LiveFrameStep::Adopted) => {
                    state.open_live_extent = Some(open);
                }
                Err(error) => {
                    state.open_live_extent = Some(open);
                    state.poison = Some(WriterPoison::Fatal);
                    return Err(error);
                }
            }
        }
        self.state.lock().poison = Some(WriterPoison::Fatal);
        Err(StorageError::Invalid("live seal exceeded bounded progress"))
    }

    fn seal_epoch_impl(
        &self,
        authority: RequestAuthority,
        revoke_and_drain: impl FnOnce() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        if authority.epoch != self.config().inventory.epoch {
            return Err(StorageError::Fenced);
        }
        let exclusive = {
            let mut state = self.state.lock();
            if state.live && !state.sealed {
                if state.is_sealing() {
                    return Err(StorageError::Invalid("live stream is sealing"));
                }
                if state
                    .open_live_extent
                    .as_ref()
                    .is_some_and(|open| open.closing)
                    || state
                        .next_live_extent
                        .as_ref()
                        .is_some_and(|open| open.closing)
                {
                    return Err(StorageError::Invalid("live extent is closing"));
                }
                state.lifecycle = Lifecycle::Sealing;
                true
            } else {
                false
            }
        };
        let result = self.seal_epoch_inner(authority, revoke_and_drain);
        if exclusive {
            self.state.lock().lifecycle = Lifecycle::Running;
        }
        result
    }

    fn seal_epoch_inner(
        &self,
        authority: RequestAuthority,
        revoke_and_drain: impl FnOnce() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let mut revoke_and_drain = Some(revoke_and_drain);
        let has_extents = {
            let state = self.state.lock();
            state.open_live_extent.is_some() || state.next_live_extent.is_some()
        };
        if has_extents {
            revoke_and_drain
                .take()
                .ok_or(StorageError::Invalid("missing live revocation"))?()?;
            self.finish_live_extent_for_seal()?;
        }
        let _persistence = self.persistence.lock();
        let mut state = self.state.lock();
        if state.sealed {
            return if state.poison.is_some() {
                Err(StorageError::Poisoned)
            } else {
                Ok(())
            };
        }
        if state.live {
            if let Some(revoke_and_drain) = revoke_and_drain.take() {
                revoke_and_drain()?;
            }
            if state.appended_end != state.durable_end {
                state.poison = Some(WriterPoison::Fatal);
                return Err(StorageError::Invalid(
                    "unacknowledged live suffix requires recovery",
                ));
            }
        }
        if state.poison.is_some() {
            return Err(StorageError::Poisoned);
        }
        // Stop writer workers while retaining exclusive ownership of the path.
        drop(state.open_live_extent.take());
        drop(state.next_live_extent.take());
        drop(state.writer.take());
        state.sealed = true; // I/O errors must never reopen this writer.
        if let Err(error) = self.wal.persist_registered_files_from(state.durable_end) {
            state.poison = Some(WriterPoison::Fatal);
            return Err(StorageError::Unknown(WalError::Io(error)));
        }
        let result = (|| -> Result<SealedEnd, StorageError> {
            let end = SealedEnd {
                format: SEAL_FORMAT,
                epoch: authority.epoch,
                generation: self.config().inventory.segment_generation,
                physical_end: state.appended_end,
            };
            if let Some(root) = state.wal_root.as_mut().map(Arc::make_mut) {
                root.generation = root
                    .generation
                    .checked_add(1)
                    .ok_or(StorageError::Capacity)?;
                root.install(&self.path)?;
            }
            install_metadata(&self.path, SEAL, &encode_metadata(&end)?)?;
            Ok(end)
        })();
        let end = result.map_err(|error| {
            state.poison = Some(WriterPoison::Fatal);
            StorageError::Unknown(WalError::Io(io::Error::other(error)))
        })?;
        // The seal synced every registered file under this lock hold, so it covers the
        // whole appended tail. Recovery rejects a scan that ends below the sealed end,
        // so the sealed end is reported as synced.
        let captured = state.progress.capture();
        state.durable_end = end.physical_end;
        state.progress.synced(captured, end.physical_end);
        self.durable_frontier
            .store(end.physical_end, Ordering::Release);
        Ok(())
    }
}

/// True when every byte in `bytes` is zero. Whole words compare as one `u64`,
/// so an extent tail scan costs one load per eight bytes. A tail whose length
/// is not a multiple of eight ends with a byte-wise comparison of the rest.
pub(super) fn all_zero(bytes: &[u8]) -> bool {
    let mut words = bytes.chunks_exact(8);
    for word in &mut words {
        let mut value = [0; 8];
        // `chunks_exact(8)` yields only eight-byte slices.
        value.copy_from_slice(word);
        if u64::from_ne_bytes(value) != 0 {
            return false;
        }
    }
    words.remainder().iter().all(|byte| *byte == 0)
}
