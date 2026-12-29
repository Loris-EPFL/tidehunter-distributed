//! Adoption of the frames that external writers left in a leased extent: the
//! owner validates them and publishes their contiguous prefix.

use super::*;

// Lock order: round gate -> state. Clone the gate under state, then release
// state BEFORE taking it. Each hold spans one bounded background round, never
// persistence. Grants and close do not take it;
// read/maintenance/seal scans enter without state or persistence held.
// Lifecycle FIFO ordering stays unchanged: a queued fence can wait for the
// active request, bounded by the extent's frames and retry count.
#[derive(Default)]
pub(super) struct AdoptionRound {
    /// Read buffer reused by every round of this extent.
    pub(super) buffer: Vec<u8>,
    pub(super) hooks: RoundHooks,
}

/// Adoption keeps a read buffer up to this size for the next round and frees a
/// larger one, so a large value costs its bytes only while it is read.
const ADOPTION_RETAIN_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn retained(buffer: Vec<u8>) -> Vec<u8> {
    if buffer.capacity() > ADOPTION_RETAIN_BYTES {
        Vec::new()
    } else {
        buffer
    }
}
/// Frames one adoption round validates and publishes. The coordinator coalesces
/// one request per this many frames too, so one round usually answers one
/// request.
pub(crate) const ADOPTION_ROUND_FRAMES: usize = 32;
pub(super) const ADOPTION_ROUND_BYTES: u64 = 8 * 1024 * 1024;
/// First fill of a round's read; it doubles while the round wants more frames.
const ADOPTION_READ_STEP: usize = 256 * 1024;

/// The batches of an accepted live frame and the CRC its header carries.
struct ValidatedLiveFrame {
    batches: SmallVec<[AdoptedBatch; 1]>,
    crc: u32,
}

/// What adoption publishes of one batch of an accepted frame.
pub(super) struct AdoptedBatch {
    pub(super) sequence: u64,
    #[cfg_attr(not(test), allow(dead_code, reason = "only the test hooks read it"))]
    pub(super) extent: BatchExtent,
    /// Records with a value reference: none for a `DropCells` batch.
    records: u32,
}

/// Where the publish phase of one adoption round ends.
enum RoundEnd {
    /// The request is answered.
    Done(nvmeof::live_storage::LiveAdoption),
    /// The cursor moved during validation: plan again.
    Stale,
    /// The validated prefix is published. `incomplete` is the summary with
    /// which an opportunistic scan stops at a frame it cannot read yet.
    Published {
        incomplete: Option<nvmeof::live_storage::LiveAdoption>,
    },
}

struct PreparedLiveFrame {
    start: u64,
    len: u64,
    validated: Result<ValidatedLiveFrame, StorageError>,
}

pub(super) enum LiveFrameStep {
    Adopted,
    End,
}

impl PartitionLog {
    /// A failed declared frame fences writes while its earlier validated prefix
    /// remains persistable. An opportunistic scan never declares torn bytes.
    pub fn adopt_live_extent(
        &self,
        authority: RequestAuthority,
        token: [u8; 16],
        through: u64,
        close: bool,
    ) -> Result<(nvmeof::live_storage::LiveAdoption, tcp::AdoptProfile), StorageError> {
        self.adopt_live_extent_impl(authority, token, through, close, None)
    }

    pub fn self_adopt_live_extent(&self) -> Result<(), StorageError> {
        if !self.live_stream {
            return Ok(());
        }
        let pending = {
            let state = self.state.lock();
            if state.poison == Some(WriterPoison::IncompleteLiveFrame) {
                return Ok(());
            }
            state
                .open_live_extent
                .as_ref()
                .map(|open| (open.extent.token, open.extent.end, open.adoption.clone()))
        };
        self.hooks.scan_snapshot();
        if let Some((token, end, observed)) = pending {
            // The owner's own scan is the read-path durability helper, not the
            // coordinator's declaration: it publishes receipts this owner can
            // name, and nothing it publishes becomes coordinator-visible.
            self.adopt_live_extent_impl(
                RequestAuthority {
                    epoch: self.config().inventory.epoch,
                },
                token,
                end,
                false,
                Some(observed),
            )?;
        }
        Ok(())
    }

    fn adopt_live_extent_impl(
        &self,
        authority: RequestAuthority,
        token: [u8; 16],
        through: u64,
        close: bool,
        opportunistic: Option<nvmeof::live_storage::LiveAdoption>,
    ) -> Result<(nvmeof::live_storage::LiveAdoption, tcp::AdoptProfile), StorageError> {
        let started = Instant::now();
        let mut profile = tcp::AdoptProfile::default();
        let result = (|| {
            if authority.epoch != self.config().inventory.epoch {
                return Err(StorageError::Fenced);
            }
            // A round publishes up to 32 frames. Larger rounds reduce
            // attempts; each successful frame still advances by at least 4 KiB.
            // Retain three attempts per minimum-size frame for rechecks,
            // including stale rounds, and the fatal loop bound.
            let steps = self.config().fragment_bytes / 4096 * 3 + 3;
            for _ in 0..steps {
                let gate = {
                    let state = self.state.lock();
                    if let Some(summary) = Self::adoption_status(
                        &state,
                        token,
                        through,
                        close,
                        opportunistic.as_ref(),
                    )? {
                        return Ok(summary);
                    }
                    // A probe of a prefix the owner already adopted is answered
                    // from memory under this lock, before the extent's round
                    // gate: a background round can hold that gate across a
                    // stalled read. `adopted_end` is prefix-monotone and only
                    // published under this lock, and a round only publishes
                    // above its own cursor, so this snapshot is the same answer
                    // the gated path returns when nothing is left to publish
                    // below `through`.
                    if !close
                        && let Some(open) = state.open_live_extent.as_ref()
                        && through <= open.adoption.adopted_end
                    {
                        return Ok(open.adoption.clone());
                    }
                    Arc::clone(
                        &state
                            .open_live_extent
                            .as_ref()
                            .ok_or(StorageError::Poisoned)?
                            .round,
                    )
                };
                // Callers enter without state or persistence. The extent gate
                // preserves complete-prefix scans for reads and maintenance.
                let mut round = gate.lock();
                let (file, cursor, end, file_bytes) = {
                    let state = self.state.lock();
                    if let Some(summary) = Self::adoption_status(
                        &state,
                        token,
                        through,
                        close,
                        opportunistic.as_ref(),
                    )? {
                        return Ok(summary);
                    }
                    let open = state
                        .open_live_extent
                        .as_ref()
                        .ok_or(StorageError::Poisoned)?;
                    if through <= open.adoption.adopted_end {
                        let summary = open.adoption.clone();
                        drop(state);
                        drop(round);
                        return if close {
                            self.close_live_extent(token, through, &mut profile)
                        } else {
                            Ok(summary)
                        };
                    }
                    (
                        Arc::clone(&open.allocation.file),
                        open.adoption.adopted_end,
                        open.extent.end,
                        open.extent.segment.bytes,
                    )
                };
                // One reusable read buffer, 64 MiB maximum capacity. The round
                // reads its window into it once and hands it to the decoders as
                // the owner of its frames, so at most 32 validated groups slice
                // that allocation instead of holding detached copies of it.
                let wall_timer = Stopwatch::start();
                round.hooks.entered();
                self.hooks.validate_unlocked();
                // The buffer must not be refilled while decoded slices live, so
                // it is returned here and reclaimed after publication drops
                // those slices.
                let (frames, prepared) = self.prepare_adoption_round(
                    &file,
                    std::mem::take(&mut round.buffer),
                    cursor,
                    through,
                    end,
                    file_bytes,
                );
                self.hooks
                    .round_validated(&self.state, &round.hooks, wall_timer);
                self.hooks.validated_before_publish();
                let frames_before = profile.frames;
                let published = self.publish_round(
                    token,
                    through,
                    close,
                    opportunistic.as_ref(),
                    cursor,
                    prepared,
                    &mut profile,
                );
                // The publish consumed every prepared frame, so no decoded slice
                // pins the read buffer and taking it back copies nothing.
                round.buffer = retained(frames.into_vec());
                let incomplete = match published? {
                    RoundEnd::Done(summary) => return Ok(summary),
                    RoundEnd::Stale => continue,
                    RoundEnd::Published { incomplete } => incomplete,
                };
                drop(round);
                if profile.frames > frames_before {
                    self.hooks.after_frame();
                }
                if let Some(summary) = incomplete {
                    return Ok(summary);
                }
            }
            self.state.lock().poison = Some(WriterPoison::Fatal);
            Err(StorageError::Invalid(
                "live adoption exceeded bounded progress",
            ))
        })();
        profile.adopt_ns = duration_ns(started.elapsed());
        result.map(|adoption| (adoption, profile))
    }

    /// Publish the whole contiguous validated prefix of a round under ONE state
    /// acquisition. Only the reads and checks ran without it; a frame past the
    /// first validation failure was never prepared, so the adopted cursor stops
    /// at the last validated frame and the next round retries the rest.
    /// Identity, cursor and lifecycle are rechecked here, under that lock.
    ///
    /// Takes `prepared` by value: on return no decoded slice of the round's
    /// read buffer is left.
    #[allow(
        clippy::too_many_arguments,
        reason = "the request and what one round prepared; one call site"
    )]
    fn publish_round(
        &self,
        token: [u8; 16],
        through: u64,
        close: bool,
        opportunistic: Option<&nvmeof::live_storage::LiveAdoption>,
        cursor: u64,
        prepared: [Option<PreparedLiveFrame>; ADOPTION_ROUND_FRAMES],
        profile: &mut tcp::AdoptProfile,
    ) -> Result<RoundEnd, StorageError> {
        let publish_timer = Stopwatch::start();
        let mut state = self.state.lock();
        state.hooks.publish_locked();
        if let Some(summary) = Self::adoption_status(&state, token, through, close, opportunistic)?
        {
            return Ok(RoundEnd::Done(summary));
        }
        let cursor_now = state
            .open_live_extent
            .as_ref()
            .ok_or(StorageError::Poisoned)?
            .adoption
            .adopted_end;
        if cursor_now != cursor {
            // A concurrent control moved the cursor after the unlocked
            // validation. Discard the stale prefix; the next round replans from
            // the real cursor.
            return Ok(RoundEnd::Stale);
        }
        let mut open = state
            .open_live_extent
            .take()
            .ok_or(StorageError::Poisoned)?;
        let mut incomplete = None;
        let mut failure = None;
        for PreparedLiveFrame {
            start,
            len,
            validated,
        } in prepared.into_iter().flatten()
        {
            let result = validated.and_then(|group| {
                self.publish_adoption_frame(&mut state, &mut open, start, len, group)
            });
            if matches!(result, Ok(LiveFrameStep::Adopted)) {
                state.hooks.frame_adopted(len);
            }
            match result {
                Ok(LiveFrameStep::Adopted) => profile.frames += 1,
                Err(StorageError::IncompleteLiveFrame) if opportunistic.is_some() => {
                    incomplete = Some(open.adoption.clone());
                    break;
                }
                Err(error) => {
                    failure = Some(error);
                    break;
                }
                // A publish never reports `End`: the caller's frontier check
                // owns it. Stopping here re-plans once and answers from the
                // adopted summary.
                Ok(LiveFrameStep::End) => break,
            }
        }
        state.open_live_extent = Some(open);
        if let Some(error) = failure {
            // The validated prefix above stays published; only the frame that
            // failed and everything after it is unadopted.
            state.poison = Some(if matches!(error, StorageError::IncompleteLiveFrame) {
                WriterPoison::IncompleteLiveFrame
            } else {
                WriterPoison::Fatal
            });
            return Err(error);
        }
        state.hooks.round_published(publish_timer);
        Ok(RoundEnd::Published { incomplete })
    }

    fn adoption_status(
        state: &State,
        token: [u8; 16],
        through: u64,
        close: bool,
        opportunistic: Option<&nvmeof::live_storage::LiveAdoption>,
    ) -> Result<Option<nvmeof::live_storage::LiveAdoption>, StorageError> {
        if state.poison.is_some() {
            return Err(StorageError::Poisoned);
        }
        if state.is_sealing() && opportunistic.is_none() {
            return Err(StorageError::Invalid("live stream is sealing"));
        }
        if let Some(observed) = opportunistic {
            match state.open_live_extent.as_ref() {
                Some(open) if open.extent.token == token => {
                    if open.closing {
                        return Ok(Some(open.adoption.clone()));
                    }
                }
                _ => return Ok(Some(observed.clone())),
            }
        }
        if let Some(previous) = &state.last_live_adoption
            && previous.token == token
        {
            return if through <= previous.adopted_end {
                Ok(Some(previous.clone()))
            } else {
                Err(StorageError::Invalid("closed live extent"))
            };
        }
        // A preleased extent has adopted nothing, so a probe at or below its
        // start is its real fresh state. A resume reaches this while the extent
        // it replaces is still the open one. A probe past its start is refused
        // below: only the open extent's scan may adopt frames.
        if let Some(next) = &state.next_live_extent
            && next.extent.token == token
            && through <= next.extent.start
        {
            return Ok(Some(next.adoption.clone()));
        }
        let open = state
            .open_live_extent
            .as_ref()
            .ok_or(StorageError::Invalid("no live extent"))?;
        if open.extent.token != token {
            return Err(StorageError::Invalid("foreign live extent"));
        }
        if open.closing {
            return if close || through > open.adoption.adopted_end {
                Err(StorageError::LiveCloseInProgress)
            } else {
                Ok(Some(open.adoption.clone()))
            };
        }
        if through < open.extent.start || through > open.extent.end {
            return Err(StorageError::Invalid("adoption outside live extent"));
        }
        Ok(None)
    }

    /// The longest frame adoption accepts: the group limit and the frame
    /// header, capped at `MAX_FRAME_BYTES`.
    fn max_live_frame(&self) -> u64 {
        ((self.config().group_limits.max_encoded_bytes + FRAME_HEADER_LEN) as u64)
            .min(MAX_FRAME_BYTES as u64)
    }

    /// The exact length the header at `start` declares, if the shape rule
    /// accepts a frame of that length there.
    fn live_frame_len(&self, header: &[u8], start: u64, through: u64, end: u64) -> Option<u64> {
        let len = u64::from(u32::from_be_bytes(header.try_into().ok()?)) + 8;
        crate::distributed::group::packed::frame_len_is_valid(
            len,
            start,
            through,
            end,
            self.max_live_frame(),
        )
        .then_some(len)
    }

    /// Read the declared bytes of one adoption round once and validate its
    /// frames in memory, so the header that places a frame and the bytes that
    /// are checked are the same bytes. See [`Self::fill_adoption_round`] for
    /// what is read. A frame that the read cuts waits for the next round, and
    /// the first failing frame ends the round.
    fn prepare_adoption_round(
        &self,
        file: &File,
        mut buffer: Vec<u8>,
        cursor: u64,
        through: u64,
        end: u64,
        file_bytes: u64,
    ) -> (Bytes, [Option<PreparedLiveFrame>; ADOPTION_ROUND_FRAMES]) {
        let filled =
            self.fill_adoption_round(file, &mut buffer, cursor, through, end, cursor % file_bytes);
        self.hooks.round_filled(&self.state, filled);
        let frames = Bytes::from(buffer);
        let mut prepared: [Option<PreparedLiveFrame>; ADOPTION_ROUND_FRAMES] =
            std::array::from_fn(|_| None);
        let mut offset = 0usize;
        for slot in &mut prepared {
            let start = cursor + offset as u64;
            if start >= through || offset as u64 >= ADOPTION_ROUND_BYTES {
                break;
            }
            let len = frames[..filled]
                .get(offset..offset + 4)
                .map(|header| self.live_frame_len(header, start, through, end));
            let (len, validated) = match len {
                Some(Some(len)) if offset + len as usize <= filled => {
                    if offset == 0 {
                        self.hooks.round_read();
                    }
                    let frame = frames.slice(offset..offset + len as usize);
                    (len, self.decode_live_frame(start, &frame))
                }
                // A refused header, or a frame the file does not hold.
                Some(None) => (0, Err(StorageError::IncompleteLiveFrame)),
                _ if offset == 0 => (0, Err(StorageError::IncompleteLiveFrame)),
                // The read ended inside this frame: the next round starts at it.
                _ => break,
            };
            let failed = validated.is_err();
            *slot = Some(PreparedLiveFrame {
                start,
                len,
                validated,
            });
            if failed {
                break;
            }
            offset += len as usize;
        }
        (frames, prepared)
    }

    /// Read what one round can use: up to `ADOPTION_ROUND_BYTES` from `cursor`,
    /// never past `through` or the extent end, and a first frame longer than
    /// that whole. The fill doubles from `ADOPTION_READ_STEP` and stops once it
    /// holds `ADOPTION_ROUND_FRAMES` frames, so a backlog of small frames is not
    /// read again by every round. Returns the filled length.
    fn fill_adoption_round(
        &self,
        file: &File,
        buffer: &mut Vec<u8>,
        cursor: u64,
        through: u64,
        end: u64,
        offset_in_file: u64,
    ) -> usize {
        let window = through
            .min(end)
            .saturating_sub(cursor)
            .min(ADOPTION_ROUND_BYTES) as usize;
        let mut want = window.min(ADOPTION_READ_STEP);
        let mut filled = Self::fill_adoption_buffer(file, buffer, 0, want, offset_in_file);
        let first = buffer[..filled]
            .get(..4)
            .and_then(|header| self.live_frame_len(header, cursor, through, end));
        let limit = first.map_or(window, |len| window.max(len as usize));
        let (mut walked, mut count) = (0, 0);
        // A short read ends the fill: the file holds no more.
        while filled == want && want < limit {
            while count < ADOPTION_ROUND_FRAMES
                && let Some(header) = buffer[..filled].get(walked..walked + 4)
            {
                let start = cursor + walked as u64;
                // A refused header ends the round: it is already read.
                let Some(len) = self.live_frame_len(header, start, through, end) else {
                    return filled;
                };
                if walked + len as usize > filled {
                    break;
                }
                walked += len as usize;
                count += 1;
            }
            if count == ADOPTION_ROUND_FRAMES {
                break;
            }
            want = (want * 2).min(limit);
            filled = Self::fill_adoption_buffer(file, buffer, filled, want, offset_in_file);
        }
        filled
    }

    /// Read `[offset_in_file + from, offset_in_file + to)` into
    /// `buffer[from..to]` and return the bytes now filled. A short file or a
    /// read error stops the fill; the frames beyond it then fail to validate.
    fn fill_adoption_buffer(
        file: &File,
        buffer: &mut Vec<u8>,
        from: usize,
        to: usize,
        offset_in_file: u64,
    ) -> usize {
        // Grow only, geometrically up to the frame cap: a refill overwrites the
        // bytes it uses, so no zero fill.
        if buffer.len() < to {
            if buffer.capacity() < to {
                let capacity = to.max(buffer.capacity() * 2).min(MAX_FRAME_BYTES);
                buffer.reserve_exact(capacity - buffer.len());
            }
            buffer.resize(to, 0);
        }
        let mut filled = from;
        while filled < to {
            match file.read_at(&mut buffer[filled..to], offset_in_file + filled as u64) {
                Ok(0) => break,
                Ok(read) => filled += read,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => break,
            }
        }
        filled
    }

    fn probe_adoption_frame(
        &self,
        file: &File,
        buffer: &mut Vec<u8>,
        start: u64,
        through: u64,
        end: u64,
        file_bytes: u64,
    ) -> Result<u64, StorageError> {
        // A frame can be a few dozen bytes and start inside a page, so the
        // probe reads only the declared bytes.
        if through - start < crate::distributed::group::packed::PACKED_MIN_FRAME_BYTES
            || end - start < crate::distributed::group::packed::PACKED_MIN_FRAME_BYTES
        {
            return Err(StorageError::IncompleteLiveFrame);
        }
        let read_len = (through - start).min(end - start).min(4096) as usize;
        if buffer.len() < read_len {
            buffer.resize(read_len, 0);
        }
        file.read_exact_at(&mut buffer[..read_len], start % file_bytes)
            .map_err(Self::adoption_read_error)?;
        self.live_frame_len(&buffer[..4], start, through, end)
            .ok_or(StorageError::IncompleteLiveFrame)
    }

    /// Read one complete frame into `buffer` and hand the allocation to the
    /// caller as the owner of those bytes. The returned `Bytes` pins it: nothing
    /// may resize or refill `buffer` until every decoded slice is dropped, and
    /// `Bytes::into_vec` then reclaims the same allocation.
    fn read_frame_owned(
        &self,
        file: &File,
        buffer: &mut Vec<u8>,
        start: u64,
        len: u64,
        file_bytes: u64,
    ) -> Result<Bytes, StorageError> {
        // Keep geometric reuse without allocating past the hard frame cap.
        if buffer.capacity() < len as usize {
            let capacity = (len as usize)
                .max(buffer.capacity() * 2)
                .min(MAX_FRAME_BYTES);
            buffer.reserve_exact(capacity - buffer.len());
        }
        // The whole frame is read here, including the block the boundary probe
        // already inspected: the probe's copy must not be reused as the body of
        // a buffer this call hands away.
        buffer.resize(len as usize, 0);
        file.read_exact_at(&mut buffer[..], start % file_bytes)
            .map_err(Self::adoption_read_error)?;
        Ok(Bytes::from(std::mem::take(buffer)))
    }

    /// Accept the live frame at `offset` this call owns, within the configured
    /// limits. Acceptance checks every CRC and the frame's shape; publication
    /// needs no key, so none is decoded and no schema applies.
    fn decode_live_frame(
        &self,
        offset: u64,
        frame: &Bytes,
    ) -> Result<ValidatedLiveFrame, StorageError> {
        let config = self.config();
        let accepted = frame::accept(frame, &log_stream(config), offset)
            .map_err(|_| StorageError::IncompleteLiveFrame)?;
        if accepted.encoded_len() != frame.len()
            || frame.len() - FRAME_HEADER_LEN > config.group_limits.max_encoded_bytes
        {
            return Err(StorageError::IncompleteLiveFrame);
        }
        let mut batches = SmallVec::new();
        for batch in accepted.batches() {
            if batches.len() == config.group_limits.max_batches as usize
                || batch.count > config.batch_limits.max_operations
                || batch.encoded_len() > config.batch_limits.max_encoded_bytes
            {
                return Err(StorageError::IncompleteLiveFrame);
            }
            batches.push(AdoptedBatch {
                sequence: batch.sequence,
                // Both are below `MAX_FRAME_BYTES`, so they fit.
                extent: BatchExtent::new(batch.offset as u32, batch.encoded_len() as u32),
                records: match batch.kind {
                    Kind::DropCells => 0,
                    Kind::Point | Kind::Relocated => batch.count,
                },
            });
        }
        // Acceptance checked this header word, so it is the frame CRC.
        let crc = u32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]);
        Ok(ValidatedLiveFrame { batches, crc })
    }

    fn adoption_read_error(error: io::Error) -> StorageError {
        if error.kind() == io::ErrorKind::UnexpectedEof {
            StorageError::IncompleteLiveFrame
        } else {
            StorageError::Io(error)
        }
    }

    // Request adoption reads and validates immutable bytes below declared through
    // without state. Ordered publication rechecks token, lifecycle and cursor;
    // concurrent adopters cannot publish the same frame twice. The revoked-tail
    // seal scan below retains its existing single-frame locked read semantics.
    pub(super) fn adopt_live_frame(
        &self,
        state: &mut State,
        open: &mut OpenLiveExtent,
        through: u64,
    ) -> Result<LiveFrameStep, StorageError> {
        let start = open.adoption.adopted_end;
        if through <= start {
            return Ok(LiveFrameStep::End);
        }
        let len = self.probe_adoption_frame(
            &open.allocation.file,
            &mut open.buffer,
            start,
            through,
            open.extent.end,
            open.extent.segment.bytes,
        )?;
        let frame = self.read_frame_owned(
            &open.allocation.file,
            &mut open.buffer,
            start,
            len,
            open.extent.segment.bytes,
        )?;
        let validated = self.decode_live_frame(start, &frame)?;
        let step = self.publish_adoption_frame(state, open, start, len, validated)?;
        // Publication dropped the group and every slice of `frame`, so the read
        // allocation returns to the extent instead of being reallocated.
        open.buffer = retained(frame.into_vec());
        Ok(step)
    }

    fn publish_adoption_frame(
        &self,
        state: &mut State,
        open: &mut OpenLiveExtent,
        start: u64,
        len: u64,
        validated: ValidatedLiveFrame,
    ) -> Result<LiveFrameStep, StorageError> {
        // The order rule of a log, which recovery applies the same way. With the
        // rising sequences inside a frame it makes every version new.
        if let (Some(last), Some(first)) = (state.last_sequence, validated.batches.first())
            && first.sequence <= last
        {
            return Err(StorageError::IncompleteLiveFrame);
        }
        check_frame_capacity(
            self.config().max_batches.min(1024),
            self.config().max_reference_metadata_bytes,
            validated.batches.len(),
            validated
                .batches
                .iter()
                .map(|batch| batch.records as usize)
                .sum(),
        )?;
        check_stream_end(start, len)?;
        state.poison = Some(WriterPoison::Fatal);
        self.publish_live_group(
            state,
            &mut open.adoption,
            &validated,
            WalPosition::new(start, len as u32),
        )?;
        open.adoption.adopted_end = start + len;
        state.poison = None;
        Ok(LiveFrameStep::Adopted)
    }

    /// Publish one validated frame's batches and fold its receipts into the
    /// extent's adoption proof. The digest and count move only after the whole
    /// frame publishes, so a failed publish leaves the proof unchanged.
    fn publish_live_group(
        &self,
        state: &mut State,
        adoption: &mut nvmeof::live_storage::LiveAdoption,
        frame: &ValidatedLiveFrame,
        position: WalPosition,
    ) -> Result<(), StorageError> {
        use nvmeof::live_storage::extend_live_receipt_digest;
        let group_end = position.offset() + position.frame_len() as u64;
        let receipt_digest = extend_live_receipt_digest(adoption.receipt_digest, frame.crc);
        let receipt_count = adoption.receipt_count + frame.batches.len() as u64;
        let last_sequence = frame.batches.last().map(|batch| batch.sequence);
        state
            .hooks
            .published(self.config(), &frame.batches, position);
        self.hooks.after_live_publish()?;
        state.appended_end = group_end;
        if let Some(sequence) = last_sequence {
            state.progress.appended(BatchVersion {
                epoch: self.config().inventory.epoch,
                sequence,
            });
        }
        // Adoption proves APPENDED bytes only. Checkpoint proofs still require
        // the owner's separate covering persistence barrier.
        if let Some(frontier) = self.frontier.get() {
            match frontier.publish_appended(group_end, frame.batches.len() as u64) {
                Ok(()) => {}
                // A lifecycle transition owns adoption while its frontier is
                // stopped. The syncer drain at retirement adopts frames that
                // external writers left below the extent end; the seal adopts
                // the same way. Each transition persists the appended prefix
                // itself, so the adopted frame is durable before that
                // transition reports success. Every other stopped frontier, and
                // every other frontier error, still fails.
                Err(FrontierError::Stopped) if state.lifecycle.owns_stopped_frontier() => {}
                Err(_) => {
                    return Err(StorageError::Invalid(
                        "durability frontier rejected a live group",
                    ));
                }
            }
        }
        state.last_sequence = last_sequence;
        if let Some(last) = last_sequence {
            let size = self.config().wal_file_bytes;
            let start = position.offset() - position.offset() % size;
            state.file_last_sequences.insert(start, last);
        }
        #[cfg(test)]
        {
            state.stats.appended_groups += 1;
        }
        adoption.receipt_digest = receipt_digest;
        adoption.receipt_count = receipt_count;
        Ok(())
    }
}
