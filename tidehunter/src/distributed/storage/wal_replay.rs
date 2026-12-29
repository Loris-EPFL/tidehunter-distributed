//! Owner positions are durable only after the WAL barrier and atomic root install.
use super::*;
use crate::distributed::frame;

mod recover;
mod root;
pub(super) use root::{ROOT, WalRoot};

/// Recovery scans read beyond the durable frontier, where a frame can be absent or
/// torn. Only these outcomes mean "no valid frame here": a missing file, a short
/// file, or bytes that fail the frame, CRC, decode or batch checks. Any other I/O
/// error leaves the bytes unknown: recovery must fail, never read it as absent.
fn frame_missing_or_invalid(error: &StorageError) -> bool {
    match error {
        StorageError::Io(error) => matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof
        ),
        StorageError::Wal(_)
        | StorageError::Unknown(_)
        | StorageError::CurrentFileCapExhausted(_) => false,
        _ => true,
    }
}

/// [`FRAME_BOUNDARY`] for a frame that is missing or invalid. A read that
/// failed keeps its own error: the bytes can be right.
fn boundary_error(error: StorageError) -> StorageError {
    if frame_missing_or_invalid(&error) {
        StorageError::Invalid(FRAME_BOUNDARY)
    } else {
        error
    }
}

/// A frame the durable frontier or root requires is shorter than its header
/// declares: name the changed WAL file instead of a bare short read.
fn required_frame_error(error: StorageError, required: bool) -> StorageError {
    if required
        && matches!(&error, StorageError::Io(error) if error.kind() == io::ErrorKind::UnexpectedEof)
    {
        StorageError::Invalid("WAL backing file identity, size or allocation changed")
    } else {
        error
    }
}

/// A recovery read beyond the durable frontier. Names the read for the hook
/// that can replace its result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RecoveryRead {
    /// Later-fragment probe: open, header read, body read.
    ProbeOpen,
    ProbeHeader,
    ProbeBody,
    /// Main replay scan: a frame header read.
    ScanHeader,
    /// Packed tail padding: the zero bytes from the header to the page boundary.
    PackedPadding,
    /// Skip marker zero-suffix chunk read.
    SkipSuffix,
}

/// The read's own result, unless a hook replaces it. Callers classify the
/// returned error with the same classifier either way.
#[inline]
fn read_result<T>(
    read: RecoveryRead,
    offset: u64,
    result: Result<T, StorageError>,
) -> Result<T, StorageError> {
    match hooks::read_fault(read, offset) {
        Some(error) => Err(error),
        None => result,
    }
}

pub(super) const FRAME_BOUNDARY: &str = "replay position is not a frame boundary";

/// How a page scan must treat its start offset.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum StartProof {
    /// A caller-named cursor: the scan proves it by decoding its fragment's
    /// groups from the fragment's first byte, so a position inside a group is
    /// refused instead of read as a frame header.
    Walk,
    /// [`PartitionLog::replay_start_at_or_below`] resolved the origin to a
    /// group boundary, or deliberately returned the coarse fragment floor when
    /// no boundary was known. The scan starts there and applies its own skip
    /// and tolerance rules.
    Resolved,
}

/// One page scan request: the start offset, the exclusive end, and how the
/// start's boundary is known.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ReplayStart {
    pub(super) at: u64,
    pub(super) end: u64,
    pub(super) proof: StartProof,
    /// The stream is a leased live stream, whose packed extent tail pads its
    /// last page with zeros and places the marker at the next page boundary.
    /// An ordinary stream keeps its marker at the exact append end, where a
    /// zero header is a lost marker and never page padding.
    pub(super) live: bool,
}

/// Fragment-aligned start of a replay of `offset`.
///
/// A stored stream front is fragment aligned, and an aligned offset is always a
/// frame boundary, which is what the owner's page read requires. Flooring an
/// unaligned offset widens the replay instead of narrowing it, so no batch at
/// or above the true start is missed. It can also reach batches below the true
/// start. Those are not harmless to apply: the replay driver must drop every
/// batch below the region cut (`hybrid::replay`, `below_cut_skipped`), because a
/// replayed entry hides a newer blob entry of the same key that another
/// stream's floor did not re-read.
pub(crate) fn aligned_replay_start(offset: u64, fragment_bytes: u64) -> u64 {
    if fragment_bytes == 0 {
        return offset;
    }
    offset - offset % fragment_bytes
}

/// End, retired set, liveness and durable end of a sealed stream.
pub(super) type SealedBounds = (u64, Option<Arc<WalRoot>>, bool, u64);

/// A whole accepted frame. Batch addresses are in `receipts`. No schema applied:
/// a reader that uses the keys checks them.
#[derive(Clone, Debug)]
pub struct DecodedGroup {
    pub group: CompleteGroup,
    pub receipts: Vec<AppendedBatch>,
    pub position: WalPosition,
    pub frame_end: u64,
}

#[derive(Clone, Debug)]
pub struct ReplayPage {
    pub groups: Vec<DecodedGroup>,
    pub next: Option<u64>,
}

impl PartitionLog {
    pub(super) fn is_retired(&self, offset: u64) -> Result<bool, StorageError> {
        Ok(self
            .state
            .lock()
            .wal_root
            .as_ref()
            .is_some_and(|root| root.retired.contains(offset)))
    }

    /// The durable retirement root must cover every file below the sealed end.
    pub(crate) fn trim_retired_prefix(&self, end: u64) -> bool {
        if end == 0 {
            return true;
        }
        let last_start = (end - 1) / self.config().wal_file_bytes * self.config().wal_file_bytes;
        self.state
            .lock()
            .wal_root
            .as_ref()
            .and_then(|root| root.retired.skip_end(0))
            .is_some_and(|retired_end| retired_end > last_start)
    }

    pub(super) fn install_wal_root(&self, root: &WalRoot) -> Result<(), StorageError> {
        self.hooks.before_root_install(&self.path, root)?;
        root.install(&self.path)
    }

    pub(super) fn open_replay_file(&self, offset: u64) -> Result<File, StorageError> {
        let id = crate::wal::position::WalFileId::from_u64(offset / self.config().wal_file_bytes);
        Ok(File::open(
            self.config().layout().wal_file_name(&self.path, id),
        )?)
    }

    #[allow(
        clippy::expect_used,
        reason = "the branch above installs the file before this reference"
    )]
    fn replay_file<'a>(
        &self,
        cached: &'a mut Option<(u64, File)>,
        offset: u64,
    ) -> Result<&'a File, StorageError> {
        let id = offset / self.config().wal_file_bytes;
        if cached.as_ref().is_none_or(|(previous, _)| *previous != id) {
            *cached = Some((id, self.open_replay_file(offset)?));
        }
        Ok(&cached.as_ref().expect("file installed above").1)
    }

    pub(super) fn frame_header(&self, file: &File, offset: u64) -> Result<[u8; 8], StorageError> {
        let mut header = [0; 8];
        file.read_exact_at(&mut header, offset % self.config().wal_file_bytes)?;
        self.hooks.scan_read(header.len());
        Ok(header)
    }

    /// Whether a valid group starts at `offset`. `Ok(false)` only for an absent or
    /// invalid frame; any other I/O error is returned.
    fn probe_valid_frame(
        &self,
        cached: &mut Option<(u64, File)>,
        offset: u64,
    ) -> Result<bool, StorageError> {
        let absent = |error: StorageError| {
            if frame_missing_or_invalid(&error) {
                Ok(false)
            } else {
                Err(error)
            }
        };
        let file = match read_result(
            RecoveryRead::ProbeOpen,
            offset,
            self.replay_file(cached, offset),
        ) {
            Ok(file) => file,
            Err(error) => return absent(error),
        };
        match read_result(
            RecoveryRead::ProbeHeader,
            offset,
            self.frame_header(file, offset),
        ) {
            Ok(header) if header == [0; 8] || header == [0xff; 8] => return Ok(false),
            Ok(_) => {}
            Err(error) => return absent(error),
        }
        match read_result(
            RecoveryRead::ProbeBody,
            offset,
            self.decode_group_from_file(file, offset),
        ) {
            Ok(_) => Ok(true),
            Err(error) => absent(error),
        }
    }

    /// Accept the frame at `offset`. No configured limit applies: the frame
    /// format and the fragment end bound it.
    pub(super) fn decode_group_from_file(
        &self,
        file: &File,
        offset: u64,
    ) -> Result<DecodedGroup, StorageError> {
        let header = self.frame_header(file, offset)?;
        let frame_len =
            frame::declared_len(&header).map_err(|_| StorageError::Invalid(FRAME_BOUNDARY))?;
        if offset % self.config().fragment_bytes + frame_len as u64 > self.config().fragment_bytes {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        let bytes = self.read_bytes(file, offset, frame_len)?;
        let group =
            CompleteGroup::accept(&log_stream(self.config()), offset, bytes).map_err(|error| {
                match error {
                    // Not a frame: the same verdict as an invalid boundary.
                    GroupError::Frame(_) => StorageError::Invalid(FRAME_BOUNDARY),
                    error => error.into(),
                }
            })?;
        let position = WalPosition::new(offset, frame_len as u32);
        let mut receipts = Vec::with_capacity(group.batches().len());
        for (batch, member) in group.batches().iter().zip(group.batch_offsets()) {
            validate_batch(self.config(), batch)?;
            receipts.push(receipt_for(
                self.config(),
                batch,
                member_position(position, *member, batch),
            ));
        }
        self.hooks.replay_decoded();
        Ok(DecodedGroup {
            group,
            receipts,
            position,
            frame_end: offset + frame_len as u64,
        })
    }

    pub(super) fn read_bytes(
        &self,
        file: &File,
        offset: u64,
        len: usize,
    ) -> Result<minibytes::Bytes, StorageError> {
        let mut bytes = vec![0; len];
        file.read_exact_at(&mut bytes, offset % self.config().wal_file_bytes)?;
        self.hooks.scan_read(len);
        Ok(bytes.into())
    }

    /// End, retired set, liveness and durable end of this sealed stream, which
    /// must cover `require_end`.
    pub(super) fn sealed_replay_bounds(
        &self,
        require_end: u64,
    ) -> Result<SealedBounds, StorageError> {
        let state = self.state.lock();
        if !state.sealed || state.writer.is_some() {
            return Err(StorageError::Invalid(
                "replay requires sealed immutable epoch",
            ));
        }
        if state.appended_end < require_end {
            return Err(StorageError::Invalid(
                "sealed WAL ends below the required position",
            ));
        }
        Ok((
            state.appended_end,
            state.wal_root.clone(),
            state.live,
            state.wal_root.as_ref().map_or(0, |root| root.synced_end),
        ))
    }

    /// Replay whole groups; the cursor is a WAL offset, never a receipt ordinal.
    /// `max_bytes` bounds the sum of member frame lengths plus 256 bytes per
    /// receipt. A first group larger than either page bound is returned whole.
    ///
    /// Replay bounded by the committed-prefix witness, starting at the largest
    /// group boundary at or below `from`.
    ///
    /// A stored stream front is a per-stream lower bound: a member offset, a
    /// published tail, or a dropped floor. A group frame holds one or more
    /// batches, so the front can lie inside a group.
    ///
    /// The safety claim, stated once here and referred to elsewhere: the
    /// stored front is at or below the start offset of every batch that the
    /// stored region's cut does not cover (I3/I4). A start at the largest group
    /// boundary at or below the front therefore cannot skip an uncovered
    /// batch. The batches of the straddling group that precede the front are
    /// covered by the stored blobs, and replay drops them as below the cut.
    /// Starting a whole fragment below the front, the coarse rule this
    /// replaces, re-reads up to one fragment of such batches per stream.
    ///
    /// Two documented exceptions keep an open from failing when the front
    /// cannot name a group boundary: a front inside a retired interval resumes
    /// at the interval's end (retirement proves every batch below it covered,
    /// so this start is still at or below every uncovered batch), and when the
    /// fragment floor holds no group the scan falls back to that floor. The
    /// start-resolution helper below states both; neither skips an uncovered
    /// batch.
    pub fn replay_page_from_front(
        &self,
        from: u64,
        limit: usize,
        max_bytes: usize,
        require_end: u64,
    ) -> Result<ReplayPage, StorageError> {
        let (end, retired, live, strict_end) = self.sealed_replay_bounds(require_end)?;
        let from = self.replay_start_at_or_below(from, end, retired.as_deref(), live)?;
        self.replay_groups(
            ReplayStart {
                at: from,
                end,
                proof: StartProof::Resolved,
                live,
            },
            end,
            retired.as_deref(),
            (!live).then_some(strict_end),
            limit,
            max_bytes,
        )
    }

    /// The largest group boundary at or below `from`, within `end`.
    ///
    /// `from` is a stored stream front (the invariant is stated on
    /// [`Self::replay_page_from_front`]), which a group frame may contain. The
    /// returned start is at or below every batch the stored cut does not
    /// cover: a batch below the front is covered by the cut, so replay drops
    /// it, while skipping it could lose the stream's uncovered suffix. The one
    /// start above the front is the end of a retired interval that contains
    /// the front: retirement is authorized only by a durable watermark, so
    /// every batch below that end is covered too.
    ///
    /// The walk ([`Self::frame_start_at_or_below`]) reads frame headers only, so
    /// a damaged frame body below `from` does not refuse a replay (a damaged
    /// header length still does); the page scan checks the group at the returned
    /// start.
    fn replay_start_at_or_below(
        &self,
        from: u64,
        end: u64,
        retired: Option<&WalRoot>,
        live: bool,
    ) -> Result<u64, StorageError> {
        if !from.is_multiple_of(8) || from > end {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        if from == end {
            // Nothing to replay; the caller returns an empty page without
            // treating this offset as a group start.
            return Ok(from);
        }
        // Relaxed is sufficient: this caches a scalar proof about immutable bytes.
        if self.replay_next.load(Ordering::Relaxed) == from {
            return Ok(from);
        }
        // The walk reads live WAL bytes; retirement must not trim them under
        // it. The page scan re-acquires admission for itself.
        let _admission = self.read_admission()?;
        let fragment = self.config().fragment_bytes;
        let start = self.frame_start_at_or_below(
            from / fragment * fragment,
            from,
            retired.map(|root| &root.retired),
            live,
        )?;
        Ok(start.min(end))
    }

    /// Whole groups that start in `start.at..start.end`, skipping retired
    /// intervals and validated skip suffixes. Every group frame must end at or
    /// below `frame_bound` (at least `start.end`): a group that starts below
    /// `start.end` is read whole. An undecodable group is corruption, except at
    /// or above `tolerate_from` (a sealed non-live tail beyond its strict
    /// bound). `start.proof` says whether the start still needs its
    /// fragment-boundary proof, which cannot read a retired or mid-fragment
    /// floor.
    pub(super) fn replay_groups(
        &self,
        start: ReplayStart,
        frame_bound: u64,
        retired: Option<&WalRoot>,
        tolerate_from: Option<u64>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<ReplayPage, StorageError> {
        let ReplayStart {
            at: from,
            end,
            proof,
            live,
        } = start;
        if limit == 0 || limit > 256 {
            return Err(StorageError::Invalid("receipt page limit must be 1..=256"));
        }
        if !from.is_multiple_of(8) || from > end || end > frame_bound {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        let _admission = self.read_admission()?;
        let mut file = None;
        if proof == StartProof::Walk {
            // A zero tail is a legal cursor only at a boundary reached from the
            // fragment's first outer frame, not inside an inner member's zero data.
            let mut boundary = from / self.config().fragment_bytes * self.config().fragment_bytes;
            // Relaxed is sufficient: this caches a scalar proof about immutable bytes.
            if self.replay_next.load(Ordering::Relaxed) == from {
                boundary = from;
            }
            while boundary < from {
                let decoded = self
                    .replay_file(&mut file, boundary)
                    .and_then(|file| self.decode_group_from_file(file, boundary))
                    .map_err(boundary_error)?;
                boundary = decoded
                    .frame_end
                    .checked_add(7)
                    .ok_or(StorageError::Capacity)?
                    & !7;
                if boundary > from {
                    return Err(StorageError::Invalid(FRAME_BOUNDARY));
                }
            }
        }
        let mut cursor = from;
        let mut count = 0;
        let mut bytes = 0usize;
        let mut groups = Vec::new();
        while cursor < end {
            let file_start = cursor / self.config().wal_file_bytes * self.config().wal_file_bytes;
            // Jump over a whole retired interval; never visit its files one by one.
            if let Some(skip) = retired
                .as_ref()
                .and_then(|root| root.retired.skip_end(file_start))
            {
                cursor = skip.min(end);
                continue;
            }
            let fragment_end =
                (cursor / self.config().fragment_bytes + 1) * self.config().fragment_bytes;
            let current_file = self
                .replay_file(&mut file, cursor)
                .map_err(boundary_error)?;
            let header = read_result(
                RecoveryRead::ScanHeader,
                cursor,
                self.frame_header(current_file, cursor),
            )
            .map_err(boundary_error)?;
            // A packed live extent pads the unused remainder of its last page
            // with zeros and places the tail marker at the next page boundary
            // (design §15.4), so a page scan reaches a zero header inside a
            // page. Cross that padding only on the proof `packed_tail_crossing`
            // states; zeros anywhere else are a page rewrite that never landed,
            // and the frames above them were never released.
            if live
                && let Some(crossed) = self.packed_tail_crossing(
                    current_file,
                    cursor,
                    &header,
                    fragment_end,
                    frame_bound,
                    None,
                )?
            {
                cursor = crossed;
                continue;
            }
            if header == [0xff; 8] {
                self.validate_skip_suffix(current_file, cursor, fragment_end)
                    .map_err(boundary_error)?;
                // The witness and the durable bound must sit on a frame
                // boundary: a cut inside the suffix is corruption, not a
                // silent truncation. A coverage cut below it only ends the
                // page, which the loop's own bound already handles.
                if fragment_end > frame_bound {
                    return Err(StorageError::Invalid(FRAME_BOUNDARY));
                }
                cursor = fragment_end;
                continue;
            }
            let decoded = match self.decode_group_from_file(current_file, cursor) {
                Ok(decoded) => decoded,
                Err(error)
                    if tolerate_from.is_some_and(|strict_end| cursor >= strict_end)
                        && frame_missing_or_invalid(&error) =>
                {
                    cursor = fragment_end.min(end);
                    continue;
                }
                Err(error) => return Err(boundary_error(error)),
            };
            if decoded.frame_end > frame_bound {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            let group_bytes = decoded.receipts.iter().try_fold(0usize, |bytes, receipt| {
                bytes
                    .checked_add(receipt.address().len as usize + 256)
                    .ok_or(StorageError::Capacity)
            })?;
            let next_bytes = bytes
                .checked_add(group_bytes)
                .ok_or(StorageError::Capacity)?;
            if count != 0 && (count + decoded.receipts.len() > limit || next_bytes > max_bytes) {
                break;
            }
            cursor = decoded
                .frame_end
                .checked_add(7)
                .ok_or(StorageError::Capacity)?
                & !7;
            count += decoded.receipts.len();
            bytes = next_bytes;
            groups.push(decoded);
            if count >= limit || bytes >= max_bytes {
                break;
            }
        }
        let next = (cursor < end).then_some(cursor);
        // This is only a boundary hint; no mutable data is published with it.
        self.replay_next
            .store(next.unwrap_or(u64::MAX), Ordering::Relaxed);
        Ok(ReplayPage { groups, next })
    }

    /// Cross the zero padding of a packed live extent's last page, or refuse it.
    ///
    /// `cursor` holds an all-zero frame header inside a page, which
    /// [`crate::distributed::group::packed::packed_tail_skip`] maps to the next
    /// page boundary. A packed page write can tear at logical-block
    /// granularity (design §16.1), so every byte of `[cursor, next)` must be
    /// zero before the crossing; otherwise the old zero header and a later
    /// nonzero block of the same write would be skipped as padding.
    ///
    /// The next page boundary must then be the tail the extent's close wrote
    /// (design §15.4): the skip marker with zeros through the fragment end, or
    /// the fragment end itself when the padding is in the last page and no
    /// marker was written there. A fragment-end crossing must lie at or below
    /// `bound`, the caller's durable frontier or replay witness: a cut inside the
    /// padding or inside the skip suffix is corruption, never a silent
    /// truncation, and no frame above a hole is returned. A marker crossing
    /// proves that its extent close drained every earlier frame before writing
    /// the marker, so the live scan may pass the persisted strict prefix up to
    /// `marker_bound` when the caller names one.
    ///
    /// Returns the position after the whole tail, or `None` when the header is
    /// not packed tail padding.
    pub(super) fn packed_tail_crossing(
        &self,
        file: &File,
        cursor: u64,
        header: &[u8],
        fragment_end: u64,
        bound: u64,
        marker_bound: Option<u64>,
    ) -> Result<Option<u64>, StorageError> {
        let Some(next) = crate::distributed::group::packed::packed_tail_skip(cursor, header) else {
            return Ok(None);
        };
        let len = next.saturating_sub(cursor);
        let mut padding = [0u8; crate::distributed::group::LIVE_BLOCK_SIZE];
        if len == 0 || len as usize > padding.len() {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        let padding_read = read_result(
            RecoveryRead::PackedPadding,
            cursor,
            file.read_exact_at(
                &mut padding[..len as usize],
                cursor % self.config().wal_file_bytes,
            )
            .map_err(StorageError::Io),
        );
        match padding_read {
            Ok(()) => {}
            Err(error) if frame_missing_or_invalid(&error) => {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            Err(error) => return Err(error),
        }
        self.hooks.scan_read(len as usize);
        if padding[..len as usize].iter().any(|byte| *byte != 0) {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        if next > fragment_end {
            return Err(StorageError::Invalid(FRAME_BOUNDARY));
        }
        if next == fragment_end {
            if next > bound {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
        } else {
            let limit = marker_bound.unwrap_or(bound);
            if fragment_end > limit {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            let marker_result = read_result(
                RecoveryRead::ScanHeader,
                next,
                self.frame_header(file, next),
            );
            let marker = match marker_result {
                Ok(marker) => marker,
                Err(error) if frame_missing_or_invalid(&error) => {
                    return Err(StorageError::Invalid(FRAME_BOUNDARY));
                }
                Err(error) => return Err(error),
            };
            if marker != [0xff; 8] {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            match self.validate_skip_suffix(file, next, fragment_end) {
                Ok(()) => {}
                Err(error) if frame_missing_or_invalid(&error) => {
                    return Err(StorageError::Invalid(FRAME_BOUNDARY));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(Some(fragment_end))
    }

    pub(super) fn validate_skip_suffix(
        &self,
        file: &File,
        offset: u64,
        end: u64,
    ) -> Result<(), StorageError> {
        let mut cursor = offset + 8;
        let mut buffer = [0; 65536];
        while cursor < end {
            let count = (end - cursor).min(buffer.len() as u64) as usize;
            read_result(
                RecoveryRead::SkipSuffix,
                cursor,
                file.read_exact_at(&mut buffer[..count], cursor % self.config().wal_file_bytes)
                    .map_err(StorageError::Io),
            )?;
            self.hooks.scan_read(count);
            if buffer[..count].iter().any(|byte| *byte != 0) {
                return Err(StorageError::Invalid(FRAME_BOUNDARY));
            }
            cursor += count as u64;
        }
        Ok(())
    }
}

