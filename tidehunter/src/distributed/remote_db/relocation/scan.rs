//! What a pass reads from the owners: the frozen stream intervals, their
//! paged batches and the per-stream targets they give.

use super::*;

/// Batches requested per owner page; one page per stream is the merge state.
const PAGE_BATCHES: u16 = 256;

/// One stream's scanned interval, frozen with `Q`.
pub(super) struct StreamScan {
    pub(super) node: usize,
    pub(super) partition: u32,
    pub(super) generation: u64,
    pub(super) from: u64,
    pub(super) required_end: u64,
}

/// Merge cursor of one stream: at most one owner page of batches.
pub(super) struct Cursor {
    pub(super) scan: StreamScan,
    pub(super) next: Option<u64>,
    pub(super) buffer: VecDeque<RelocationBatch>,
    /// Members read ahead for the next filtered puts of the stream, each with
    /// its put's position; `None` when the page read failed or the record is
    /// not a put.
    pub(super) members: VecDeque<(OwnerPosition, Option<(Bytes, Bytes)>)>,
    /// First unretired offset at or after `from`, from the first page.
    pub(super) start: Option<u64>,
    /// Set once nothing more will be fetched.
    pub(super) upper: Option<u64>,
    /// True when a record at or above the scan cut `Q` is known to exist:
    /// native's scan stops at its first record at or above its upper limit.
    /// A scan that found none, with nothing published while it ran, ended
    /// where native reaches `EndOfWal` and stops with terminal 0.
    pub(super) above_cut: bool,
}

/// Whether `version` is at or above the scan cut `q`. Cuts are exclusive, so
/// the batch at `q` is the first unprocessed one and the scan stops there, as
/// native's `position.offset() >= upper_limit` test does.
pub(super) fn at_or_above_cut(version: BatchVersion, q: BatchVersion) -> bool {
    version >= q
}

impl ConcurrentRemoteDatabase {
    /// `Q` and the retained streams' scan intervals, frozen together in one
    /// publication-actor capture. It returns after every batch published at
    /// that capture is synced, so each owner serves its pages up to the frozen
    /// end: an owner adopts written bytes when it syncs them. The last result
    /// is the capture's `published_next`.
    pub(super) fn freeze_relocation_scan(
        &self,
        cancel: &AtomicBool,
    ) -> Result<(Option<BatchVersion>, Vec<StreamScan>, bool, u64), LocalDbError> {
        let core = self.write_core();
        let q = core.table.last_processed();
        // One consistent view from the actor: `published_next` and the scan
        // intervals are captured together, and no lock is held across the pass.
        let state = core.capture_publisher()?;
        let published_next = state.published_next;
        // Cuts are exclusive (`below(cut) = version < cut`) and `published_next`
        // is the next sequence to publish, so `q == published_next` names only
        // published batches: it is the normal idle state (everything published
        // and processed). A cut ABOVE the published floor names a batch that may
        // still be published under us; the publisher state is the authority.
        if q != BatchVersion::NONE && q.epoch == core.epoch && q.sequence > published_next {
            return Err(LocalDbError::new(
                "relocation stable cut exceeds published floor",
            ));
        }
        let q = (q != BatchVersion::NONE).then_some(q);
        let mut streams = Vec::new();
        let mut any_adopted_start = false;
        for (node, generations) in state.retained_epochs.iter().enumerate() {
            let partition = core.config.endpoints[node].partition;
            for &generation in generations {
                let from = state
                    .callback_starts
                    .get(&(partition, generation))
                    .copied()
                    .unwrap_or(0);
                any_adopted_start |= from > 0;
                let Some(position) = state.positions.get(&(partition, generation)) else {
                    continue;
                };
                // A stream whose durable prefix is not contiguous yet has no
                // scan bound that proves completeness: skip it, never guess.
                if !position.complete {
                    continue;
                }
                // A sealed stream whose adopted start reached its end has no
                // byte left to scan. The clean-tail target is rounded up to
                // the end of the last file, so the start can lie above the
                // end; the owner refuses a page whose start is above its end.
                if generation < core.epoch && from >= position.durable_end {
                    continue;
                }
                streams.push(StreamScan {
                    node,
                    partition,
                    generation,
                    from,
                    required_end: position.durable_end,
                });
            }
        }
        streams.sort_by_key(|stream| (stream.partition, stream.generation));
        if let Some(durable) = core.durable_cut.get()
            && q.is_some()
        {
            durable
                .wait_through(published_next, self.config.timeout, || {
                    // Relaxed: the canceller sets the flag, then wakes this wait.
                    if cancel.load(Ordering::Relaxed) {
                        return Err(cancelled());
                    }
                    core.ensure_healthy()
                })
                // A slow owner only defers the pass, as it defers a store.
                .map_err(|error| match error.kind() {
                    io::ErrorKind::TimedOut => error.defer_relocation(),
                    _ => error,
                })?;
        }
        Ok((q, streams, any_adopted_start, published_next))
    }

    /// Give `cursor` a head batch or mark it ended. Batches above `Q` end
    /// the stream at their offset. The owner adopted the required end before
    /// the scan started (see [`Self::freeze_relocation_scan`]).
    pub(super) fn fill_cursor(
        &self,
        client: &mut Client,
        cursor: &mut Cursor,
        q: BatchVersion,
        probe: Option<BatchVersion>,
        cancel: &AtomicBool,
    ) -> Result<(), LocalDbError> {
        while cursor.buffer.is_empty() && cursor.upper.is_none() {
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            let Some(from) = cursor.next else {
                cursor.upper = Some(cursor.scan.required_end);
                break;
            };
            let page = client
                .relocation_page(
                    self.epoch,
                    cursor.scan.generation,
                    from,
                    cursor.scan.required_end,
                    probe,
                    PAGE_BATCHES,
                )
                .map_err(|error| {
                    let what = format!(
                        "relocation page of partition {} generation {}",
                        cursor.scan.partition, cursor.scan.generation
                    );
                    owner_error(what, Some(client), &error)
                })?;
            cursor.start.get_or_insert(page.start);
            if page.available_end < cursor.scan.required_end {
                return Err(LocalDbError::new(format!(
                    "relocation scan: partition {} generation {} ends below its synced end",
                    cursor.scan.partition, cursor.scan.generation
                )));
            }
            for batch in page.batches {
                if at_or_above_cut(batch.version, q) {
                    cursor.upper = Some(batch.address.offset);
                    cursor.above_cut = true;
                    break;
                }
                cursor.buffer.push_back(batch);
            }
            // The client reassembles split replies: a page ends at a frame.
            cursor.next = page.next.map(|next| next.offset);
        }
        Ok(())
    }

    /// The members of the next filtered puts of `keyspace` in scan order,
    /// `first` and then the batches of `later`, with one page read per owner,
    /// bounded by the page length and the copy batch bytes. A failed page
    /// keeps its rows without members, so the caller reads each of them alone
    /// and does not read the page again.
    pub(super) fn read_members(
        &self,
        keyspace: KeySpace,
        first: &[RelocationPut],
        later: &VecDeque<RelocationBatch>,
    ) -> VecDeque<(OwnerPosition, Option<(Bytes, Bytes)>)> {
        let limit = self.relocation_batch_max_bytes();
        let locations = self.write_core().table.locations();
        let mut positions = Vec::new();
        let mut rows = Vec::new();
        let mut bytes = 0usize;
        for put in first
            .iter()
            .chain(later.iter().flat_map(|batch| &batch.puts))
        {
            let descriptor = self.shape.ks(KeySpace(put.keyspace));
            if descriptor.destroyed() || descriptor.relocation_filter().is_none() {
                continue;
            }
            if KeySpace(put.keyspace) != keyspace
                || rows.len() == MAX_PAGE_RECORDS
                || bytes >= limit
            {
                break;
            }
            let Ok(position) = VersionPosition::from_owner(put.position, locations) else {
                break;
            };
            bytes = bytes.saturating_add(position.max_len() as usize);
            positions.push(put.position);
            rows.push((put.reduced_key.clone(), position));
        }
        let members = self
            .value_reader()
            .read_many_entries(keyspace, &rows)
            .unwrap_or_else(|_| vec![None; rows.len()]);
        positions.into_iter().zip(members).collect()
    }

    /// The member value of one exact position through the native decode
    /// helper, which checks the record's CRC and length, so a corrupt record
    /// fails here; the copy ladder re-points from the index view.
    pub(super) fn relocation_member(
        &self,
        descriptor: &crate::key_shape::KeySpaceDesc,
        reduced_key: &[u8],
        position: crate::distributed::types::OwnerPosition,
    ) -> Result<(Bytes, Bytes), LocalDbError> {
        // Our own scan and location table: a position they cannot express is
        // a defect, never a deferral.
        let position = VersionPosition::from_owner(position, self.write_core().table.locations())
            .map_err(|error| {
            LocalDbError::with_kind(io::ErrorKind::InvalidData, error.message())
        })?;
        self.value_reader()
            .read_indexed(descriptor, reduced_key, position)?
            .ok_or_else(|| {
                // Our own index named it: a defect, never a deferral.
                LocalDbError::with_kind(
                    io::ErrorKind::InvalidData,
                    "relocation member is not a put",
                )
            })
    }
}

/// Per-stream lo, terminal and native whole-file target. `stop` names the
/// cursor, version and offset of the first Stop batch.
pub(super) fn stream_reports(
    cursors: &[Cursor],
    stop: Option<(usize, BatchVersion, u64)>,
    file: u64,
    pct: u8,
    serving: u64,
) -> Result<Vec<StreamReport>, LocalDbError> {
    let mut reports: Vec<StreamReport> = cursors
        .iter()
        .enumerate()
        .map(|(index, cursor)| {
            let start = cursor
                .start
                .unwrap_or(cursor.scan.from)
                .max(cursor.scan.from);
            let lo = start - start % file;
            let processed_upper = cursor.upper.unwrap_or(cursor.scan.required_end);
            let ended = || processed_upper;
            // No `Stop` and no record at or above `Q` known to exist: native's
            // scan reaches `EndOfWal` and leaves the terminal at 0, so the pass
            // performs no stripe (no copy, no cutoff, no retirement). The clean
            // tail only becomes a terminal once such a record exists, scanned
            // or published during the scan, which is where native stops.
            let no_stop = stop.is_none() && !cursors.iter().any(|cursor| cursor.above_cut);
            let terminal_position = match stop {
                _ if no_stop => 0,
                Some((stream, _, offset)) if stream == index => offset,
                // Every unconsumed head is after the Stop in logical order, so
                // this stream stops at its first record, the position native's
                // linear scan would have stopped at.
                Some(_) => cursor.buffer.front().map_or_else(ended, |head| {
                    head.puts
                        .first()
                        .map_or(head.address.offset, |put| put.position.address.offset)
                }),
                None => ended(),
            };
            StreamReport {
                partition: cursor.scan.partition,
                fencing_generation: cursor.scan.generation,
                lo,
                processed_upper,
                stream_end: cursor.scan.required_end,
                terminal_position,
                rounded_target: 0,
            }
        })
        .collect();
    // Per owner: budget over its streams, oldest generation first.
    let mut partitions: Vec<u32> = reports.iter().map(|stream| stream.partition).collect();
    partitions.dedup();
    for partition in partitions {
        let spans: Vec<OwnerSpan> = reports
            .iter()
            .filter(|stream| stream.partition == partition)
            .map(|stream| OwnerSpan {
                generation: stream.fencing_generation,
                lo: stream.lo,
                hi: stream.processed_upper.max(stream.lo),
            })
            .collect();
        let ends = span_budget_end(&spans, file, pct);
        for stream in reports
            .iter_mut()
            .filter(|stream| stream.partition == partition)
        {
            let budget_end = ends
                .get(&stream.fencing_generation)
                .copied()
                .ok_or_else(|| LocalDbError::new("relocation budget lost a stream"))?;
            let target = stream.terminal_position.min(budget_end);
            // A sealed stream can never append, so its clean tail (the exact
            // stream end) is rounded UP to the end of its last file: a
            // callback start is a file-aligned offset (the manifest and the
            // merge refuse any other), and a start below the stream end could
            // never satisfy trim eligibility (`callback_start >= durable_end`)
            // or the full-coverage retirement of the last partial file. The
            // bytes between the stream end and the file end hold no frame,
            // so no copy is skipped. Any other target, a mid-file Stop or a
            // percentage budget included, rounds down as native does;
            // otherwise the file would be retired with live bytes above the
            // target that no copy covers.
            // The clean tail is exactly the stream end: a Stop or record at
            // or above Q made the scan end there without a budget cut.
            let clean_tail = stream.fencing_generation < serving
                && target == stream.processed_upper
                && target == stream.stream_end;
            stream.rounded_target = if clean_tail {
                target
                    .checked_next_multiple_of(file)
                    .ok_or_else(|| LocalDbError::new("relocation clean-tail target overflow"))?
            } else {
                target - target % file
            };
        }
    }
    Ok(reports)
}
