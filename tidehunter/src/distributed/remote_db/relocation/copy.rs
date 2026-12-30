//! Copies the live survivors of a stripe cell by cell and re-points them.

use super::*;

impl ConcurrentRemoteDatabase {
    /// Drop every entry of a filtered keyspace below its stream's terminal,
    /// then copy and re-point every live entry of every other keyspace below
    /// its own stream's target. Native's rule at the parity tip: a filtered
    /// keyspace copies nothing (`relocation/mod.rs` calls only
    /// `sync_flush_for_relocation(.., Cutoff)` for it). No exclusive gate and
    /// no write barrier: entries at or above their target are untouched, and a
    /// concurrent write above `Q` keeps its version because a re-point never
    /// changes a version.
    #[allow(
        clippy::type_complexity,
        reason = "three scalars of one pass outcome; a struct would rename the tuple fields only"
    )]
    #[allow(
        clippy::too_many_arguments,
        reason = "one internal call site; the accumulators are the pass's own outputs"
    )]
    pub(super) fn relocate_cells(
        &self,
        q: BatchVersion,
        targets: &[(u32, u64, u64)],
        drop_targets: &[(u32, u64, u64)],
        cancel: &AtomicBool,
    ) -> Result<(u64, u64, BTreeSet<(u32, u64)>), LocalDbError> {
        let limit = self.relocation_batch_max_bytes();
        let mut copied = 0u64;
        let mut rejected = 0u64;
        let mut blocked: BTreeSet<(u32, u64)> = BTreeSet::new();
        // A stream whose survivor was rejected keeps no target: neither a copy
        // re-point nor a drop may touch its entries for the rest of the pass.
        let mut live_targets: Vec<(u32, u64, u64)> = targets.to_vec();
        for descriptor in self.shape.iter_ks() {
            let keyspace = descriptor.id();
            if descriptor.destroyed() {
                continue;
            }
            let filtered = descriptor.relocation_filter().is_some();
            if filtered && drop_targets.is_empty() {
                // The cutoff ran in the first stripe that moved each stream;
                // later stripes have no entry left below a terminal.
                continue;
            }
            let mut cell = descriptor.first_cell();
            loop {
                if cancel.load(Ordering::Relaxed) {
                    return Err(cancelled());
                }
                live_targets.retain(|&(partition, generation, _)| {
                    !blocked.contains(&(partition, generation))
                });
                if filtered {
                    // Native copies nothing for a filtered keyspace: the
                    // entries it removes are dropped unread below the terminal.
                    self.write_core().table.relocation_apply(
                        keyspace,
                        &cell,
                        RelocationApply::Drop,
                        drop_targets,
                    )?;
                } else {
                    copied += self.relocate_cell(
                        keyspace,
                        descriptor,
                        &cell,
                        q,
                        &live_targets,
                        limit,
                        cancel,
                        &mut rejected,
                        &mut blocked,
                    )?;
                }
                // As native writes them during the copy: re-points wait in
                // memory for no more than one cell's copies.
                self.write_core()
                    .table
                    .flush_repointed_cell(keyspace, &cell)?;
                let Some(next) = self.write_core().table.next_cell(descriptor, &cell, false) else {
                    break;
                };
                cell = next;
            }
        }
        Ok((copied, rejected, blocked))
    }

    /// One cell: copy its live survivors in bounded chunks and re-point each
    /// chunk before the next. No latch or lock is held while the copies are
    /// read, written and made durable: each re-point compares the position.
    #[allow(
        clippy::too_many_arguments,
        reason = "one internal call site; the accumulators are the pass's own outputs"
    )]
    fn relocate_cell(
        &self,
        keyspace: KeySpace,
        descriptor: &crate::key_shape::KeySpaceDesc,
        cell: &CellId,
        q: BatchVersion,
        targets: &[(u32, u64, u64)],
        limit: usize,
        cancel: &AtomicBool,
        rejected: &mut u64,
        blocked: &mut BTreeSet<(u32, u64)>,
    ) -> Result<u64, LocalDbError> {
        let view = self.write_core().table.relocation_view(keyspace, cell, q)?;
        let locations = self.write_core().table.locations();
        let resolved_targets = RelocationTargets::resolve(locations, targets);
        let mut chunk: Vec<RelocatedValue> = Vec::new();
        let mut expected: Vec<(Bytes, VersionPosition, u32)> = Vec::new();
        let mut bytes = 0usize;
        let mut copied = 0u64;
        // Below its own stream's target only: offsets of other streams are
        // never comparable.
        let mut survivors = view
            .iter()
            .filter(|(_, position)| resolved_targets.below(position));
        let mut page: Vec<(Bytes, VersionPosition)> = Vec::new();
        loop {
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            let mut page_bytes = 0usize;
            for row in survivors.by_ref() {
                page_bytes = page_bytes.saturating_add(row.1.max_len() as usize);
                page.push(row);
                if page.len() == MAX_PAGE_RECORDS || page_bytes >= limit {
                    break;
                }
            }
            if page.is_empty() {
                break;
            }
            // One read per owner for the page. A failed page is read again
            // row by row, so only a failing row is rejected.
            let members: Vec<_> = match self.value_reader().read_source_records(keyspace, &page) {
                Ok(members) => members.into_iter().map(Ok).collect(),
                Err(_) => {
                    let mut members = Vec::with_capacity(page.len());
                    for (reduced_key, position) in &page {
                        // Each read of a hung owner can take a whole deadline,
                        // and close joins the pass.
                        if cancel.load(Ordering::Relaxed) {
                            return Err(cancelled());
                        }
                        members.push(self.value_reader().read_source_record(
                            descriptor,
                            reduced_key,
                            *position,
                        ));
                    }
                    members
                }
            };
            for ((reduced_key, position), member) in page.drain(..).zip(members) {
                // A survivor whose record does not verify is not copied: the
                // entry keeps its old position, the rejection is counted, and
                // its stream's start will not advance this pass.
                let (member, source_crc) = match member {
                    Ok(member) => member,
                    // An entry whose record an earlier pass reclaimed is stale:
                    // there is nothing to copy, as in native.
                    Err(error)
                        if member_read_is_retired(&error)
                            && self.value_reader().may_be_reclaimed(position) =>
                    {
                        continue;
                    }
                    Err(_) => {
                        *rejected += 1;
                        let entry = locations.resolve(position.location_id()).ok_or_else(|| {
                            LocalDbError::new(format!(
                                "relocation position names location {} outside the table",
                                position.location_id()
                            ))
                        })?;
                        blocked.insert((entry.partition, entry.generation));
                        continue;
                    }
                };
                let Some((key, value)) = member else {
                    // A tombstone has no value to copy. A filtered keyspace
                    // never reaches here; another keyspace keeps the
                    // tombstone's entry, and native copies nothing for it
                    // either.
                    continue;
                };
                bytes = bytes.saturating_add(value.len());
                chunk.push((keyspace, key, value, position.batch()));
                expected.push((reduced_key, position, source_crc));
                if bytes >= limit {
                    copied += self.flush_relocated(
                        keyspace,
                        cell,
                        &mut chunk,
                        &mut expected,
                        targets,
                        rejected,
                        blocked,
                    )?;
                    bytes = 0;
                }
            }
        }
        // A stream that lost a survivor anywhere in this cell keeps no target
        // for the remaining chunks either, or a re-point would name bytes the
        // pass did not verify.
        let live: Vec<(u32, u64, u64)> = targets
            .iter()
            .copied()
            .filter(|&(partition, generation, _)| !blocked.contains(&(partition, generation)))
            .collect();
        copied += self.flush_relocated(
            keyspace,
            cell,
            &mut chunk,
            &mut expected,
            &live,
            rejected,
            blocked,
        )?;
        Ok(copied)
    }

    /// Write one chunk of copies to the serving generation, then re-point the
    /// expected positions. The copy is written before the compare-and-set, so a
    /// crash leaves either the old position (copy unreferenced) or the new one.
    #[allow(
        clippy::too_many_arguments,
        reason = "one internal call site; a context struct would only rename the parameters"
    )]
    fn flush_relocated(
        &self,
        keyspace: KeySpace,
        cell: &CellId,
        chunk: &mut Vec<RelocatedValue>,
        expected: &mut Vec<(Bytes, VersionPosition, u32)>,
        targets: &[(u32, u64, u64)],
        rejected: &mut u64,
        blocked: &mut BTreeSet<(u32, u64)>,
    ) -> Result<u64, LocalDbError> {
        if chunk.is_empty() {
            return Ok(0);
        }
        let members = self.write_copies(chunk)?;
        if expected.len() != members.len() {
            return Err(LocalDbError::new(
                "relocation copy returned a different member count",
            ));
        }
        let mut updates: Vec<(Bytes, VersionPosition, VersionPosition)> =
            Vec::with_capacity(chunk.len());
        let mut last_stream = None;
        for ((key, expected_position, source_crc), member) in expected.drain(..).zip(members) {
            // The copy must carry the record the source read verified, else
            // damage between that read and the encode of the copy would become
            // a valid record. A copy that differs is rejected: its entry keeps
            // the old position and its stream's target is withdrawn.
            if member.payload_crc != source_crc {
                *rejected += 1;
                blocked.insert(self.position_stream(expected_position)?);
                continue;
            }
            let new = self.copy_position(expected_position, &member.address, &mut last_stream)?;
            updates.push((key, expected_position, new));
        }
        let copied = u64::try_from(updates.len()).unwrap_or(u64::MAX);
        chunk.clear();
        // A stream blocked by this write keeps no target: its entries are
        // neither re-pointed nor dropped in the rest of the pass.
        let live: Vec<(u32, u64, u64)> = targets
            .iter()
            .copied()
            .filter(|&(partition, generation, _)| !blocked.contains(&(partition, generation)))
            .collect();
        self.write_core().table.relocation_apply(
            keyspace,
            cell,
            RelocationApply::Repoint(&updates),
            &live,
        )?;
        Ok(copied)
    }

    /// Writes copies to the serving generation and returns where each landed,
    /// in input order, after raising the floor any store of a re-point waits
    /// for.
    pub(super) fn write_copies(
        &self,
        chunk: &mut [RelocatedValue],
    ) -> Result<Vec<RelocatedMember>, LocalDbError> {
        self.write_core().before_relocation_write(chunk);
        // A failed write leaves its copies unreferenced, and a write core that
        // cannot continue has stopped itself: the pass can be retried.
        let (members, copied_through) = self
            .write_relocated_batch(chunk)
            .map_err(LocalDbError::defer_relocation)?;
        // Keys and values, without record framing.
        let written: usize = chunk
            .iter()
            .map(|(_, key, value, _)| key.len() + value.len())
            .sum();
        self.write_core()
            .table
            .metrics()
            .relocation_written_bytes
            .inc_by(written as u64);
        // The copy is only in the owner's page cache, and a re-point is only in
        // memory: any store that captures the re-point waits for the copies
        // first.
        self.write_core()
            .table
            .raise_relocation_floor(copied_through);
        self.write_core().after_relocation_write(chunk);
        if members.len() != chunk.len() {
            return Err(LocalDbError::new(
                "relocation copy returned a different member count",
            ));
        }
        Ok(members)
    }

    /// The `(partition, generation)` stream that `position` is in.
    pub(super) fn position_stream(
        &self,
        position: VersionPosition,
    ) -> Result<(u32, u64), LocalDbError> {
        let location_id = position.location_id();
        let locations = self.write_core().table.locations();
        let entry = locations.resolve(location_id).ok_or_else(|| {
            LocalDbError::new(format!(
                "relocation position names location {location_id} outside the table"
            ))
        })?;
        Ok((entry.partition, entry.generation))
    }

    /// `expected` re-pointed at its copy. `last` keeps the reverse stream
    /// lookup of the previous copy, which is mostly the same stream.
    pub(super) fn copy_position(
        &self,
        expected: VersionPosition,
        copy: &PhysicalValueAddress,
        last: &mut Option<(u32, u64, u32)>,
    ) -> Result<VersionPosition, LocalDbError> {
        let stream = (copy.partition, copy.segment_generation);
        let location_id = match *last {
            Some((partition, generation, id)) if (partition, generation) == stream => id,
            _ => {
                let locations = self.write_core().table.locations();
                let id = locations.location_id(stream.0, stream.1).ok_or_else(|| {
                    LocalDbError::new(format!(
                        "relocated copy names stream ({}, {}) not in the location table",
                        stream.0, stream.1
                    ))
                })?;
                *last = Some((stream.0, stream.1, id));
                id
            }
        };
        expected.repointed_to(location_id, copy.offset, copy.len)
    }
}
