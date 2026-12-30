//! Copies of one relocation stripe in log order, so that values written
//! together stay together and a grouped read still merges them. Native copies
//! cell by cell in key order (`relocation/mod.rs` `relocate_stripe`); only the
//! order of the copies differs, not what is verified, re-pointed or retired.
//!
//! 1. Walk the cells once and list each survivor below its stream's target.
//!    Filtered keyspaces drop here, as in [`super`].
//! 2. Sort the list by stream and offset, read the records, and write their
//!    copies in that order. A copy batch ends between two written groups when
//!    it can, so a group lands on one owner, side by side.
//! 3. Walk the cells that have survivors and re-point each at once, then write
//!    it. This runs on every way out of step 2, so no copy is made twice. A
//!    cell is read at the processed cut of that moment, not at the scan cut
//!    `Q`: a version listed at `Q` may since have been superseded and dropped,
//!    and a view at `Q` would then show an older one, which nothing reads.
//!
//! No survivor appears below a target after its cell was walked: each target
//! ends at or before the first batch at or above `Q`, and every write below
//! `Q` was applied to the index when `Q` was frozen.

use super::*;
use crate::distributed::hybrid::position::MAX_EPOCH;
use crate::distributed::hybrid::read::index_key_sum;

/// Most survivors one stripe lists, at 40 bytes each: 640 MiB at this bound.
/// The list grows with the survivors found and can briefly hold half as much
/// again while it moves to a larger allocation. A fully live stripe of 64 GiB
/// of 4 KiB values fits. A stripe with more is copied in key order, whole: a
/// shorter stripe would save the index more often.
const MAX_LISTED_SURVIVORS: usize = 1 << 24;

/// The list is held in parts, one per 2^30 bytes of a stream, so that no growth
/// step copies the whole list. Smaller in tests, so that they cross parts.
const PART_SHIFT: u32 = if cfg!(test) { 20 } else { 30 };

/// Most value bytes one copy chunk gathers before it is written, under the
/// configured relocation batch: the pass holds the chunk in memory and writes
/// it at once, where key order holds one cell's survivors.
const MAX_CHUNK_BYTES: usize = 4 << 20;

/// [`Survivor::new_address`] before the copy. Like [`NOTHING_TO_MOVE`], above
/// every address and within the 80 bits a survivor keeps.
const PENDING: u128 = (1 << 80) - 1;
/// [`Survivor::new_address`] of an entry with no record to copy: a delete, or a
/// stale entry whose record an earlier pass reclaimed. It is met as it is.
const NOTHING_TO_MOVE: u128 = PENDING - 1;

/// One index entry below its stream's target. Its two addresses
/// ([`VersionPosition::address`]) are split so that it stays 40 bytes.
#[derive(Clone, Copy)]
struct Survivor {
    old_low: u64,
    new_low: u64,
    /// The sequence of the entry's version, whose batch is the group it was
    /// written in.
    sequence: u64,
    /// The epoch of that version above the keyspace in the low 8 bits.
    epoch_keyspace: u32,
    /// [`VersionPosition::max_len`] of the entry.
    len: u32,
    /// [`index_key_sum`] of the entry's index key.
    sum: u32,
    old_high: u16,
    new_high: u16,
}

const _: () = assert!(std::mem::size_of::<Survivor>() == 40);
// `Survivor::epoch_keyspace` keeps the epoch above the keyspace.
const _: () = assert!(MAX_EPOCH < 1 << 24);

impl Survivor {
    /// The address of the entry; addresses order by stream, then by offset.
    fn old(&self) -> u128 {
        (u128::from(self.old_high) << 64) | u128::from(self.old_low)
    }

    /// The address of the verified copy.
    fn new_address(&self) -> u128 {
        (u128::from(self.new_high) << 64) | u128::from(self.new_low)
    }

    fn set_new_address(&mut self, address: u128) {
        (self.new_high, self.new_low) = ((address >> 64) as u16, address as u64);
    }

    fn keyspace(&self) -> KeySpace {
        KeySpace(self.epoch_keyspace as u8)
    }

    fn batch(&self) -> BatchVersion {
        BatchVersion {
            epoch: u64::from(self.epoch_keyspace >> 8),
            sequence: self.sequence,
        }
    }

    fn position(&self) -> Result<VersionPosition, LocalDbError> {
        Ok(VersionPosition::from_parts(self.batch(), 0, 0, 0, 0)?
            .with_address(self.old(), self.len))
    }

    fn same_group(&self, other: &Self) -> bool {
        self.batch() == other.batch()
    }
}

/// The survivors of one stripe and what became of them.
#[derive(Default)]
struct Listed {
    /// `(address >> PART_SHIFT, its survivors)`, both sorted once all are
    /// listed: the parts in turn are the log order of each stream.
    parts: Vec<(u64, Vec<Survivor>)>,
    /// The cells that have survivors.
    cells: Vec<(KeySpace, CellId)>,
    copied: u64,
    rejected: u64,
    /// Streams that must not advance their start.
    blocked: BTreeSet<(u32, u64)>,
}

impl Listed {
    fn survivor(&self, (part, at): Row) -> &Survivor {
        &self.parts[part].1[at]
    }

    fn survivor_mut(&mut self, (part, at): Row) -> &mut Survivor {
        &mut self.parts[part].1[at]
    }

    /// The listed survivor at `address`.
    fn find(&self, address: u128) -> Option<&Survivor> {
        let part = self
            .parts
            .binary_search_by_key(&part_of(address), |part| part.0)
            .ok()?;
        let rows = &self.parts[part].1;
        let at = rows.binary_search_by_key(&address, Survivor::old).ok()?;
        Some(&rows[at])
    }

    fn bytes(&self) -> usize {
        self.parts
            .iter()
            .map(|(_, rows)| rows.capacity() * std::mem::size_of::<Survivor>())
            .sum()
    }
}

/// The part of the list that holds `address`; an address is below `2^78`.
fn part_of(address: u128) -> u64 {
    (address >> PART_SHIFT) as u64
}

/// `(part, index in it)` of a listed survivor.
type Row = (usize, usize);

/// What is left to read of one stream.
struct Stream {
    part: usize,
    end: usize,
    at: usize,
}

/// The copies read and not yet written.
#[derive(Default)]
struct Chunk {
    copies: Vec<RelocatedValue>,
    /// `(survivor, source CRC)` of each copy.
    sources: Vec<(Row, u32)>,
    bytes: usize,
}

/// How many of `rows`, one stream's survivors in log order, the next read page
/// takes: about `share` rows or `share_bytes`, ending between two written
/// groups, and at most `room` rows. A group that does not fit the room waits
/// for an emptier page, unless the page is `empty`.
fn page_run(
    rows: &[Survivor],
    share: usize,
    share_bytes: usize,
    room: usize,
    empty: bool,
) -> usize {
    let mut bytes = 0usize;
    let mut edge = 0;
    for (at, row) in rows.iter().enumerate() {
        if at > 0 && !row.same_group(&rows[at - 1]) {
            if at >= share || bytes >= share_bytes {
                return at;
            }
            edge = at;
        }
        if at == room {
            return match edge {
                0 if empty => room,
                edge => edge,
            };
        }
        bytes = bytes.saturating_add(row.len as usize);
    }
    rows.len()
}

#[cfg(test)]
mod page_tests;

impl ConcurrentRemoteDatabase {
    /// [`Self::relocate_cells`] with the copies in log order, or `None`,
    /// without any copy, for a stripe with too many survivors to list.
    #[allow(
        clippy::type_complexity,
        reason = "the outcome of `relocate_cells`, which this replaces"
    )]
    pub(super) fn relocate_in_log_order(
        &self,
        q: BatchVersion,
        targets: &[(u32, u64, u64)],
        drop_targets: &[(u32, u64, u64)],
        cancel: &AtomicBool,
    ) -> Result<Option<(u64, u64, BTreeSet<(u32, u64)>)>, LocalDbError> {
        let Some(mut listed) = self.list_survivors(q, targets, drop_targets, cancel)? else {
            self.write_core()
                .table
                .relocation_counters()
                .key_order_stripes
                .inc();
            return Ok(None);
        };
        let memory = self
            .write_core()
            .table
            .metrics()
            .memory_estimate
            .with_label_values(&["relocation", "log_order"]);
        memory.set(listed.bytes() as i64);
        let copied = self.copy_listed(&mut listed, cancel);
        // Also after a failed or cancelled copy: a copy that no entry names
        // would be made again by the next pass, and on a nearly full log that
        // never ends.
        let repointed = self.repoint_listed(targets, &mut listed, cancel, copied.is_ok());
        memory.set(0);
        copied?;
        repointed?;
        // Relaxed: a cancellation hint; shutdown joins the worker.
        if cancel.load(Ordering::Relaxed) {
            return Err(cancelled());
        }
        Ok(Some((listed.copied, listed.rejected, listed.blocked)))
    }

    fn list_survivors(
        &self,
        q: BatchVersion,
        targets: &[(u32, u64, u64)],
        drop_targets: &[(u32, u64, u64)],
        cancel: &AtomicBool,
    ) -> Result<Option<Listed>, LocalDbError> {
        let table = &self.write_core().table;
        let resolved = RelocationTargets::resolve(table.locations(), targets);
        let limit = self
            .write_core()
            .relocation_list_limit(MAX_LISTED_SURVIVORS);
        let mut listed = Listed::default();
        let mut parts: BTreeMap<u64, Vec<Survivor>> = BTreeMap::new();
        let mut count = 0usize;
        for descriptor in self.shape.iter_ks() {
            let keyspace = descriptor.id();
            if descriptor.destroyed() {
                continue;
            }
            let filtered = descriptor.relocation_filter().is_some();
            if filtered && drop_targets.is_empty() {
                continue;
            }
            let mut next = Some(descriptor.first_cell());
            while let Some(cell) = next {
                // Relaxed: a cancellation hint; shutdown joins the worker.
                if cancel.load(Ordering::Relaxed) {
                    return Err(cancelled());
                }
                next = table.next_cell(descriptor, &cell, false);
                if filtered {
                    table.relocation_apply(keyspace, &cell, RelocationApply::Drop, drop_targets)?;
                    table.flush_repointed_cell(keyspace, &cell)?;
                    continue;
                }
                let view = table.relocation_view(keyspace, &cell, q)?;
                let before = count;
                for (key, position) in view.iter().filter(|(_, p)| resolved.below(p)) {
                    if count == limit {
                        return Ok(None);
                    }
                    count += 1;
                    let version = position.batch();
                    let old = position.address();
                    parts.entry(part_of(old)).or_default().push(Survivor {
                        old_low: old as u64,
                        old_high: (old >> 64) as u16,
                        new_low: PENDING as u64,
                        new_high: (PENDING >> 64) as u16,
                        sequence: version.sequence,
                        // A position holds its epoch in 18 bits.
                        epoch_keyspace: (version.epoch as u32) << 8 | u32::from(keyspace.0),
                        len: position.max_len(),
                        sum: index_key_sum(descriptor, &key),
                    });
                }
                if count > before {
                    listed.cells.push((keyspace, cell));
                }
            }
        }
        listed.parts = parts.into_iter().collect();
        for (_, rows) in &mut listed.parts {
            rows.sort_unstable_by_key(Survivor::old);
        }
        self.write_core().relocation_listed(&mut listed.parts);
        Ok(Some(listed))
    }

    /// Reads the listed records and writes their copies in log order.
    fn copy_listed(&self, listed: &mut Listed, cancel: &AtomicBool) -> Result<(), LocalDbError> {
        let limit = self.relocation_batch_max_bytes().min(MAX_CHUNK_BYTES);
        // Every page takes from each stream in turn, so that all owners read
        // at once.
        let location = |part: &(u64, Vec<Survivor>)| {
            VersionPosition::location_of(u128::from(part.0) << PART_SHIFT)
        };
        let mut streams: Vec<Stream> = Vec::new();
        let mut start = 0;
        for run in listed.parts.chunk_by(|a, b| location(a) == location(b)) {
            streams.push(Stream {
                part: start,
                end: start + run.len(),
                at: 0,
            });
            start += run.len();
        }
        let mut page: Vec<Row> = Vec::with_capacity(MAX_PAGE_RECORDS);
        let mut rows = Vec::with_capacity(MAX_PAGE_RECORDS);
        let mut chunk = Chunk::default();
        let mut last_stream = None;
        while !streams.is_empty() {
            // Relaxed: a cancellation hint; shutdown joins the worker.
            if cancel.load(Ordering::Relaxed) {
                return Err(cancelled());
            }
            page.clear();
            let share = (MAX_PAGE_RECORDS / streams.len()).max(1);
            let share_bytes = limit / streams.len();
            for stream in &mut streams {
                let room = MAX_PAGE_RECORDS - page.len();
                if room == 0 {
                    break;
                }
                let part = stream.part;
                let rows = &listed.parts[part].1;
                let take = page_run(
                    &rows[stream.at..],
                    share,
                    share_bytes,
                    room,
                    page.is_empty(),
                );
                page.extend((stream.at..stream.at + take).map(|at| (part, at)));
                stream.at += take;
                if stream.at == rows.len() {
                    stream.part += 1;
                    stream.at = 0;
                }
            }
            streams.retain(|stream| stream.part < stream.end);
            // A stream that found no room goes first next time.
            if !streams.is_empty() {
                streams.rotate_left(1);
            }
            self.read_listed(listed, &page, &mut rows, &mut chunk, cancel)?;
            if chunk.bytes >= limit {
                self.write_listed(listed, &mut chunk, &mut last_stream)?;
            }
        }
        self.write_listed(listed, &mut chunk, &mut last_stream)
    }

    /// Reads and verifies one page of survivors into `chunk`.
    fn read_listed(
        &self,
        listed: &mut Listed,
        page: &[Row],
        rows: &mut Vec<(KeySpace, VersionPosition, u32)>,
        chunk: &mut Chunk,
        cancel: &AtomicBool,
    ) -> Result<(), LocalDbError> {
        rows.clear();
        for &row in page {
            let survivor = listed.survivor(row);
            rows.push((survivor.keyspace(), survivor.position()?, survivor.sum));
        }
        // One read per owner for the page. A failed page is read again row by
        // row, so only a failing row is rejected.
        let records: Vec<_> = match self.value_reader().read_moved_records(rows) {
            Ok(records) => records.into_iter().map(Ok).collect(),
            Err(_) => {
                let mut records = Vec::with_capacity(rows.len());
                for row in rows.iter() {
                    // Each read of a hung owner can take a whole deadline,
                    // and close joins the pass.
                    if cancel.load(Ordering::Relaxed) {
                        return Err(cancelled());
                    }
                    records.push(self.value_reader().read_moved_record(row));
                }
                records
            }
        };
        for ((&at, &(keyspace, position, _)), record) in page.iter().zip(rows.iter()).zip(records) {
            match record {
                Ok((Some((key, value)), crc)) => {
                    chunk.bytes = chunk.bytes.saturating_add(value.len());
                    chunk.copies.push((keyspace, key, value, position.batch()));
                    chunk.sources.push((at, crc));
                }
                Ok((None, _)) => listed.survivor_mut(at).set_new_address(NOTHING_TO_MOVE),
                Err(error)
                    if member_read_is_retired(&error)
                        && self.value_reader().may_be_reclaimed(position) =>
                {
                    listed.survivor_mut(at).set_new_address(NOTHING_TO_MOVE);
                }
                Err(_) => {
                    listed.rejected += 1;
                    listed.blocked.insert(self.position_stream(position)?);
                }
            }
        }
        Ok(())
    }

    /// Writes `chunk` and notes where each verified copy landed.
    fn write_listed(
        &self,
        listed: &mut Listed,
        chunk: &mut Chunk,
        last_stream: &mut Option<(u32, u64, u32)>,
    ) -> Result<(), LocalDbError> {
        if chunk.copies.is_empty() {
            return Ok(());
        }
        let members = self.write_copies(&mut chunk.copies)?;
        for ((at, source_crc), member) in chunk.sources.drain(..).zip(members) {
            let position = listed.survivor(at).position()?;
            let new = self.copy_position(position, &member.address, last_stream)?;
            // As in `flush_relocated`: the copy must be the record read.
            if member.payload_crc != source_crc || new.max_len() != position.max_len() {
                listed.rejected += 1;
                listed.blocked.insert(self.position_stream(position)?);
                continue;
            }
            listed.survivor_mut(at).set_new_address(new.address());
            listed.copied += 1;
        }
        chunk.copies.clear();
        chunk.bytes = 0;
        Ok(())
    }

    /// Re-points and writes each listed cell. Every verified copy takes its
    /// entry, also in a blocked stream: only the start stays. With
    /// `copied_all`, an entry below its target that the list does not answer
    /// for blocks its stream, because retirement would delete its record. A
    /// cancelled pass re-points for at most the bound of a stop's waits.
    fn repoint_listed(
        &self,
        targets: &[(u32, u64, u64)],
        listed: &mut Listed,
        cancel: &AtomicBool,
        copied_all: bool,
    ) -> Result<(), LocalDbError> {
        let core = self.write_core();
        let resolved = RelocationTargets::resolve(core.table.locations(), targets);
        let mut deadline = None;
        let mut updates = Vec::new();
        for (keyspace, cell) in &listed.cells {
            // Relaxed: a cancellation hint; shutdown joins the worker.
            if cancel.load(Ordering::Relaxed) {
                let deadline =
                    *deadline.get_or_insert_with(|| Instant::now() + core.stop_timeout());
                if Instant::now() >= deadline {
                    return Err(cancelled());
                }
            }
            // A fail-stopped write core re-points nothing more.
            self.ensure_healthy()?;
            let mut read_again = true;
            'view: loop {
                let view = {
                    // The pin holds every version readable now, the processed
                    // cut (the older held cuts) included, until the view is
                    // read.
                    let (_, _pin) = core.table.pin_checkpoint();
                    core.table
                        .relocation_view(*keyspace, cell, core.table.last_processed())?
                };
                updates.clear();
                for (key, position) in view.iter().filter(|(_, p)| resolved.below(p)) {
                    match listed.find(position.address()).map(Survivor::new_address) {
                        Some(NOTHING_TO_MOVE) => {}
                        Some(PENDING) | None => {
                            let stream = self.position_stream(position)?;
                            if copied_all && !listed.blocked.contains(&stream) {
                                // The processed cut can lie below the pinned
                                // one: a write applied since may have dropped
                                // the version it named and shown an older
                                // one. A second read sees the newer cut.
                                if std::mem::take(&mut read_again) {
                                    continue 'view;
                                }
                                core.table.relocation_counters().unmet_survivors.inc();
                                listed.blocked.insert(stream);
                            }
                        }
                        Some(new) => {
                            updates.push((
                                key,
                                position,
                                position.with_address(new, position.max_len()),
                            ));
                        }
                    }
                }
                break;
            }
            if updates.is_empty() {
                continue;
            }
            core.table.relocation_apply(
                *keyspace,
                cell,
                RelocationApply::Repoint(&updates),
                targets,
            )?;
            core.table.flush_repointed_cell(*keyspace, cell)?;
        }
        Ok(())
    }
}
