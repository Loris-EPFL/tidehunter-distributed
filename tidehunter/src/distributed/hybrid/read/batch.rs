//! Batched reads: the rows of a page are asked from their owners as bounded read
//! batches and decoded in order.

use super::decode::{MemberKey, SourceRecord, decode_entry_at, record_crc};
use super::{MAX_PAGE_RECORDS, ValueReader};
use crate::distributed::hybrid::decode_pool::{DecodeOutcome, DecodeTask, worth_pooling};
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::remote_db::pending_read::ReadBatch;
use crate::distributed::storage::LocalDbError;
use crate::key_shape::{KeySpace, KeySpaceDesc};
use minibytes::Bytes;
use std::sync::atomic::Ordering;
use std::time::Instant;

impl ValueReader {
    /// Resolve several values of one keyspace, preserving input order.
    ///
    /// Values already resident are removed from the transport work; the rest
    /// are grouped by owner and fetched as bounded read batches through the same
    /// lanes as scalar reads. A missing or mismatched member fails the whole
    /// call, exactly like a scalar read.
    ///
    /// Each row holds the full key of its member. A reducing keyspace reads
    /// through [`Self::read_many_entries`] instead.
    pub(crate) fn read_many<K: RowKey>(
        &self,
        ks: KeySpace,
        rows: &[(K, VersionPosition)],
    ) -> Result<Vec<Option<Bytes>>, LocalDbError> {
        Self::check_page_len(rows.len())?;
        self.hooks.before_batch_read()?;
        let mut values: Vec<Option<Bytes>> = vec![None; rows.len()];
        let mut remote: Vec<Option<VersionPosition>> = vec![None; rows.len()];
        let mut wanted = Vec::with_capacity(rows.len());
        for (slot, (_, position)) in rows.iter().enumerate() {
            Self::check_position(*position)?;
            if let Some(value) = self.cache.get(position.identity(), ks.0) {
                self.hits.fetch_add(1, Ordering::Relaxed);
                values[slot] = Some(value);
                continue;
            }
            self.misses.fetch_add(1, Ordering::Relaxed);
            remote[slot] = Some(*position);
            let (node, address) = self.resolve(*position)?;
            wanted.push((node, slot, address));
        }
        self.hooks.before_batch_submit(&wanted)?;
        let mut batch = ReadBatch::new(
            &self.lanes,
            values,
            wanted,
            Instant::now() + self.read_timeout,
        )?;
        self.drain(&mut batch)?;
        let desc = self.shape.ks(ks);
        let mut slots = Vec::with_capacity(rows.len());
        let mut members = Vec::with_capacity(rows.len());
        for (slot, (key, position)) in rows.iter().enumerate() {
            if remote[slot].is_none() {
                continue;
            }
            let frame = batch.values[slot]
                .take()
                .ok_or_else(|| LocalDbError::new("missing remote read result"))?;
            slots.push(slot);
            members.push((MemberKey::Full(key), *position, frame));
        }
        let outcomes = self.decode_page(desc, members);
        if slots.len() != outcomes.len() {
            return Err(LocalDbError::new("decode page returned the wrong count"));
        }
        for (slot, outcome) in slots.into_iter().zip(outcomes) {
            let entry = outcome.inspect_err(|_| {
                self.decode_failures.fetch_add(1, Ordering::Relaxed);
            })?;
            let value = entry.map(|(_, value)| value);
            if let Some(value) = &value {
                let prepared = self.cache.prepare(rows[slot].1.identity(), ks.0, value);
                self.cache.insert_prepared(prepared);
            }
            batch.values[slot] = value;
        }
        Ok(batch.values)
    }

    /// [`Self::read_many`] for a keyspace whose index key is a reduction of the
    /// full key, returning the member's own key with its value.
    ///
    /// The index holds only the reduced key, so two full keys can share one
    /// entry and the value at a position is trustworthy only against the key the
    /// member itself carries. The caller compares that key with the one it asked
    /// for and answers absent on a mismatch. The identity cache is not consulted
    /// and not filled: it stores a value by position, which a shared reduction
    /// makes ambiguous, so the scalar reduced read bypasses it too (see
    /// `RemoteDatabase::read_value`).
    ///
    /// Owner grouping, the page bound, the call deadline and a test fault are the
    /// same as [`Self::read_many`], so a page costs one owner read per owner while
    /// one wave of members fits the read byte gate; a wave above it is split
    /// into several owner reads per owner.
    pub(crate) fn read_many_entries<K: RowKey>(
        &self,
        ks: KeySpace,
        rows: &[(K, VersionPosition)],
    ) -> Result<Vec<Option<(Bytes, Bytes)>>, LocalDbError> {
        self.read_entry_page(ks, rows, |_| {})
    }

    /// [`Self::read_many_entries`] with each record's verified CRC, which a
    /// relocation copy of it must keep.
    pub(crate) fn read_source_records<K: RowKey>(
        &self,
        ks: KeySpace,
        rows: &[(K, VersionPosition)],
    ) -> Result<Vec<SourceRecord>, LocalDbError> {
        let mut crcs = Vec::with_capacity(rows.len());
        let entries = self.read_entry_page(ks, rows, |frame| crcs.push(record_crc(frame)))?;
        Ok(entries.into_iter().zip(crcs).collect())
    }

    /// Relocation's read in log order: rows of any keyspace, each
    /// `(keyspace, position, sum)` bound to its index entry by the
    /// [`index_key_sum`] of the entry's key instead of the key itself. Answers
    /// each record with its full key and verified CRC, in row order.
    pub(crate) fn read_moved_records(
        &self,
        rows: &[(KeySpace, VersionPosition, u32)],
    ) -> Result<Vec<SourceRecord>, LocalDbError> {
        let frames = self.fetch_page(rows.iter().map(|row| row.1))?;
        let mut records = Vec::with_capacity(rows.len());
        let mut frames = frames.into_iter();
        // One decode per run of a keyspace: the read is one page, so that
        // neighbours of different keyspaces still merge.
        for run in rows.chunk_by(|a, b| a.0 == b.0) {
            let desc = self.shape.ks(run[0].0);
            let mut crcs = Vec::with_capacity(run.len());
            let members = run
                .iter()
                .zip(frames.by_ref())
                .map(|(&(_, position, sum), frame)| {
                    crcs.push(record_crc(&frame));
                    (MemberKey::<&Bytes>::Summed(sum), position, frame)
                })
                .collect();
            for (outcome, crc) in self.decode_page(desc, members).into_iter().zip(crcs) {
                let entry = outcome.inspect_err(|_| {
                    self.decode_failures.fetch_add(1, Ordering::Relaxed);
                })?;
                records.push((entry, crc));
            }
        }
        if records.len() != rows.len() {
            return Err(LocalDbError::new("decode page returned the wrong count"));
        }
        Ok(records)
    }

    /// [`Self::read_moved_records`] for one row, on the single-record path, for
    /// a page that failed.
    pub(crate) fn read_moved_record(
        &self,
        &(keyspace, position, sum): &(KeySpace, VersionPosition, u32),
    ) -> Result<SourceRecord, LocalDbError> {
        Self::check_position(position)?;
        let frame = self.fetch(position)?;
        let desc = self.shape.ks(keyspace);
        let entry =
            decode_entry_at(desc, MemberKey::Summed(sum), position, &frame).inspect_err(|_| {
                self.decode_failures.fetch_add(1, Ordering::Relaxed);
            })?;
        Ok((entry, record_crc(&frame)))
    }

    /// The record frames of one page of positions, in order.
    fn fetch_page(
        &self,
        positions: impl ExactSizeIterator<Item = VersionPosition>,
    ) -> Result<Vec<Bytes>, LocalDbError> {
        let rows = positions.len();
        Self::check_page_len(rows)?;
        self.hooks.before_batch_read()?;
        self.hooks.page_fetch(rows);
        let mut wanted = Vec::with_capacity(rows);
        for (slot, position) in positions.enumerate() {
            Self::check_position(position)?;
            // No hit or miss is counted here: the identity cache is not part of
            // this read, and the scalar reduced read counts neither.
            let (node, address) = self.resolve(position)?;
            wanted.push((node, slot, address));
        }
        self.hooks.before_batch_submit(&wanted)?;
        let mut batch = ReadBatch::new(
            &self.lanes,
            vec![None; rows],
            wanted,
            Instant::now() + self.read_timeout,
        )?;
        self.drain(&mut batch)?;
        batch
            .values
            .into_iter()
            .map(|frame| frame.ok_or_else(|| LocalDbError::new("missing remote read result")))
            .collect()
    }

    /// One batched read; `observe` sees each record frame before it is decoded.
    fn read_entry_page<K: RowKey>(
        &self,
        ks: KeySpace,
        rows: &[(K, VersionPosition)],
        mut observe: impl FnMut(&Bytes),
    ) -> Result<Vec<Option<(Bytes, Bytes)>>, LocalDbError> {
        let frames = self.fetch_page(rows.iter().map(|row| row.1))?;
        let desc = self.shape.ks(ks);
        let members = rows
            .iter()
            .zip(frames)
            .map(|((indexed_key, position), frame)| {
                observe(&frame);
                (MemberKey::Indexed(indexed_key), *position, frame)
            })
            .collect();
        let outcomes = self.decode_page(desc, members);
        if rows.len() != outcomes.len() {
            return Err(LocalDbError::new("decode page returned the wrong count"));
        }
        let mut entries: Vec<Option<(Bytes, Bytes)>> = vec![None; rows.len()];
        for (slot, outcome) in outcomes.into_iter().enumerate() {
            entries[slot] = outcome.inspect_err(|_| {
                self.decode_failures.fetch_add(1, Ordering::Relaxed);
            })?;
        }
        Ok(entries)
    }

    /// The page bound of every batched read: one call keeps every fetched frame
    /// resident, so it is bounded like the page builder it replaced. An iterator
    /// page asks for at most [`MAX_PAGE_RECORDS`] rows and a larger caller pages
    /// itself, which bounds value memory per call instead of letting a scan pin
    /// an unbounded frame set.
    fn check_page_len(len: usize) -> Result<(), LocalDbError> {
        if len > MAX_PAGE_RECORDS {
            return Err(LocalDbError::new(
                "value page exceeds the bounded read page size",
            ));
        }
        Ok(())
    }

    /// Decode one page of fetched members `(key, position, frame)`, in order.
    ///
    /// A page at or above the pool thresholds is decoded on the fixed pool,
    /// which takes an owned key; a smaller page, and every point read (which
    /// never reaches here), decodes on the caller from the borrowed key, so no
    /// handoff is added where it cannot pay for itself. The pool is created on
    /// the first pooled page only.
    fn decode_page<K: RowKey>(
        &self,
        desc: &KeySpaceDesc,
        members: Vec<(MemberKey<&K>, VersionPosition, Bytes)>,
    ) -> Vec<DecodeOutcome> {
        let payload = members.iter().fold(0usize, |bytes, (_, _, frame)| {
            bytes.saturating_add(frame.len())
        });
        // A page with nothing to decode (all cache hits) has no payload, so it
        // is not a decode batch on either path.
        if !worth_pooling(payload) || self.decode_pool.worker_count() == 0 {
            return members
                .into_iter()
                .map(|(key, position, frame)| {
                    decode_entry_at(desc, key.map(K::as_ref), position, &frame)
                })
                .collect();
        }
        let tasks = members
            .into_iter()
            .map(|(key, position, frame)| DecodeTask {
                key: key.map(K::shared),
                position,
                frame,
            })
            .collect();
        self.decode_pool.decode(desc, tasks).0
    }

    /// Run a read page on the calling thread's private ring.
    fn drain(&self, batch: &mut ReadBatch) -> Result<(), LocalDbError> {
        batch.read_direct(&self.lanes)
    }
}

/// The key of one row of a batch read: borrowed from the caller, or already
/// shared.
pub(crate) trait RowKey: AsRef<[u8]> {
    /// The key for a decode worker.
    fn shared(&self) -> Bytes;
}

impl RowKey for Bytes {
    fn shared(&self) -> Bytes {
        self.clone()
    }
}

impl RowKey for &[u8] {
    fn shared(&self) -> Bytes {
        Bytes::copy_from_slice(self)
    }
}
