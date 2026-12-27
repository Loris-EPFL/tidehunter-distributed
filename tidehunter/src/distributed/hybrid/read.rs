//! Reading a value by native index position over the leased value WAL.
//!
//! The native index resolves a key to a [`VersionPosition`]; the position
//! carries the exact member frame on its owner and the CRC-32 of that member's
//! native entry. This module fetches precisely those bytes through the existing
//! asynchronous read lanes, verifies the CRC the coordinator computed when it
//! published the member, decodes the native [`WalEntry`] with the native helper,
//! and caches only the value bytes.
//!
//! There is no reference descriptor, no batch digest, no index pin and no
//! retained cut here. A read at an older cut is resolved by the native index
//! (`LargeTable::get_at`) and by the native checkpoint latch; the value path is
//! the same for every cut. Integrity is the owner-accepted weakening recorded in
//! the hybrid design: the per-member CRC-32 replaces the reference digests.
//!
//! [`WalEntry`]: crate::db::WalEntry

use super::decode_pool::{DecodeOutcome, DecodePool, DecodeTask, worth_pooling};
use super::location::LocationTable;
use super::position::VersionPosition;
use crate::db::decode_record_frame;
use crate::distributed::hybrid::table::ResolvedValue;
use crate::distributed::remote_db::pending_read::{ReadBatch, ReadService};
use crate::distributed::remote_db::read_cache::ReadCache;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use crate::key_shape::{KeyIndexing, KeyShape, KeySpace, KeySpaceDesc};
use crate::lock_metrics::ShardedCounter;
use minibytes::Bytes;
use std::io;
use std::sync::Arc;
use std::sync::LazyLock;
#[cfg(test)]
use std::sync::atomic::AtomicU8;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Bytes of the per-member frame header: entry length and entry CRC. The
/// hybrid read verifies the position's CRC.
const MEMBER_HEADER_LEN: usize = 8;

/// True when `position` names a native put record whose value is empty: the
/// member frame is the 8-byte member header plus the native record header
/// (`type`, keyspace, 2-byte key length) and `full_key`, with no value bytes.
/// Native `Db::read_record_check_key` answers this position with `Bytes::new()`
/// without a WAL read; a keyspace that checks the index key (a reduction) can
/// share an index entry between full keys, so it keeps the owner read and its
/// full-key binding. The hybrid has no compressed batch codec (`to_native_config`
/// disables it), so the native length collision with a compressed batch cannot
/// occur here.
pub(crate) fn is_empty_value_position(
    desc: &KeySpaceDesc,
    full_key: &[u8],
    position: VersionPosition,
) -> bool {
    !desc.need_check_index_key()
        && usize::try_from(position.len()).ok()
            == full_key.len().checked_add(MEMBER_HEADER_LEN + 1 + 1 + 2)
}

/// Rows one `read_many` call may hold as fetched frames, the same page size the
/// exact scan builder used.
pub(crate) const MAX_PAGE_RECORDS: usize = 256;
/// Bound on the lookups of one read whose record is missing: each further one
/// needs another relocation pass to have moved the key during that read.
const MAX_RE_RESOLVES: usize = 4;

/// A failure the value path may retry once.
///
/// The gate is `NotFound` and nothing else: an owner that no longer names the
/// member's address reports ENOENT, and that is the only failure a re-resolve can
/// repair. Every other kind fails fast with its own error, so corruption
/// (`InvalidData`), a poisoned authority, a lane deadline and a timed-out owner
/// RPC are never retried and never relabelled as an eviction.
///
/// The kind survives the wire: the owner's error carries an `io::ErrorKind` code
/// and [`crate::distributed::remote_db::pending_read::transport_error`] keeps it
/// when it converts the transport error, so this is a real classification rather
/// than a guess about the owner's wording.
fn retryable_read_error(error: &LocalDbError) -> bool {
    crate::distributed::remote_db::pending_read::member_read_is_retired(error)
}

/// Run `guard` and then `again` exactly once, if `first` failed retryably.
///
/// The whole retry policy of the value path: one second attempt after a failure
/// that the index can repair, then a typed error. `again` runs at most once, so
/// a permanently failing address cannot spin.
///
/// Three outcomes are returned unchanged, never wrapped:
///
/// * a local member rejection (`InvalidData`: length, record CRC, key binding,
///   the invalid sentinel) — corruption is never retried;
/// * `guard`'s error — a poisoned or closed engine carries its own cause, and
///   the fail-stop contract forbids masking it, so the guard runs *before* the
///   second attempt and its error wins;
/// * a second attempt that itself hits a local member rejection — the
///   re-resolved address holds the wrong bytes, which is a decode failure, not
///   an eviction.
///
/// Only a second retired-member failure becomes `evicted_during_read`: the
/// re-resolved address was retired too, which a latched view answers as absent.
/// An already typed eviction (the re-resolve named the same unreachable
/// member) is preserved, and every other second failure (a timeout, poison,
/// corruption) keeps its own kind and is not mapped to absent.
pub(crate) fn retry_once<T>(
    first: Result<T, LocalDbError>,
    version: BatchVersion,
    guard: impl FnOnce() -> Result<(), LocalDbError>,
    again: impl FnOnce() -> Result<T, LocalDbError>,
) -> Result<T, LocalDbError> {
    match first {
        Ok(value) => Ok(value),
        Err(first_error) => {
            if !retryable_read_error(&first_error) {
                return Err(first_error);
            }
            guard()?;
            again().map_err(|second| {
                if second.is_evicted_during_read() {
                    second
                } else if retryable_read_error(&second) {
                    LocalDbError::evicted_during_read(version, &first_error, &second)
                } else {
                    second
                }
            })
        }
    }
}

/// Reads values by position. One instance per open database.
///
/// `lanes` owns the bounded async read service and its owner connections;
/// `cache` is the process-wide value cache keyed by the immutable logical
/// identity. Both are shared, never cloned per request.
///
/// **Retention:** a value returned by `read*` is a refcounted slice of a lent
/// lane read block (up to 256 members share one block). The lane's byte budget
/// is released when a block is lent, so it does NOT bound memory held by
/// callers: total memory is the lane budget plus every block still referenced
/// by a retained result, and a small retained value pins its whole block. The
/// lane itself never stalls on it (it allocates a fresh block). Callers must not
/// hold results long-term. The value cache is unaffected: it copies on fill.
/// Whether `read` should detach small values (a cheap copy) is an open decision.
pub(crate) struct ValueReader {
    lanes: Arc<ReadService>,
    cache: Arc<ReadCache>,
    shape: Arc<KeyShape>,
    /// Frozen V5 location table: one array load resolves a position's owner
    /// lane and full owner address.
    locations: Arc<LocationTable>,
    /// Bound on parking for admission in one read, the same value the base
    /// scalar path used for its deadline. An owner stall ends the wait with a
    /// typed timeout instead of parking the calling thread forever; the live
    /// stream is selected from the position's address, so no open epoch is kept.
    read_timeout: Duration,
    /// Fixed decode pool for pages large enough to be worth one handoff.
    /// Created on the first such page, so a point-read workload starts no
    /// threads.
    decode_pool: LazyLock<DecodePool>,
    hits: ShardedCounter,
    misses: ShardedCounter,
    decode_failures: AtomicU64,
    /// Test-only failure of every batched fetch: 0 none, 1 `NotFound`, 2 any
    /// other kind. Relaxed: a knob set by the test thread between operations.
    #[cfg(test)]
    read_many_fault: AtomicU8,
    /// Test-only failure of every single fetch.
    #[cfg(test)]
    read_fault: std::sync::Mutex<Option<io::ErrorKind>>,
    /// Test-only one-shot hook of the next single fetch: it runs, then that
    /// fetch fails as a retired member.
    #[cfg(test)]
    retire_next: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test-only owner that never answers, with the batches that asked it.
    #[cfg(test)]
    dead_owner: std::sync::Mutex<Option<(usize, usize)>>,
    /// Test-only count of the members asked from owners by [`Self::fetch`] and
    /// [`Self::read_many_entries`], the two reads of an iterator.
    #[cfg(test)]
    fetched_members: AtomicU64,
}

impl ValueReader {
    /// True while the finite read profile still selects reads.
    ///
    /// A caller that times its own read gates its clocks and counters on this,
    /// so an unarmed or exhausted sample costs one relaxed load per read. The
    /// gate is the one the read stage timers use.
    pub(crate) fn profile_timing(&self) -> bool {
        self.lanes.profile_timing()
    }

    pub(crate) fn new(
        lanes: Arc<ReadService>,
        cache: Arc<ReadCache>,
        shape: Arc<KeyShape>,
        locations: Arc<LocationTable>,
        read_timeout: Duration,
    ) -> Self {
        Self {
            lanes,
            cache,
            shape,
            locations,
            read_timeout,
            decode_pool: LazyLock::new(DecodePool::new),
            hits: ShardedCounter::new(),
            misses: ShardedCounter::new(),
            decode_failures: AtomicU64::new(0),
            #[cfg(test)]
            read_many_fault: AtomicU8::new(0),
            #[cfg(test)]
            read_fault: std::sync::Mutex::new(None),
            #[cfg(test)]
            retire_next: std::sync::Mutex::new(None),
            #[cfg(test)]
            dead_owner: std::sync::Mutex::new(None),
            #[cfg(test)]
            fetched_members: AtomicU64::new(0),
        }
    }

    /// Test-only: see `fetched_members`.
    #[cfg(test)]
    pub(crate) fn fetched_members_for_test(&self) -> u64 {
        self.fetched_members.load(Ordering::Relaxed)
    }

    /// Arm or clear a test-only failure of every single fetch.
    #[cfg(all(test, feature = "test_methods"))]
    pub(crate) fn set_read_fault_for_test(&self, kind: Option<io::ErrorKind>) {
        *self.read_fault.lock().expect("read fault lock") = kind;
    }

    /// Test-only: see `retire_next`.
    #[cfg(test)]
    pub(crate) fn retire_next_read_for_test(&self, before: Box<dyn FnOnce() + Send>) {
        *self.retire_next.lock().expect("retire hook lock") = Some(before);
    }

    /// Arm or clear a test-only failure of every [`Self::read_many`] call.
    /// `TimedOut` fails the whole batch; any other kind makes it re-read per
    /// slot. Tests only.
    #[cfg(test)]
    pub(crate) fn set_read_many_fault_for_test(&self, kind: Option<io::ErrorKind>) {
        let code = match kind {
            None => 0,
            Some(io::ErrorKind::NotFound) => 1,
            Some(io::ErrorKind::TimedOut) => 3,
            Some(_) => 2,
        };
        self.read_many_fault.store(code, Ordering::Relaxed);
    }

    /// Resolve the value stored for `position`.
    ///
    /// `Ok(None)` means the position holds a tombstone: the newest write for the
    /// key is a delete, so the value path has nothing to return. A CRC mismatch
    /// or a failed fetch is an error, never a value.
    ///
    /// There is no re-resolve here: a caller that can re-run the lookup uses
    /// [`Self::read_with_resolve`], and this one fails closed rather than
    /// retrying an address it cannot re-derive.
    ///
    /// `key` is the full key; the member must carry it.
    #[cfg(test)]
    pub(crate) fn read(
        &self,
        ks: KeySpace,
        key: &[u8],
        position: VersionPosition,
    ) -> Result<Option<Bytes>, LocalDbError> {
        self.read_position(ks, key, position)
    }

    /// Read, looking the key up again while its record is missing.
    ///
    /// The index resolved `position` at some cut, and the owner may retire the
    /// file that holds it between that lookup and this fetch (release is an
    /// unlink plus a directory sync, with no reader pin in this design). The
    /// caller's `resolve` re-runs the same index lookup at the same cut: the
    /// entry either moved, in which case its new address is read, or it is
    /// gone, in which case the read is not-found. A lookup that names the
    /// missing record again ends the read, as do `MAX_RE_RESOLVES` lookups of
    /// records that are all missing: with the typed `value evicted during read`
    /// error, unless the record was reclaimed (below).
    ///
    /// A missing record that the lookup still names, below the retired start of
    /// its stream, is absent, on a live read and on a checkpoint read: a pass
    /// reclaimed it, and an index entry may still name it (a filtered key in a
    /// deeper level, or a view older than the pass). This is native's answer
    /// for an unreachable position (`Db::looked_up_position_reachable`). At or
    /// above that start a missing record is lost, and stays an error.
    ///
    /// The re-resolve may instead find the key resident in the native per-cell
    /// value LRU (a newer write of the same key fills it at publication), and
    /// that value is the answer: the `get_checkpoint` guard that yields it is
    /// exactly the guarantee that the key is unchanged since the requested cut.
    pub(crate) fn read_with_resolve(
        &self,
        ks: KeySpace,
        key: &[u8],
        position: VersionPosition,
        resolve: impl FnMut() -> Result<Option<ResolvedValue>, LocalDbError>,
    ) -> Result<Option<Bytes>, LocalDbError> {
        self.resolve_retrying(
            position,
            resolve,
            |at| self.read_position(ks, key, at),
            |_full_key, value| Ok(Some(value)),
        )
    }

    /// Like [`Self::read_with_resolve`], but returns the member's **full key** with
    /// its value.
    ///
    /// A native iterator yields the full key, while the index holds only the
    /// reduced one (`Reduction`/`Hash` keyspaces), so the scan needs the key the
    /// member itself carries; a resident value carries the key it was stored
    /// under. The same CRC and key-binding checks, retry policy and
    /// decode-failure counter apply; `Ok(None)` means a tombstone, a reclaimed
    /// record or an entry the re-resolve found gone.
    pub(crate) fn read_entry_with_resolve(
        &self,
        ks: KeySpace,
        indexed_key: &[u8],
        position: VersionPosition,
        resolve: impl FnMut() -> Result<Option<ResolvedValue>, LocalDbError>,
    ) -> Result<Option<(Bytes, Bytes)>, LocalDbError> {
        self.resolve_retrying(
            position,
            resolve,
            |at| self.read_entry_position(ks, indexed_key, at),
            |full_key, value| Ok(Some((full_key, value))),
        )
    }

    /// Whether the record at `position` may have been reclaimed: it is below
    /// the retired start of its stream, so only a read can tell.
    pub(crate) fn may_be_reclaimed(&self, position: VersionPosition) -> bool {
        self.locations
            .below_retired_start(position.location_id(), position.offset())
    }

    /// The one retry policy of the value path: read, and on a retired-member
    /// failure look the key up again and read what it names.
    ///
    /// `resident` converts a re-resolve that the native value LRU answered: the
    /// value is already in hand, so no owner is contacted. Both readers keep
    /// their own return shape (value only, or key and value).
    fn resolve_retrying<T>(
        &self,
        position: VersionPosition,
        mut resolve: impl FnMut() -> Result<Option<ResolvedValue>, LocalDbError>,
        read: impl Fn(VersionPosition) -> Result<Option<T>, LocalDbError>,
        resident: impl FnOnce(Bytes, Bytes) -> Result<Option<T>, LocalDbError>,
    ) -> Result<Option<T>, LocalDbError> {
        let first = read(position);
        retry_once(
            first,
            position.batch(),
            // Poison carries its own cause and must not be masked by a retry.
            || self.lanes.ensure_healthy(),
            || {
                let mut missing = position;
                for _ in 0..MAX_RE_RESOLVES {
                    let resolved = match resolve()? {
                        Some(ResolvedValue::Resident { full_key, value }) => {
                            return resident(full_key, value);
                        }
                        Some(ResolvedValue::Position(resolved)) => resolved,
                        None => return Ok(None),
                    };
                    // Nothing moved the record, so it would be missed again and
                    // is not fetched twice. Only this repeat proves that a
                    // reclaimed record has no other copy.
                    if resolved.same_physical(&missing) {
                        if self.may_be_reclaimed(resolved) {
                            return Ok(None);
                        }
                        return Err(LocalDbError::evicted_during_read(
                            position.batch(),
                            "re-resolve returned the same physical member",
                            "the member is unreachable",
                        ));
                    }
                    match read(resolved) {
                        Err(error) if retryable_read_error(&error) => missing = resolved,
                        other => return other,
                    }
                }
                Err(LocalDbError::evicted_during_read(
                    position.batch(),
                    "every re-resolved member was missing",
                    "the lookups are exhausted",
                ))
            },
        )
    }

    /// A position that is not valid at all (`VersionPosition::INVALID`,
    /// `batch == NONE`) is a caller bug and is reported as such instead of being
    /// answered with `None`.
    fn check_position(position: VersionPosition) -> Result<(), LocalDbError> {
        if position.is_valid() {
            return Ok(());
        }
        Err(LocalDbError::with_kind(
            io::ErrorKind::InvalidData,
            format!("value read was handed the invalid position sentinel: {position:?}"),
        ))
    }

    /// Cache lookup, fetch and decode for one position.
    ///
    /// Only `Put` positions reach this layer: the index returns a
    /// `TaggedVersionPosition`, and a delete is filtered there, so a value read
    /// never costs a round trip for a tombstone.
    fn read_position(
        &self,
        ks: KeySpace,
        key: &[u8],
        position: VersionPosition,
    ) -> Result<Option<Bytes>, LocalDbError> {
        Self::check_position(position)?;
        let identity = position.identity();
        if let Some(value) = self.cache.get(identity, ks.0) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(value));
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let frame = self.fetch(position)?;
        let value = self.decode(ks, key, position, &frame)?;
        if let Some(value) = &value {
            let prepared = self.cache.prepare(identity, ks.0, value);
            self.cache.insert_prepared(prepared);
        }
        Ok(value)
    }

    /// Fetch and decode one position, returning the member's full key and value
    /// without consulting or filling the value cache.
    fn read_entry_position(
        &self,
        ks: KeySpace,
        indexed_key: &[u8],
        position: VersionPosition,
    ) -> Result<Option<(Bytes, Bytes)>, LocalDbError> {
        self.read_indexed(self.shape.ks(ks), indexed_key, position)
    }

    /// One verified read of a fixed position, returning the member's full key and
    /// value. No cache, no re-resolve.
    ///
    /// Relocation reads a survivor under its own cut latch and protocol: a
    /// failure is a rejection it counts and blocks the stream on, not something to
    /// retry or re-resolve here. The same CRC and key-binding checks and
    /// decode-failure counter apply as for every other read.
    pub(crate) fn read_indexed(
        &self,
        desc: &KeySpaceDesc,
        indexed_key: &[u8],
        position: VersionPosition,
    ) -> Result<Option<(Bytes, Bytes)>, LocalDbError> {
        Ok(self.read_source_record(desc, indexed_key, position)?.0)
    }

    /// [`Self::read_indexed`] with the record's verified CRC, which a
    /// relocation copy of it must keep.
    pub(crate) fn read_source_record(
        &self,
        desc: &KeySpaceDesc,
        indexed_key: &[u8],
        position: VersionPosition,
    ) -> Result<SourceRecord, LocalDbError> {
        Self::check_position(position)?;
        let frame = self.fetch(position)?;
        let entry = decode_entry_at(desc, MemberKey::Indexed(indexed_key), position, &frame)
            .inspect_err(|_| {
                self.decode_failures.fetch_add(1, Ordering::Relaxed);
            })?;
        Ok((entry, record_crc(&frame)))
    }

    /// Fetch one member frame on the calling thread's private ring.
    fn fetch(&self, position: VersionPosition) -> Result<Bytes, LocalDbError> {
        #[cfg(test)]
        if let Some(kind) = *self.read_fault.lock().expect("read fault lock") {
            return Err(LocalDbError::with_kind(kind, "test: injected read failure"));
        }
        #[cfg(test)]
        {
            // The guard drops with this statement: the hook may read.
            let hook = self.retire_next.lock().expect("retire hook lock").take();
            if let Some(hook) = hook {
                hook();
                return Err(LocalDbError::with_kind(
                    io::ErrorKind::NotFound,
                    "test: the member was retired",
                ));
            }
        }
        #[cfg(test)]
        self.fetched_members.fetch_add(1, Ordering::Relaxed);
        let (node, address) = self.resolve(position)?;
        let deadline = Instant::now() + self.read_timeout;
        let mut frames = self
            .lanes
            .read_member_before(node, &address, deadline, None)?;
        frames
            .pop()
            .ok_or_else(|| LocalDbError::new("direct member read returned no value"))
    }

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
        #[cfg(test)]
        self.injected_read_many_fault()?;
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
        #[cfg(test)]
        self.injected_dead_owner(&wanted)?;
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
        #[cfg(test)]
        self.injected_read_many_fault()?;
        #[cfg(test)]
        self.fetched_members
            .fetch_add(rows as u64, Ordering::Relaxed);
        let mut wanted = Vec::with_capacity(rows);
        for (slot, position) in positions.enumerate() {
            Self::check_position(position)?;
            // No hit or miss is counted here: the identity cache is not part of
            // this read, and the scalar reduced read counts neither.
            let (node, address) = self.resolve(position)?;
            wanted.push((node, slot, address));
        }
        #[cfg(test)]
        self.injected_dead_owner(&wanted)?;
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

    /// The fault a test arms through [`Self::set_read_many_fault_for_test`]: every
    /// batched fetch fails so a test can drive the fallback without a retired
    /// owner file.
    #[cfg(test)]
    fn injected_read_many_fault(&self) -> Result<(), LocalDbError> {
        match self.read_many_fault.load(Ordering::Relaxed) {
            0 => Ok(()),
            1 => Err(LocalDbError::with_kind(
                io::ErrorKind::NotFound,
                "test-injected batched fetch failure",
            )),
            3 => Err(LocalDbError::with_kind(
                io::ErrorKind::TimedOut,
                "test-injected batched fetch failure",
            )),
            _ => Err(LocalDbError::with_kind(
                io::ErrorKind::PermissionDenied,
                "test-injected batched fetch failure",
            )),
        }
    }

    /// Verify and decode one member frame.
    ///
    /// Every rejection counts as a decode failure; corruption and a key
    /// mismatch are reported by their own messages, so the receipt can tell
    /// them apart.
    fn decode(
        &self,
        ks: KeySpace,
        key: &[u8],
        position: VersionPosition,
        frame: &Bytes,
    ) -> Result<Option<Bytes>, LocalDbError> {
        decode_member(&self.shape, ks, key, position, frame).inspect_err(|_| {
            self.decode_failures.fetch_add(1, Ordering::Relaxed);
        })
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

    /// What the identity cache answers for `position` without an owner.
    pub(crate) fn cached_value(&self, ks: KeySpace, position: VersionPosition) -> Option<Bytes> {
        self.cache.get(position.identity(), ks.0)
    }

    /// The owner node a batch read of `position` would ask, or `None` when
    /// the identity cache answers it. `entries` names the reduced-key read,
    /// which bypasses that cache.
    pub(crate) fn owner_to_fetch(
        &self,
        ks: KeySpace,
        position: VersionPosition,
        entries: bool,
    ) -> Option<usize> {
        if !entries && self.cache.get(position.identity(), ks.0).is_some() {
            return None;
        }
        self.resolve(position).ok().map(|(node, _)| node)
    }

    /// Count a relocation pass deferred by a filter read.
    pub(crate) fn note_relocation_deferral(&self) {
        self.lanes.note_relocation_deferral();
    }

    #[cfg(test)]
    pub(crate) fn service_for_test(&self) -> &ReadService {
        &self.lanes
    }

    /// Fail every batched read that asks `node` as timed out on it, and count
    /// those batches.
    #[cfg(test)]
    pub(crate) fn set_dead_owner_for_test(&self, node: Option<usize>) {
        *self.dead_owner.lock().expect("dead owner lock") = node.map(|node| (node, 0));
    }

    #[cfg(test)]
    pub(crate) fn dead_owner_batches_for_test(&self) -> usize {
        self.dead_owner
            .lock()
            .expect("dead owner lock")
            .map_or(0, |(_, batches)| batches)
    }

    #[cfg(test)]
    fn injected_dead_owner(
        &self,
        wanted: &[(usize, usize, PhysicalValueAddress)],
    ) -> Result<(), LocalDbError> {
        if let Some((node, batches)) = self.dead_owner.lock().expect("dead owner lock").as_mut()
            && wanted.iter().any(|(owner, ..)| owner == node)
        {
            *batches += 1;
            return Err(LocalDbError::with_kind(
                io::ErrorKind::TimedOut,
                "test-injected dead owner",
            )
            .with_late_owners([*node]));
        }
        Ok(())
    }

    /// Resolves a position to its owner lane and full owner address with one
    /// array load of the frozen location table.
    fn resolve(
        &self,
        position: VersionPosition,
    ) -> Result<(usize, PhysicalValueAddress), LocalDbError> {
        position.resolve(&self.locations)
    }

    /// Run a read page on the calling thread's private ring.
    fn drain(&self, batch: &mut ReadBatch) -> Result<(), LocalDbError> {
        batch.read_direct(&self.lanes)
    }

    pub(crate) fn cache_hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub(crate) fn cache_misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    pub(crate) fn decode_failure_count(&self) -> u64 {
        self.decode_failures.load(Ordering::Relaxed)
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

/// The key a member must carry.
#[derive(Clone, Copy, Debug)]
pub(super) enum MemberKey<K> {
    /// The caller's full key, compared with the member's full key, as native's
    /// record read compares it.
    Full(K),
    /// The index key, for a read that holds no full key (scan, relocation):
    /// the member's key must reduce to it. A hashed keyspace is not checked, as
    /// it would hash every row: as native, the address names the record.
    Indexed(K),
    /// The [`index_key_sum`] of the index key, for a relocation that does not
    /// hold the keys; otherwise as [`Self::Indexed`].
    Summed(u32),
}

/// A short stand-in for a reduced key of keyspace `desc`.
pub(crate) fn index_key_sum(desc: &KeySpaceDesc, index_key: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new_with_initial(u32::from(desc.id().0));
    hasher.update(index_key);
    hasher.finalize()
}

impl<K> MemberKey<K> {
    fn map<U>(self, key: impl FnOnce(K) -> U) -> MemberKey<U> {
        match self {
            Self::Full(full) => MemberKey::Full(key(full)),
            Self::Indexed(indexed) => MemberKey::Indexed(key(indexed)),
            Self::Summed(sum) => MemberKey::Summed(sum),
        }
    }
}

impl MemberKey<Bytes> {
    pub(super) fn borrowed(&self) -> MemberKey<&[u8]> {
        match self {
            Self::Full(key) => MemberKey::Full(key),
            Self::Indexed(key) => MemberKey::Indexed(key),
            Self::Summed(sum) => MemberKey::Summed(*sum),
        }
    }
}

/// A record's decoded entry (`None` for a tombstone) and its verified CRC.
pub(crate) type SourceRecord = (Option<(Bytes, Bytes)>, u32);

/// The CRC in a record header. Only meaningful for a frame `decode_entry_at`
/// accepted, which refuses one shorter than the header.
fn record_crc(frame: &Bytes) -> u32 {
    frame
        .get(4..MEMBER_HEADER_LEN)
        .and_then(|bytes| bytes.try_into().ok())
        .map_or(0, u32::from_be_bytes)
}

/// Verify and decode one member frame for a read of `key`.
///
/// See [`decode_entry_at`] for the checks.
fn decode_member(
    shape: &KeyShape,
    ks: KeySpace,
    key: &[u8],
    position: VersionPosition,
    frame: &Bytes,
) -> Result<Option<Bytes>, LocalDbError> {
    decode_entry_at(shape.ks(ks), MemberKey::Full(key), position, frame)
        .map(|entry| entry.map(|(_, value)| value))
}

/// Verify one member frame and return the member's full key with its value.
/// `Ok(None)` is a tombstone, or for [`MemberKey::Full`] a member of another
/// full key with the same index key, which native's record read answers absent.
///
/// The frame is a `Bytes` so the entry handed to the native decoder is a slice
/// of it: the returned key and value share the fetched allocation and no payload
/// byte is copied on a read.
///
/// Where the frame comes from, and what keeping a slice of it costs, is
/// documented once on [`ValueReader::fetch`].
///
/// The frame is the record `[entry length u32][CRC-32 of the entry][native
/// entry]`. As native, it is trusted when the length the position names, the
/// header length and the CRC agree and the entry carries the key: an address
/// names one record, never reused. A late zeroed page fails the first two.
pub(super) fn decode_entry_at(
    desc: &KeySpaceDesc,
    expected: MemberKey<&[u8]>,
    position: VersionPosition,
    frame: &Bytes,
) -> Result<Option<(Bytes, Bytes)>, LocalDbError> {
    let header = frame
        .get(..MEMBER_HEADER_LEN)
        .ok_or_else(|| member_error(position, "member frame shorter than its header"))?;
    let declared = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let crc = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
    let payload = frame.slice(MEMBER_HEADER_LEN..);
    if frame.len() != position.len() as usize || declared != payload.len() {
        return Err(member_error(
            position,
            "member frame length disagrees with its position or header",
        ));
    }
    if crc32fast::hash(&payload) != crc {
        return Err(member_error(position, "member record CRC mismatch"));
    }
    // A decode failure is a content failure, whatever the native decoder's own
    // error kind: mark it `InvalidData` so the value path never retries it.
    let (key, value) = decode_record_frame(payload).map_err(|error| {
        LocalDbError::with_kind(io::ErrorKind::InvalidData, format!("{error:?}"))
    })?;
    // An index key is already reduced, so only the member's key is reduced:
    // never both sides.
    let named = match expected {
        MemberKey::Full(full) => key.as_ref() == full,
        MemberKey::Indexed(indexed) => {
            matches!(desc.key_indexing(), KeyIndexing::Hash)
                || desc.reduce_key(&key).as_ref() == indexed
        }
        MemberKey::Summed(sum) => {
            matches!(desc.key_indexing(), KeyIndexing::Hash)
                || index_key_sum(desc, &desc.reduce_key(&key)) == sum
        }
    };
    if named {
        return Ok(value.map(|value| (key, value)));
    }
    match expected {
        // Another full key under the same index key: the keys are hashed only
        // on this path.
        MemberKey::Full(full) if desc.reduce_key(&key) == desc.reduce_key(full) => Ok(None),
        _ => Err(member_error(
            position,
            "member entry names another key than the index asked for",
        )),
    }
}

/// Error for a member frame that does not match the position that names it.
///
/// The suffix names the check, because a length disagreement, a record CRC
/// mismatch and a key mismatch are different findings.
fn member_error(position: VersionPosition, what: &str) -> LocalDbError {
    // `InvalidData` is the value path's marker for "the local member check
    // rejected these bytes": `retryable_read_error` uses it so a corrupted or
    // substituted member is never retried.
    LocalDbError::with_kind(
        io::ErrorKind::InvalidData,
        format!(
            "{what}: version {}:{} member {} (member frame check)",
            position.batch().epoch,
            position.batch().sequence,
            position.operation_index(),
        ),
    )
}

#[cfg(test)]
mod tests;
