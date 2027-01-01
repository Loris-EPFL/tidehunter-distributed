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
//! the design: the per-member CRC-32 replaces the reference digests.
//!
//! [`WalEntry`]: crate::db::WalEntry

use super::decode_pool::DecodePool;
use super::location::LocationTable;
use super::position::VersionPosition;
use crate::distributed::codec::MEMBER_HEADER_LEN;
use crate::distributed::hybrid::table::ResolvedValue;
use crate::distributed::remote_db::pending_read::ReadService;
use crate::distributed::remote_db::read_cache::ReadCache;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress};
use crate::key_shape::{KeyShape, KeySpace, KeySpaceDesc};
use minibytes::Bytes;
use std::io;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

mod batch;
mod decode;
#[cfg_attr(test, path = "read/tests/hooks.rs")]
mod hooks;
pub(super) use decode::{MemberKey, decode_entry_at};
pub(crate) use decode::{SourceRecord, index_key_sum};

use decode::{decode_member, record_crc};
use hooks::Hooks;

/// True when `position` names a native put record whose value is empty: the
/// member frame is the 8-byte member header plus the native record header
/// (`type`, keyspace, 2-byte key length) and `full_key`, with no value bytes.
/// Such a frame is far below [`super::position::LARGE_LEN`], so its length is
/// exact.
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
        && position.exact_len().is_some_and(|len| {
            usize::try_from(len).ok() == full_key.len().checked_add(MEMBER_HEADER_LEN + 1 + 1 + 2)
        })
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
fn retry_once<T>(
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
    /// Frozen location table: one array load resolves a position's owner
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
    decode_failures: AtomicU64,
    hooks: Hooks,
}

impl ValueReader {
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
            decode_failures: AtomicU64::new(0),
            hooks: Default::default(),
        }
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
        let cached = self.cache.get(identity, ks.0);
        self.hooks.looked_up(cached.is_some());
        if let Some(value) = cached {
            return Ok(Some(value));
        }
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
        self.hooks.before_fetch()?;
        let (node, address) = self.resolve(position)?;
        let deadline = Instant::now() + self.read_timeout;
        let mut frames = self.lanes.read_member_before(node, &address, deadline)?;
        frames
            .pop()
            .ok_or_else(|| LocalDbError::new("direct member read returned no value"))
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

    /// Resolves a position to its owner lane and full owner address with one
    /// array load of the frozen location table. The address length of a large
    /// record is a bound ([`VersionPosition::max_len`]) that stops at the end
    /// of the record's fragment.
    fn resolve(
        &self,
        position: VersionPosition,
    ) -> Result<(usize, PhysicalValueAddress), LocalDbError> {
        let (node, mut address) = position.resolve(&self.locations)?;
        if position.exact_len().is_none() {
            // A record does not cross a fragment, so the cut keeps all of it. A
            // file holds whole fragments.
            let fragment_bytes = self.lanes.fragment_bytes();
            let left = fragment_bytes - address.offset % fragment_bytes;
            address.len = address.len.min(u32::try_from(left).unwrap_or(u32::MAX));
        }
        Ok((node, address))
    }

    pub(crate) fn decode_failure_count(&self) -> u64 {
        self.decode_failures.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests;
