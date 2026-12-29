mod flat;
use flat::{
    FlatIter, append_flat_varlen, build_flat_bytes, flat_count, flat_entry_at, flat_lower_bound,
    flat_upper_bound, merge_into_flat,
};

use crate::index::index_format::Direction;
use crate::index::versioned_overlay::Versions;
use crate::key_shape::KeySpaceDesc;
#[cfg(test)]
use crate::primitives::cursor::SliceCursor;
use crate::primitives::slice_buf::SliceBuf;
use crate::primitives::var_int::{MAX_U16_VARINT, deserialize_u16_varint, serialize_u16_varint};
#[cfg(test)]
use crate::wal::position::LastProcessed;
use crate::wal::position::{HasOffset, IndexCut, IndexPosition, WalPosition};
use bytes::{Buf, BufMut, BytesMut};
use minibytes::Bytes;
use smallvec::smallvec;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::btree_map::Entry;
use std::ops::Bound;

pub(crate) use crate::wal::position::IndexEntryKind;

/// The native kind-bearing position: a value-WAL position plus the entry kind.
/// This is `<WalPosition as IndexPosition>::Tagged`, so `IndexTable::<WalPosition>`
/// keeps its historical 16 B per-slot layout (see the size assertion below).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaggedWalPosition {
    pub(super) offset: u64,
    pub(super) len: u32,
    pub(super) kind: IndexEntryKind,
}

/// The kind-bearing position an index instantiation stores: `P::Tagged`
/// (native: [`TaggedWalPosition`]).
///
/// No `P: IndexPosition` bound: rustc does not enforce bounds on type aliases
/// (they fire the warn-by-default `type_alias_bounds` lint, which is fatal under
/// `-D warnings`), and the projection requires it at every use site anyway.
pub(crate) type IndexWalPosition<P = WalPosition> = <P as IndexPosition>::Tagged;

/// The `data` write buffer: one entry per key, mapping the key to its ordered
/// positions. A `BTreeMap` (vs. a flat `BTreeSet<(key, position)>`) lets the
/// hot insert path reach a key with a single tree descent via `entry`, stores
/// each key once, and makes `data.len()` the unique-key count the rest of the
/// impl assumes. The shared inline version vector keeps the common single-write
/// case allocation-free and orders entries by their position.
pub(super) type DataOverlay<P = WalPosition> =
    crate::index::versioned_overlay::Overlay<IndexWalPosition<P>>;

#[doc(hidden)]
pub struct IndexTable<P: IndexPosition = WalPosition> {
    /// Write buffer: new entries land here before the next `promote_to_flat` call.
    /// `promote_to_flat` drains only entries below the supplied cut;
    /// unprocessed (in-flight) entries remain here until a later promote
    /// observes a high enough cut.
    ///
    /// Stored as a `BTreeMap<key, positions>` so multiple positions for the
    /// same key may coexist (the `positions` vec, ascending by tagged
    /// position). Observable semantics treat the entry with the largest tagged
    /// position — the last vec element — as the live value for that key.
    data: DataOverlay<P>,
    /// Sum of unique key lengths currently in `data` (each key counted once,
    /// regardless of how many positions exist for it). Maintained
    /// incrementally where cheap, recomputed via `recount_data_stats`
    /// after bulk operations.
    key_bytes: usize,
    /// Count of dirty (Modified or Removed) entries across both `data` and
    /// `flat`. For `data`, a key contributes at most 1 — determined by
    /// whether its *latest* position is dirty.
    dirty_count: usize,
    /// Primary storage for all entries in compact binary format.
    ///
    /// Two formats depending on whether the key space uses fixed-length keys
    /// (see `flat.rs`); each row carries the key followed by `P::LENGTH` bytes
    /// written by `IndexPosition::write_flat`. The native instantiation keeps
    /// the historical `[wal_offset: u64][encoded_len: u32]` row unchanged.
    ///
    /// Stores Clean, Modified, and Removed entries. Entries in `data` (the write
    /// buffer) take priority over entries in `flat` for the same key.
    ///
    /// **Invariant: flat never holds an in-flight entry**, which is what
    /// `has_unprocessed` and `retain_unprocessed` rely on to treat it as fully
    /// processed against any caller-supplied cut. Each of its writers maintains
    /// this independently:
    /// - `promote_to_flat` admits only entries strictly below the promote's
    ///   cut (monotonically non-decreasing across promotes).
    /// - `merge_dirty` → `fold_dirty_flat` folds a disk-loaded blob's flat
    ///   into this buffer — never into `data`. A blob carries no in-flight
    ///   entries: the flusher filters the merged table with `retain_processed`
    ///   before serializing, and the blob entries that can still sit at or
    ///   above a caller's frontier — relocated copies re-pointed to WAL-tail
    ///   positions and `INVALID`-sentinel tombstones — are durable in the blob
    ///   itself, so treating them as processed is sound.
    /// - WAL replay (`from_sorted_entries`) builds flat from replayed
    ///   entries, all below the post-replay frontier any later caller can
    ///   observe.
    ///
    /// The complementary invariant — disk-derived entries (relocated copies,
    /// `INVALID`-sentinel tombstones) live only here, never in `data`, which
    /// holds only genuine in-memory WAL writes — is what makes
    /// `retain_processed`'s frontier predicate on `data` sound; see the
    /// `debug_assert` there.
    flat: Bytes,
    /// Fixed key size for this key space, or `None` for variable-length keys.
    /// Determines which flat format is used.
    key_size: Option<usize>,
}

impl<P: IndexPosition> Default for IndexTable<P> {
    fn default() -> Self {
        Self {
            data: Default::default(),
            key_bytes: 0,
            dirty_count: 0,
            flat: Bytes::default(),
            key_size: None,
        }
    }
}

/// Where a live write landed in the `data` overlay (`IndexTable::insert` /
/// `remove`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[doc(hidden)] // pub only because `IndexTable::insert`/`remove` are pub; no external user
pub enum WriteOrder {
    /// The write is the key's latest position: it is the live value.
    Latest,
    /// A newer write to the key was already recorded (concurrent writers to
    /// one key took the row lock out of WAL order), so this one was ordered
    /// behind it. It is not the live value, but it is the key's as-of value
    /// for every frontier between it and the newer write, which checkpoint
    /// `get_at`, the relocation as-of view and the flush blob filter
    /// (`retain_processed`) all read per position.
    Stale,
}

impl<P: IndexPosition> Clone for IndexTable<P> {
    fn clone(&self) -> Self {
        Self {
            data: self.data.clone(),
            key_bytes: self.key_bytes,
            dirty_count: self.dirty_count,
            flat: self.flat.clone(),
            key_size: self.key_size,
        }
    }
}

impl<P: IndexPosition> std::fmt::Debug for IndexTable<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexTable")
            .field("data", &self.data)
            .field("key_bytes", &self.key_bytes)
            .field("dirty_count", &self.dirty_count)
            .field("flat_len", &self.flat.len())
            .field("key_size", &self.key_size)
            .finish()
    }
}

// Compile time check: the native tagged position keeps its historical size,
// which is what makes `LargeTable::<WalPosition>` layout-identical to the base.
const _: [u8; 16] = [0u8; size_of::<TaggedWalPosition>()];
// Compile time check to ensure the tagged position consumes the same amount of
// memory as the bare position plus its kind.
const _: [u8; size_of::<WalPosition>()] = [0u8; size_of::<WalPosition>()];

/// Adjust `dirty_count` when an entry transitions between clean and dirty states.
/// Takes a direct reference to the counter to avoid borrow conflicts when `self.data` is held.
fn adjust_dirty_count(dirty_count: &mut usize, was_dirty: bool, is_dirty: bool) {
    match (was_dirty, is_dirty) {
        (true, false) => *dirty_count -= 1,
        (false, true) => *dirty_count += 1,
        _ => {}
    }
}

/// Iterate one entry per key — the key and its latest (largest) position.
/// Each key's `positions` vec is kept ascending, so the latest is its last
/// element. Keys are yielded in ascending order (`BTreeMap` iteration).
pub(super) fn data_latest_per_key<P: IndexPosition>(
    data: &DataOverlay<P>,
) -> impl Iterator<Item = (&Bytes, &IndexWalPosition<P>)> + '_ {
    data.iter()
        .map(|(k, positions)| (k, positions.last().expect("data positions are never empty")))
}

/// Drops the versions of one key no read can reach any more: those with a newer
/// version below `settled`. A cut at or above `settled` resolves that newer one
/// or a later one.
fn drop_superseded<P: IndexPosition>(
    positions: &mut Versions<IndexWalPosition<P>>,
    settled: P::Cut,
) {
    let below = positions.partition_point(|p| P::tagged_position(*p).below(settled));
    if below > 1 {
        positions.drain(..below - 1);
        // Give back the memory of a list that grew under a held cut. A list of
        // up to four slots is kept, so a hot key does not reallocate.
        if positions.capacity() > 4 && positions.len() <= 2 {
            positions.shrink_to_fit();
        }
    }
}

/// The tagged entry a disk tombstone decodes to.
///
/// Comparing a position to `P::INVALID` cannot recognise a disk tombstone: the
/// native `from_disk` keeps the sentinel offset but rewrites its length word,
/// so the decoded position differs from `P::INVALID` field-wise while still
/// naming the sentinel. `from_disk_position(P::INVALID)` is that decoded form
/// for every instantiation. Debug/test assertions only: it names a value, it
/// is not on a production path.
fn disk_tombstone<P: IndexPosition>() -> IndexWalPosition<P> {
    P::from_disk_position(P::INVALID)
}

// ---------------------------------------------------------------------------
// IndexTable implementation
// ---------------------------------------------------------------------------

impl<P: IndexPosition> IndexTable<P> {
    /// Records the write of `k` at `v` and reports whether it is the key's
    /// latest position; see `checked_insert`.
    pub fn insert(&mut self, k: Bytes, v: P) -> WriteOrder {
        self.insert_settled(k, v, || P::Cut::NONE)
    }

    /// Records the removal of `k` at `v`; see `insert`.
    pub fn remove(&mut self, k: Bytes, v: P) -> WriteOrder {
        self.remove_settled(k, v, || P::Cut::NONE)
    }

    /// [`Self::insert`] that also drops the key's superseded versions, for a
    /// position type with [`IndexPosition::DROP_SUPERSEDED`].
    ///
    /// `settled` is the loader's `last_processed`, now or earlier: every held
    /// checkpoint and every later one reads at or above it. It is read only
    /// when the key already has a version here.
    pub(crate) fn insert_settled(
        &mut self,
        k: Bytes,
        v: P,
        settled: impl FnOnce() -> P::Cut,
    ) -> WriteOrder {
        self.checked_insert(k, P::tag(v, IndexEntryKind::Modified), settled)
    }

    /// [`Self::remove`] that also drops superseded versions; see
    /// [`Self::insert_settled`].
    pub(crate) fn remove_settled(
        &mut self,
        k: Bytes,
        v: P,
        settled: impl FnOnce() -> P::Cut,
    ) -> WriteOrder {
        self.checked_insert(k, P::tag(v, IndexEntryKind::Removed), settled)
    }

    /// Records a live write in the `data` overlay.
    ///
    /// A write above the key's latest `data` position (the common case)
    /// appends and becomes the live value. A write below it is stale: a
    /// concurrent writer to the same key took the row lock out of WAL order.
    /// The stale write is inserted in order behind the newer position rather
    /// than dropped, because it is the key's as-of value for every frontier
    /// between the two (`WriteOrder::Stale`). Neither `key_bytes` (per unique
    /// key) nor `dirty_count` (per key, from its latest position) changes for
    /// a stale write.
    ///
    /// Ordering consults `data` alone, never `flat`. The other in-flight
    /// writes to the key are always still in `data` when a write lands:
    ///   - a direct write holds its WAL guard until it is applied, so the
    ///     tracker frontier, and with it every promote threshold, stays at or
    ///     below it and nothing newer is promoted into `flat` meanwhile;
    ///   - a batch write releases its guards at commit while its ops wait in
    ///     `pending_data`, but every frontier capture reads `last_processed`
    ///     before `promote_pending` under the row lock, and the live
    ///     `insert`/`remove` run `promote_pending_for` first, so a pending op
    ///     is applied (and ordered against `data` here) before anything newer
    ///     leaves `data`.
    ///
    /// Every `flat` entry is therefore either an older processed write or
    /// disk-derived, and disk-derived entries carry offsets that are
    /// meaningless for ordering: a tombstone's `INVALID` sentinel (u64::MAX)
    /// and a relocated copy's WAL-tail offset would both wrongly outrank a
    /// genuine newer write, hiding a re-insert from the live view.
    ///
    /// See test_concurrent_single_value_update for the end-to-end test of
    /// out-of-order writes.
    fn checked_insert(
        &mut self,
        k: Bytes,
        v: IndexWalPosition<P>,
        settled: impl FnOnce() -> P::Cut,
    ) -> WriteOrder {
        let k = k.into_owned();

        // Enforce the recency assertion for keys promoted to flat but not yet
        // in `data`. Done before `entry` so the immutable flat read doesn't
        // overlap the mutable `data` borrow the entry holds (the `contains_key`
        // probe is debug/test-only — release does a single `data` descent).
        // Only `Modified`/`Removed`-kind flat entries with a genuine offset are
        // checked: those are promoted in-memory writes, which are always
        // older than a write landing now. A `Clean` flat entry is disk-derived
        // (`maybe_load`, `rebase_on_as_of`) or a demoted in-memory write, and
        // a disk-derived entry's offset says nothing about ordering: a
        // relocated copy sits at a WAL-tail offset (or, promoted to a side
        // WAL, at a generation-flagged one) that can exceed a write allocated
        // before the copy, and a disk tombstone carries the `INVALID`
        // sentinel. The check is `newer_than`, not raw offset order, so a
        // flagged entry never outranks the incoming main-WAL write.
        #[cfg(any(debug_assertions, feature = "test_methods"))]
        if !self.data.contains_key(&k)
            && let Some(existing) = self.flat_binary_search(&k)
            && !P::tagged_is_clean(existing)
            && !P::tagged_is_sentinel(existing)
        {
            assert!(
                P::tagged_position(v).newer_than(P::tagged_position(existing)),
                "Index WAL position must be increasing (flat)"
            );
        }

        match self.data.entry(k) {
            Entry::Occupied(mut oc) => {
                // Before the push, so a key written again and again stays at
                // two slots. At least the newest version remains.
                if P::DROP_SUPERSEDED {
                    drop_superseded::<P>(oc.get_mut(), settled());
                }
                // `positions` is non-empty and ascending by tagged position, so
                // the latest is its last element.
                let prev = *oc.get().last().unwrap();
                if P::tagged_position(v).precedes(P::tagged_position(prev)) {
                    // Stale: order it behind the newer position. Same canary
                    // as below: a repeated offset is never a legitimate write.
                    // Offsets are unique per key, so the slot found by offset
                    // is the slot in IWP order.
                    let positions = oc.get_mut();
                    let slot = match positions.binary_search_by(|p| P::tagged_search_cmp(*p, v)) {
                        Err(slot) => slot,
                        Ok(_) => panic!("Index WAL position must be unique per key"),
                    };
                    positions.insert(slot, v);
                    return WriteOrder::Stale;
                }
                // The canary for a duplicate-key compressed batch or an
                // ordering bug: a repeated offset is never a legitimate write.
                assert!(
                    P::tagged_position(prev).precedes(P::tagged_position(v)),
                    "Index WAL position must be increasing"
                );
                adjust_dirty_count(
                    &mut self.dirty_count,
                    !P::tagged_is_clean(prev),
                    !P::tagged_is_clean(v),
                );
                oc.get_mut().push(v);
                WriteOrder::Latest
            }
            Entry::Vacant(va) => {
                self.key_bytes += va.key().len();
                adjust_dirty_count(&mut self.dirty_count, false, !P::tagged_is_clean(v));
                va.insert(smallvec![v]);
                WriteOrder::Latest
            }
        }
    }

    /// Merges dirty IndexTable into a loaded IndexTable, producing **clean** index table
    ///
    /// Tombstones from `dirty` are preserved in the output: they replace any
    /// matching entry in `self` and are inserted standalone when no matching
    /// entry exists. This is required by the two-level LSM — a tombstone in
    /// the new L0 must survive to shadow a live entry for the same key in L1
    /// below. Callers producing the deepest level (no further level below)
    /// should call `clean_self()` after this to strip tombstones.
    pub fn merge_dirty_and_clean(&mut self, dirty: &Self) {
        self.merge_dirty(dirty, /* promote_to_clean */ true);
    }

    /// Merges dirty IndexTable into a loaded IndexTable, preserving dirty states
    pub fn merge_dirty_no_clean(&mut self, dirty: &Self) {
        self.merge_dirty(dirty, /* promote_to_clean */ false);
    }

    /// Merges `dirty` into `self`. When `promote_to_clean` is true, non-removed
    /// entries are demoted Modified→Clean via `as_clean_modified` (the flush path:
    /// these entries are about to become clean on disk). Tombstones are preserved
    /// as-is in both modes — callers producing the deepest level still need to
    /// call `clean_self()` afterwards to strip them.
    fn merge_dirty(&mut self, dirty: &Self, promote_to_clean: bool) {
        // ---- data side: dirty's in-flight overlay folds into self.data ----
        // These are genuine WAL-offset writes — the only entries the
        // offset-based filters (`retain_processed`, `retain_unprocessed`,
        // `promote_to_flat`) ever act on. `_and_clean` demotes Modified→Clean
        // because they are about to become clean on disk.
        //
        // Every position is folded, not just each key's latest. A key
        // overwritten across the WAL frontier holds both a processed and an
        // unprocessed position; the flush path runs its per-position
        // `retain_processed` on the merged table, so the merge must hand it
        // the processed position too. Collapsing to latest-per-key here would
        // leave only the post-frontier position, which the filter then drops —
        // reverting the key to its stale base entry in the blob while
        // `unmerge_flushed` removes the as-of-frontier position from the live
        // overlay (checkpoint reads then serve the stale value). Blob
        // serialization collapses to latest-per-key at write time
        // (`iter_with_tombstones`), after the frontier filter has run.
        for (k, positions) in dirty.data.iter() {
            for v in positions {
                // Contract check ("dirty is the fresher side") is only
                // decidable when both offsets live in the main WAL: a flagged
                // offset (relocated side-WAL copy / tombstone sentinel) is not
                // ordered against a G0 offset by magnitude, and its true
                // recency depends on which merge produced it — see
                // `IndexWalPosition::newer_than`.
                #[cfg(any(debug_assertions, feature = "test_methods"))]
                if promote_to_clean
                    && let Some(found) = self.data_get_latest(k)
                    && !P::tagged_position(found).is_flagged()
                    && !P::tagged_position(*v).is_flagged()
                    && P::tagged_position(*v).precedes(P::tagged_position(found))
                {
                    panic!(
                        "found.position {:?} > v.position {:?}",
                        P::tagged_position(found),
                        P::tagged_position(*v)
                    );
                }
                let incoming = if promote_to_clean && !P::tagged_is_removed(*v) {
                    P::tagged_as_clean_modified(*v)
                } else {
                    *v
                };
                self.data_insert_sorted(k.clone(), incoming);
            }
        }

        // ---- flat side: dirty's disk-derived `flat` folds into self.flat ----
        // Invariant: entries that originated on disk live only in `flat`, never
        // in the `data` overlay. Lifting them into `data` would expose them to
        // the offset-based filters, which misread them — most damagingly,
        // `retain_processed` would take a disk tombstone's INVALID sentinel
        // offset (u64::MAX) for an unprocessed post-frontier write and drop
        // it, resurrecting the value the tombstone shadows in a deeper level.
        // `flat`'s dirty-entry count: `fold_dirty_flat` tallies it while building
        // the new buffer, so the merged blob is not re-decoded here. When there
        // is no `dirty.flat` to fold, `self.flat` is unchanged and counted once.
        let flat_dirty = if !dirty.flat.is_empty() {
            self.fold_dirty_flat(dirty, promote_to_clean)
        } else {
            FlatIter::<P>::new(&self.flat, self.key_size)
                .filter(|(_, v)| !P::tagged_is_clean(*v))
                .count()
        };

        // Data-side stats are a cheap scan: `data` holds only the in-flight
        // overlay (small; empty in the common freshly-loaded-base merge).
        let mut key_bytes = 0usize;
        let mut data_dirty = 0usize;
        for (k, v) in self.data_iter_latest() {
            key_bytes += k.len();
            if !P::tagged_is_clean(*v) {
                data_dirty += 1;
            }
        }
        self.key_bytes = key_bytes;
        self.dirty_count = flat_dirty + data_dirty;
    }

    /// Merge `dirty.flat` (disk-derived, already-processed entries) into
    /// `self.flat`, upholding the invariant that disk entries never enter the
    /// `data` overlay.
    ///
    /// `dirty` is the fresher side on both halves, so its flat entry is always
    /// taken: over `self.flat`'s entry on equal keys, and also when
    /// `dirty.data` carries the same key. The merged table then holds that
    /// key on both sides, exactly as `dirty` did: the overlay positions in
    /// `data` and the older promoted value in `flat`, which `data` shadows.
    /// That `flat` entry is the key's as-of value for every frontier below the
    /// overlay positions. The flusher runs `retain_processed` after this
    /// merge and drops the overlay positions above the flush frontier, so the
    /// blob must find the `flat` entry beneath them, and `maybe_load` hands
    /// the merged table to `get_at`, which falls through to `flat` the same
    /// way. Keeping `self.flat`'s entry instead would leave the base's older
    /// value for the key, and the flush completion clears the overlay's
    /// `flat`, so the promoted value would survive nowhere. `dirty_count`
    /// counts such a key on both sides, as the overlay already does.
    ///
    /// For a key taken from `dirty.flat` that `dirty.data` does not hold, any
    /// now-stale `self.data` tuple is dropped so the flat value is the one
    /// observed. In every production caller `self` is a freshly-loaded merge
    /// base with empty `data`, so that cleanup is a no-op there; it only
    /// matters for synthetic callers that pre-seed `self.data` with values
    /// older than `dirty` (a debug assert enforces the "older" contract on
    /// the dropped tuples).
    ///
    /// Returns the number of dirty (non-clean) entries in the rebuilt `flat`,
    /// so the caller can finish its stats without re-decoding the blob.
    fn fold_dirty_flat(&mut self, dirty: &Self, promote_to_clean: bool) -> usize {
        if self.flat.is_empty() {
            // `self` may be a default table that has not adopted a key layout.
            self.key_size = dirty.key_size;
        }
        // Each side is decoded with its own `key_size` and re-encoded with the
        // output (`self`) layout. The two need not match: an in-memory overlay
        // promotes to a var-len `flat` (`key_size = None`) even in a fixed-size
        // keyspace, while a disk-loaded base is fixed. Keys are length-consistent
        // for a keyspace, so `build_flat_bytes` re-encodes them either way.
        let demote = |iwp: IndexWalPosition<P>| {
            if promote_to_clean && !P::tagged_is_removed(iwp) {
                P::tagged_as_clean_modified(iwp)
            } else {
                iwp
            }
        };

        let self_flat = std::mem::take(&mut self.flat);
        let mut self_it = FlatIter::<P>::new(&self_flat, self.key_size).peekable();
        let mut dirty_it = FlatIter::<P>::new(&dirty.flat, dirty.key_size).peekable();
        // Upper bound on the merged entry count (O(1) flat_count each); sizing
        // up front avoids the reallocation growth of an unbounded push loop.
        let cap = flat_count::<P>(&self_flat, self.key_size)
            + flat_count::<P>(&dirty.flat, dirty.key_size);
        let mut merged: Vec<(Bytes, IndexWalPosition<P>)> = Vec::with_capacity(cap);
        let mut keys_from_dirty: Vec<(Bytes, IndexWalPosition<P>)> = Vec::new();

        loop {
            let ord = match (self_it.peek(), dirty_it.peek()) {
                (None, None) => break,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some((sk, _)), Some((dk, _))) => sk.cmp(dk),
            };
            match ord {
                Ordering::Less => {
                    let (k, v) = self_it.next().unwrap();
                    merged.push((self_flat.slice_to_bytes(k), v));
                }
                Ordering::Greater => {
                    let (k, v) = dirty_it.next().unwrap();
                    let key = dirty.flat.slice_to_bytes(k);
                    if !dirty.data_contains_key(k) {
                        keys_from_dirty.push((key.clone(), v));
                    }
                    merged.push((key, demote(v)));
                }
                Ordering::Equal => {
                    // Caller contract: `dirty` is the fresher side. The two
                    // offsets are not comparable, so this is not asserted:
                    // either side may be a disk tombstone (`INVALID`
                    // sentinel) or a relocated copy, which sits at a
                    // WAL-tail offset above genuine writes it predates (a
                    // copy promoted into L1 under a held checkpoint versus
                    // the newer overwrite that later reaches L0).
                    self_it.next();
                    let (dk, dv) = dirty_it.next().unwrap();
                    let key = dirty.flat.slice_to_bytes(dk);
                    if !dirty.data_contains_key(dk) {
                        keys_from_dirty.push((key.clone(), dv));
                    }
                    merged.push((key, demote(dv)));
                }
            }
        }

        // Drop overlay positions shadowed by a value just taken from dirty.flat:
        // every position for that key is below the winner, so the whole key goes.
        // A key `dirty.data` holds is not in this list: its overlay positions,
        // folded into `self.data` above, are newer than its `flat` entry.
        for (key, winner) in keys_from_dirty {
            if let Some(stale) = self.data.remove(&key) {
                for e in &stale {
                    // Caller contract: any same-key `self.data` position is older
                    // than the dirty.flat value shadowing it — dropping a newer
                    // one here would lose a write. Checkable only when both
                    // offsets live in the main WAL; flagged offsets (relocated
                    // copies, tombstone sentinels) carry no magnitude order
                    // against G0 — see the Equal-arm comment above.
                    debug_assert!(
                        P::tagged_position(winner).is_flagged()
                            || P::tagged_position(*e).is_flagged()
                            || !P::tagged_position(winner).precedes(P::tagged_position(*e)),
                        "fold_dirty_flat: dropping self.data position at {:?} newer than \
                         the dirty.flat value at {:?} that shadows it",
                        P::tagged_position(*e),
                        P::tagged_position(winner)
                    );
                }
            }
        }

        // Tally the rebuilt flat's dirty entries here (cheap — over the decoded
        // tuples) so the caller need not re-decode `self.flat`.
        let flat_dirty = merged
            .iter()
            .filter(|(_, v)| !P::tagged_is_clean(*v))
            .count();
        self.flat = build_flat_bytes::<P>(merged, self.key_size);
        flat_dirty
    }

    /// Remove the snapshot entries the flush made durable, keeping only
    /// post-snapshot writes. `last_processed` gates the `data` overlay (keep
    /// unprocessed in-flight writes); `flat` unmerges on position match alone,
    /// since every flat entry is covered by the post-flush fall-through read.
    ///
    /// Runs under the cell's row mutex at flush completion: one linear pass
    /// over the overlay plus, if a promote raced the flush, one `flat` rebuild.
    ///
    /// Identity here is **logical**: a flushed entry is matched to the live one
    /// by `tagged_update_position` equality, which for a position whose `==`
    /// ignores its address (an identity apart from the stored address) does not
    /// see a changed address. That is correct only because in-place re-points
    /// of positions a cell already holds (a relocation or compaction pass) are
    /// serialised with flushes: they take the cell's row lock through
    /// `LargeTable::lock_cell_waiting_for_flush`, so no re-point can land
    /// between a flush snapshot and this completion. A re-point applied while a
    /// flush is in flight would be unmerged as "already flushed" and lost.
    pub fn unmerge_flushed(&mut self, original: &Self, cut: P::Cut) {
        // Walk original.data; remove matching entries from self.data. Entries
        // that promote_flat_job moved into self.flat since the snapshot are
        // recorded for the flat-rebuild pass below.
        let mut pending_flat: HashMap<Bytes, IndexWalPosition<P>> = HashMap::new();
        for (k, orig_positions) in original.data.iter() {
            // Per-key offsets must ascend strictly (unique): the
            // `processed_prefix` partition boundary and the cursor walk below
            // both rely on it — a same-offset pair with differing lengths
            // would wedge the cursor and leave a stale flushed position in
            // the overlay. Producers enforce it (`checked_insert` asserts on
            // append; `merge_dirty`/`rebase_on_as_of` fold already-unique
            // lists into bases holding no data-side positions for the key);
            // pin it on both sides of the diff, under the same gate as
            // `checked_insert`'s ordering assert.
            #[cfg(any(debug_assertions, feature = "test_methods"))]
            assert!(
                Self::offsets_strictly_ascending(orig_positions),
                "original per-key positions must ascend strictly by offset"
            );
            // Entries at/above the frontier may have in-flight operations and
            // are not unmerged.
            let processed = Self::processed_prefix(orig_positions, cut);
            if processed.is_empty() {
                continue;
            }
            let Some(live) = self.data.get_mut(k) else {
                // The whole key left `data` (promoted into self.flat); the flat
                // rebuild below drops it by key + position match.
                pending_flat.insert(k.clone(), *processed.last().unwrap());
                continue;
            };
            #[cfg(any(debug_assertions, feature = "test_methods"))]
            assert!(
                Self::offsets_strictly_ascending(live),
                "live per-key positions must ascend strictly by offset"
            );
            // Single-pass diff, both sides ascending by offset: drop from
            // `live` every position matching a flushed original on
            // update_position (kind may differ, but offset+len must match —
            // into_wal_position would collapse all Removed entries to INVALID
            // and wrongly identify distinct tombstones). Originals with no
            // live match were promoted into flat, or dropped as superseded by
            // a later write (`drop_superseded`). Route the newest of them to
            // the flat rebuild (flat holds one entry per key), which removes a
            // flat row only if it is that very position: flushed, and so
            // served from the new blob, in both cases.
            let mut last_unmatched: Option<IndexWalPosition<P>> = None;
            let mut oi = 0;
            live.retain(|sv| {
                while oi < processed.len()
                    && P::tagged_position(processed[oi]).precedes(P::tagged_position(*sv))
                {
                    last_unmatched = Some(processed[oi]);
                    oi += 1;
                }
                if oi < processed.len()
                    && P::tagged_update_position(processed[oi]) == P::tagged_update_position(*sv)
                {
                    oi += 1;
                    false
                } else {
                    true
                }
            });
            if oi < processed.len() {
                last_unmatched = Some(*processed.last().unwrap());
            }
            if let Some(v) = last_unmatched {
                pending_flat.insert(k.clone(), v);
            }
            if live.is_empty() {
                self.data.remove(k);
            }
        }
        // Rebuild self.flat, dropping entries matched by either:
        //   - original.flat (flat→flat: original was promoted before snapshot)
        //   - original.data entries in `pending_flat` (data→flat: promote_flat_job raced us)
        if !original.flat.is_empty() || !pending_flat.is_empty() {
            let orig_flat_bytes = original.flat.clone();
            let self_flat_bytes = std::mem::take(&mut self.flat);
            // Peekable iterator over original flat avoids a full Vec allocation.
            let mut orig_it = FlatIter::<P>::new(&orig_flat_bytes, original.key_size).peekable();
            let mut kept: Vec<(Bytes, IndexWalPosition<P>)> = Vec::new();
            for (sk, s_iwp) in FlatIter::<P>::new(&self_flat_bytes, self.key_size) {
                // Advance orig_it past entries with keys smaller than sk.
                while orig_it.peek().map(|(ok, _)| *ok < sk).unwrap_or(false) {
                    orig_it.next();
                }
                // Drop self.flat entries that position-match original.flat: they
                // were flushed, and the post-flush read falls through to disk. No
                // frontier gate (flat never holds unflushed writes), so a disk
                // tombstone (offset u64::MAX) is fine here. into_update_position
                // so two distinct Removed entries don't compare equal.
                let remove_by_flat = if orig_it.peek().map(|(ok, _)| *ok == sk).unwrap_or(false) {
                    let (_, o_iwp) = orig_it.next().unwrap();
                    P::tagged_update_position(s_iwp) == P::tagged_update_position(o_iwp)
                } else {
                    false
                };
                let remove_by_data = !remove_by_flat
                    && pending_flat
                        .get(sk)
                        .map(|o_iwp| {
                            P::tagged_update_position(s_iwp) == P::tagged_update_position(*o_iwp)
                        })
                        .unwrap_or(false);
                if !remove_by_flat && !remove_by_data {
                    // Zero-copy: sk is a subslice of self_flat_bytes.
                    kept.push((self_flat_bytes.slice_to_bytes(sk), s_iwp));
                }
            }
            self.flat = build_flat_bytes::<P>(kept, self.key_size);
        }
        let (kb, dc) = self.recount_stats();
        self.key_bytes = kb;
        self.dirty_count = dc;
    }

    /// Count the number of dirty (Modified or Removed) entries. O(1) — uses cached count.
    pub fn dirty_count(&self) -> usize {
        self.dirty_count
    }

    /// Retain in `data` only the keys whose *latest* IWP satisfies `f`. The
    /// decision is per-unique-key — when a key fails the predicate, every
    /// tuple for it is dropped, so a stale older tuple cannot survive to
    /// shadow the now-removed latest. This matches the BTreeMap-era contract
    /// where each key had a single entry. `key_bytes` and `dirty_count` are
    /// recomputed after.
    fn retain<F>(&mut self, f: F)
    where
        F: FnMut(&Bytes, &IndexWalPosition<P>) -> bool,
    {
        self.drop_data_keys(f);
        let (kb, dc) = self.recount_stats();
        self.key_bytes = kb;
        self.dirty_count = dc;
    }

    /// Drop from `data` every tuple of any key whose *latest* IWP fails `f`.
    /// The decision is per-unique-key, matching [`Self::retain`], but this
    /// helper does **not** refresh `key_bytes`/`dirty_count` — callers that
    /// already know the resulting flat dirty count can recount just the data
    /// side (see `promote_to_flat_inner`).
    fn drop_data_keys<F>(&mut self, mut f: F)
    where
        F: FnMut(&Bytes, &IndexWalPosition<P>) -> bool,
    {
        // Keep a key (and thus all its positions) iff its latest IWP passes `f`.
        self.data
            .retain(|k, positions| f(k, positions.last().expect("data positions are never empty")));
    }

    /// Rebuild the flat buffer by walking existing entries through `keep`. The
    /// closure returns `None` to drop the entry or `Some(new_iwp)` to keep it
    /// (optionally with a rewritten position — e.g. Modified→Clean).
    ///
    /// `dirty_count` is **not** adjusted here — callers are expected to either
    /// set it (`clean_self`: goes to 0) or recompute via `recount_stats`
    /// (`retain_above_position`, `compact_with`) since the accurate delta
    /// depends on caller context.
    fn retain_flat<F>(&mut self, mut keep: F)
    where
        F: FnMut(&[u8], IndexWalPosition<P>) -> Option<IndexWalPosition<P>>,
    {
        if self.flat.is_empty() {
            return;
        }
        let old_flat = std::mem::take(&mut self.flat);
        let kept: Vec<(Bytes, IndexWalPosition<P>)> = FlatIter::<P>::new(&old_flat, self.key_size)
            .filter_map(|(k, iwp)| {
                keep(k, iwp).map(|new_iwp| (old_flat.slice_to_bytes(k), new_iwp))
            })
            .collect();
        self.flat = build_flat_bytes::<P>(kept, self.key_size);
    }

    /// True when this table holds an entry for `k`, in the overlay or in
    /// flat, tombstones included.
    pub fn contains_key(&self, k: &[u8]) -> bool {
        self.data_contains_key(k) || self.flat_binary_search(k).is_some()
    }

    pub fn get(&self, k: &[u8]) -> Option<P> {
        // `data` (write buffer) takes priority over `flat` — its latest entry
        // for `k` shadows any flat entry for the same key.
        if let Some(p) = self.data_get_latest(k) {
            return Some(P::tagged_into_position(p));
        }
        // Fall through to the flat array.
        self.flat_binary_search(k).map(P::tagged_into_position)
    }

    /// Checkpoint read: like [`Self::get`], but only considers index positions
    /// whose WAL offset is processed relative to `last_processed` (offset <
    /// `last_processed`). Positions at or above it — writes that landed after
    /// the checkpoint frontier was captured — are ignored, so the returned
    /// position is the latest value for `k` as of `last_processed`.
    ///
    /// The data overlay is searched for the latest *processed* position; if the
    /// key only has unprocessed positions there (a write that postdates the
    /// checkpoint), we fall through to `flat`. Falling through is correct
    /// because `data` shadows `flat` for the same key: a `flat` entry is
    /// either an older processed write (`promote_to_flat` only moves
    /// processed positions down) or disk-derived — a tombstone, or a
    /// relocated copy that may sit at a higher WAL-tail offset yet holds the
    /// as-of-frontier value. So a processed data entry, when present, is the
    /// freshest as-of-frontier value and wins.
    ///
    /// `flat` is always safe to consult in full: by the unprocessed-write
    /// retention invariant (see the `crate::checkpoint` module docs) no user
    /// value newer than the frontier ever reaches flat. (Relocated copies in
    /// flat can sit at offsets `>= last_processed`, but they hold the
    /// as-of-frontier value, so reading them unfiltered is still correct.)
    pub fn get_at(&self, k: &[u8], cut: P::Cut) -> Option<P> {
        if let Some(p) = self.data_get_latest_processed(k, cut) {
            return Some(P::tagged_into_position(p));
        }
        self.flat_binary_search(k).map(P::tagged_into_position)
    }

    /// Similar to `get`, but returns the position of the update operation for both
    /// inserts and deletes.
    pub fn get_update_position(&self, k: &Bytes) -> Option<P> {
        if let Some(p) = self.data_get_latest(k) {
            return Some(P::tagged_update_position(p));
        }
        self.flat_binary_search(k).map(P::tagged_update_position)
    }

    /// If prev is None returns first entry.
    ///
    /// If prev is not None, returns entry after specified prev.
    ///
    /// Returns tuple of a key, value.
    ///
    /// This works even if prev is set to Some(k), but the value at k does not exist (for ex. was deleted).
    pub fn next_entry(&self, prev: Option<Bytes>, reverse: bool) -> Option<(Bytes, P)> {
        self.next_entry_directional(prev.as_deref(), Direction::from_bool(reverse))
    }

    /// Walk to the next entry in the given direction. `data` and `flat` are
    /// both sorted ascending, so Forward picks the smaller key and Backward
    /// the larger; `data` wins on ties in either direction (freshest data).
    ///
    /// Removed tombstones in `data` are surfaced (as INVALID positions) so
    /// callers can shadow a matching on-disk entry. A flat entry shadowed by a
    /// same-key `data` tombstone needs no separate pre-filter: at the step
    /// where that flat key becomes `flat_cand` the key also exists in `data`
    /// on the correct side of `prev`, so `data_cand` is `<=` it (Forward) /
    /// `>=` it (Backward) and wins the tie below. `data_next_*` surfaces a
    /// key's latest position — the very position `data_get_latest` would
    /// return — so the tie-break alone suppresses the flat entry and surfaces
    /// the tombstone, one shadowed key per scan step.
    fn next_entry_directional(
        &self,
        prev: Option<&[u8]>,
        direction: Direction,
    ) -> Option<(Bytes, P)> {
        let data_cand: Option<(&Bytes, &IndexWalPosition<P>)> = match direction {
            Direction::Forward => self.data_next_forward(prev),
            Direction::Backward => self.data_next_reverse(prev),
        };

        let flat_cand = match direction {
            Direction::Forward => self.flat_next_forward(prev),
            Direction::Backward => self.flat_next_reverse(prev),
        };

        match (data_cand, flat_cand) {
            (None, None) => None,
            (Some((bk, bv)), None) => Some((bk.clone(), P::tagged_into_position(*bv))),
            (None, Some((fk, fv))) => Some((fk, fv)),
            (Some((bk, bv)), Some((fk, fv))) => {
                let cmp = bk.as_ref().cmp(fk.as_ref());
                // Forward: smaller wins; Backward: larger wins. `data` wins ties.
                let data_wins = match direction {
                    Direction::Forward => cmp != Ordering::Greater,
                    Direction::Backward => cmp != Ordering::Less,
                };
                if data_wins {
                    Some((bk.clone(), P::tagged_into_position(*bv)))
                } else {
                    Some((fk, fv))
                }
            }
        }
    }

    /// Checkpoint variant of [`Self::next_entry`]: walks the index as of the
    /// `last_processed` frontier. Per key, the data overlay contributes its
    /// latest *processed* position (offset < `last_processed`); keys whose
    /// positions all postdate the frontier are skipped, leaving any flat entry
    /// for those keys visible. Flat is consulted unfiltered — every flat entry
    /// is below the latched frontier by the `promote_to_flat` invariant (see
    /// [`Self::get_at`]).
    pub fn next_entry_at(
        &self,
        prev: Option<Bytes>,
        reverse: bool,
        cut: P::Cut,
    ) -> Option<(Bytes, P)> {
        self.next_entry_directional_at(prev.as_deref(), Direction::from_bool(reverse), cut)
    }

    /// As-of-`last_processed` counterpart of [`Self::next_entry_directional`].
    /// Structurally identical, except the data side uses latest-*processed*
    /// positions: candidates come from `data_next_{forward,reverse}_at`.
    ///
    /// A flat entry shadowed by a same-key *processed* tombstone needs no
    /// pre-filter for the same reason as the non-`at` walk: a key whose latest
    /// processed position is a tombstone still has a processed position, so
    /// `data_next_*_at` surfaces it as `data_cand` and the tie-break suppresses
    /// the flat entry. A key whose positions are *all* post-frontier is skipped
    /// by `data_next_*_at` and contributes nothing, leaving any flat entry for
    /// that key visible — which is exactly the desired as-of view.
    fn next_entry_directional_at(
        &self,
        prev: Option<&[u8]>,
        direction: Direction,
        cut: P::Cut,
    ) -> Option<(Bytes, P)> {
        let data_cand: Option<(Bytes, IndexWalPosition<P>)> = match direction {
            Direction::Forward => self.data_next_forward_at(prev, cut),
            Direction::Backward => self.data_next_reverse_at(prev, cut),
        };

        let flat_cand = match direction {
            Direction::Forward => self.flat_next_forward(prev),
            Direction::Backward => self.flat_next_reverse(prev),
        };

        match (data_cand, flat_cand) {
            (None, None) => None,
            (Some((bk, bv)), None) => Some((bk, P::tagged_into_position(bv))),
            (None, Some((fk, fv))) => Some((fk, fv)),
            (Some((bk, bv)), Some((fk, fv))) => {
                let cmp = bk.as_ref().cmp(fk.as_ref());
                // Forward: smaller wins; Backward: larger wins. `data` wins ties.
                let data_wins = match direction {
                    Direction::Forward => cmp != Ordering::Greater,
                    Direction::Backward => cmp != Ordering::Less,
                };
                if data_wins {
                    Some((bk, P::tagged_into_position(bv)))
                } else {
                    Some((fk, fv))
                }
            }
        }
    }

    pub fn len(&self) -> usize {
        // Note: may overcount when a key is present in both flat and data. With
        // the `promote_to_flat` invariant this happens whenever a still-unprocessed
        // write shadows an existing flat entry for the same key — the
        // overlap persists until the data-side entry becomes processed and a
        // later promote folds it into flat (or until the entry is removed).
        self.flat_len() + self.data_unique_key_count()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty() && self.flat.is_empty()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn data_btree_is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (Bytes, P)> + '_ {
        self.iter_inner(false)
    }

    /// Same as `iter()` but yields tombstones as `(key, P::INVALID)`
    /// instead of skipping them. Used by serializers that want to persist
    /// tombstones on disk (two-level LSM L0 over L1).
    pub fn iter_with_tombstones(&self) -> impl Iterator<Item = (Bytes, P)> + '_ {
        self.iter_inner(true)
    }

    /// Consumes a flat-only table — a blob as deserialized from disk — and
    /// yields its entries in key order as zero-copy slices of the owned
    /// flat. A tombstone is persisted with `WalPosition::INVALID` as its
    /// position and decodes back as a `Removed` entry; like [`Self::iter`],
    /// this skips those, so a caller sees only keys with a readable record.
    /// [`Self::iter_with_tombstones`] is the borrowing variant that yields
    /// them as `(key, WalPosition::INVALID)` instead, for callers that must
    /// keep a tombstone shadowing a deeper level.
    pub(crate) fn into_entries(self) -> impl Iterator<Item = (Bytes, P)> {
        assert!(
            self.data.is_empty(),
            "into_entries: the table must be flat-only"
        );
        let IndexTable { flat, key_size, .. } = self;
        let count = flat_count::<P>(&flat, key_size);
        (0..count).filter_map(move |index| {
            let (key, iwp) = flat_entry_at::<P>(&flat, key_size, index);
            let pos = P::tagged_into_position(iwp);
            pos.is_valid().then(|| (flat.slice_to_bytes(key), pos))
        })
    }

    /// Merge `flat` and `data` into the table's logical view: one entry per
    /// unique key, with the `data` overlay shadowing `flat` on ties (matching
    /// [`Self::get`] priority). Keys are yielded in ascending order. Tombstones
    /// are included as-is — callers apply their own kind filter.
    ///
    /// Both inputs are strictly ascending and individually unique (`flat` by
    /// construction, `data` via latest-per-key), so this is an O(N+M) merge.
    /// Flat keys are zero-copy subslices of `self.flat` (`slice_to_bytes`); data
    /// keys are `Bytes` clones (owner refcount bump). No per-entry heap copy of
    /// the key bytes is made, and the equal-key case folds the shadowing in
    /// directly rather than via a separate `data_contains_key` membership probe.
    fn iter_combined(&self) -> impl Iterator<Item = (Bytes, IndexWalPosition<P>)> + '_ {
        let flat = &self.flat;
        let mut flat_it = FlatIter::<P>::new(flat, self.key_size).peekable();
        let mut data_it = self.data_iter_latest().peekable();
        std::iter::from_fn(move || {
            // Resolve to an owned `Ordering` first so the peek borrows end
            // before we advance either iterator below.
            let cmp = match (flat_it.peek(), data_it.peek()) {
                (None, None) => return None,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some((fk, _)), Some((bk, _))) => {
                    let bk_slice: &[u8] = bk.as_ref();
                    fk.cmp(&bk_slice)
                }
            };
            match cmp {
                Ordering::Less => {
                    let (k, iwp) = flat_it.next().unwrap();
                    Some((flat.slice_to_bytes(k), iwp))
                }
                Ordering::Greater => {
                    let (k, v) = data_it.next().unwrap();
                    Some((k.clone(), *v))
                }
                // Same key: data overlay wins; drop the shadowed flat entry.
                Ordering::Equal => {
                    flat_it.next();
                    let (k, v) = data_it.next().unwrap();
                    Some((k.clone(), *v))
                }
            }
        })
    }

    fn iter_inner(&self, include_tombstones: bool) -> impl Iterator<Item = (Bytes, P)> + '_ {
        self.iter_combined().filter_map(move |(k, iwp)| {
            let pos = P::tagged_into_position(iwp);
            (include_tombstones || pos.is_valid()).then_some((k, pos))
        })
    }

    pub fn keys(&self) -> impl Iterator<Item = Bytes> + '_ {
        self.iter_combined()
            .filter(|(_, iwp)| !P::tagged_is_removed(*iwp))
            .map(|(k, _)| k)
    }

    /// Writes key-value pairs from IndexTable to a BytesMut buffer.
    ///
    /// Removed entries are persisted with `WalPosition::INVALID` as the
    /// on-disk payload; `deserialize_index_entries` decodes them back into
    /// `Removed`. Callers that want to strip tombstones (e.g. writing the
    /// deepest LSM level) should call `clean_self()` on the table first.
    pub fn serialize_index_entries(&self, ks: &KeySpaceDesc, out: &mut BytesMut) {
        self.serialize_index_entries_with_visitor(ks, out, &mut ());
    }

    /// Same as serialize_index_entries, but a visitor can be passed.
    /// This visitor is called every time key-value pair is serialized.
    pub fn serialize_index_entries_with_visitor(
        &self,
        ks: &KeySpaceDesc,
        out: &mut BytesMut,
        visitor: &mut impl IndexSerializationVisitor,
    ) {
        if self.flat.is_empty() {
            // Fast path: only data entries (one per unique key, latest position).
            for (key, value) in self.data_iter_latest() {
                // A tombstone, also one stored at the sentinel offset, is
                // written as `INVALID`.
                let pos = P::tagged_into_position(*value);
                self.write_key_val(ks, out, visitor, key, pos);
            }
            return;
        }

        // Merge-sort flat and data entries; data overrides flat for the same key.
        let flat = &self.flat[..];

        // Keep a single stateful FlatIter alive for O(N) sequential traversal.
        let mut flat_iter = FlatIter::<P>::new(flat, self.key_size);
        let mut cur_flat: Option<(Vec<u8>, IndexWalPosition<P>)> =
            flat_iter.next().map(|(k, iwp)| (k.to_vec(), iwp));
        let mut data_it = self.data_iter_latest();
        let mut cur_data: Option<(&Bytes, &IndexWalPosition<P>)> = data_it.next();

        loop {
            let cmp = match (&cur_flat, cur_data) {
                (None, None) => break,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some((fk, _)), Some((bk, _))) => fk.as_slice().cmp(bk.as_ref()),
            };

            let (key, iwp, advance_flat, advance_data) = match cmp {
                Ordering::Less => {
                    let (fk, fiwp) = cur_flat.take().unwrap();
                    (fk, fiwp, true, false)
                }
                Ordering::Equal => {
                    // Same key: data overrides flat; advance both.
                    cur_flat = flat_iter.next().map(|(k, iwp)| (k.to_vec(), iwp));
                    let (bk, bv) = cur_data.take().unwrap();
                    (bk.to_vec(), *bv, false, true)
                }
                Ordering::Greater => {
                    let (bk, bv) = cur_data.take().unwrap();
                    (bk.to_vec(), *bv, false, true)
                }
            };

            let pos = P::tagged_into_position(iwp);
            self.write_key_val(ks, out, visitor, &key, pos);

            if advance_flat {
                cur_flat = flat_iter.next().map(|(k, iwp)| (k.to_vec(), iwp));
            }
            if advance_data {
                cur_data = data_it.next();
            }
        }
    }

    fn write_key_val(
        &self,
        ks: &KeySpaceDesc,
        out: &mut BytesMut,
        visitor: &mut impl IndexSerializationVisitor,
        key: &[u8],
        pos: P,
    ) {
        visitor.add_key(key, out.len());
        if let Some(expected_size) = ks.index_key_size() {
            if key.len() != expected_size {
                panic!(
                    "Index in ks {} contains key length {} (configured {})",
                    ks.name(),
                    key.len(),
                    expected_size
                );
            }
        } else {
            if key.len() > MAX_U16_VARINT as usize {
                panic!(
                    "Trying to insert {key:?} into ks {}, key length is {}, maximum allowed {}",
                    ks.name(),
                    key.len(),
                    MAX_U16_VARINT
                );
            }
            serialize_u16_varint(key.len() as u16, out);
        }
        out.put_slice(key);
        pos.write_blob(out);
    }

    // -------------------------------------------------------------------------
    // pub(super) helpers shared with lookup_header.rs
    //
    // The on-disk variable-length key section format written by
    // LookupHeaderIndex is identical to the in-memory flat buffer format used
    // by IndexTable.  These thin wrappers expose the flat-buffer primitives
    // (which return/accept IndexWalPosition<P>) as a WalPosition-based API that
    // lookup_header.rs can use without touching IndexWalPosition<P> internals.
    // -------------------------------------------------------------------------

    /// Returns the number of entries in a variable-length flat section.
    pub(super) fn flat_varlen_count(buffer: &[u8]) -> usize {
        flat_count::<P>(buffer, None)
    }

    /// Returns the key slice and position for the entry at `idx`. O(1) via the offset table.
    /// A tombstone is returned as `P::INVALID`.
    pub(super) fn flat_varlen_entry_at(buffer: &[u8], idx: usize) -> (&[u8], P) {
        let (key, iwp) = flat_entry_at::<P>(buffer, None, idx);
        (key, P::tagged_into_position(iwp))
    }

    /// Lower bound: smallest index `i` where `buffer[i].key >= key`.
    pub(super) fn flat_varlen_lower_bound(buffer: &[u8], key: &[u8]) -> usize {
        flat_lower_bound::<P>(buffer, None, key)
    }

    /// Binary-search a variable-length flat section for `key`.
    /// Returns the position if found, None otherwise. A tombstone is
    /// found and returned as `P::INVALID`, so it shadows the key in deeper
    /// levels.
    pub(super) fn flat_varlen_lookup(buffer: &[u8], key: &[u8]) -> Option<P> {
        let idx = flat_lower_bound::<P>(buffer, None, key);
        if idx >= flat_count::<P>(buffer, None) {
            return None;
        }
        let (found_key, iwp) = flat_entry_at::<P>(buffer, None, idx);
        (found_key == key).then(|| P::tagged_into_position(iwp))
    }

    /// Append `(key, position)` pairs as a variable-length flat section into `out`.
    /// `P::INVALID` entries are written as tombstones (when the caller
    /// wants to preserve them); otherwise all entries are stored as clean.
    /// Writes directly into the caller's buffer, avoiding a separate allocation.
    pub(super) fn append_flat_varlen_section(entries: Vec<(Bytes, P)>, out: &mut BytesMut) {
        let iwp_entries: Vec<(Bytes, IndexWalPosition<P>)> = entries
            .into_iter()
            .map(|(k, pos)| (k, P::from_disk_position(pos)))
            .collect();
        append_flat_varlen::<P>(&iwp_entries, out);
    }

    /// Constructs a flat-backed IndexTable by wrapping a pre-built varlen flat
    /// buffer. The caller is responsible for the bytes being well-formed
    /// (`[count: u32][offsets: u32 * count][entries]` — see
    /// `build_flat_bytes`/`append_flat_varlen`) and for the entries being
    /// sorted by key. `data` is empty, `dirty_count` is 0.
    #[doc(hidden)] // Used by lookup_header.rs for varlen index deserialization
    pub(crate) fn from_varlen_flat_bytes(flat: Bytes) -> Self {
        IndexTable {
            data: BTreeMap::new(),
            key_bytes: 0,
            flat,
            key_size: None,
            dirty_count: 0,
        }
    }

    /// Build a flat-backed IndexTable from a vector of entries that the caller
    /// has already sorted by key. Used by the replay accumulator path to skip
    /// the BTreeMap on the hot insert path — replay batches per-cell writes
    /// into a HashMap, then converts them in bulk via a single sort + flat
    /// build. `data` is empty; `key_size` is `None` (varlen flat), matching
    /// what `promote_to_flat` produces from a default IndexTable.
    pub(crate) fn from_sorted_entries(entries: Vec<(Bytes, IndexWalPosition<P>)>) -> Self {
        let dirty_count = entries
            .iter()
            .filter(|(_, iwp)| !P::tagged_is_clean(*iwp))
            .count();
        let flat = build_flat_bytes::<P>(entries, None);
        IndexTable {
            data: BTreeMap::new(),
            key_bytes: 0,
            flat,
            key_size: None,
            dirty_count,
        }
    }

    /// Deserializes IndexTable from bytes.
    ///
    /// Loaded entries populate `flat` (not the BTreeMap `data`): on-disk blobs
    /// are already sorted and immutable, so the compact flat representation
    /// with its offset table fits the read-only nature of the deserialized
    /// table and avoids a per-entry BTreeMap allocation.
    ///
    /// Entries whose on-disk position is `WalPosition::INVALID` are decoded as
    /// Removed tombstones (see `serialize_index_entries`). The two-level LSM
    /// needs on-disk tombstones in L0 to shadow keys still present in L1.
    ///
    /// Fast path: for fixed-size keys with no tombstones, the on-disk format
    /// is byte-identical to the flat buffer format (clean entries have
    /// `kind=0`, so `encoded_len = len`). We validate sortedness and absence
    /// of tombstones in a single pass and, on success, hand the input buffer
    /// straight to `flat`.
    pub fn deserialize_index_entries(ks: &KeySpaceDesc, bytes: Bytes) -> Self {
        if let Some(key_size) = ks.index_key_size() {
            return Self::deserialize_fixed_size(key_size, bytes);
        }
        Self::deserialize_varlen(bytes)
    }

    fn deserialize_fixed_size(key_size: usize, bytes: Bytes) -> Self {
        let elem_size = key_size + P::LENGTH;
        assert_eq!(
            bytes.len() % elem_size,
            0,
            "fixed-size index blob length {} is not a multiple of element size {}",
            bytes.len(),
            elem_size,
        );

        // Single pass: validate sortedness + detect on-disk tombstones.
        // An on-disk tombstone is the `P::INVALID` sentinel; its flat encoding
        // differs from the on-disk one (native: `encoded_len = u32::MAX` on
        // disk vs `0x8000_0000` in flat), so we fall back to the
        // decode-and-rebuild path when one is present.
        let mut has_tombstone = false;
        let mut prev_key: Option<&[u8]> = None;
        for chunk in bytes.chunks_exact(elem_size) {
            let key = &chunk[..key_size];
            if let Some(prev) = prev_key {
                match prev.cmp(key) {
                    Ordering::Less => {}
                    Ordering::Equal => panic!("Duplicate keys detected in index"),
                    Ordering::Greater => {
                        panic!("Out-of-order keys detected in index (flat requires sorted input)")
                    }
                }
            }
            prev_key = Some(key);
            if P::fixed_size_row_is_tombstone(&chunk[key_size..]) {
                has_tombstone = true;
            }
        }

        if !has_tombstone {
            #[cfg(test)]
            ZERO_COPY_LOADS.with(|loads| loads.set(loads.get() + 1));
            return IndexTable {
                data: BTreeMap::new(),
                key_bytes: 0,
                flat: bytes,
                key_size: Some(key_size),
                dirty_count: 0,
            };
        }

        // Slow path: blob contains tombstones whose on-disk encoding differs
        // from the flat encoding. Decode per-entry and rebuild via
        // build_flat_bytes.
        let mut sb = SliceBuf::new(bytes);
        let mut entries: Vec<(Bytes, IndexWalPosition<P>)> =
            Vec::with_capacity(sb.remaining() / elem_size);
        while sb.has_remaining() {
            let key = sb.slice_n(key_size);
            let value = P::read_blob(&mut sb);
            entries.push((key, P::from_disk_position(value)));
        }
        let flat = build_flat_bytes::<P>(entries, Some(key_size));
        IndexTable {
            data: BTreeMap::new(),
            key_bytes: 0,
            flat,
            key_size: Some(key_size),
            dirty_count: 0,
        }
    }

    fn deserialize_varlen(bytes: Bytes) -> Self {
        let mut bytes = SliceBuf::new(bytes);
        let mut entries: Vec<(Bytes, IndexWalPosition<P>)> = Vec::new();
        while bytes.has_remaining() {
            let key_len = deserialize_u16_varint(&mut bytes);
            let key = bytes.slice_n(key_len as usize);
            let value = P::read_blob(&mut bytes);
            let iwp = P::from_disk_position(value);
            if let Some((prev_key, _)) = entries.last() {
                match prev_key.as_ref().cmp(key.as_ref()) {
                    Ordering::Less => {}
                    Ordering::Equal => panic!("Duplicate keys detected in index"),
                    Ordering::Greater => {
                        panic!("Out-of-order keys detected in index (flat requires sorted input)")
                    }
                }
            }
            entries.push((key, iwp));
        }
        let flat = build_flat_bytes::<P>(entries, None);
        IndexTable {
            data: BTreeMap::new(),
            key_bytes: 0,
            flat,
            key_size: None,
            dirty_count: 0,
        }
    }

    /// Marks all elements in this index as clean and removes tombstones.
    /// Rebuilds flat with Modified→Clean and Removed entries dropped.
    /// After this call both flat and BTreeMap contain only Clean entries.
    ///
    /// # LSM tombstone invariant — read before changing call sites
    ///
    /// On-disk index blobs may contain tombstones (`WalPosition::INVALID`
    /// entries). A tombstone exists solely to shadow a key in a **deeper**
    /// LSM level. Therefore:
    ///
    /// - The **deepest** level below a cell has nothing to shadow —
    ///   tombstones there are dead weight and MUST be stripped by calling
    ///   this function before the blob is written.
    /// - **Shallower** levels MUST preserve tombstones; stripping them would
    ///   resurrect the deeper key the tombstone was shadowing.
    ///
    /// Call sites that honor this rule (keep in sync if you add another):
    /// - `flusher.rs` promote branch: new L1 is deepest → `clean_self`.
    /// - `flusher.rs` non-promote branch: `clean_self` **only if**
    ///   `existing_l1.is_none()`.
    /// - `large_table.rs::clear_after_flush`: strips in-memory tombstones
    ///   only when no L1 sits below.
    ///
    /// The read path (`IndexTable::get` returning `Some(INVALID)` →
    /// `LargeTable::get` shadowing via `found.valid()`) relies on this
    /// invariant: a surviving tombstone in a shallower level is what makes
    /// a deletion observable across a flush boundary.
    pub fn clean_self(&mut self) {
        // A Removed tombstone (the latest entry for a key) shadows any flat
        // entry for the same key; both sides must be dropped together,
        // otherwise the shadowed flat entry survives as a stale record.
        //
        // Walk `data` latest-per-key:
        //   - Latest Clean: keep as Clean.
        //   - Latest Modified: rewrite to Clean.
        //   - Latest Removed: drop the key entirely (tombstoned).
        // Older positions for any key (set duplicates) are also discarded — the
        // logical "view" only ever exposed the latest, and clean_self is the
        // resting point where we settle to one entry per key.
        let mut tombstoned: HashSet<Bytes> = HashSet::new();
        let mut new_data: DataOverlay<P> = BTreeMap::new();
        for (k, v) in data_latest_per_key::<P>(&self.data) {
            match P::kind(*v) {
                IndexEntryKind::Clean => {
                    new_data.insert(k.clone(), smallvec![*v]);
                }
                IndexEntryKind::Modified => {
                    new_data.insert(k.clone(), smallvec![P::tagged_as_clean_modified(*v)]);
                }
                IndexEntryKind::Removed => {
                    tombstoned.insert(k.clone());
                }
            }
        }
        self.data = new_data;

        // Rebuild flat: convert Modified→Clean, drop Removed (in flat or shadowed by data).
        self.retain_flat(|k, mut iwp| {
            if P::tagged_is_removed(iwp) || tombstoned.contains(k) {
                None
            } else {
                iwp = P::with_kind(iwp, IndexEntryKind::Clean);
                Some(iwp)
            }
        });

        // All remaining entries are Clean after this call.
        let (kb, dc) = self.recount_stats();
        self.key_bytes = kb;
        self.dirty_count = dc;
        debug_assert_eq!(self.dirty_count, 0);
    }

    /// Retain only unprocessed positions (a position at or above `cut`),
    /// per position: a key keeps the suffix of its list from its first
    /// unprocessed position on, and a key with none is dropped. The mirror of
    /// [`Self::retain_processed`].
    ///
    /// By the `flat` field invariant (no in-flight entries, see its doc),
    /// `flat` is cleared unconditionally. The BTreeMap still holds entries on
    /// both sides of the boundary and is filtered.
    ///
    /// Runs at flush completion (`clear_after_flush`) and at the
    /// ForceRelocate completion that demotes a DirtyLoaded cell
    /// (`update_relocated_position`), once the blob just written holds each
    /// key's as-of-frontier position or has dropped it on purpose (relocation
    /// cutoff, WAL floor, compactor, deepest-level tombstone strip). A
    /// processed position must not stay behind a newer, unprocessed one for
    /// the same key: a relocation flush re-points the processed position to a
    /// copy and the run's GC reclaims its frame, so a checkpoint read that
    /// still finds it in the overlay reads a reclaimed frame instead of
    /// falling through to the copy in the blob.
    pub fn retain_unprocessed(&mut self, cut: P::Cut) {
        self.flat = Bytes::default();
        self.data.retain(|_, positions| {
            positions.retain(|v| !P::tagged_position(*v).below(cut));
            !positions.is_empty()
        });
        // Flat is empty, so the data side is the whole count.
        let (kb, dc) = self.recount_data_stats();
        self.key_bytes = kb;
        self.dirty_count = dc;
    }

    /// Returns true if this index table has any unprocessed entries.
    ///
    /// Only the data set (write buffer) needs to be checked: by the `flat`
    /// field invariant (no in-flight entries, see its doc), flat contributes
    /// no unprocessed entries against any caller-supplied cut.
    pub fn has_unprocessed(&self, cut: P::Cut) -> bool {
        self.data
            .values()
            .flatten()
            .any(|v| !P::tagged_position(*v).below(cut))
    }

    /// Retain only entries at or above the cut. Applied to both flat and data.
    /// `retain_flat` runs first so `retain`'s internal recount sees the final flat.
    ///
    /// `cut` is a main-WAL (G0) offset for native positions, always below the
    /// generation flag bit, so `at_or_above_cut` retains every flagged entry
    /// (relocated side-WAL copies, tombstone sentinels) by construction. That
    /// is the intended semantics: flagged entries are durable outside the main
    /// WAL and no G0 cutoff can obsolete them — the comparison doubles as the
    /// generation check.
    ///
    /// With `keep_tombstones`, nothing below the floor is dropped: a tombstone
    /// is kept whatever its offset, and a value below the floor turns into a
    /// tombstone at its offset. Either can shadow an older flagged value of
    /// the same key, in this table or in a deeper level, that the floor does
    /// not reach: a tombstone carries the G0 offset of its Remove frame, and a
    /// value whose frame is gone must not let the older one show. A key space
    /// with promoted records needs that; elsewhere every value an entry below
    /// the floor shadows is below the floor too.
    ///
    /// Returns whether any entry was dropped or turned into a tombstone.
    pub fn retain_above_position(&mut self, cut: P::Cut, keep_tombstones: bool) -> bool {
        self.retain_positions(|position| position.at_or_above_cut(cut), keep_tombstones)
    }

    /// [`Self::retain_above_position`] for any floor: `kept` says whether the
    /// record at a position is still there.
    pub(crate) fn retain_positions(
        &mut self,
        kept: impl Fn(P) -> bool,
        keep_tombstones: bool,
    ) -> bool {
        let keep = |iwp: &IndexWalPosition<P>| {
            kept(P::tagged_position(*iwp)) || (keep_tombstones && P::tagged_is_removed(*iwp))
        };
        let mut changed = false;
        self.retain_flat(|_, iwp| {
            if keep(&iwp) {
                return Some(iwp);
            }
            changed = true;
            keep_tombstones.then(|| P::tagged_into_removed(iwp))
        });
        self.data.retain(|_, positions| {
            let latest = *positions.last().expect("data positions are never empty");
            if keep(&latest) {
                return true;
            }
            changed = true;
            if keep_tombstones {
                *positions = smallvec![P::tagged_into_removed(latest)];
            }
            keep_tombstones
        });
        let (kb, dc) = self.recount_stats();
        self.key_bytes = kb;
        self.dirty_count = dc;
        changed
    }

    /// Compact index by retaining keys identified by the compactor.
    /// The compactor receives a double-ended iterator over all keys and returns keys to retain.
    ///
    /// # Tombstone preservation
    ///
    /// `Removed` entries (tombstones) are never shown to the user's compactor
    /// closure and are always retained in the output. A compacted index is
    /// sometimes the deepest level (over_threshold promote → new L1, deepest),
    /// in which case the caller follows up with `clean_self()` to strip
    /// tombstones; but it is just as often a shallower level written above an
    /// existing L1 (`flusher.rs:333-354`), where the tombstones are the only
    /// thing shadowing matching keys in the level below. Stripping them here
    /// would resurrect those deeper keys — see the regression test
    /// `test_compact_with_preserves_tombstones_shadowing_l1`.
    pub fn compact_with<F>(&mut self, compactor: F)
    where
        F: FnOnce(&mut dyn DoubleEndedIterator<Item = &Bytes>) -> HashSet<Bytes>,
    {
        // Collect all valid unique keys from both flat and data in sorted order.
        let all_keys: Vec<Bytes> = self
            .iter_combined()
            .filter(|(_, iwp)| !P::tagged_is_removed(*iwp))
            .map(|(k, _)| k)
            .collect();

        let mut iter = all_keys.iter();
        let to_retain = compactor(&mut iter);
        drop(iter);
        drop(all_keys);

        // `retain_flat` first so the subsequent `retain` recounts against the
        // final flat. Keep tombstones regardless of `to_retain` so they can
        // shadow deeper levels (see method-level doc above). Per-key `retain`
        // semantics ensure that when a key's latest is non-tombstone and not
        // retained, every position for the key is dropped — preventing an
        // older Removed tuple from surviving as an orphan shadow.
        self.retain_flat(|k, iwp| {
            if P::tagged_is_removed(iwp) || to_retain.contains(k) {
                Some(iwp)
            } else {
                None
            }
        });
        self.retain(|k, v| P::tagged_is_removed(*v) || to_retain.contains(k));
    }

    /// Drop every post-frontier overlay position (offset `>= last_processed`)
    /// from the BTree, reducing the table to its as-of-`last_processed` view.
    /// Used by the flusher so an on-disk blob only holds as-of-frontier data;
    /// the mirror of [`Self::retain_unprocessed`].
    ///
    /// This is the flush-side enforcement of the unprocessed-write retention
    /// invariant — see the `crate::checkpoint` module docs.
    ///
    /// The cutoff is the overlay's alone — flat is left untouched: a relocation
    /// merge parks an as-of value at a WAL-tail offset (`>= last_processed`) in
    /// flat that re-filtering would wrongly drop. It is per position, not per
    /// key — a key may carry both a below- and a post-frontier write.
    pub fn retain_processed(&mut self, cut: P::Cut) {
        // The frontier filter is only sound because `data` holds exclusively
        // genuine WAL writes. Disk-derived entries (notably tombstones, stored
        // at the INVALID sentinel position) live in `flat` and are never lifted
        // here — see `merge_dirty`. Were such an entry present its sentinel
        // position would read as "post-frontier" and be dropped, resurrecting
        // the value it shadows.
        //
        // The assert below cannot catch every violation: `apply_update` lifts
        // re-pointed relocated copies into `data` at genuine WAL-tail positions
        // (not below the frontier), which this filter would also wrongly drop.
        // That is an ordering requirement on the flush path — this filter must
        // run before `RelocationUpdates::apply`, never after (see `flusher.rs`).
        //
        // The disk tombstone is recognised as the tagged form
        // [`disk_tombstone`] names, not by `P::INVALID`: the native `from_disk`
        // normalises the sentinel's length word. A `Removed` kind alone proves
        // nothing here — an in-memory delete carries a genuine write position
        // and belongs in `data`.
        debug_assert!(
            self.data
                .values()
                .flatten()
                .all(|v| *v != disk_tombstone::<P>() && P::tagged_position(*v).is_valid()),
            "disk-origin (INVALID-position) entry found in data overlay — \
             violates the invariant that disk entries live only in flat"
        );
        // Per position, not per key — a key may carry both a below- and a
        // post-frontier write; drop only the post-frontier ones, then drop any
        // key left with no positions.
        self.data.retain(|_, positions| {
            positions.retain(|v| P::tagged_position(*v).below(cut));
            !positions.is_empty()
        });
        let (kb, dc) = self.recount_stats();
        self.key_bytes = kb;
        self.dirty_count = dc;
    }

    /// Rebase a still-loaded overlay onto a freshly flushed as-of-`last_processed`
    /// blob: adopt `as_of`'s flat as the base, keep only the post-frontier overlay
    /// writes (offset `>= last_processed`) on top.
    ///
    /// Used **only** by the relocation flush of an unloading-disabled cell
    /// (`LargeTableEntry::sync_flush`) — the single path where a cell stays loaded
    /// while relocation moves its as-of values to new WAL positions and reclaims
    /// the old frames, so the loaded overlay must be re-pointed at the surviving
    /// copies. Every other flush either unloads the cell (reads then fall through
    /// to the relocated on-disk blob) or does no WAL GC, so none of them need this.
    ///
    /// `as_of` is disk-loaded (flat-only). Post-frontier tuples are re-inserted
    /// raw, bypassing `checked_insert`'s increasing-offset assertion — a relocated
    /// flat copy can transiently sit above a post-frontier write for the same key.
    pub fn rebase_on_as_of(&mut self, as_of: IndexTable<P>, cut: P::Cut) {
        let post_frontier: Vec<(Bytes, IndexWalPosition<P>)> = self
            .data
            .iter()
            .flat_map(|(k, positions)| {
                positions
                    .iter()
                    .filter(|v| !P::tagged_position(**v).below(cut))
                    .map(move |v| (k.clone(), *v))
            })
            .collect();
        *self = as_of;
        for (k, iwp) in post_frontier {
            // Raw sorted insert: a relocated flat copy can transiently sit above
            // a post-frontier write for the same key, so order is not guaranteed.
            self.data_insert_sorted(k, iwp);
        }
        let (kb, dc) = self.recount_stats();
        self.key_bytes = kb;
        self.dirty_count = dc;
    }

    /// Apply given update function to a value with a given key.
    /// If the key does not exist, this function completes without calling the update function.
    /// Operates on the latest position for the key.
    pub fn apply_update(&mut self, key: &[u8], update: impl FnOnce(&mut IndexWalPosition<P>)) {
        if let Some(latest) = self.data_get_latest(key) {
            let was_dirty = !P::tagged_is_clean(latest);
            let mut new_iwp = latest;
            update(&mut new_iwp);
            adjust_dirty_count(
                &mut self.dirty_count,
                was_dirty,
                !P::tagged_is_clean(new_iwp),
            );
            // Replace the latest position (the vec's last element) with the
            // updated one, keeping the vec ordered. The update re-points to a
            // fresh, strictly-greater WAL offset, so `new_iwp` always inserts as
            // a new element rather than colliding with a surviving older
            // position — assert that, since a silent collision would drop the
            // element while `dirty_count` was already adjusted for it.
            let positions = self
                .data
                .get_mut(key)
                .expect("data_get_latest found the key");
            positions.pop();
            match positions.binary_search(&new_iwp) {
                Err(pos) => positions.insert(pos, new_iwp),
                Ok(_) => debug_assert!(
                    false,
                    "apply_update: updated position collided with an existing position for the key"
                ),
            }
            debug_assert!(!positions.is_empty());
            return;
        }
        // Also check the flat buffer (present when promote_to_flat has been called).
        if let Some(original) = self.flat_binary_search(key) {
            let mut iwp = original;
            update(&mut iwp);
            // Only lift the entry into the data overlay when the update actually
            // re-pointed it. A no-op update must leave the entry in flat: lifting
            // it would copy a disk-derived position into `data` (e.g. a
            // tombstone's INVALID sentinel offset, which relocation's closure
            // never rewrites), violating the invariant that disk entries live
            // only in flat. Lifting an unchanged entry is a no-op for reads
            // anyway — the data copy would just duplicate the flat value.
            if P::tagged_same_physical(iwp, original) {
                return;
            }
            let was_dirty = !P::tagged_is_clean(original);
            adjust_dirty_count(&mut self.dirty_count, was_dirty, !P::tagged_is_clean(iwp));
            let key_bytes = Bytes::from(key.to_vec());
            self.key_bytes += key_bytes.len();
            // The key is absent from `data` (we reached the flat branch), so the
            // updated position shadows the stale flat entry on reads as a fresh
            // single-position entry.
            self.data.insert(key_bytes, smallvec![iwp]);
        }
    }

    /// Whether any version of `key` held here satisfies `matches`.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn holds_version(
        &self,
        key: &[u8],
        matches: impl Fn(IndexWalPosition<P>) -> bool,
    ) -> bool {
        self.data
            .get(key)
            .is_some_and(|positions| positions.iter().any(|position| matches(*position)))
            || self.flat_binary_search(key).is_some_and(matches)
    }

    /// Whether the flat buffer holds `key`.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn holds_flat(&self, key: &[u8]) -> bool {
        self.flat_binary_search(key).is_some()
    }

    /// [`Self::apply_update`] for the version of `key` that `matches`, which
    /// need not be the latest: a held read cut resolves an older one. `update`
    /// must keep the version's order among the key's versions, as a re-point
    /// does. Returns whether a version matched.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn update_version(
        &mut self,
        key: &[u8],
        matches: impl Fn(IndexWalPosition<P>) -> bool,
        update: impl FnOnce(&mut IndexWalPosition<P>),
    ) -> bool {
        let shadowed_flat = self.flat_binary_search(key);
        if let Some(positions) = self.data.get_mut(key) {
            let latest = positions.len() - 1;
            if let Some(at) = positions.iter().position(|position| matches(*position)) {
                if at == latest {
                    // The latest version also carries the key's dirty count.
                    self.apply_update(key, update);
                } else {
                    update(&mut positions[at]);
                    debug_assert!(positions.is_sorted(), "a re-point moved a version");
                }
                return true;
            }
            // A flat version under newer ones is re-pointed by a copy of it
            // in `data`, which reads prefer over `flat`.
            let Some(mut version) = shadowed_flat.filter(|version| matches(*version)) else {
                return false;
            };
            update(&mut version);
            self.data_insert_sorted(Bytes::from(key.to_vec()), version);
            return true;
        }
        if !shadowed_flat.is_some_and(matches) {
            return false;
        }
        self.apply_update(key, update);
        true
    }

    /// Total bytes occupied by keys in this table (unique data keys + full flat buffer). Always O(1).
    pub fn total_key_bytes(&self) -> usize {
        self.key_bytes + self.flat.len()
    }

    /// Bytes occupied by the flat buffer. Always O(1).
    pub fn flat_key_bytes(&self) -> usize {
        self.flat.len()
    }

    /// Number of entries in the flat buffer. O(1): fixed rows divide the
    /// buffer length, and the varlen form carries its count in the first word.
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn flat_entry_count(&self) -> usize {
        flat_count::<P>(&self.flat, self.key_size)
    }

    /// Number of unique keys in the dirty/in-flight overlay. O(1).
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn data_map_entries(&self) -> usize {
        self.data.len()
    }

    /// Test-only: every version held in the overlay, over all keys.
    #[cfg(test)]
    pub(crate) fn data_position_count(&self) -> usize {
        self.data.values().map(|positions| positions.len()).sum()
    }

    /// Bytes of unique keys stored in the dirty/in-flight overlay. O(1).
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn data_map_key_bytes(&self) -> usize {
        self.key_bytes
    }

    /// Promote BTreeMap entries below `last_processed` into the flat array,
    /// merging with any existing flat content. Entries at or above
    /// `last_processed` are unprocessed (still in flight in the WAL) and remain
    /// in the BTreeMap. BTreeMap entries override flat entries for the same key.
    ///
    /// This is the only path that grows `flat`, so it establishes the invariant
    /// that **every flat entry has WAL offset < the `last_processed` snapshot
    /// observed at its most recent promote**. Callers downstream (`has_unprocessed`,
    /// `retain_unprocessed`, `clean_self` tombstone stripping) rely on this:
    /// because `last_processed` is monotonically non-decreasing, any later call
    /// observing a `LastProcessed` value L sees all flat entries as processed
    /// (offset < L).
    ///
    /// Pass `LastProcessed::new(u64::MAX)` to promote unconditionally (used by
    /// the test-only `promote_to_flat_force`).
    #[cfg(not(test))]
    const PROMOTE_THRESHOLD: usize = 128;
    #[cfg(test)]
    const PROMOTE_THRESHOLD: usize = 0;

    /// A cell with few unique keys never crosses `PROMOTE_THRESHOLD`, yet its
    /// per-key position lists grow by one entry per write until a promote or
    /// flush drains them. Promote once the drainable positions cross this
    /// bound, keeping the overlay small regardless of key cardinality.
    ///
    /// Best-effort: a pinned frontier (checkpoint latch, in-flight flush)
    /// makes new positions undrainable, so the overlay can outgrow the bound
    /// until the pin releases; the paths that then traverse the backlog
    /// (`unmerge_flushed`, flush snapshot/clone) are linear in it.
    const PROMOTE_POSITIONS_THRESHOLD: usize = 1024;

    /// Whether [`Self::promote_to_flat`] would drain this table. Lets
    /// `promote_flat_job` skip the deep clone of tables a promote would leave
    /// unchanged.
    pub fn should_promote_to_flat(&self, cut: P::Cut) -> bool {
        self.should_promote(Self::PROMOTE_THRESHOLD, cut)
    }

    /// The promote trigger: unique-key count above `key_threshold`, or a
    /// drainable position backlog above `PROMOTE_POSITIONS_THRESHOLD`. The
    /// backlog scan only runs under the key threshold, so it stays short.
    fn should_promote(&self, key_threshold: usize, cut: P::Cut) -> bool {
        if self.data_unique_key_count() > key_threshold {
            return true;
        }
        self.drainable_position_count(cut) > Self::PROMOTE_POSITIONS_THRESHOLD
    }

    /// Positions a promote would drain from `data`: a key with an in-flight
    /// latest contributes 0; one with a processed latest contributes its
    /// whole (ascending, hence fully processed) list.
    ///
    /// Must mirror the drain, which is all-or-nothing per key on the latest
    /// position on both sides (`merge_walk`'s data filter in flat.rs,
    /// `drop_data_keys` in `promote_to_flat_unconditionally`); counting
    /// per-position would fire promotes that drain less than counted.
    fn drainable_position_count(&self, cut: P::Cut) -> usize {
        self.data
            .values()
            .filter(|positions| {
                let latest = positions.last().expect("data positions are never empty");
                P::tagged_position(*latest).below(cut)
            })
            .map(|positions| positions.len())
            .sum()
    }

    /// Returns `true` if the flat buffer was updated, `false` if nothing changed.
    ///
    /// Folds only processed overlay positions (offset `< last_processed`) into
    /// flat; unprocessed ones stay in the BTree. This is the promote-side
    /// enforcement of the unprocessed-write retention invariant — see the
    /// `crate::checkpoint` module docs.
    pub fn promote_to_flat(&mut self, cut: P::Cut) -> bool {
        self.promote_to_flat_inner(Self::PROMOTE_THRESHOLD, cut)
    }

    /// Test-only variant that bypasses `PROMOTE_THRESHOLD` but still respects
    /// the `last_processed` filter — the threshold check is the only
    /// difference from `promote_to_flat`. Lets concurrent tests reliably open
    /// the `insert → promote → remove → FlushLoaded` window without needing
    /// 128+ keys per cell, while exercising the same partition behavior
    /// `promote_flat_job` uses in production. Callers must capture
    /// `last_processed` the same way prod does (see `promote_flat_job`).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn promote_to_flat_force(&mut self, cut: P::Cut) -> bool {
        self.promote_to_flat_inner(0, cut)
    }

    fn promote_to_flat_inner(&mut self, threshold: usize, cut: P::Cut) -> bool {
        // Cheap cap (see `should_promote`). When the key trigger fires but
        // every latest entry is unprocessed, the drain is a no-op (rare; not
        // worth a separate scan).
        if !self.should_promote(threshold, cut) {
            return false;
        }
        self.promote_to_flat_unconditionally(cut);
        true
    }

    /// The drain half of a promote, for callers that already checked
    /// [`Self::should_promote_to_flat`] on the same content and frontier.
    /// Calling it when nothing is drainable is sound but rebuilds `flat` for
    /// no gain.
    pub fn promote_to_flat_unconditionally(&mut self, cut: P::Cut) {
        let (new_flat, flat_dirty) =
            merge_into_flat::<P>(&self.flat, self.key_size, &self.data, cut);
        self.flat = new_flat;
        // Per-key: if the latest entry was promoted (its offset < last_processed),
        // discard ALL positions for that key from data. Otherwise (latest is
        // unprocessed), keep every position for that key untouched.
        //
        // `merge_into_flat` already returned `flat_dirty` for the new flat, so
        // recount only the data side rather than re-scanning the (now larger)
        // flat via the full `retain`/`recount_stats` path.
        self.drop_data_keys(|_, v| !P::tagged_position(*v).below(cut));
        let (data_key_bytes, data_dirty) = self.recount_data_stats();
        self.key_bytes = data_key_bytes;
        self.dirty_count = flat_dirty + data_dirty;
    }

    // ---------------------------------------------------------------------------
    // Private data-overlay helpers
    //
    // The `data` map keys each entry once and keeps its positions ascending by
    // IWP, so the latest position is the vec's last element and a key lookup is a
    // single `get`. Helpers that expose the "one logical entry per key" view the
    // rest of the impl assumes read that last element.
    // ---------------------------------------------------------------------------

    /// Latest `IndexWalPosition<P>` recorded in `data` for `key`, or `None` if no
    /// position exists for that key. Single map descent; `Bytes: Borrow<[u8]>`
    /// means the borrowed-slice lookup needs no key allocation.
    fn data_get_latest(&self, key: &[u8]) -> Option<IndexWalPosition<P>> {
        self.data
            .get(key)
            .map(|positions| *positions.last().expect("data positions are never empty"))
    }

    /// Insert `iwp` into `key`'s position list, preserving ascending IWP order
    /// and set semantics (an identical position is not duplicated). Creates the
    /// key's entry if absent. Used by merge/rebase paths where the incoming
    /// position is not guaranteed to be the largest for the key (the hot insert
    /// path appends directly in `checked_insert`, which also orders a stale
    /// live write into the key's existing list).
    fn data_insert_sorted(&mut self, key: Bytes, iwp: IndexWalPosition<P>) {
        let positions = self.data.entry(key).or_default();
        crate::index::versioned_overlay::insert_unique_by(positions, iwp, Ord::cmp);
    }

    /// The leading slice of `positions` processed relative to
    /// `last_processed`: positions ascend by `(offset, ..)` and
    /// `is_processed` depends only on `offset`, so processed positions
    /// always form a prefix.
    fn processed_prefix(positions: &[IndexWalPosition<P>], cut: P::Cut) -> &[IndexWalPosition<P>] {
        crate::index::versioned_overlay::matching_prefix(positions, |v| {
            P::tagged_position(*v).below(cut)
        })
    }

    /// Whether `positions` ascend strictly by offset (per-key offsets are
    /// unique). Holds by construction at every producer of the `data`
    /// overlay; `unmerge_flushed` asserts it where a violation would
    /// silently corrupt its walk.
    #[cfg(any(debug_assertions, feature = "test_methods"))]
    fn offsets_strictly_ascending(positions: &[IndexWalPosition<P>]) -> bool {
        positions
            .windows(2)
            .all(|w| P::tagged_position(w[0]).precedes(P::tagged_position(w[1])))
    }

    /// Latest `IndexWalPosition<P>` recorded in `data` for `key` that is processed
    /// relative to `last_processed` (offset < `last_processed`), or `None` if
    /// the key has no processed position there.
    fn data_get_latest_processed(&self, key: &[u8], cut: P::Cut) -> Option<IndexWalPosition<P>> {
        self.data
            .get(key)
            .and_then(|positions| Self::processed_prefix(positions, cut).last().copied())
    }

    fn data_contains_key(&self, key: &[u8]) -> bool {
        self.data.contains_key(key)
    }

    /// Iterator over `data` yielding one entry per unique key (the latest).
    fn data_iter_latest(&self) -> impl Iterator<Item = (&Bytes, &IndexWalPosition<P>)> + '_ {
        data_latest_per_key::<P>(&self.data)
    }

    /// Count of unique keys present in `data` (one map entry per key).
    fn data_unique_key_count(&self) -> usize {
        self.data.len()
    }

    /// Forward iteration on `data`: smallest key strictly greater than
    /// `prev` (or smallest key if `prev` is `None`), with that key's
    /// *latest* `IndexWalPosition<P>` (its last, largest position).
    fn data_next_forward(&self, prev: Option<&[u8]>) -> Option<(&Bytes, &IndexWalPosition<P>)> {
        let start = match prev {
            Some(p) => Bound::Excluded(p),
            None => Bound::Unbounded,
        };
        self.data
            .range::<[u8], _>((start, Bound::Unbounded))
            .next()
            .map(|(k, positions)| (k, positions.last().expect("data positions are never empty")))
    }

    /// Backward iteration on `data`: largest key strictly less than `prev`
    /// (or largest key if `prev` is `None`), with that key's *latest*
    /// `IndexWalPosition<P>`.
    fn data_next_reverse(&self, prev: Option<&[u8]>) -> Option<(&Bytes, &IndexWalPosition<P>)> {
        let end = match prev {
            Some(p) => Bound::Excluded(p),
            None => Bound::Unbounded,
        };
        self.data
            .range::<[u8], _>((Bound::Unbounded, end))
            .next_back()
            .map(|(k, positions)| (k, positions.last().expect("data positions are never empty")))
    }

    /// As-of-`last_processed` forward step over `data`: the smallest key
    /// strictly greater than `prev` that has at least one processed position,
    /// paired with that key's latest processed `IndexWalPosition<P>`. Keys whose
    /// positions all postdate the frontier are skipped over.
    ///
    /// Positions ascend by `(offset, ..)`, so scanning a key's list from the
    /// back yields the latest processed position first.
    fn data_next_forward_at(
        &self,
        prev: Option<&[u8]>,
        cut: P::Cut,
    ) -> Option<(Bytes, IndexWalPosition<P>)> {
        let start = match prev {
            Some(p) => Bound::Excluded(p),
            None => Bound::Unbounded,
        };
        self.data
            .range::<[u8], _>((start, Bound::Unbounded))
            .find_map(|(key, positions)| {
                positions
                    .iter()
                    .rev()
                    .find(|v| P::tagged_position(**v).below(cut))
                    .map(|v| (key.clone(), *v))
            })
    }

    /// As-of-`last_processed` backward counterpart of [`Self::data_next_forward_at`].
    fn data_next_reverse_at(
        &self,
        prev: Option<&[u8]>,
        cut: P::Cut,
    ) -> Option<(Bytes, IndexWalPosition<P>)> {
        let end = match prev {
            Some(p) => Bound::Excluded(p),
            None => Bound::Unbounded,
        };
        self.data
            .range::<[u8], _>((Bound::Unbounded, end))
            .rev()
            .find_map(|(key, positions)| {
                positions
                    .iter()
                    .rev()
                    .find(|v| P::tagged_position(**v).below(cut))
                    .map(|v| (key.clone(), *v))
            })
    }

    /// Single-pass recount of `(data_key_bytes, dirty_count)`. Both counters
    /// are "unique-key" — a key contributes once regardless of how many
    /// positions it carries. Used after bulk mutations that touch both
    /// `flat` and `data` in ways too complex to track inline.
    fn recount_stats(&self) -> (usize, usize) {
        let flat_dirty = FlatIter::<P>::new(&self.flat, self.key_size)
            .filter(|(_, iwp)| !P::tagged_is_clean(*iwp))
            .count();
        let (key_bytes, data_dirty) = self.recount_data_stats();
        (key_bytes, flat_dirty + data_dirty)
    }

    /// Single-pass recount of the data side only: `(data_key_bytes,
    /// data_dirty)`. The flat-side dirty count is excluded, so callers that
    /// already hold an accurate flat dirty count (e.g. the value
    /// `merge_into_flat` returns) can avoid a redundant full flat re-scan and
    /// combine it themselves: `dirty_count = flat_dirty + data_dirty`.
    fn recount_data_stats(&self) -> (usize, usize) {
        let mut key_bytes = 0usize;
        let mut data_dirty = 0usize;
        for (k, v) in self.data_iter_latest() {
            key_bytes += k.len();
            if !P::tagged_is_clean(*v) {
                data_dirty += 1;
            }
        }
        (key_bytes, data_dirty)
    }

    // ---------------------------------------------------------------------------
    // Private flat-array helpers
    // ---------------------------------------------------------------------------

    fn flat_len(&self) -> usize {
        flat_count::<P>(&self.flat, self.key_size)
    }

    /// Binary search the flat array for an exact key match.
    fn flat_binary_search(&self, key: &[u8]) -> Option<IndexWalPosition<P>> {
        if self.flat.is_empty() {
            return None;
        }
        let flat = &self.flat[..];
        let idx = flat_lower_bound::<P>(flat, self.key_size, key);
        if idx >= flat_count::<P>(flat, self.key_size) {
            return None;
        }
        let (found_key, iwp) = flat_entry_at::<P>(flat, self.key_size, idx);
        if found_key == key { Some(iwp) } else { None }
    }

    /// Return the first flat entry with key strictly greater than `prev`
    /// (or the first entry at all when `prev` is `None`).
    /// Returns `WalPosition` (INVALID for Removed entries).
    fn flat_next_forward(&self, prev: Option<&[u8]>) -> Option<(Bytes, P)> {
        if self.flat.is_empty() {
            return None;
        }
        let flat = &self.flat[..];
        let idx = match prev {
            Some(p) => flat_upper_bound::<P>(flat, self.key_size, p),
            None => 0,
        };
        if idx >= flat_count::<P>(flat, self.key_size) {
            return None;
        }
        let (key_slice, iwp) = flat_entry_at::<P>(flat, self.key_size, idx);
        let key_start = key_slice.as_ptr() as usize - flat.as_ptr() as usize;
        let key_bytes = self.flat.slice(key_start..key_start + key_slice.len());
        Some((key_bytes, P::tagged_into_position(iwp)))
    }

    /// Return the last flat entry with key strictly less than `prev`
    /// (or the last entry at all when `prev` is `None`).
    /// Returns the position (INVALID for Removed entries).
    fn flat_next_reverse(&self, prev: Option<&[u8]>) -> Option<(Bytes, P)> {
        if self.flat.is_empty() {
            return None;
        }
        let flat = &self.flat[..];
        let count = flat_count::<P>(flat, self.key_size);
        let idx = match prev {
            Some(p) => {
                let lb = flat_lower_bound::<P>(flat, self.key_size, p);
                if lb == 0 {
                    return None;
                }
                lb - 1
            }
            None => {
                if count == 0 {
                    return None;
                }
                count - 1
            }
        };
        let (key_slice, iwp) = flat_entry_at::<P>(flat, self.key_size, idx);
        let key_start = key_slice.as_ptr() as usize - flat.as_ptr() as usize;
        let key_bytes = self.flat.slice(key_start..key_start + key_slice.len());
        Some((key_bytes, P::tagged_into_position(iwp)))
    }

    /// Test helper: rewrite every `Modified` position in `data` to `Clean`.
    #[cfg(test)]
    fn demote_data_modified_to_clean(&mut self) {
        for positions in self.data.values_mut() {
            for v in positions.iter_mut() {
                if P::kind(*v) == IndexEntryKind::Modified {
                    *v = P::tagged_as_clean_modified(*v);
                }
            }
        }
        let (kb, dc) = self.recount_stats();
        self.key_bytes = kb;
        self.dirty_count = dc;
    }

    #[cfg(test)]
    pub fn into_data(self) -> BTreeMap<Bytes, P> {
        // Flat entries have lower priority; data entries override them. Each
        // data key's latest position (its last) is the live value.
        let mut result: BTreeMap<Bytes, P> = FlatIter::<P>::new(&self.flat, self.key_size)
            .map(|(k, iwp)| (Bytes::from(k.to_vec()), P::tagged_into_position(iwp)))
            .collect();
        for (k, positions) in self.data {
            let latest = positions.last().expect("data positions are never empty");
            result.insert(k, P::tagged_into_position(*latest));
        }
        result
    }
}

impl TaggedWalPosition {
    pub(crate) fn from_parts(offset: u64, len: u32, kind: IndexEntryKind) -> Self {
        Self { offset, len, kind }
    }

    pub(crate) fn kind(self) -> IndexEntryKind {
        self.kind
    }

    pub(crate) fn with_kind(self, kind: IndexEntryKind) -> Self {
        Self { kind, ..self }
    }

    fn new_clean(w: WalPosition) -> Self {
        debug_assert_ne!(w, WalPosition::INVALID);
        Self {
            offset: w.offset(),
            len: w.frame_len_u32(),
            kind: IndexEntryKind::Clean,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_modified(w: WalPosition) -> Self {
        debug_assert_ne!(w, WalPosition::INVALID);
        Self {
            offset: w.offset(),
            len: w.frame_len_u32(),
            kind: IndexEntryKind::Modified,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_removed(w: WalPosition) -> Self {
        debug_assert_ne!(w, WalPosition::INVALID);
        Self {
            offset: w.offset(),
            len: w.frame_len_u32(),
            kind: IndexEntryKind::Removed,
        }
    }

    /// Constructs a tagged position from a WAL position read off disk.
    /// `WalPosition::INVALID` is the on-disk marker for a tombstone, and any
    /// position at its offset (`u64::MAX`) is one too: blobs written by
    /// builds between `de06024` and `1866101` store tombstones with other
    /// lengths. Any other position is treated as a clean entry.
    ///
    /// For a tombstone the concrete `len` is semantically meaningless (there
    /// is no WAL frame) — `into_wal_position()` collapses the `Removed` arm
    /// to `WalPosition::INVALID` regardless. We deliberately normalise the
    /// len to `0` so that `build_flat_bytes` can pack the kind into the top
    /// two bits of `encoded_len` without colliding with the real len bits
    /// (see `encode_kind_in_len` — it requires `len < 2^30`; the on-disk
    /// tombstone sentinel uses `len = u32::MAX`, which would violate that).
    pub(crate) fn from_disk(w: WalPosition) -> Self {
        if w.offset() == WalPosition::INVALID.offset() {
            Self {
                offset: w.offset(),
                len: 0,
                kind: IndexEntryKind::Removed,
            }
        } else {
            Self::new_clean(w)
        }
    }

    pub fn replace_wal_position(&mut self, position: WalPosition) {
        self.offset = position.offset();
        self.len = position.frame_len_u32();
    }

    /// If the index position is clean or modified, return the corresponding wal position.
    /// If the index wal position is removed, returns WalPosition::INVALID.
    ///
    /// No record lives at the tombstone sentinel offset (`u64::MAX`), so an
    /// entry there of any kind or length is a tombstone too and also returns
    /// `INVALID`. Decoding already turns such entries from blobs into
    /// Removed ones; this covers one inserted into the overlay from such a
    /// position.
    pub(crate) fn into_wal_position(self) -> WalPosition {
        match self.kind {
            IndexEntryKind::Removed => WalPosition::INVALID,
            _ if self.offset == WalPosition::INVALID.offset() => WalPosition::INVALID,
            IndexEntryKind::Clean | IndexEntryKind::Modified => {
                WalPosition::new(self.offset, self.len)
            }
        }
    }

    pub(crate) fn into_update_position(self) -> WalPosition {
        WalPosition::new(self.offset, self.len)
    }

    pub fn is_removed(&self) -> bool {
        self.kind == IndexEntryKind::Removed
    }

    /// A tombstone at this entry's offset.
    pub(crate) fn into_removed(self) -> Self {
        Self {
            kind: IndexEntryKind::Removed,
            ..self
        }
    }

    pub fn is_clean(&self) -> bool {
        self.kind == IndexEntryKind::Clean
    }

    /// Change modified entry into clean entry.
    pub fn as_clean_modified(mut self) -> Self {
        match self.kind {
            IndexEntryKind::Clean | IndexEntryKind::Modified => {}
            IndexEntryKind::Removed => {
                panic!("Can't call as_clean_modified on IndexEntryKind::Removed")
            }
        }
        self.kind = IndexEntryKind::Clean;
        self
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }
}

impl HasOffset for TaggedWalPosition {
    fn offset(&self) -> u64 {
        self.offset
    }
}

pub trait IndexSerializationVisitor {
    fn add_key(&mut self, key: &[u8], offset: usize);
}

impl IndexSerializationVisitor for () {
    fn add_key(&mut self, _key: &[u8], _offset: usize) {}
}

// Test hook: counts the fixed-size blobs a thread handed to `flat` without a
// rebuild (the zero-copy shortcut of `deserialize_fixed_size`). The shortcut is
// valid only for a position type whose blob row is its clean flat row, so a
// test needs to observe whether it was taken. Compiled out of non-test builds.
#[cfg(test)]
thread_local! {
    static ZERO_COPY_LOADS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The calling thread's count of zero-copy fixed-size loads (test hook).
#[cfg(test)]
pub(crate) fn zero_copy_loads_for_test() -> u64 {
    ZERO_COPY_LOADS.with(std::cell::Cell::get)
}

/// An iterator for the old (pre-flat-buffer) varint-encoded variable-length key format.
/// Only retained for the unit test that validates `serialize_index_entries` round-trips.
#[cfg(test)]
pub struct VariableLenKeyIndexIterator<'a> {
    buf: SliceCursor<'a>,
}

#[cfg(test)]
impl<'a> VariableLenKeyIndexIterator<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self {
            buf: SliceCursor::new(buf),
        }
    }
}

#[cfg(test)]
impl<'a> Iterator for VariableLenKeyIndexIterator<'a> {
    type Item = (usize, &'a [u8], WalPosition);

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            return None;
        }
        let offset = self.buf.offset();
        let len = deserialize_u16_varint(&mut self.buf);
        let key = self.buf.take_slice(len as usize);
        let wal_position = WalPosition::read_from_buf(&mut self.buf);
        Some((offset, key, wal_position))
    }
}

#[cfg(test)]
mod logical_tests;

#[cfg(test)]
mod merge_tests;

#[cfg(test)]
mod tests;
