//! `IndexLevels` — the per-cell list of on-disk index blobs.
//!
//! The two-level LSM design represents each cell's on-disk state as an
//! ordered list of level slots: L0 (freshest, small, rewritten often) at
//! index 0, L1 (cold, large, rewritten only on promote) at index 1, and —
//! schema-wise — further levels if ever needed.
//!
//! A slot can be "empty" even when a later slot is populated: immediately
//! after a promote, L0 is empty and L1 holds the merged blob. To represent
//! that unambiguously (without depending on size-based classification at
//! read-time) we store `WalPosition::INVALID` as a sentinel for empty
//! interior slots. Trailing INVALIDs do not occur — all constructors
//! produce canonical form and `set()` only accepts valid positions.
//!
//! When auto-sharding is enabled and a cell's L1 would exceed the WAL
//! fragment size, the L1 slot is "vacated" (set to INVALID) and the
//! `shards` btree owns L1 instead. Each entry maps a shard's
//! **content minimum** key to the shard's `WalPosition` plus its
//! **content maximum** key. The min/max pair lets the iterator pick the
//! one shard that holds a key past `prev_key` (forward) or before it
//! (reverse) without ever opening an empty shard.
use crate::wal::position::WalPosition;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::collections::BTreeMap;
use std::ops::Bound;

/// Per-shard descriptor stored as the value side of the shard btree.
///
/// `position` is the WAL location of the shard's serialized index blob.
/// `max_key` is the largest content key inside that blob — paired with
/// the btree key (which is the shard's smallest content key) it gives
/// the iterator a closed `[min_key, max_key]` range without reading the
/// blob, so forward iteration can decide "does this shard hold anything
/// past prev_key?" in O(log N_shards).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndexShard {
    pub position: WalPosition,
    pub max_key: Vec<u8>,
}

impl IndexShard {
    pub fn new(position: WalPosition, max_key: Vec<u8>) -> Self {
        Self { position, max_key }
    }
}

/// Inline SmallVec capacity used by all per-level containers (the level list
/// itself, plus matching buffers of readers/caches built alongside it in
/// `large_table` and `index_format`). Sized to the two-level default policy
/// so the common case — L0 only, or L0+L1 — never allocates. Not a hard cap:
/// SmallVec spills to the heap if a cell ever carries more levels.
pub const INLINE_LEVELS: usize = 2;

/// Ordered list of on-disk index-blob positions for one cell, freshest first.
///
/// Invariants:
/// - `positions[0]` is the L0 slot, `positions[1]` is L1, etc.
/// - An entry of `WalPosition::INVALID` means "this level slot exists in the
///   schema but currently holds no blob" (e.g., L0 right after a promote).
/// - No trailing INVALIDs: `[L0]` is the only form of "L0 only"; `[L0, INVALID]`
///   never occurs. Interior INVALIDs — typically `[INVALID, L1]` post-promote —
///   are valid and preserved.
/// - The empty list represents a cell that has never been flushed.
/// - Sharded form (`!shards.is_empty()`): `positions[1]` MUST be
///   `WalPosition::INVALID` — the btree owns the L1 data. `positions[0]`
///   (the L0 slot) still behaves normally.
/// - Sharded btree keys are each shard's **smallest content key** in
///   strictly increasing byte order (no sentinel). Each value's
///   `max_key` is the shard's **largest content key** and satisfies
///   `btree_key ≤ max_key < next_btree_key` (shards are disjoint).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct IndexLevels {
    positions: SmallVec<[WalPosition; INLINE_LEVELS]>,
    /// Per-range L1 sub-blobs when auto-sharding has split L1. Empty when
    /// the cell uses the legacy single-blob L1 (the common case). See the
    /// struct-level invariants for the contract this field carries.
    #[serde(default)]
    shards: BTreeMap<Vec<u8>, IndexShard>,
}

impl IndexLevels {
    /// Returns an empty level set (no on-disk blobs).
    pub fn new() -> Self {
        Self {
            positions: SmallVec::new(),
            shards: BTreeMap::new(),
        }
    }

    /// Returns a level set with a single L0 blob.
    pub fn single(position: WalPosition) -> Self {
        debug_assert!(
            position.is_valid(),
            "IndexLevels::single requires a valid position",
        );
        let mut positions = SmallVec::new();
        positions.push(position);
        Self {
            positions,
            shards: BTreeMap::new(),
        }
    }

    /// Returns a post-promote level set: L0 is empty (sentinel), L1 holds
    /// the promoted blob. Shape: `[INVALID, l1]`.
    pub fn promoted(l1: WalPosition) -> Self {
        debug_assert!(
            l1.is_valid(),
            "IndexLevels::promoted requires a valid L1 position",
        );
        let mut positions = SmallVec::new();
        positions.push(WalPosition::INVALID);
        positions.push(l1);
        Self {
            positions,
            shards: BTreeMap::new(),
        }
    }

    /// Constructs from a possibly-invalid `WalPosition`. Used in the
    /// migration path from `SnapshotEntryData` where `WalPosition::INVALID`
    /// historically represented "no blob"; callers should prefer `new()` or
    /// `single()` for fresh code.
    pub fn from_legacy_position(position: WalPosition) -> Self {
        if position.is_valid() {
            Self::single(position)
        } else {
            Self::new()
        }
    }

    /// Rebuilds an `IndexLevels` from a raw `positions` smallvec deserialized
    /// from the V2 (pre-sharding) control-region format. The resulting cell
    /// is unsharded — `shards` starts empty.
    pub(crate) fn from_legacy_v2_positions(
        positions: SmallVec<[WalPosition; INLINE_LEVELS]>,
    ) -> Self {
        Self {
            positions,
            shards: BTreeMap::new(),
        }
    }

    /// Returns a sharded level set with no L0: L1 has been split into the
    /// per-range blobs in `shards`. Shape: `[INVALID, INVALID]` plus the
    /// btree owning L1.
    ///
    /// Panics (debug) on any invariant violation (see [`debug_assert_shards`]).
    pub fn sharded(shards: BTreeMap<Vec<u8>, IndexShard>) -> Self {
        Self::debug_assert_shards(&shards);
        let mut positions = SmallVec::new();
        positions.push(WalPosition::INVALID);
        positions.push(WalPosition::INVALID);
        Self { positions, shards }
    }

    /// Returns a sharded level set carrying an L0 alongside the shard btree.
    /// Shape: `[l0, INVALID]` plus the btree owning L1.
    pub fn sharded_with_l0(l0: WalPosition, shards: BTreeMap<Vec<u8>, IndexShard>) -> Self {
        debug_assert!(
            l0.is_valid(),
            "IndexLevels::sharded_with_l0 requires a valid L0 position",
        );
        Self::debug_assert_shards(&shards);
        let mut positions = SmallVec::new();
        positions.push(l0);
        positions.push(WalPosition::INVALID);
        Self { positions, shards }
    }

    fn debug_assert_shards(shards: &BTreeMap<Vec<u8>, IndexShard>) {
        debug_assert!(
            !shards.is_empty(),
            "sharded IndexLevels requires at least one shard",
        );
        debug_assert!(
            shards.values().all(|s| s.position.is_valid()),
            "shard positions must all be valid",
        );
        // min_key (= btree key) ≤ max_key for every shard, and shards are
        // disjoint: max_key(X) < min_key(X+1).
        let mut prev_max: Option<&[u8]> = None;
        for (min_key, shard) in shards.iter() {
            debug_assert!(
                min_key.as_slice() <= shard.max_key.as_slice(),
                "shard min_key must be ≤ max_key",
            );
            if let Some(prev) = prev_max {
                debug_assert!(
                    prev < min_key.as_slice(),
                    "shards must be disjoint: previous max_key < current min_key",
                );
            }
            prev_max = Some(shard.max_key.as_slice());
        }
    }

    /// True when no level holds a blob. Equivalent to `l0().is_none() && l1().is_none() && ...`
    /// for the populated slots, and considers shard membership too.
    pub fn is_empty(&self) -> bool {
        self.positions.iter().all(|p| !p.is_valid()) && self.shards.is_empty()
    }

    /// Number of schema slots currently tracked (including empty interior slots).
    /// Does not count shards — those live under the L1 slot when sharded.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.positions.len()
    }

    /// Returns the freshest populated level (lowest-index non-INVALID slot
    /// in `positions`). Skips empty interior slots: for `[INVALID, L1]`, this
    /// returns `Some(L1)`.
    ///
    /// For sharded cells, this returns the L0 slot if populated and `None`
    /// otherwise — "freshest" is not meaningful across N disjoint shards,
    /// so we deliberately do not pick one. Callers that need a per-key
    /// answer should use [`shard_for`] instead.
    #[cfg(test)]
    pub fn latest(&self) -> Option<WalPosition> {
        self.positions.iter().copied().find(|p| p.is_valid())
    }

    /// Iterates **populated** levels from freshest (L0) to oldest, skipping
    /// empty interior slots. This is the read-path order: first hit wins.
    /// When sharded, the shard blobs are appended in btree key order after
    /// the (always-INVALID) L1 slot is skipped.
    pub fn iter(&self) -> impl Iterator<Item = WalPosition> + '_ {
        self.positions
            .iter()
            .copied()
            .filter(|p| p.is_valid())
            .chain(self.shards.values().map(|s| s.position))
    }

    /// Like [`iter`] but yields `(level_idx, position)` pairs. The level index
    /// is the schema slot (0 = L0, 1 = L1, …), preserved across empty interior
    /// slots — so a post-promote `[INVALID, L1]` yields `(1, L1)`. Shard blobs
    /// are yielded at the L1 slot (level index 1) in btree key order.
    pub fn iter_with_level(&self) -> impl Iterator<Item = (usize, WalPosition)> + '_ {
        self.positions
            .iter()
            .copied()
            .enumerate()
            .filter(|(_, p)| p.is_valid())
            .chain(self.shards.values().map(|s| (1usize, s.position)))
    }

    /// Iterates **populated** levels below L0 (slot index ≥ 1), skipping
    /// empty interior slots. Used on read paths where L0 content has already
    /// been folded into an in-memory view (e.g., after `maybe_load`) and the
    /// caller needs to consult remaining on-disk levels. When sharded, yields
    /// every shard blob — point-lookup callers that only need one shard should
    /// use [`shard_for`] instead.
    pub fn iter_below_l0(&self) -> impl Iterator<Item = WalPosition> + '_ {
        self.positions
            .iter()
            .copied()
            .skip(1)
            .filter(|p| p.is_valid())
            .chain(self.shards.values().map(|s| s.position))
    }

    /// Returns the position at a specific level slot, if populated.
    /// INVALID slot or out-of-bounds both return `None`.
    pub fn get(&self, level: usize) -> Option<WalPosition> {
        self.positions.get(level).copied().filter(|p| p.is_valid())
    }

    /// Convenience for the L0 slot.
    pub fn l0(&self) -> Option<WalPosition> {
        self.get(0)
    }

    /// Convenience for the L1 slot.
    pub fn l1(&self) -> Option<WalPosition> {
        self.get(1)
    }

    /// Replaces (or appends) the position at `level`. `position` must be valid.
    ///
    /// Panics if `level` skips past the end — callers must fill levels contiguously.
    pub fn set(&mut self, level: usize, position: WalPosition) {
        debug_assert!(position.is_valid());
        assert!(
            level <= self.positions.len(),
            "level {level} skips past end of levels (len = {})",
            self.positions.len(),
        );
        if level == self.positions.len() {
            self.positions.push(position);
        } else {
            self.positions[level] = position;
        }
    }

    /// True when at most one slot is populated (post-promote `[INVALID, L1]`
    /// counts as single-level since only L1 holds data). Used by call sites
    /// that need to assert the L0-only or L1-only invariant explicitly.
    /// A cell sharded into more than one blob is **not** single-level — the
    /// shard btree contributes multiple populated entries to `iter()`.
    pub fn is_single_level(&self) -> bool {
        self.iter().count() <= 1
    }

    /// True when the L1 slot has been split into per-range shards. The
    /// caller must respect the sharded-form invariants documented on
    /// [`IndexLevels`].
    pub fn is_sharded(&self) -> bool {
        !self.shards.is_empty()
    }

    /// Returns the shard btree. Use [`shard_for`] for the per-key lookup
    /// instead of walking the map directly.
    pub fn shards(&self) -> &BTreeMap<Vec<u8>, IndexShard> {
        &self.shards
    }

    /// Returns the shard whose `[min_key, max_key]` range contains `key`,
    /// or `None` when the cell is unsharded or `key` falls outside every
    /// shard's content range (below the first shard's min, above the last
    /// shard's max, or in a gap between shards). Point-lookup callers use
    /// this to skip on-disk reads for keys that can't be in any shard.
    pub fn shard_for(&self, key: &[u8]) -> Option<&IndexShard> {
        self.shard_entry_for(key).map(|(_, shard)| shard)
    }

    /// [`shard_for`] plus the shard's btree key, for callers that group
    /// work per shard.
    pub fn shard_entry_for(&self, key: &[u8]) -> Option<(&Vec<u8>, &IndexShard)> {
        let (min_key, shard) = self
            .shards
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()?;
        (shard.max_key.as_slice() >= key).then_some((min_key, shard))
    }

    /// Forward-iteration shard picker: the shard holding the smallest
    /// content key strictly greater than `prev_key`, or `None` when the
    /// cell has no key past `prev_key`. Returns the first shard when
    /// `prev_key` is `None`.
    ///
    /// Algorithm: the predecessor of `prev_key` in the btree (if any)
    /// covers `prev_key`'s range; we accept it iff its `max_key`
    /// strictly exceeds `prev_key` — i.e. there's still content past
    /// the cursor inside that shard. Otherwise the next shard whose
    /// `min_key > prev_key` (a single btree query) is the answer; the
    /// shard's `min_key` is itself the smallest content key past
    /// `prev_key`.
    pub fn shard_for_iter_forward(&self, prev_key: Option<&[u8]>) -> Option<&IndexShard> {
        if self.shards.is_empty() {
            return None;
        }
        let Some(k) = prev_key else {
            return self.shards.values().next();
        };
        if let Some((_, pred)) = self
            .shards
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(k)))
            .next_back()
            && pred.max_key.as_slice() > k
        {
            return Some(pred);
        }
        self.shards
            .range::<[u8], _>((Bound::Excluded(k), Bound::Unbounded))
            .next()
            .map(|(_, s)| s)
    }

    /// Reverse-iteration shard picker: the shard holding the largest
    /// content key strictly less than `prev_key`, or `None` when the
    /// cell has no key below `prev_key`. Returns the last shard when
    /// `prev_key` is `None`.
    ///
    /// Algorithm: pick the shard with the largest `min_key < prev_key`
    /// (strict). Because the btree key IS the shard's smallest content
    /// key, that `min_key` is itself a content key below `prev_key`, so
    /// the shard is guaranteed non-empty for the reverse merge.
    pub fn shard_for_iter_reverse(&self, prev_key: Option<&[u8]>) -> Option<&IndexShard> {
        if self.shards.is_empty() {
            return None;
        }
        let Some(k) = prev_key else {
            return self.shards.values().next_back();
        };
        self.shards
            .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(k)))
            .next_back()
            .map(|(_, s)| s)
    }
}

#[cfg(test)]
mod tests;
