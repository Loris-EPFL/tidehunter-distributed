use super::*;
use crate::wal::position::WalPosition;

fn pos(v: u64) -> WalPosition {
    WalPosition::test_value(v)
}

#[test]
fn empty_roundtrip() {
    let lvls = IndexLevels::new();
    assert!(lvls.is_empty());
    assert_eq!(lvls.len(), 0);
    assert_eq!(lvls.latest(), None);
    assert_eq!(lvls.l0(), None);
    assert_eq!(lvls.l1(), None);
    assert!(lvls.is_single_level());
}

#[test]
fn single_roundtrip() {
    let lvls = IndexLevels::single(pos(42));
    assert!(!lvls.is_empty());
    assert_eq!(lvls.len(), 1);
    assert_eq!(lvls.latest(), Some(pos(42)));
    assert_eq!(lvls.l0(), Some(pos(42)));
    assert_eq!(lvls.l1(), None);
    assert!(lvls.is_single_level());
}

#[test]
fn legacy_invalid_is_empty() {
    let lvls = IndexLevels::from_legacy_position(WalPosition::INVALID);
    assert!(lvls.is_empty());
}

#[test]
fn two_levels() {
    let mut lvls = IndexLevels::single(pos(1));
    lvls.set(1, pos(2));
    assert_eq!(lvls.len(), 2);
    assert_eq!(lvls.latest(), Some(pos(1)));
    assert_eq!(lvls.l0(), Some(pos(1)));
    assert_eq!(lvls.l1(), Some(pos(2)));
    assert!(!lvls.is_single_level());
    let collected: Vec<_> = lvls.iter().collect();
    assert_eq!(collected, vec![pos(1), pos(2)]);
}

#[test]
fn promoted_post_promote_state() {
    let lvls = IndexLevels::promoted(pos(99));
    assert!(!lvls.is_empty());
    assert_eq!(lvls.len(), 2);
    assert_eq!(lvls.l0(), None);
    assert_eq!(lvls.l1(), Some(pos(99)));
    assert_eq!(lvls.latest(), Some(pos(99)));
    assert!(lvls.is_single_level());
    let collected: Vec<_> = lvls.iter().collect();
    assert_eq!(collected, vec![pos(99)]);
}

#[test]
fn set_replaces() {
    let mut lvls = IndexLevels::single(pos(1));
    lvls.set(0, pos(10));
    assert_eq!(lvls.latest(), Some(pos(10)));
    assert_eq!(lvls.len(), 1);
}

#[test]
#[should_panic]
fn set_past_end_panics() {
    let mut lvls = IndexLevels::new();
    lvls.set(1, pos(1));
}

/// Builds a two-shard btree.
/// Shard A: `[min_a, max_a]` at `pos_a`. Shard B: `[min_b, max_b]` at `pos_b`.
/// Caller must keep `max_a < min_b` to honor the disjointness invariant.
fn two_shard_btree(
    min_a: &[u8],
    max_a: &[u8],
    pos_a: WalPosition,
    min_b: &[u8],
    max_b: &[u8],
    pos_b: WalPosition,
) -> BTreeMap<Vec<u8>, IndexShard> {
    let mut m = BTreeMap::new();
    m.insert(min_a.to_vec(), IndexShard::new(pos_a, max_a.to_vec()));
    m.insert(min_b.to_vec(), IndexShard::new(pos_b, max_b.to_vec()));
    m
}

#[test]
fn sharded_no_l0() {
    // Shard A: [b"a", b"l"] at pos 10. Shard B: [b"m", b"z"] at pos 20.
    let shards = two_shard_btree(b"a", b"l", pos(10), b"m", b"z", pos(20));
    let lvls = IndexLevels::sharded(shards.clone());
    assert!(!lvls.is_empty());
    assert!(lvls.is_sharded());
    assert_eq!(lvls.l0(), None);
    assert_eq!(lvls.l1(), None, "L1 slot is vacated when sharded");
    // iter yields shard positions in btree order.
    let collected: Vec<_> = lvls.iter().collect();
    assert_eq!(collected, vec![pos(10), pos(20)]);
    let below: Vec<_> = lvls.iter_below_l0().collect();
    assert_eq!(below, vec![pos(10), pos(20)]);
    // shard_for: tight `[min, max]` check.
    assert_eq!(lvls.shard_for(b"a").map(|s| s.position), Some(pos(10))); // min of A
    assert_eq!(lvls.shard_for(b"f").map(|s| s.position), Some(pos(10))); // inside A
    assert_eq!(lvls.shard_for(b"l").map(|s| s.position), Some(pos(10))); // max of A
    assert_eq!(lvls.shard_for(b"m").map(|s| s.position), Some(pos(20))); // min of B
    assert_eq!(lvls.shard_for(b"z").map(|s| s.position), Some(pos(20))); // max of B
    // Outside any shard's content range:
    assert_eq!(lvls.shard_for(b"").map(|s| s.position), None); // below A.min
    assert_eq!(lvls.shard_for(b"~").map(|s| s.position), None); // above B.max
    assert!(!lvls.is_single_level());
    assert_eq!(lvls.shards(), &shards);
}

#[test]
fn sharded_with_l0_iterates_l0_first() {
    let shards = two_shard_btree(b"a", b"j", pos(10), b"k", b"z", pos(20));
    let lvls = IndexLevels::sharded_with_l0(pos(99), shards);
    assert!(!lvls.is_empty());
    assert!(lvls.is_sharded());
    assert_eq!(lvls.l0(), Some(pos(99)));
    assert_eq!(lvls.l1(), None);
    let collected: Vec<_> = lvls.iter().collect();
    assert_eq!(collected, vec![pos(99), pos(10), pos(20)]);
    let levels_pairs: Vec<_> = lvls.iter_with_level().collect();
    assert_eq!(levels_pairs, vec![(0, pos(99)), (1, pos(10)), (1, pos(20))]);
    let below: Vec<_> = lvls.iter_below_l0().collect();
    assert_eq!(below, vec![pos(10), pos(20)]);
}

#[test]
fn shard_for_returns_none_when_not_sharded() {
    let lvls = IndexLevels::promoted(pos(1));
    assert!(!lvls.is_sharded());
    assert!(lvls.shard_for(b"").is_none());
    assert!(lvls.shard_for(b"anything").is_none());
}

#[test]
fn shard_for_iter_forward_paths() {
    // Shard A: [b"a", b"j"]. Shard B: [b"m", b"z"].
    let shards = two_shard_btree(b"a", b"j", pos(10), b"m", b"z", pos(20));
    let lvls = IndexLevels::sharded(shards);

    // prev=None → first shard.
    assert_eq!(
        lvls.shard_for_iter_forward(None).map(|s| s.position),
        Some(pos(10))
    );
    // prev below all content → first shard (its min > prev).
    assert_eq!(
        lvls.shard_for_iter_forward(Some(b"")).map(|s| s.position),
        Some(pos(10))
    );
    // prev inside A, before A.max → A (predecessor with max > prev).
    assert_eq!(
        lvls.shard_for_iter_forward(Some(b"e")).map(|s| s.position),
        Some(pos(10))
    );
    // prev == A.max → A has nothing past, skip to B.
    assert_eq!(
        lvls.shard_for_iter_forward(Some(b"j")).map(|s| s.position),
        Some(pos(20))
    );
    // prev in the gap (above A.max, below B.min) → B.
    assert_eq!(
        lvls.shard_for_iter_forward(Some(b"k")).map(|s| s.position),
        Some(pos(20))
    );
    // prev inside B → B.
    assert_eq!(
        lvls.shard_for_iter_forward(Some(b"q")).map(|s| s.position),
        Some(pos(20))
    );
    // prev == B.max → cell exhausted.
    assert!(lvls.shard_for_iter_forward(Some(b"z")).is_none());
    // prev above everything → cell exhausted.
    assert!(lvls.shard_for_iter_forward(Some(b"~")).is_none());
}

#[test]
fn shard_for_iter_reverse_paths() {
    let shards = two_shard_btree(b"a", b"j", pos(10), b"m", b"z", pos(20));
    let lvls = IndexLevels::sharded(shards);

    // prev=None → last shard.
    assert_eq!(
        lvls.shard_for_iter_reverse(None).map(|s| s.position),
        Some(pos(20))
    );
    // prev above B.max → B.
    assert_eq!(
        lvls.shard_for_iter_reverse(Some(b"~")).map(|s| s.position),
        Some(pos(20))
    );
    // prev inside B → B (its min < prev).
    assert_eq!(
        lvls.shard_for_iter_reverse(Some(b"q")).map(|s| s.position),
        Some(pos(20))
    );
    // prev == B.min → no shard has min < B.min except A; pick A.
    assert_eq!(
        lvls.shard_for_iter_reverse(Some(b"m")).map(|s| s.position),
        Some(pos(10))
    );
    // prev inside A → A.
    assert_eq!(
        lvls.shard_for_iter_reverse(Some(b"e")).map(|s| s.position),
        Some(pos(10))
    );
    // prev == A.min → no shard has min < A.min → cell exhausted.
    assert!(lvls.shard_for_iter_reverse(Some(b"a")).is_none());
    // prev below A.min → cell exhausted.
    assert!(lvls.shard_for_iter_reverse(Some(b"")).is_none());
}

#[test]
fn sharded_serde_roundtrip() {
    let shards = two_shard_btree(b"a", b"f", pos(7), b"split", b"z", pos(8));
    let lvls = IndexLevels::sharded_with_l0(pos(3), shards);
    let bytes = bincode::serialize(&lvls).unwrap();
    let back: IndexLevels = bincode::deserialize(&bytes).unwrap();
    assert_eq!(back, lvls);
}

#[test]
fn empty_shard_btree_treated_as_unsharded_after_serde() {
    // Default empty shards round-trips fine and behaves like the legacy
    // (unsharded) form.
    let lvls = IndexLevels::single(pos(1));
    let bytes = bincode::serialize(&lvls).unwrap();
    let back: IndexLevels = bincode::deserialize(&bytes).unwrap();
    assert_eq!(back, lvls);
    assert!(!back.is_sharded());
}

#[test]
fn sharded_latest_returns_l0_or_none() {
    let shards = two_shard_btree(b"a", b"j", pos(10), b"m", b"z", pos(20));
    let with_l0 = IndexLevels::sharded_with_l0(pos(99), shards.clone());
    assert_eq!(with_l0.latest(), Some(pos(99)));
    let no_l0 = IndexLevels::sharded(shards);
    assert_eq!(no_l0.latest(), None);
}
