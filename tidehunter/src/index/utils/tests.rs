use super::*;
use crate::wal::position::WalPosition;

fn k(bytes: &[u8]) -> Bytes {
    Bytes::from(bytes.to_vec())
}

#[test]
fn merge_all_none() {
    assert_eq!(
        merge_levels_next_entry::<WalPosition, _>(vec![None, None, None], Direction::Forward,),
        NextEntryResult::<WalPosition>::NotFound
    );
}

#[test]
fn merge_single_source() {
    let pos = WalPosition::test_value(5);
    let result =
        merge_levels_next_entry(vec![None, Some((k(&[3]), pos)), None], Direction::Forward);
    assert_eq!(result, NextEntryResult::Found(k(&[3]), pos));
}

#[test]
fn merge_two_levels_forward_picks_smaller() {
    let pos = WalPosition::test_value(1);
    // L0 has 5, L1 has 3 — forward picks the smaller (from L1).
    let result = merge_levels_next_entry(
        vec![None, Some((k(&[5]), pos)), Some((k(&[3]), pos))],
        Direction::Forward,
    );
    assert_eq!(result, NextEntryResult::Found(k(&[3]), pos));
}

#[test]
fn merge_two_levels_backward_picks_larger() {
    let pos = WalPosition::test_value(1);
    let result = merge_levels_next_entry(
        vec![None, Some((k(&[5]), pos)), Some((k(&[3]), pos))],
        Direction::Backward,
    );
    assert_eq!(result, NextEntryResult::Found(k(&[5]), pos));
}

#[test]
fn merge_equal_keys_highest_priority_wins() {
    let p0 = WalPosition::test_value(100);
    let p1 = WalPosition::test_value(200);
    // In-memory (priority 0) and L0 (priority 1) both have key 3 — in-memory wins.
    let result = merge_levels_next_entry(
        vec![Some((k(&[3]), p0)), Some((k(&[3]), p1))],
        Direction::Forward,
    );
    assert_eq!(result, NextEntryResult::Found(k(&[3]), p0));
}

#[test]
fn merge_in_memory_tombstone_shadows_disk_hit() {
    let valid = WalPosition::test_value(42);
    let tomb = WalPosition::INVALID;
    // In-memory tombstone on key 3 shadows L0's valid 3.
    let result = merge_levels_next_entry(
        vec![Some((k(&[3]), tomb)), Some((k(&[3]), valid))],
        Direction::Forward,
    );
    assert_eq!(result, NextEntryResult::SkipDeleted(k(&[3])));
}

#[test]
fn merge_l0_tombstone_shadows_l1_hit() {
    let valid = WalPosition::test_value(42);
    let tomb = WalPosition::INVALID;
    // L0 tombstone on key 3 shadows L1's valid 3 (no in-memory).
    let result = merge_levels_next_entry(
        vec![None, Some((k(&[3]), tomb)), Some((k(&[3]), valid))],
        Direction::Forward,
    );
    assert_eq!(result, NextEntryResult::SkipDeleted(k(&[3])));
}

#[test]
fn merge_disjoint_keys_tombstone_on_larger() {
    let valid = WalPosition::test_value(42);
    let tomb = WalPosition::INVALID;
    // L0 has a tombstone on key 5; L1 has valid key 3. Forward: pick 3.
    // L0's tombstone on 5 does not shadow L1's 3.
    let result = merge_levels_next_entry(
        vec![None, Some((k(&[5]), tomb)), Some((k(&[3]), valid))],
        Direction::Forward,
    );
    assert_eq!(result, NextEntryResult::Found(k(&[3]), valid));
}
