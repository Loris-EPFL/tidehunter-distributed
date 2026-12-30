//! `IndexTable::apply_update` over a position whose `==` is its *ordering*
//! equality (it orders by version alone) and which also stores an address. A
//! relocation re-point keeps the ordering position and changes only the
//! address, so "did the update change the entry" must be answered physically.

use super::super::*;
use crate::wal::test_position::{LogicalPosition, TestCut};

fn key(n: u8) -> Bytes {
    Bytes::from(vec![n])
}

fn at(ordinal: u64, address: u32) -> LogicalPosition {
    LogicalPosition::new(ordinal, address)
}

/// Writes key 1 at `ordinal` with every cut at or above `settled`.
fn write(table: &mut IndexTable<LogicalPosition>, ordinal: u64, settled: u64) -> WriteOrder {
    table.insert_settled(key(1), at(ordinal, 0), || TestCut(settled))
}

#[test]
fn a_hot_key_stays_at_two_slots_and_a_grown_list_is_given_back() {
    let mut table = IndexTable::<LogicalPosition>::default();
    let slots = |table: &IndexTable<LogicalPosition>| {
        let versions = table.data.get(&key(1)).expect("the key is held");
        (versions.len(), versions.capacity())
    };
    for ordinal in 1..=100 {
        write(&mut table, ordinal, ordinal);
    }
    assert_eq!(slots(&table), (2, 2));
    // A cut held at 100 keeps everything written after it.
    for ordinal in 101..=200 {
        write(&mut table, ordinal, 100);
    }
    assert_eq!(table.data_position_count(), 102);
    write(&mut table, 201, 201);
    let (held, capacity) = slots(&table);
    assert!(held == 2 && capacity <= 4, "{held} in {capacity} slots");
}

/// A batch write applied late, below a version already settled, stays behind
/// it and is dropped with the next write.
#[test]
fn a_stale_write_below_the_settled_version_is_dropped() {
    let settled = TestCut(30);
    let mut table = IndexTable::<LogicalPosition>::default();
    table.insert(key(1), at(20, 200));
    assert_eq!(write(&mut table, 10, settled.0), WriteOrder::Stale);
    assert_eq!(table.get(&[1]), Some(at(20, 200)));
    assert_eq!(table.get_at(&[1], settled), Some(at(20, 200)));
    write(&mut table, 40, settled.0);
    assert_eq!(table.data_position_count(), 2);
    assert_eq!(table.get_at(&[1], settled), Some(at(20, 200)));
}

/// The flush snapshot holds versions the live table dropped since, over flat
/// rows of the same keys: none of the flushed ones comes back.
#[test]
fn unmerge_flushed_after_superseded_versions_were_dropped() {
    let mut live = IndexTable::<LogicalPosition>::default();
    // Flat rows before the snapshot.
    live.insert(key(1), at(1, 0));
    live.insert(key(2), at(2, 0));
    live.promote_to_flat_unconditionally(TestCut(3));
    live.insert(key(1), at(10, 0));
    live.insert(key(1), at(11, 0));
    live.insert(key(3), at(12, 0));
    let original = live.clone();
    // Writes during the flush: the one of key 1 drops 10, superseded by 11.
    write(&mut live, 20, 13);
    live.insert(key(3), at(21, 0));
    assert_eq!(live.data_position_count(), 4);
    live.unmerge_flushed(&original, TestCut(13));
    assert_eq!(live.get(&[1]), Some(at(20, 0)));
    assert_eq!(live.get(&[3]), Some(at(21, 0)));
    assert_eq!(live.get(&[2]), None, "the flushed flat row is removed");
    assert_eq!(live.data_position_count(), 2);
    assert_eq!(live.flat_entry_count(), 0);
}

/// A table whose key `1` (ordinal 10, address 100) is resident in the flat
/// buffer only.
fn table_with_flat_key() -> IndexTable<LogicalPosition> {
    let mut table = IndexTable::<LogicalPosition>::default();
    table.insert(key(1), at(10, 100));
    table.insert(key(2), at(11, 110));
    assert!(
        table.promote_to_flat_force(TestCut(100)),
        "both entries are below the cut and move to flat"
    );
    assert_eq!(table.get(&[1]).map(|p| p.address), Some(100));
    table
}

fn repoint(address: u32) -> impl FnOnce(&mut <LogicalPosition as IndexPosition>::Tagged) {
    move |tagged| {
        let (position, kind) = (tagged.into_update_position(), tagged.kind());
        *tagged = LogicalPosition::new(position.ordinal, address).tag(kind);
    }
}

#[test]
fn flat_resident_repoint_with_unchanged_ordinal_is_applied() {
    let mut table = table_with_flat_key();
    table.apply_update(&[1], repoint(777));
    assert_eq!(
        table.get(&[1]).map(|p| (p.ordinal, p.address)),
        Some((10, 777)),
        "the re-pointed address must be visible to readers"
    );
    assert_eq!(
        table.get(&[2]).map(|p| p.address),
        Some(110),
        "an untouched flat key keeps its address"
    );
}

#[test]
fn flat_resident_noop_update_stays_in_flat() {
    let mut table = table_with_flat_key();
    let data_keys_before = table.total_key_bytes();
    table.apply_update(&[1], |_| {});
    assert_eq!(table.get(&[1]).map(|p| p.address), Some(100));
    assert_eq!(
        table.total_key_bytes(),
        data_keys_before,
        "an unchanged entry is not lifted into the data overlay"
    );
}

#[test]
fn data_resident_repoint_with_unchanged_ordinal_is_applied() {
    let mut table = IndexTable::<LogicalPosition>::default();
    table.insert(key(1), at(10, 100));
    table.apply_update(&[1], repoint(555));
    assert_eq!(
        table.get(&[1]).map(|p| (p.ordinal, p.address)),
        Some((10, 555))
    );
}
