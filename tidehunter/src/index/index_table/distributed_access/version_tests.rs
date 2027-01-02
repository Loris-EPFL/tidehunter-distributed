use super::*;
use crate::index::index_table::IndexEntryKind;
use crate::wal::position::{LastProcessed, WalPosition};

#[test]
fn update_version_moves_a_flat_version_under_a_newer_write() {
    let at = WalPosition::test_value;
    let key = Bytes::from(vec![1u8]);
    let held = LastProcessed::new(20);
    let mut table = IndexTable::<WalPosition>::default();
    table.insert(key.clone(), at(10));
    table.promote_to_flat_unconditionally(held);
    table.insert(key.clone(), at(30));

    assert!(table.update_version(
        &key,
        |version| version.into_wal_position() == at(10),
        |version| *version = WalPosition::tag(at(15), IndexEntryKind::Modified),
    ));
    assert_eq!(table.get_at(&key, held), Some(at(15)));
    assert_eq!(table.get(&key), Some(at(30)));

    table.promote_to_flat_unconditionally(held);
    assert_eq!(table.get_at(&key, held), Some(at(15)));
    assert_eq!(table.get(&key), Some(at(30)));
}
