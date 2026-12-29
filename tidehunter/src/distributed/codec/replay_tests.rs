use super::super::{BatchLimits, BatchVersion};
use super::*;
use crate::key_shape::KeyType;

fn shape() -> KeyShape {
    KeyShape::new_single(4, 1, KeyType::uniform(1))
}

fn batch(mutations: Vec<Mutation>) -> CompleteBatch {
    let limits = BatchLimits {
        max_operations: 8,
        max_encoded_bytes: 1 << 20,
    };
    let version = BatchVersion {
        epoch: 1,
        sequence: 1,
    };
    CompleteBatch::new(&shape(), [1; 16], version, mutations, limits).unwrap()
}

fn put(value: usize) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: b"key1"[..].into(),
        value: vec![7; value].into(),
    }
}

fn delete() -> Mutation {
    Mutation::Delete {
        keyspace: KeySpace(0),
        key: b"key2"[..].into(),
    }
}

fn len(batch: &CompleteBatch) -> u32 {
    u32::try_from(batch.encoded().len()).unwrap()
}

/// The coordinator derives the same positions from the value-free bytes as the
/// owner holds, whatever the value lengths are.
#[test]
fn replay_bytes_keep_the_descriptors_and_keys_but_no_value() {
    let batch = batch(vec![put(4096), delete(), put(0), put(1)]);
    let bytes = batch.replay_bytes();
    assert!(bytes.len() < 100, "no value travels: {}", bytes.len());

    let ReplayBatch::Points(members) = ReplayBatch::decode(&shape(), bytes, len(&batch)).unwrap()
    else {
        panic!("a point batch");
    };
    let descriptors: Vec<_> = members.iter().map(|(descriptor, _)| *descriptor).collect();
    assert_eq!(descriptors, batch.record_descriptors());
    for ((_, replayed), mutation) in members.iter().zip(batch.mutations()) {
        match (replayed, mutation) {
            (
                Mutation::Put { key, value, .. },
                Mutation::Put {
                    key: written_key, ..
                },
            ) => {
                assert_eq!(key, written_key);
                assert!(value.is_empty());
            }
            (replayed, mutation) => assert_eq!(replayed, mutation),
        }
    }
}

/// The value-free bytes an owner sends for replay: per member the record
/// length, the entry length and the native entry without its value.
#[test]
fn golden_replay_bytes_keep_their_layout() {
    let hex =
        |bytes: Vec<u8>| -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() };
    let points = batch(vec![put(3), delete()]);
    assert_eq!(
        hex(points.replay_bytes()),
        concat!(
            "00000013", "00000008", "01000004", "6b657931", // put of `key1`
            "0000000e", "00000006", "0300", "6b657932", // delete of `key2`
        )
    );
    let cell = CellId::Integer(0);
    let range = batch(vec![Mutation::DropCells {
        keyspace: KeySpace(0),
        first_cell: cell.clone(),
        last_cell: cell,
    }]);
    assert_eq!(
        hex(range.replay_bytes()),
        concat!(
            "0000001c",
            "00000014",
            "0600",
            "000000000000000000",
            "000000000000000000",
        )
    );
}

#[test]
fn a_range_clear_replays_as_itself() {
    let cell = CellId::Integer(0);
    let batch = batch(vec![Mutation::DropCells {
        keyspace: KeySpace(0),
        first_cell: cell.clone(),
        last_cell: cell.clone(),
    }]);
    assert_eq!(
        ReplayBatch::decode(&shape(), batch.replay_bytes(), len(&batch)),
        Ok(ReplayBatch::DropCells(KeySpace(0), cell.clone(), cell))
    );
}

/// Positions come from the record lengths, so lengths that do not add up to
/// the receipt's batch length are refused, as is a torn reply.
#[test]
fn replay_bytes_that_disagree_with_the_batch_length_are_refused() {
    let batch = batch(vec![put(16), delete()]);
    let bytes = batch.replay_bytes();
    for batch_len in [len(&batch) - 1, len(&batch) + 1] {
        assert!(ReplayBatch::decode(&shape(), bytes.clone(), batch_len).is_err());
    }
    let torn = bytes[..bytes.len() - 1].to_vec();
    assert!(ReplayBatch::decode(&shape(), torn, len(&batch)).is_err());
}
