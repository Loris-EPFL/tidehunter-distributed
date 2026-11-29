//! The Sui `objects` compactor over a hybrid coordinator cell.
//!
//! The validator keyspace is `ObjectID || version` with a 40-byte fixed index
//! key, and the compactor keeps the newest version of each `ObjectID`. The
//! compactor runs at index flush, in the same pass as the native engine. This
//! test writes several versions of one object over the real five-node TCP
//! fixture, forces a snapshot pass, and checks the flushed cell index and the
//! reads it serves after a reopen.

use super::pipeline_tests::Fixture;
use super::*;
use crate::key_shape::{KeySpaceConfig, KeyType};
use std::collections::HashSet;

const KEYSPACE: KeySpace = KeySpace(0);
const OBJECT_ID: [u8; 32] = [7; 32];
const OBJECT_KEY_LEN: usize = 40;

/// The Sui `objects` compactor: keys sort by `ObjectID || version`, so a
/// reverse pass keeps the first key of each `ObjectID` run, the newest version.
fn objects_compactor(iter: &mut dyn DoubleEndedIterator<Item = &Bytes>) -> HashSet<Bytes> {
    let mut retain = HashSet::new();
    let mut previous: Option<&[u8]> = None;
    for key in iter.rev() {
        if previous == Some(&key[..OBJECT_ID.len()]) {
            continue;
        }
        previous = Some(&key[..OBJECT_ID.len()]);
        retain.insert(key.clone());
    }
    retain
}

fn object_key(version: u64) -> [u8; OBJECT_KEY_LEN] {
    let mut key = [0u8; OBJECT_KEY_LEN];
    key[..OBJECT_ID.len()].copy_from_slice(&OBJECT_ID);
    key[OBJECT_ID.len()..].copy_from_slice(&version.to_be_bytes());
    key
}

fn put(version: u64, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KEYSPACE,
        key: object_key(version).to_vec().into(),
        value: vec![value; 32].into(),
    }
}

#[test]
fn a_flushed_objects_cell_keeps_only_the_newest_version() {
    const VERSIONS: u64 = 5;
    let shape = KeyShape::new_single_config(
        OBJECT_KEY_LEN,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_compactor(Box::new(objects_compactor)),
    );
    let mut fixture = Fixture::new_with_shape(128, shape);
    // Force every dirty cell into the next snapshot pass; the default
    // threshold admits only cells that are many gigabytes behind.
    fixture.config.index.snapshot_unload_threshold = 0;
    // The stored region covers only the durable prefix. The synchronous tier
    // makes each acknowledgement durable, so the pass covers every version and
    // the reopen has no older WAL entry to replay over the compacted cell.
    let fixture = fixture.synchronous();
    let db = fixture.open();
    for version in 1..=VERSIONS {
        db.write_batch(fixture.operation(0, version), vec![put(version, version as u8)])
            .expect("write one object version");
    }
    db.drain().expect("publish every version");
    for version in 1..=VERSIONS {
        assert!(
            db.core
                .table
                .get(KEYSPACE, &object_key(version), db.core.table.current())
                .expect("read the live index")
                .is_some(),
            "version {version} must be in the index before the flush"
        );
    }
    db.flush_index().expect("run one index snapshot pass");
    db.shutdown().expect("shut the coordinator down cleanly");
    drop(db);

    // A reopen loads the flushed cell index; the dirty overlay is gone.
    let mut db = fixture.open();
    for version in 1..VERSIONS {
        assert!(
            db.core
                .table
                .get(KEYSPACE, &object_key(version), db.core.table.current())
                .expect("read the flushed index")
                .is_none(),
            "the compactor must drop version {version} from the flushed cell"
        );
        assert!(
            db.get(KEYSPACE, &object_key(version))
                .expect("read an old version")
                .is_none(),
            "a read must not serve the compacted-away version {version}"
        );
    }
    assert!(
        db.get(KEYSPACE, &object_key(VERSIONS))
            .expect("read the newest version")
            .is_some(),
        "a read must serve the newest version"
    );
    db.shutdown().expect("shut the reopened coordinator down cleanly");
    drop(db);
}
