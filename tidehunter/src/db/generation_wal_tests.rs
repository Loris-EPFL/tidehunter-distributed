use super::*;
use crate::key_shape::{KeyShapeBuilder, KeyType};
use tempdir::TempDir;

/// After a WAL sync fails during a control-region store, every later
/// store of the `Db` fails too and stores nothing, and a reopen replays
/// from the last control region stored before the failure.
#[test]
fn test_store_after_a_failed_wal_sync_fails() {
    let dir = TempDir::new("test_store_after_failed_sync").unwrap();
    let mut config = Config::small();
    config.wal_generations = 2;
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("test", 8, 1, KeyType::uniform(1));
    let key_shape = builder.build();
    let config = Arc::new(config);
    {
        let db = Db::open(
            dir.path(),
            key_shape.clone(),
            config.clone(),
            Metrics::new(),
        )
        .unwrap();
        let ks = db.ks("test");
        db.insert(ks, 1u64.to_be_bytes().to_vec(), vec![1u8; 100])
            .unwrap();
        db.force_rebuild_control_region().unwrap();
        let stored = db.control_region_store.lock().last_position();
        db.insert(ks, 2u64.to_be_bytes().to_vec(), vec![2u8; 100])
            .unwrap();
        db.store_sync.lock().fail_next_sync = true;
        for attempt in 0..3 {
            assert!(
                db.force_rebuild_control_region().is_err(),
                "store attempt {attempt} after the failed sync"
            );
            assert_eq!(db.control_region_store.lock().last_position(), stored);
        }
        db.wait_for_background_threads_to_finish();
    }
    let db = Db::open(dir.path(), key_shape, config, Metrics::new()).unwrap();
    let ks = db.ks("test");
    for key in [1u64, 2] {
        assert!(
            db.get(ks, &key.to_be_bytes()).unwrap().is_some(),
            "key {key} after the reopen"
        );
    }
    db.force_rebuild_control_region().unwrap();
}

/// A state snapshot takes part in the stores' failure handling: it is
/// refused after a store's WAL sync failed, and once its own WAL sync
/// failed every later store and snapshot fails too.
#[test]
fn test_state_snapshot_after_a_failed_wal_sync_fails() {
    let dir = TempDir::new("test_snapshot_after_failed_sync").unwrap();
    let snapshot = TempDir::new("test_snapshot_after_failed_sync_saved").unwrap();
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("test", 8, 1, KeyType::uniform(1));
    let key_shape = builder.build();
    let config = Arc::new(Config::small());
    for snapshot_fails in [false, true] {
        let db = Db::open(
            dir.path(),
            key_shape.clone(),
            config.clone(),
            Metrics::new(),
        )
        .unwrap();
        let ks = db.ks("test");
        db.insert(ks, 1u64.to_be_bytes().to_vec(), vec![1u8; 100])
            .unwrap();
        db.force_rebuild_control_region().unwrap();
        db.store_sync.lock().fail_next_sync = true;
        if snapshot_fails {
            assert!(
                db.create_state_snapshot(snapshot.path().to_path_buf())
                    .is_err(),
                "the snapshot whose WAL sync fails"
            );
            assert!(
                db.force_rebuild_control_region().is_err(),
                "a store after the snapshot's failed WAL sync"
            );
        } else {
            assert!(
                db.force_rebuild_control_region().is_err(),
                "the store whose WAL sync fails"
            );
        }
        assert!(
            db.create_state_snapshot(snapshot.path().to_path_buf())
                .is_err(),
            "a snapshot after the failed WAL sync (snapshot_fails = {snapshot_fails})"
        );
        db.wait_for_background_threads_to_finish();
    }
}

#[test]
fn test_write_read_and_restart_generation_wal() {
    let dir = TempDir::new("test_generation_wal").unwrap();

    let mut config = Config::small();
    config.wal_generations = 2; // G0 + G1

    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("test", 4, 1, KeyType::uniform(1));
    let key_shape = builder.build();

    let key = b"k001".to_vec();
    let value = b"hello-generation-1".to_vec();

    let pos_g1 = {
        let db = Db::open(
            dir.path(),
            key_shape.clone(),
            Arc::new(config.clone()),
            Metrics::new(),
        )
        .unwrap();

        let pos = db
            .write_to_generation(1, KeySpace(0), key.clone(), value.clone())
            .unwrap();

        // High generation flag bit must be set.
        assert_ne!(pos.offset() >> 63, 0, "G1 position must have gen flag set");
        let gen_bits = db.config.generation_bits();
        assert_eq!(pos.generation(gen_bits), 1);

        let (k, v) = db
            .read_record(pos)
            .unwrap()
            .expect("just-written record must be readable");
        assert_eq!(k.as_ref(), key.as_slice());
        assert_eq!(v.as_ref(), value.as_slice());

        db.wait_for_background_threads_to_finish();
        pos
    };

    // Reopen with the same config and verify the record survives restart.
    let db = Db::open(dir.path(), key_shape, Arc::new(config), Metrics::new()).unwrap();

    let (k, v) = db
        .read_record(pos_g1)
        .unwrap()
        .expect("record must still be readable after restart");
    assert_eq!(k.as_ref(), key.as_slice());
    assert_eq!(v.as_ref(), value.as_slice());
}

/// A position that carries the tombstone sentinel offset with a length
/// other than `INVALID`'s must not be routed: with a side WAL configured
/// the offset decodes as a G1 position, and the read of a file that is
/// not there would report the key as garbage-collected.
#[test]
#[should_panic(expected = "tombstone sentinel offset")]
fn test_value_wal_for_rejects_sentinel_offset() {
    let dir = TempDir::new("test_value_wal_for_sentinel").unwrap();
    let mut config = Config::small();
    config.wal_generations = 2; // G0 + G1
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("test", 4, 1, KeyType::uniform(1));
    let db = Db::open(
        dir.path(),
        builder.build(),
        Arc::new(config),
        Metrics::new(),
    )
    .unwrap();
    let sentinel_offset = WalPosition::new(WalPosition::INVALID.offset(), 0);
    assert!(
        sentinel_offset.is_valid(),
        "not equal to INVALID as a whole"
    );
    let _: (&Wal, WalPosition) = db.value_wal_for(sentinel_offset);
}

/// A position at the tombstone sentinel offset, with a length other than
/// `INVALID`'s, reads as gone, with and without a side WAL: index blobs
/// written by some earlier builds store tombstones that way.
#[test]
fn test_read_of_sentinel_offset_is_none() {
    for wal_generations in [1, 2] {
        let dir = TempDir::new("test_read_of_sentinel_offset").unwrap();
        let mut config = Config::small();
        config.wal_generations = wal_generations;
        let mut builder = KeyShapeBuilder::new();
        builder.add_key_space("test", 4, 1, KeyType::uniform(1));
        let db = Db::open(
            dir.path(),
            builder.build(),
            Arc::new(config),
            Metrics::new(),
        )
        .unwrap();
        for len in [0, 0x3FFF_FFFF] {
            let position = WalPosition::new(WalPosition::INVALID.offset(), len);
            assert!(
                db.read_value_entry(position).unwrap().is_none(),
                "{position:?} with wal_generations = {wal_generations}"
            );
        }
    }
}
