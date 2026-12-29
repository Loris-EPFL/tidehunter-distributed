use std::path::Path;

use crate::testing::LocalCluster;
use crate::{Axis, BlobId, SliverKey, Store};

const OWNERS: u16 = 3;
const SHARDS: [u16; 3] = [0, 7, 999];

fn blob(index: u8) -> BlobId {
    let mut id = [index.wrapping_mul(37); 32];
    id[31] = index;
    id
}

/// A value that no other key and length gives.
fn value(key: SliverKey, len: usize) -> Vec<u8> {
    let seed = usize::from(key.shard) * 3 + usize::from(key.blob_id[31]) * 5 + key.axis as usize;
    (0..len)
        .map(|index| (index * 31 + index / 4096 + seed) as u8)
        .collect()
}

fn keys(blobs: u8) -> impl Iterator<Item = SliverKey> {
    (0..blobs).flat_map(|index| {
        SHARDS.into_iter().flat_map(move |shard| {
            [Axis::Primary, Axis::Secondary].map(|axis| SliverKey {
                shard,
                axis,
                blob_id: blob(index),
            })
        })
    })
}

fn open(dir: &Path) -> (LocalCluster, Store) {
    let cluster = LocalCluster::start(&dir.join("cluster"), OWNERS).expect("cluster");
    let store = Store::open_local_fixture(&dir.join("coordinator"), cluster.config())
        .expect("open the store");
    (cluster, store)
}

fn reopen(dir: &Path, cluster: LocalCluster, store: Store) -> (LocalCluster, Store) {
    store.close().expect("close");
    drop(cluster);
    open(dir)
}

fn temp() -> tempdir::TempDir {
    tempdir::TempDir::new("walrus-store").expect("scratch directory")
}

fn assert_sliver(store: &Store, key: SliverKey, len: usize) {
    let stored = store.sliver(key).expect("read").expect("present");
    assert!(stored[..] == value(key, len)[..], "{key:?} of {len} bytes");
}

#[test]
fn slivers_and_metadata_survive_a_restart_and_delete_by_blob() {
    let dir = temp();
    let (cluster, store) = open(dir.path());
    for key in keys(4) {
        store.put_sliver(key, value(key, 2048)).expect("put");
    }
    store
        .put_metadata(&blob(1), vec![9; 66_012])
        .expect("metadata");
    let (cluster, store) = reopen(dir.path(), cluster, store);

    for key in keys(4) {
        assert_sliver(&store, key, 2048);
    }
    let ids = [blob(2), blob(9), blob(0)];
    let many = store.slivers(7, Axis::Secondary, &ids).expect("multi get");
    let lens: Vec<_> = many.iter().map(|v| v.as_ref().map(|v| v.len())).collect();
    assert_eq!(lens, [Some(2048), None, Some(2048)]);
    assert!(store.contains_pairs_in_all(&blob(3), &SHARDS).expect("all"));
    assert!(!store.contains_pairs_in_all(&blob(3), &[0, 1]).expect("all"));

    store.delete_blob(&blob(1), &SHARDS).expect("delete");
    let (cluster, store) = reopen(dir.path(), cluster, store);
    assert!(store.metadata(&blob(1)).expect("metadata").is_none());
    for key in keys(4) {
        let present = key.blob_id != blob(1);
        assert_eq!(store.contains_sliver(key).expect("contains"), present);
    }
    store.close().expect("close");
    drop(cluster);
}

#[test]
fn a_dropped_shard_stays_empty_and_the_others_stay_full() {
    let dir = temp();
    let (cluster, store) = open(dir.path());
    store
        .put_slivers(keys(8).map(|key| (key, value(key, 512))))
        .expect("bulk put");
    store.drop_shard(7).expect("drop");
    let check = |store: &Store| {
        for shard in SHARDS {
            let expected = if shard == 7 { 0 } else { 8 };
            for axis in [Axis::Primary, Axis::Secondary] {
                let count = store.count_slivers(shard, axis).expect("count");
                assert_eq!(count, expected, "shard {shard} {axis:?}");
            }
        }
    };
    check(&store);
    let (cluster, store) = reopen(dir.path(), cluster, store);
    check(&store);
    // The shard can be filled again.
    let again = SliverKey {
        shard: 7,
        axis: Axis::Primary,
        blob_id: blob(3),
    };
    store.put_sliver(again, value(again, 100)).expect("put");
    assert_sliver(&store, again, 100);
    store.close().expect("close");
    drop(cluster);
}

/// The largest primary sliver of 1,000 shards, and a bulk write above the
/// batch limit of one frame.
#[test]
fn the_largest_sliver_and_a_split_bulk_write_survive_a_restart() {
    const LARGEST: usize = 667 * 65_534 + 9;
    const PART: usize = 20 * 1024 * 1024;
    let dir = temp();
    let (cluster, store) = open(dir.path());
    let large = SliverKey {
        shard: 0,
        axis: Axis::Primary,
        blob_id: blob(200),
    };
    store
        .put_sliver(large, value(large, LARGEST))
        .expect("largest sliver");
    store
        .put_slivers(keys(1).map(|key| (key, value(key, PART))))
        .expect("bulk put");
    let (cluster, store) = reopen(dir.path(), cluster, store);
    assert_sliver(&store, large, LARGEST);
    for key in keys(1) {
        assert_sliver(&store, key, PART);
    }
    store.close().expect("close");
    drop(cluster);
}

const CRASH_DIR: &str = "WALRUS_STORE_CRASH_DIR";

/// The writer of the test below: it never closes anything.
#[test]
fn crash_writer_child() {
    let Some(dir) = std::env::var_os(CRASH_DIR) else {
        return;
    };
    let (_cluster, store) = open(Path::new(&dir));
    for key in keys(16) {
        store.put_sliver(key, value(key, 4096)).expect("put");
    }
    store.put_metadata(&blob(5), vec![5; 1000]).expect("put");
    std::process::abort();
}

/// Coordinator and storage servers die together without a close.
#[test]
fn confirmed_writes_survive_a_process_crash() {
    let dir = temp();
    let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "tests::crash_writer_child", "--nocapture"])
        .env(CRASH_DIR, dir.path())
        .status()
        .expect("run the writer");
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(6), "the writer aborted: {status}");

    let (cluster, store) = open(dir.path());
    for key in keys(16) {
        assert_sliver(&store, key, 4096);
    }
    assert_eq!(
        store.metadata(&blob(5)).expect("read").expect("present")[..],
        [5; 1000]
    );
    store.close().expect("close");
    drop(cluster);
}
