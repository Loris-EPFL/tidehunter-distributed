//! Retirement of archive files and its recovery after crashes.

use super::*;

pub(super) fn archive_retirement_fixture(
    name: &str,
) -> (
    tempdir::TempDir,
    NodeConfig,
    Arc<StorageNode>,
    Vec<crate::distributed::tcp::live_wire::LiveArchiveEntry>,
    crate::distributed::tcp::live_wire::LiveArchiveReady,
) {
    let temp = tempdir::TempDir::new(name).unwrap();
    let (config, node) = live_fencing::open_live(temp.path());
    let Response::LiveLeased(_) = live_fencing::extent_exchange(&node, Request::lease(1)) else {
        panic!("expected live lease");
    };
    let Response::Status(_) = live_fencing::extent_exchange(
        &node,
        Request::Fence {
            epoch: 2,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
    ) else {
        panic!("expected fence status");
    };
    node.stop_file_preparers_for_test();
    let geometry = LiveQueueGeometry::default();
    let Response::LiveArchiveReady(ready) = live_fencing::extent_exchange(
        &node,
        Request::OpenLiveArchive {
            epoch: 2,
            geometry,
            archive_shards: 1,
            write_geometry: geometry,
        },
    ) else {
        panic!("expected archive ready");
    };
    let Response::LiveArchiveMap(page) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveMapPage {
            epoch: 2,
            map_revision: ready.map_revision,
            after: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive page");
    };
    (temp, config, node, page.entries, ready)
}

pub(super) fn archive_retirement_victims(
    entries: &[crate::distributed::tcp::live_wire::LiveArchiveEntry],
    wal_file_bytes: u64,
) -> (
    Vec<crate::distributed::tcp::live_wire::ArchiveRetirementVictim>,
    Vec<crate::distributed::storage::RetireProof>,
) {
    let victims = entries
        .iter()
        .map(
            |entry| crate::distributed::tcp::live_wire::ArchiveRetirementVictim {
                generation: entry.generation,
                file_index: entry.file_index,
            },
        )
        .collect();
    let proofs = entries
        .iter()
        .map(|entry| crate::distributed::storage::RetireProof {
            file_start: entry.file_index * wal_file_bytes,
            inode: None,
            seal_generation: None,
        })
        .collect();
    (victims, proofs)
}
