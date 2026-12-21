use super::*;
use crate::distributed::tcp::live_wire::ArchiveShardState;
use crate::distributed::tcp::tests::{config, metrics};
use std::collections::BTreeMap;

fn archive_state(entries: usize) -> LiveArchiveState {
    let shards = entries.div_ceil(1024);
    let shard_meta: Vec<LiveArchiveShard> = (0..shards)
        .map(|shard| LiveArchiveShard {
            shard: shard as u32,
            nqn: format!(
                "nqn.2026-01.local.tidehunter:test:sub-arch-0000000000000002-s{shard:04x}"
            ),
            address: "127.0.0.1".into(),
            service: 4420,
            transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
            geometry: LiveQueueGeometry::default(),
            paths: 1,
            allocated_namespaces: 1024,
            live_namespaces: 1024,
            state: ArchiveShardState::Active,
        })
        .collect();
    let entries = (0..entries)
        .map(|index| LiveArchiveEntry {
            generation: 1,
            file_index: index as u64,
            shard: (index / 1024) as u32,
            archive_nqn: shard_meta[index / 1024].nqn.clone(),
            nsid: (index % 1024) as u32 + 1,
            uuid: [index as u8; 16],
            bytes: 4096,
            readonly: true,
        })
        .collect();
    LiveArchiveState {
        epoch: 2,
        map_revision: 1,
        shards: shard_meta,
        entries,
        status_revision: 0,
        retired: BTreeMap::new(),
        pending: BTreeMap::new(),
    }
}

#[test]
fn archive_page_pages_more_than_1024_files_under_a_small_frame() {
    let temp = tempdir::TempDir::new("archive-page-small-frame").unwrap();
    let mut inventory = NodeInventory::open(config(&temp.path().join("node")), metrics()).unwrap();
    inventory.live_archive = Some(archive_state(1025));
    let mut after = None;
    let mut seen = 0usize;
    let mut pages = 0usize;
    loop {
        let page = inventory
            .live_archive_page(2, 1, after, 256, 1024)
            .expect("a 1024-byte frame must carry at least one archive entry");
        pages += 1;
        assert!(
            !page.entries.is_empty(),
            "a non-final page must carry entries"
        );
        assert_eq!(
            page.shards.len(),
            2,
            "every page carries the shard metadata"
        );
        assert!(
            page.entries.iter().all(|entry| entry.readonly),
            "archive entries are read-only"
        );
        assert!(
            page.entries
                .iter()
                .all(|entry| entry.archive_nqn == page.shards[entry.shard as usize].nqn),
            "each entry names its shard NQN"
        );
        seen += page.entries.len();
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    assert_eq!(seen, 1025, "every archived file is paged exactly once");
    assert!(pages > 1, "a 1024-byte frame must split the snapshot");
}

#[test]
fn archive_page_refuses_a_frame_too_small_for_one_entry() {
    let temp = tempdir::TempDir::new("archive-page-too-small").unwrap();
    let mut inventory = NodeInventory::open(config(&temp.path().join("node")), metrics()).unwrap();
    inventory.live_archive = Some(archive_state(1));
    let error = inventory
        .live_archive_page(2, 1, None, 256, 64)
        .expect_err("a frame too small for one entry must be refused");
    assert!(
        error
            .to_string()
            .contains("archive map frame cannot carry one entry"),
        "{error}"
    );
}

#[test]
fn archive_retirement_status_pages_and_bounds_by_frame() {
    let temp = tempdir::TempDir::new("archive-retirement-status").unwrap();
    let mut inventory = NodeInventory::open(config(&temp.path().join("node")), metrics()).unwrap();
    let mut state = archive_state(2);
    state.status_revision = 2;
    state.retired.insert(
        (1, 0),
        (
            crate::distributed::tcp::live_wire::ArchiveRetiredEntry {
                generation: 1,
                file_index: 0,
                nsid: 1,
                state: crate::distributed::tcp::live_wire::ArchiveRetirementState::Retiring,
            },
            1,
        ),
    );
    state.retired.insert(
        (1, 1),
        (
            crate::distributed::tcp::live_wire::ArchiveRetiredEntry {
                generation: 1,
                file_index: 1,
                nsid: 2,
                state: crate::distributed::tcp::live_wire::ArchiveRetirementState::Removed,
            },
            2,
        ),
    );
    inventory.live_archive = Some(state);
    let page = inventory
        .live_archive_retirement_status(2, true, None, None, 1, 1024)
        .expect("one retired entry fits a 1024-byte frame");
    assert_eq!(page.retired.len(), 1);
    assert_eq!(page.next_retired, Some((1, 0)));
    let next = inventory
        .live_archive_retirement_status(2, true, None, page.next_retired, 1, 1024)
        .expect("the second retired entry fits");
    assert_eq!(next.retired.len(), 1);
    assert_eq!(next.retired[0].file_index, 1);
    assert_eq!(next.next_retired, None);
    let incremental = inventory
        .live_archive_retirement_status(2, false, Some(1), None, 256, 1024)
        .expect("incremental status fits");
    assert_eq!(incremental.retired.len(), 1);
    assert_eq!(incremental.retired[0].file_index, 1);
    let error = inventory
        .live_archive_retirement_status(2, true, None, None, 1, 32)
        .expect_err("a frame too small for one entry must be refused");
    assert!(
        error
            .to_string()
            .contains("archive retirement status frame cannot carry one entry"),
        "{error}"
    );
}

#[test]
fn archive_page_rejects_a_stale_revision_and_an_unknown_epoch() {
    let temp = tempdir::TempDir::new("archive-page-revision").unwrap();
    let mut inventory = NodeInventory::open(config(&temp.path().join("node")), metrics()).unwrap();
    inventory.live_archive = Some(archive_state(1));
    assert!(
        inventory.live_archive_page(2, 2, None, 1, 1024).is_err(),
        "a stale map revision must be refused"
    );
    assert!(
        inventory.live_archive_page(3, 1, None, 1, 1024).is_err(),
        "an unknown epoch must be refused"
    );
}
