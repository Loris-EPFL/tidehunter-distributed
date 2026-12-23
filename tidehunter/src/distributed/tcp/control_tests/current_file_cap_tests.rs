//! Current-generation file cap on the background publication path.
use super::*;
use crate::distributed::nvmeof::MAX_CURRENT_FILES_PER_OWNER;
use crate::distributed::nvmeof::live_storage::LiveWalSegment;
use std::io::Write;
use std::os::unix::fs::{FileExt, MetadataExt};

fn segment_for(root: &std::path::Path, config: &NodeConfig, file_index: u64) -> LiveWalSegment {
    let bytes = config.partition.wal_file_bytes;
    let path = root.join(format!("wal-{file_index:016x}"));
    let mut file = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&path)
        .unwrap();
    file.write_all(&vec![0u8; bytes as usize]).unwrap();
    file.sync_all().unwrap();
    let metadata = file.metadata().unwrap();
    LiveWalSegment {
        database: config.partition.inventory.database,
        partition: config.partition.partition,
        epoch: config.partition.inventory.epoch,
        generation: config.partition.inventory.segment_generation,
        file_index,
        path: path.canonicalize().unwrap(),
        bytes,
        device: metadata.dev(),
        inode: metadata.ino(),
        block_size: 4096,
    }
}

#[test]
fn publication_accepts_the_2048th_file_and_refuses_the_2049th() {
    let temp = tempdir::TempDir::new("current-file-cap-publication").unwrap();
    let (config, node) = super::live_fencing::open_live(temp.path());
    node.stop_file_preparers_for_test();
    let before = node
        .with_live_target(|target| target.stats())
        .unwrap()
        .namespaces_exposed;
    let last = MAX_CURRENT_FILES_PER_OWNER - 1;
    let accepted = segment_for(temp.path(), &config, last);
    let (binding, created) = node
        .with_lifecycle(|inventory, slot| {
            NodeInventory::publish_permanent_segment(
                inventory,
                slot.as_mut().unwrap(),
                &accepted,
                false,
            )
        })
        .unwrap();
    assert!(created, "the 2048th file is exported");
    assert_eq!(
        binding.nsid,
        (last % 1024) as u32 + 1,
        "the accepted file keeps its shard NSID"
    );
    let after_accepted = node
        .with_live_target(|target| target.stats())
        .unwrap()
        .namespaces_exposed;
    assert_eq!(
        after_accepted,
        before + 1,
        "the accepted file added one namespace"
    );
    let refused_segment = segment_for(temp.path(), &config, MAX_CURRENT_FILES_PER_OWNER);
    let error = node
        .with_lifecycle(|inventory, slot| {
            NodeInventory::publish_permanent_segment(
                inventory,
                slot.as_mut().unwrap(),
                &refused_segment,
                false,
            )
        })
        .unwrap_err();
    assert!(
        error.is_current_file_cap_exhausted(),
        "typed cap refusal: {error}"
    );
    assert_eq!(error.kind(), io::ErrorKind::OutOfMemory);
    assert!(
        error.to_string().starts_with("current file cap exhausted:"),
        "message names the cap: {error}"
    );
    let bindings = node.inventory.lock().live_binding_snapshot();
    assert!(
        bindings
            .iter()
            .all(|((_, file), _, _)| *file != MAX_CURRENT_FILES_PER_OWNER),
        "the refused file has no binding: {bindings:?}"
    );
    let stats = node.with_live_target(|target| target.stats()).unwrap();
    assert_eq!(
        stats.namespaces_exposed, after_accepted,
        "the refused file exported no namespace"
    );
}

#[test]
fn preparer_refuses_the_2049th_file_without_poisoning() {
    let temp = tempdir::TempDir::new("current-file-cap-preparer").unwrap();
    let (config, node) = super::live_fencing::open_live(temp.path());
    node.stop_file_preparers_for_test();
    let before = node
        .with_live_target(|target| target.stats())
        .unwrap()
        .namespaces_exposed;
    let log = node.inventory.lock().active(1).unwrap();
    let epoch_dir = config.root.join("epoch_0000000000000001");
    let refused_path = epoch_dir.join(format!("wal_{:016x}", MAX_CURRENT_FILES_PER_OWNER));
    let mut file = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&refused_path)
        .unwrap();
    file.write_all(&vec![0u8; config.partition.wal_file_bytes as usize])
        .unwrap();
    file.sync_all().unwrap();
    node.control_context.publish_prepared_file(
        &log,
        MAX_CURRENT_FILES_PER_OWNER,
        &AtomicBool::new(false),
        &AtomicBool::new(false),
    );
    let bindings = node.inventory.lock().live_binding_snapshot();
    assert!(
        bindings
            .iter()
            .all(|((_, file), _, _)| *file != MAX_CURRENT_FILES_PER_OWNER),
        "the preparer created no binding for the refused file: {bindings:?}"
    );
    let stats = node.with_live_target(|target| target.stats()).unwrap();
    assert_eq!(
        stats.namespaces_exposed, before,
        "the preparer exported no namespace for the refused file"
    );
    // The refusal is not a fatal I/O error: the log still grants a lease.
    let leased = node
        .control_context
        .lease_live_published(1, None, inventory::InlineExport::Lease)
        .unwrap();
    assert_eq!(
        leased.extent.segment.file_index, 0,
        "the log remains usable after the refusal"
    );
}

#[test]
fn concurrent_publication_cannot_pass_the_cap() {
    let temp = tempdir::TempDir::new("current-file-cap-concurrent").unwrap();
    let (config, node) = super::live_fencing::open_live(temp.path());
    node.stop_file_preparers_for_test();
    let before = node
        .with_live_target(|target| target.stats())
        .unwrap()
        .namespaces_exposed;
    let refused_segment = segment_for(temp.path(), &config, MAX_CURRENT_FILES_PER_OWNER);
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let mut workers = Vec::new();
    for _ in 0..8 {
        let node = Arc::clone(&node);
        let segment = refused_segment.clone();
        let barrier = Arc::clone(&barrier);
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            node.with_lifecycle(|inventory, slot| {
                NodeInventory::publish_permanent_segment(
                    inventory,
                    slot.as_mut().unwrap(),
                    &segment,
                    false,
                )
            })
        }));
    }
    for worker in workers {
        let error = worker.join().unwrap().unwrap_err();
        assert!(
            error.is_current_file_cap_exhausted(),
            "a concurrent publisher past the cap is refused: {error}"
        );
    }
    let bindings = node.inventory.lock().live_binding_snapshot();
    assert!(
        bindings
            .iter()
            .all(|((_, file), _, _)| *file != MAX_CURRENT_FILES_PER_OWNER),
        "no concurrent publisher created a binding: {bindings:?}"
    );
    let stats = node.with_live_target(|target| target.stats()).unwrap();
    assert_eq!(
        stats.namespaces_exposed, before,
        "no concurrent publisher exported a namespace"
    );
}

