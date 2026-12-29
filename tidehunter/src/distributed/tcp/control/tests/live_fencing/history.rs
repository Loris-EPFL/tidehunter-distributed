//! Sealed history: tombstones, replay pages and retention.

use super::*;

#[test]
fn trim_finishes_retired_tombstones_after_owner_restart() {
    use crate::distributed::storage::{RetireProof, RetirementOutcome};
    use crate::distributed::tcp::generation_control::TrimRequest;

    let temp = tempdir::TempDir::new("trim-retired-tombstones").unwrap();
    let root = temp.path();
    let configfs = root.join("configfs");
    let state_dir = root.join("target");
    fs::create_dir(&configfs).unwrap();
    fs::create_dir(&state_dir).unwrap();
    for directory in ["hosts", "ports", "subsystems"] {
        fs::create_dir(configfs.join(directory)).unwrap();
    }
    let mut config = config(&root.join("node"));
    config.partition.fragment_bytes = 16 * 1024;
    config.partition.wal_file_bytes = 32 * 1024;
    config.live_target = Some(LiveTargetConfig {
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        host_nqn: crate::distributed::tcp::host_identity::effective_host_nqn(
            &config.partition.inventory.database,
            config.partition.partition,
        ),
        port_id: 42,
        state_dir: state_dir.clone(),
        commissioning_port_id: 43,
        commissioning_service: 4421,
    });
    let reopen = || {
        StorageNode::bench_open_live_fixture(config.clone(), metrics(), configfs.clone())
            .unwrap()
    };
    let node = reopen();
    fence(&node, 1).unwrap();
    leased_history(&node, &config, 12);
    let log = node.source_log_for_test(2, 1);
    let proofs: Vec<_> = log
        .wal_file_page(None, 256)
        .unwrap()
        .into_iter()
        .map(|file_start| RetireProof {
            file_start,
            inode: None,
            seal_generation: None,
        })
        .collect();
    // Stop after the retirement root and unlink, before target cleanup.
    assert_eq!(
        log.retire_sealed_stream_files(&proofs).unwrap(),
        RetirementOutcome::Completed
    );
    let pending = log.pending_file_retirements();
    let victim = pending
        .iter()
        .filter(|file| file.start != 0)
        .map(|file| log.wal_file_path(file.start))
        .find(|path| {
            node.with_live_target(|target| target.sealed_file(path).unwrap().is_some())
        })
        .expect("a tombstone beyond the first WAL file");
    assert!(
        pending
            .iter()
            .all(|file| !log.wal_file_path(file.start).exists())
    );
    let generation_path = victim.parent().unwrap();
    let sealed = state_dir.join("sealed");
    let (marker, marker_bytes) = fs::read_dir(&sealed)
        .unwrap()
        .find_map(|entry| {
            let path = entry.unwrap().path();
            let bytes = fs::read(&path).unwrap();
            let identity: LiveFileIdentity = serde_json::from_slice(&bytes[4..]).unwrap();
            (identity.path == victim).then_some((path, bytes))
        })
        .unwrap();
    drop(log);
    drop(node);

    let node = reopen();
    fence(&node, 3).unwrap();
    let trim = |authority_generation| {
        Request::TrimGeneration(TrimRequest {
            authority_generation,
            generation: 1,
        })
    };
    fs::write(&marker, b"bad").unwrap();
    let err = node.handle(trim(3), TcpLimits::default()).err().unwrap();
    assert!(
        err.to_string().contains("truncated sealed WAL marker"),
        "{err}"
    );
    assert!(generation_path.is_dir());
    assert_eq!(
        node.source_log_for_test(3, 1).pending_file_retirements(),
        pending
    );
    fs::write(&marker, marker_bytes).unwrap();
    drop(node);

    let node = reopen();
    fence(&node, 4).unwrap();
    assert!(
        matches!(node.handle(trim(4), TcpLimits::default()).unwrap(), Response::TrimGeneration(reply) if reply.generation == 1)
    );
    assert!(!generation_path.exists());
    assert!(!marker.exists());
    assert!(node.with_live_target(|target| target.sealed_file(&victim).unwrap().is_none()));
    shutdown(&node, 4);
}

/// The packed layout's extent tail must not stop the owner's replay page.
///
/// The rehearsal's cycle-1 open failed with `replay source failed: owner
/// replay page: Invalid("replay position is not a frame boundary")`. A
/// packed extent ends its last frame inside a page, pads the page with
/// zeros and places the tail marker at the next page boundary, so the
/// replay scan reached a zero header inside a page. This drives the same
/// request through the owner's control handler with real files: two packed
/// extents, the fence that seals the stream, and one history page from 0
/// across the rollover.
#[test]
fn a_history_page_crosses_a_packed_extent_tail_into_the_successor() {
    use crate::distributed::group::LiveFrame;
    let temp = tempdir::TempDir::new("packed-history-page").unwrap();
    let (config, node) = open_live(temp.path());
    let mut stream = crate::distributed::storage::log_stream(&config.partition);
    stream.epoch = 1;
    let mut sequence = 0u64;
    let mut end = 0;
    let mut leased = lease(&node, 1);
    for extent_index in 0..2 {
        let mut page = vec![0u8; 4096];
        let mut fill = 0usize;
        for _ in 0..2 {
            let frame = LiveFrame::new(
                vec![batch(&config, 1, sequence)],
                config.partition.group_limits,
            )
            .unwrap();
            frame
                .encode_into_at(&stream, leased.extent.start, &mut page, fill)
                .unwrap();
            fill += frame.len();
            sequence += 1;
        }
        assert!(
            fill < 4096,
            "premise: the extent's last frame ends inside a page"
        );
        let extent = &leased.extent;
        let file = fs::OpenOptions::new()
            .write(true)
            .open(&extent.segment.path)
            .unwrap();
        file.write_all_at(&page, extent.start % extent.segment.bytes)
            .unwrap();
        end = extent.start + fill as u64;
        let marker = crate::distributed::group::packed::page_ceil(end);
        if marker < extent.end {
            let mut skip = [0u8; 4096];
            skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
            file.write_all_at(&skip, marker % extent.segment.bytes)
                .unwrap();
        }
        let token = extent.token;
        let Response::LiveAdopted(_) = extent_exchange(
            &node,
            Request::AdoptLiveExtent {
                epoch: 1,
                token,
                through: end,
                close: true,
            },
        ) else {
            panic!("expected adopted history")
        };
        if extent_index == 0 {
            let Response::LiveLeased(next) = extent_exchange(&node, Request::lease(1)) else {
                panic!("expected next lease")
            };
            leased = next;
        }
    }
    // The fence seals epoch 1's stream; the history page below is the
    // owner's recovery read of that sealed stream.
    fence(&node, 2).unwrap();
    let Response::LiveRecovery(page) = extent_exchange(
        &node,
        Request::ReplayLiveWal {
            authority_epoch: 2,
            source_epoch: 1,
            from: live_wire::ReplayCursor::at(0),
            limit: 16,
            require_end: end,
        },
    ) else {
        panic!("expected WAL history page")
    };
    let versions: Vec<u64> = page
        .batches
        .iter()
        .map(|entry| entry.receipt.version.sequence)
        .collect();
    assert_eq!(
        versions,
        vec![0, 1, 2, 3],
        "the history page crosses the packed tail and returns both extents' frames"
    );
    assert!(page.next.is_none(), "the page covers the whole stream");
    shutdown(&node, 2);
}

#[test]
fn retained_history_stays_readonly_and_lifecycle_revocation_allows_retirement() {
    for lifecycle in ["seal", "retire", "final"] {
        let temp = tempdir::TempDir::new("retained-history-lifecycle").unwrap();
        let (config, node) = open_live(temp.path());
        let segment = &leased_history(&node, &config, 1);
        assert!(target_stats(&node).owned_namespace_count > 0);
        node.with_lifecycle(|inventory, slot| {
            let target = slot.as_mut().unwrap();
            assert_eq!(
                NodeInventory::publish_permanent_segment(inventory, target, segment, false)
                    .err()
                    .unwrap()
                    .to_string(),
                "live segment identity or access changed"
            );
            let (binding, created) =
                NodeInventory::publish_permanent_segment(inventory, target, segment, true)
                    .unwrap();
            assert!(!created, "a sealed page reused its existing export");
            assert!(binding.readonly, "a sealed page stayed read-only");
        });
        assert_eq!(
            fence(&node, 1).err().unwrap().to_string(),
            "fencing generation 1 already fenced or sealed (owner high-water 2)"
        );
        match lifecycle {
            "seal" => {
                assert!(matches!(
                    extent_exchange(&node, Request::Seal { epoch: 2 }),
                    Response::Sealed
                ));
                assert!(target_stats(&node).owned_namespace_count > 0);
                fence(&node, 3).unwrap();
                assert!(matches!(
                    extent_exchange(
                        &node,
                        Request::RetireWalFiles {
                            authority_epoch: 3,
                            epoch: 1,
                            files: vec![crate::distributed::storage::RetireProof {
                                file_start: 0,
                                inode: None,
                                seal_generation: None,
                            }],
                            witness: None,
                        }
                    ),
                    Response::Retired(RetirementOutcome::Completed)
                ));
                shutdown(&node, 3);
            }
            "retire" => {
                assert!(matches!(
                    extent_exchange(
                        &node,
                        Request::RetireWalFiles {
                            authority_epoch: 2,
                            epoch: 1,
                            files: vec![crate::distributed::storage::RetireProof {
                                file_start: 0,
                                inode: None,
                                seal_generation: None,
                            }],
                            witness: None,
                        }
                    ),
                    Response::Retired(RetirementOutcome::Completed)
                ));
                shutdown(&node, 2);
            }
            "final" => {
                // Exercise final teardown directly, rather than letting
                // the preceding Seal request do the only revocation.
                let stats = node.control.finish_live_target_shutdown().unwrap();
                assert_eq!(stats.owned_namespace_count, 0);
            }
            _ => unreachable!(),
        }
        assert_eq!(target_stats(&node).owned_namespace_count, 0);
        if lifecycle != "final" {
            assert!(!segment.path.exists(), "retirement must unlink the WAL");
        }
    }
}
