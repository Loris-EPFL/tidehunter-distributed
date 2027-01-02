//! Background preparation of live files and the preparer threads.

use super::*;

// FIEMAP is Linux only.
#[cfg(target_os = "linux")]
#[test]
fn default_owner_grants_fallocated_files_without_fill() {
    let temp = tempdir::TempDir::new("default-owner-prewrite").unwrap();
    // An owner launch that omits the key gets the default.
    let mut value = serde_yaml::to_value(config(&temp.path().join("node"))).unwrap();
    value.as_mapping_mut().unwrap().remove("wal_prewrite");
    let default = serde_yaml::from_value(value).unwrap();
    let (config, node) = open_live_with(temp.path(), default);
    assert!(config.wal_prewrite);
    // The default (knob-on) owner opens a fresh epoch fallocated, with no
    // whole-file zero fill at open: native leases expose extents without a
    // data fill.
    let (file, _bytes) = leased_wal_file(&node);
    let extents = crate::wal::fiemap::extents(&file, config.partition.fragment_bytes);
    assert!(
        extents.iter().all(|&(_, _, unwritten)| unwritten),
        "the default owner's lease leaves the fragment unwritten, extents: {extents:?}"
    );
}

/// An explicit false prewrite does not change the lease fill: grants never
/// fill a fragment.
#[cfg(target_os = "linux")]
#[test]
fn explicit_false_owner_grants_the_fragment_unwritten() {
    let temp = tempdir::TempDir::new("native-owner-no-fill").unwrap();
    let mut native = config(&temp.path().join("node"));
    native.wal_prewrite = false;
    let (config, node) = open_live_with(temp.path(), native);
    let (file, _bytes) = leased_wal_file(&node);
    let extents = crate::wal::fiemap::extents(&file, config.partition.fragment_bytes);
    assert!(
        extents.iter().all(|&(_, _, unwritten)| unwritten),
        "native-tier fallocation stays unwritten, extents: {extents:?}"
    );
}

#[test]
fn prepared_permanent_export_is_reused_and_identity_checked() {
    let temp = tempdir::TempDir::new("prepared-permanent").unwrap();
    let (_, node) = open_live(temp.path());
    let Response::LiveLeased(first) = extent_exchange(&node, Request::lease(1)) else {
        panic!("lease")
    };
    let log = node.inventory.lock().active(1).unwrap();
    wait_prepared(&log, 1);
    let segment = log.live_segment(1).unwrap();
    let (binding, created) = node
        .with_lifecycle(|inventory, slot| {
            NodeInventory::publish_permanent_segment(
                inventory,
                slot.as_mut().unwrap(),
                &segment,
                false,
            )
        })
        .unwrap();
    assert!(!created);
    let published = log.live_file_preparation_stats().live_files_published;
    // A worker that loses the race to an existing export must not report
    // that it published the binding before the grant.
    node.control_context.publish_prepared_file(
        &log,
        1,
        &AtomicBool::new(false),
        &GateWait::default(),
    );
    assert_eq!(
        log.live_file_preparation_stats().live_files_published,
        published
    );
    let exports = node.with_live_target(|target| target.hooks.namespaces_exposed);
    let mut changed = segment.clone();
    changed.inode += 1;
    assert_eq!(
        node.with_lifecycle(|inventory, slot| {
            NodeInventory::publish_permanent_segment(
                inventory,
                slot.as_mut().unwrap(),
                &changed,
                false,
            )
        })
        .unwrap_err()
        .to_string(),
        "live segment identity or access changed"
    );
    let second = node
        .control_context
        .lease_live_published(
            1,
            LiveGrant::Prelease {
                after: first.extent.token,
            },
        )
        .unwrap();
    // Close both empty extents with their skip markers before crossing.
    for extent in [&first.extent, &second.extent] {
        let mut skip = [0; 4096];
        skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
        fs::OpenOptions::new()
            .write(true)
            .open(&extent.segment.path)
            .unwrap()
            .write_all_at(&skip, extent.start % extent.segment.bytes)
            .unwrap();
        extent_exchange(
            &node,
            Request::AdoptLiveExtent {
                epoch: 1,
                token: extent.token,
                through: extent.start,
                close: true,
            },
        );
    }
    let third = node
        .control_context
        .lease_live_published(
            1,
            LiveGrant::Lease {
                request: rand::random(),
            },
        )
        .unwrap();
    assert_eq!(third.extent.segment.file_index, 1);
    assert_eq!(third.binding, binding);
    // Call the same grant handler directly to exclude a later preparation
    // from the export-count assertion.
    assert_eq!(
        node.with_live_target(|target| target.hooks.namespaces_exposed),
        exports
    );
    drop(log);
    shutdown(&node, 1);
}

#[test]
fn prepared_never_granted_exports_survive_fence_and_seal() {
    for seal in [false, true] {
        let temp = tempdir::TempDir::new("prepared-retirement").unwrap();
        let (_, node) = open_live(temp.path());
        extent_exchange(&node, Request::lease(1));
        let log = node.inventory.lock().active(1).unwrap();
        wait_prepared(&log, 1);
        let owned = node
            .with_live_target(|target| target.stats())
            .unwrap()
            .owned_namespace_count;
        assert_eq!(owned, 2, "the epoch exported both live files");
        drop(log);
        if seal {
            shutdown(&node, 1);
            assert_eq!(node.control.preparer_count(), 0);
            assert_eq!(
                node.with_live_target(|target| target.stats())
                    .unwrap()
                    .owned_namespace_count,
                0
            );
        } else {
            fence(&node, 2).unwrap();
            // A permanent export lives as long as its file: the fence
            // write-protects it instead of removing it. The fenced epoch
            // prepares and exports its own first file, so the count grows
            // by exactly that one.
            let next = node.log_for_test(2);
            wait_prepared(&next, 1);
            drop(next);
            assert_eq!(node.control.preparer_count(), 1);
            assert_eq!(
                node.with_live_target(|target| target.stats())
                    .unwrap()
                    .owned_namespace_count,
                owned + FENCED_FIRST_FILE_EXPORT
            );
        }
    }
}

#[test]
fn final_target_shutdown_joins_a_preparer_parked_on_the_lifecycle_gate() {
    let temp = tempdir::TempDir::new("prepared-final-shutdown").unwrap();
    let (_, node) = open_live(temp.path());
    let log = node.inventory.lock().active(1).unwrap();
    log.lease_live_extent(RequestAuthority { epoch: 1 })
        .unwrap();
    let (entered, entry) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    *node.control.shared.hooks.before_target_shutdown.lock() = Some((entered, resume));
    let owner = node.clone();
    let shutdown = thread::spawn(move || owner.control.finish_live_target_shutdown());
    entry.recv_timeout(PROGRESS_CAP).unwrap();
    // Teardown owns the lifecycle gate before preparation begins, so the
    // worker cannot expose any capability after teardown starts.
    node.control.shared.trigger_file_preparation(&log);
    wait_gate_retry(&node);
    release.send(()).unwrap();
    let stats = shutdown.join().unwrap().unwrap();
    assert_eq!(node.control.preparer_count(), 0);
    assert_eq!(log.live_file_preparation_stats().live_files_published, 0);
    assert_eq!(
        node.with_live_target(|target| target.hooks.namespaces_exposed),
        0
    );
    assert_eq!(stats.owned_namespace_count, 0);
}

/// An owner that restarted over an unsealed epoch has no log for it until the
/// next fence: its final shutdown still removes the targets.
#[test]
fn final_target_shutdown_after_a_restart_without_a_fence() {
    let temp = tempdir::TempDir::new("restart-final-shutdown").unwrap();
    let (config, node) = open_live(temp.path());
    node.with_lifecycle(|inventory, slot| inventory.save_live_target_marker(slot))
        .unwrap();
    drop(node);
    let node = reopen_live(temp.path(), config);
    let stats = node.control.finish_live_target_shutdown().unwrap();
    assert_eq!(stats.owned_namespace_count, 0);
}

#[test]
fn final_target_shutdown_drains_preparers_after_a_join_error() {
    let temp = tempdir::TempDir::new("prepared-shutdown-error").unwrap();
    let (_, node) = open_live(temp.path());
    let log = node.inventory.lock().active(1).unwrap();
    log.lease_live_extent(RequestAuthority { epoch: 1 })
        .unwrap();
    let (entered, entry) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    *node.control.shared.hooks.before_target_shutdown.lock() = Some((entered, resume));
    let owner = node.clone();
    let shutdown = thread::spawn(move || owner.control.finish_live_target_shutdown());
    entry.recv_timeout(PROGRESS_CAP).unwrap();
    node.control.shared.trigger_file_preparation(&log);
    wait_gate_retry(&node);
    let remaining_stopping = {
        let mut slots = node.control.shared.preparers.lock();
        let stopping = slots[0].stopping.clone();
        let (trigger, _receiver) = mpsc::sync_channel(1);
        // Inject a failed earlier worker. The real parked worker must still
        // be stopped and joined before teardown returns that first error.
        slots.insert(
            0,
            PreparerSlot {
                log: log.clone(),
                trigger,
                stopping: Arc::new(AtomicBool::new(false)),
                waiting_for_gate: GateWait::default(),
                worker: thread::spawn(|| panic!("injected preparer failure")),
            },
        );
        stopping
    };
    release.send(()).unwrap();
    let error = shutdown.join().unwrap().unwrap_err();
    assert_eq!(
        error.to_string(),
        "log file preparer panicked; restart required"
    );
    assert!(remaining_stopping.load(Ordering::Acquire));
    assert_eq!(node.control.preparer_count(), 0);
    assert_eq!(log.live_file_preparation_stats().live_files_published, 0);
    assert_eq!(
        node.with_live_target(|target| target.hooks.namespaces_exposed),
        0
    );
}

/// A grant whose export is paused inside a configfs mutation holds only
/// the lifecycle gate: an inventory reader and a stream progress poll on
/// another control worker complete while the export is still paused.
#[test]
fn foreground_work_proceeds_while_a_target_export_is_paused() {
    let temp = tempdir::TempDir::new("paused-target-export").unwrap();
    let (_, node) = open_live(temp.path());
    let (entered, paused) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel::<()>(1);
    let mut armed = true;
    node.with_live_target(|target| {
        target.set_configfs_hook(Box::new(move |_index| {
            if armed {
                armed = false;
                entered.send(()).map_err(io::Error::other)?;
                // `resume` drops on test unwind, so this cannot hang.
                resumed.recv().map_err(io::Error::other)?;
            }
            Ok(())
        }));
    });
    let leasing = {
        let node = node.clone();
        thread::spawn(move || extent_exchange(&node, Request::lease(1)))
    };
    paused.recv_timeout(PROGRESS_CAP).unwrap();
    // The export holds the lifecycle gate across its journal sync...
    assert!(node.control_context.lifecycle.try_lock().is_none());
    // ...and not the inventory.
    let inventory = node
        .inventory
        .try_lock_for(PROGRESS_CAP)
        .expect("inventory is held across a target export");
    assert!(inventory.active(1).is_ok());
    drop(inventory);
    let (completed, completions) = mpsc::sync_channel(1);
    let poll = Request::DurableProgress {
        authority_epoch: 1,
        epoch: 1,
        after: 0,
        max_wait_ms: 0,
        sync: false,
    };
    assert!(command(&node, 2, poll, 4096, &completed).is_ok());
    let response = receive(&completions, 2).response.unwrap();
    assert!(matches!(response, Response::DurableProgress(_)));
    assert!(
        node.control_context.lifecycle.try_lock().is_none(),
        "the stream poll must complete while the export is still paused"
    );
    resume.send(()).unwrap();
    let Response::LiveLeased(_) = leasing.join().unwrap() else {
        panic!("expected lease")
    };
    shutdown(&node, 1);
}

#[test]
fn preparer_retirement_joins_while_the_lifecycle_gate_is_held() {
    for seal in [false, true] {
        let temp = tempdir::TempDir::new("prepared-try-lock").unwrap();
        let (_, node) = open_live(temp.path());
        let log = node.inventory.lock().active(1).unwrap();
        log.lease_live_extent(RequestAuthority { epoch: 1 })
            .unwrap();
        let lifecycle = node.control_context.lifecycle.lock();
        node.control.shared.trigger_file_preparation(&log);
        wait_prepared(&log, 0);
        wait_gate_retry(&node);
        // At this point the worker cannot acquire the gate. Retirement
        // holds the same gate in the real fence and seal paths.
        node.control.shared.retire_syncer(&log).unwrap();
        assert_eq!(node.control.preparer_count(), 0);
        assert_eq!(log.live_file_preparation_stats().live_files_published, 0);
        drop(lifecycle);
        drop(log);
        if seal {
            shutdown(&node, 1);
        } else {
            fence(&node, 2).unwrap();
        }
    }
}

#[test]
fn preparer_export_failure_poison_fences() {
    let temp = tempdir::TempDir::new("prepared-publication-error").unwrap();
    let (config, node) = open_live(temp.path());
    let log = node.inventory.lock().active(1).unwrap();
    log.lease_live_extent(RequestAuthority { epoch: 1 })
        .unwrap();
    // A regular file where the export must create its subsystem makes
    // publication fail after the lease exists.
    let name = crate::distributed::nvmeof::live_storage::wal_export_name(
        crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM,
        config.partition.inventory.database,
        config.partition.partition,
        1,
        0,
    );
    fs::write(temp.path().join("configfs/subsystems").join(&name.nqn), b"").unwrap();
    node.control.shared.trigger_file_preparation(&log);
    wait_prepared(&log, 0);
    let deadline = Instant::now() + PROGRESS_CAP;
    while !node.control_context.poison_pending.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "publication failure did not poison readers"
        );
        thread::yield_now();
    }
    node.control.shared.retire_syncer(&log).unwrap();
    assert!(node.control_context.poison_pending.load(Ordering::Acquire));
    assert!(
        log.lease_live_extent(RequestAuthority { epoch: 1 })
            .is_err()
    );
}
