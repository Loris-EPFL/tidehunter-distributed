//! Live owners: extent grants, permanent exports, fencing and recovery over
//! externally written WAL files.

mod exports;
mod fencing;
mod history;
mod preparation;
mod scheduling;

use super::*;
use crate::distributed::group::CompleteGroup;
use crate::distributed::nvmeof::live_storage::LiveWalSegment;
use crate::distributed::nvmeof::live_target::{LiveFileIdentity, LiveTargetManager};
use crate::distributed::nvmeof::{LiveTargetConfig, NvmeofTransport};
use crate::distributed::storage::live_append::LiveGroupDescriptor;
use std::os::unix::fs::FileExt;

/// The owner's key shape, which live groups are built against. The
/// control context no longer keeps a parsed copy (the owner-RPC append
/// handler was its only user).
fn append_shape(node: &StorageNode) -> crate::key_shape::KeyShape {
    crate::key_shape::KeyShape::from_yaml(&node.inventory.lock().config.shape_yaml).unwrap()
}

/// The live frame of `batch` at log offset `offset`. The frame CRC names
/// the offset and the log of the batch's epoch.
pub(in crate::distributed::tcp::control) fn live_frame(
    node: &StorageNode,
    config: &NodeConfig,
    batch: crate::distributed::codec::CompleteBatch,
    offset: u64,
) -> Vec<u8> {
    let mut stream = crate::distributed::storage::log_stream(&config.partition);
    stream.epoch = batch.version().epoch;
    let group = CompleteGroup::new(
        &append_shape(node),
        vec![batch],
        config.partition.batch_limits,
        config.partition.group_limits,
    )
    .unwrap();
    LiveGroupDescriptor::from_group(&group, &stream, offset)
        .unwrap()
        .1
}

// Exercise the actual WAL/control lifecycle with the existing journal-only
// target fixture. This is not evidence of kernel namespace I/O drain.
pub(in crate::distributed::tcp::control) fn open_live(
    root: &std::path::Path,
) -> (NodeConfig, Arc<StorageNode>) {
    open_live_with(root, config(&root.join("node")))
}

fn open_live_with(
    root: &std::path::Path,
    mut config: NodeConfig,
) -> (NodeConfig, Arc<StorageNode>) {
    // A complete 4 KiB live group stays below the native fragment trigger.
    config.partition.fragment_bytes = 16 * 1024;
    config.partition.wal_file_bytes = 32 * 1024;
    let node = StorageNode::open(config.clone(), metrics()).unwrap();
    node.set_durability(DurabilityConfig::default()).unwrap();
    let state_dir = root.join("target");
    let configfs = root.join("configfs");
    fs::create_dir(&state_dir).unwrap();
    fs::create_dir(&configfs).unwrap();
    for directory in ["hosts", "ports", "subsystems"] {
        fs::create_dir(configfs.join(directory)).unwrap();
    }
    let target = LiveTargetManager::open_fixture(
        LiveTargetConfig {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            host_nqn: crate::distributed::tcp::host_identity::effective_host_nqn(
                &config.partition.inventory.database,
                config.partition.partition,
            ),
            port_id: 42,
            state_dir,
            commissioning_port_id: 43,
            commissioning_service: 4421,
        },
        configfs,
    )
    .unwrap();
    node.install_live_target(target).unwrap();
    node.with_lifecycle(|inventory, slot| {
        NodeInventory::fence(inventory, slot, 1, &[], false, |_| Ok(()))
    })
    .unwrap();
    (config, node)
}

/// Lease the first live extent and return its whole WAL file.
#[cfg(target_os = "linux")]
fn leased_wal_file(node: &StorageNode) -> (fs::File, u64) {
    let Response::LiveLeased(leased) = extent_exchange(node, Request::lease(1)) else {
        panic!("expected lease")
    };
    let segment = &leased.extent.segment;
    (fs::File::open(&segment.path).unwrap(), segment.bytes)
}

pub(in crate::distributed::tcp::control) fn wait_prepared(
    log: &crate::distributed::storage::PartitionLog,
    published: u64,
) {
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        let stats = log.live_file_preparation_stats();
        if stats.live_files_prepared >= 1 && stats.live_files_published >= published {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "preparation did not finish: {stats:?}"
        );
        thread::yield_now();
    }
}

fn wait_gate_retry(node: &StorageNode) {
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        // Acquire observes the worker's positive failed-lock signal.
        if node
            .control
            .shared
            .preparers
            .lock()
            .iter()
            .any(|slot| slot.waiting_for_gate.is_blocked())
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "worker did not reach lifecycle gate retry"
        );
        thread::yield_now();
    }
}

/// Two sealed older streams, the retirement of the first held inside its
/// handler, and behind it set aside in this order: a pin release, the
/// second stream's retirement, another pin release (request ids 4, 2, 5
/// behind 1). Returns what resumes the first and the one channel all
/// replies go to, which has room for a duplicate.
fn set_aside_behind_an_older_retirement(
    config: &NodeConfig,
    node: &StorageNode,
) -> (
    mpsc::SyncSender<()>,
    mpsc::SyncSender<reactor::WorkCompletion>,
    mpsc::Receiver<reactor::WorkCompletion>,
) {
    use crate::distributed::storage::{LivePausePoint, RetireProof};

    leased_history(node, config, 1);
    let older = lease(node, 2);
    adopt_leased_frame(node, config, &older, 0, older.extent.start);
    fence_prepared(node, 3);
    let retire = |epoch| Request::RetireWalFiles {
        authority_epoch: 3,
        epoch,
        files: vec![RetireProof {
            file_start: 0,
            inode: None,
            seal_generation: None,
        }],
        witness: None,
    };
    let release = || Request::ReleaseLiveEpochPin {
        epoch: 3,
        token: [7; 16],
    };
    let (entered, resume) = node
        .sealed_log_for_test(1)
        .pause_live(LivePausePoint::RetirementPersistenceLocked);
    let (done, completions) = mpsc::sync_channel(16);
    assert!(command(node, 1, retire(1), 4096, &done).is_ok());
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    assert!(command(node, 4, release(), 1, &done).is_ok());
    assert!(command(node, 2, retire(2), 4096, &done).is_ok());
    assert!(command(node, 5, release(), 1, &done).is_ok());
    let gated: Vec<u64> = node
        .control
        .shared
        .queue
        .lock()
        .gated
        .iter()
        .map(|work| work.id)
        .collect();
    assert_eq!(gated, [4, 2, 5], "the requests behind the retirement");
    (resume, done, completions)
}

/// Write one single-batch frame at `offset` of the open leased extent and
/// adopt it without closing the extent; returns the adopted receipt.
pub(in crate::distributed::tcp::control) fn adopt_leased_frame(
    node: &StorageNode,
    config: &NodeConfig,
    leased: &LiveLeased,
    sequence: u64,
    offset: u64,
) -> Receipt {
    let epoch = leased.extent.segment.epoch;
    let frame = live_frame(node, config, batch(config, epoch, sequence), offset);
    fs::OpenOptions::new()
        .write(true)
        .open(&leased.extent.segment.path)
        .unwrap()
        .write_all_at(&frame, offset % leased.extent.segment.bytes)
        .unwrap();
    let Response::LiveAdopted(_) = extent_exchange(
        node,
        Request::AdoptLiveExtent {
            epoch,
            token: leased.extent.token,
            through: offset + frame.len() as u64,
            close: false,
        },
    ) else {
        panic!("expected adoption")
    };
    let log = node.inventory.lock().active(epoch).unwrap();
    let appended = log.receipt_page(log.receipt_count() - 1, 1).unwrap()[0];
    Receipt {
        id: appended.id(),
        version: appended.version(),
        address: appended.address(),
    }
}

pub(in crate::distributed::tcp::control) fn lease(
    node: &StorageNode,
    epoch: u64,
) -> LiveLeased {
    let Response::LiveLeased(leased) = extent_exchange(node, Request::lease(epoch)) else {
        panic!("expected lease")
    };
    leased
}

pub(in crate::distributed::tcp::control) fn fence(
    node: &StorageNode,
    epoch: u64,
) -> Result<Response, TcpError> {
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(
        command(
            node,
            1,
            Request::Fence {
                epoch,
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
            1,
            &completed
        )
        .is_ok()
    );
    receive(&completions, 1).response
}

pub(in crate::distributed::tcp::control) fn shutdown(node: &StorageNode, epoch: u64) {
    let (completed, completions) = mpsc::sync_channel(1);
    for request in [
        Request::Seal { epoch },
        Request::ShutdownLiveTarget { epoch },
    ] {
        assert!(command(node, 1, request, 1, &completed).is_ok());
        let response = receive(&completions, 1).response.unwrap();
        if let Response::LiveTargetStats(stats) = response {
            assert!(stats.fixture_only);
            assert_eq!(stats.owned_namespace_count, 0);
        } else {
            assert!(matches!(response, Response::Sealed));
        }
    }
}

pub(in crate::distributed::tcp::control) fn leased_history(
    node: &StorageNode,
    config: &NodeConfig,
    extents: usize,
) -> LiveWalSegment {
    let Response::LiveLeased(mut leased) = extent_exchange(node, Request::lease(1)) else {
        panic!("expected leased extent")
    };
    let first = leased.extent.segment.clone();
    for sequence in 0..extents {
        let frame = live_frame(
            node,
            config,
            batch(config, 1, sequence as u64),
            leased.extent.start,
        );
        let file = fs::OpenOptions::new()
            .write(true)
            .open(&leased.extent.segment.path)
            .unwrap();
        let offset = leased.extent.start % leased.extent.segment.bytes;
        file.write_all_at(&frame, offset).unwrap();
        let mut skip = [0; 4096];
        skip[..8].copy_from_slice(crate::crc::CrcFrame::skip_marker().as_ref());
        file.write_all_at(
            &skip,
            crate::distributed::group::packed::page_ceil(offset + frame.len() as u64),
        )
        .unwrap();
        let Response::LiveAdopted(_) = extent_exchange(
            node,
            Request::AdoptLiveExtent {
                epoch: 1,
                token: leased.extent.token,
                through: leased.extent.start + frame.len() as u64,
                close: true,
            },
        ) else {
            panic!("expected adopted history")
        };
        if sequence + 1 < extents {
            let Response::LiveLeased(next) = extent_exchange(node, Request::lease(1)) else {
                panic!("expected next lease")
            };
            leased = next;
        }
    }
    fence_prepared(node, 2);
    first
}

/// Exports the owner holds for a fenced epoch's first file, which the
/// fence prepares and exports in the background. `owned_namespace_count`
/// includes it until that epoch ends.
const FENCED_FIRST_FILE_EXPORT: u64 = 1;

/// Fence `epoch`, then wait until its first prepared file is published,
/// so export counts do not depend on the background preparation's timing.
fn fence_prepared(node: &StorageNode, epoch: u64) {
    fence(node, epoch).unwrap();
    let log = node.log_for_test(epoch);
    wait_prepared(&log, 1);
}

fn target_stats(node: &StorageNode) -> crate::distributed::nvmeof::LiveTargetStats {
    node.with_live_target(|target| target.stats()).unwrap()
}

fn assert_recovered(node: &StorageNode, config: &NodeConfig, receipts: &[Receipt]) {
    let log = node
        .inventory
        .lock()
        .live_recovery_log(2, 1)
        .unwrap()
        .unwrap();
    assert_eq!(log.receipt_count(), receipts.len());
    for (sequence, receipt) in receipts.iter().enumerate() {
        let reference = batch(config, 1, sequence as u64)
            .record_reference(receipt.address, 0)
            .unwrap();
        log.validate_durable_record_reference(&reference).unwrap();
        assert!(matches!(
            log.read_record(&reference).unwrap(),
            crate::distributed::codec::Mutation::Put { key, value, .. }
                if key.as_ref() == b"key1"
                    && value.as_ref() == vec![sequence as u8; 32].as_slice()
        ));
    }
}

pub(in crate::distributed::tcp::control) fn reopen_live(
    root: &std::path::Path,
    mut config: NodeConfig,
) -> Arc<StorageNode> {
    config.live_target = Some(LiveTargetConfig {
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        host_nqn: crate::distributed::tcp::host_identity::effective_host_nqn(
            &config.partition.inventory.database,
            config.partition.partition,
        ),
        port_id: 42,
        state_dir: root.join("target"),
        commissioning_port_id: 43,
        commissioning_service: 4421,
    });
    crate::distributed::tcp::inventory::with_live_target_fixture(root.join("configfs"), || {
        StorageNode::open(config, metrics())
    })
    .unwrap()
}

pub(in crate::distributed::tcp::control) fn extent_exchange(
    node: &StorageNode,
    request: Request,
) -> Response {
    let (completed, completions) = mpsc::sync_channel(1);
    assert!(command(node, 1, request, 4096, &completed).is_ok());
    receive(&completions, 1).response.unwrap()
}
