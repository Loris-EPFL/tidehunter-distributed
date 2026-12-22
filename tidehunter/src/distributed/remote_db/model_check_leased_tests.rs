//! Local-file LiveIo exercises the production leased worker, not a kernel target.
use super::*;

use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
use crate::distributed::tcp::LiveClientConfig;
use crate::distributed::test_bounds::PROGRESS_CAP;
use std::fs;

const LEASED_BOUNDARIES: &[&str] = &[
    "write_submitted_to_kernel",
    "leased_frame_completed",
    "leased_receipt_released",
    "leased_adoption_submitted",
    "leased_adoption_completed",
    "leased_extent_switched",
    "publication_before",
    "publication_after",
];
pub(super) fn profile(index: usize) -> LeasedCase {
    assert!(index < 2);
    LeasedCase {
        window_one: index & 1 != 0,
    }
}

pub(super) fn boundaries(_case: &Case) -> Vec<&'static str> {
    LEASED_BOUNDARIES.to_vec()
}

pub(super) fn configure(config: &mut RemoteDatabaseConfig, profile: LeasedCase) {
    config.pin_hash_owner = false;
    config.storage.batch_limits.max_encoded_bytes = 256 * 1024 - 4096;
    config.storage.group_limits.max_encoded_bytes = 256 * 1024 - 8;
    config.storage.group_limits.max_batches = 1;
    config.storage.fragment_bytes = 256 * 1024;
    config.storage.wal_file_bytes = 8 * 1024 * 1024;
    // Recovery pages need one bounded batch per owner (`recovery_page_limit`):
    // 4 MiB holds up to 15 owners at this batch size; 16 owners need more.
    config.max_pending_bytes = (4 * 1024 * 1024).max(config.storage.partitions.len() * 320 * 1024);
    config.owner_append_occupancy = 4;
    config.live_nvme = LiveClientConfig {
        host_nqn: "nqn.2026-01.test:write-model".into(),
        host_id: [1; 16],
        owner_identities: Default::default(),
        max_inflight_requests: 8,
        leased_write_window: profile.window_one.then_some(1),
        max_inflight_bytes: 4 * 1024 * 1024,
        // The fixture shares CPU and disk with every other test process: this
        // is the module's progress cap as a hang guard, not a latency premise.
        connect_timeout_ms: PROGRESS_CAP.as_millis() as u64,
        io_timeout_ms: PROGRESS_CAP.as_millis() as u64,
        lease_ahead: true,
        polled_writes: false,
        queue_geometry: Default::default(),
        archive_io_queues: None,
        archive_queue_size: None,
        archive_read_io_cap: None,
    };
}

pub(super) fn quiesce(clients: &[Arc<Mutex<Client>>]) {
    for client in clients {
        let mut released = Vec::new();
        client
            .lock()
            .settle_leased_extent(&mut released, None)
            .unwrap();
        assert!(released.is_empty(), "gate has unreplied writes");
    }
}

pub(super) fn verify_counts(_profile: LeasedCase, metrics: &LiveNvmeMetrics, directory: &Path) {
    let counts = metrics.snapshot().counts;
    fs::write(
        directory.join("live-counts.json"),
        serde_json::to_vec(&counts).unwrap(),
    )
    .unwrap();
    assert!(counts.leased_frames > 0);
    // Only native writes exist: the control never submits a namespace flush.
    let flushes = write_model::flush_submissions();
    fs::write(directory.join("flush-submissions.txt"), flushes.to_string()).unwrap();
    assert_eq!(flushes, 0, "native writes submitted a namespace flush");
}

/// One seed, uncrashed and crashed at every boundary. One test per seed, so
/// that CI shards can run the seeds apart.
fn seeded_crashes(index: usize) {
    let case = Case::new(
        0x5a17 + index as u64,
        [1, 2, 4][index % 3],
        !index.is_multiple_of(2),
        profile(index),
    );
    run_case(&case);
    for boundary in boundaries(&case) {
        run_case(&Case {
            boundary: boundary.into(),
            ..case.clone()
        });
    }
}

#[test]
fn write_model_leased_seeded_crashes_seed_5a17() {
    seeded_crashes(0);
}

#[test]
fn write_model_leased_seeded_crashes_seed_5a18() {
    seeded_crashes(1);
}

#[test]
fn write_model_leased_reopen_rejects_missing_target_identity() {
    let mut fixture = Fixture::new_with_root(
        tempdir::TempDir::new("write-model-missing-identity").unwrap(),
        1,
        128,
        KeyShape::new_single(4, 8, KeyType::uniform(8)),
        2,
        |config| configure(config, profile(0)),
        |_| {},
    );
    let root = fixture.startups[0].0.root.clone();
    fixture.stop_owners();
    let target = root.join("live-target");
    let identity = target.join("target-id");
    assert!(identity.is_file(), "premise: the target identity exists");
    // Model a marker left by a previous seal. Without its identity witness it
    // must never be adopted, because the owner could then re-expose a fenced
    // file writable.
    fs::write(target.join("sealed/marker"), b"sealed WAL marker").unwrap();
    fs::remove_file(&identity).unwrap();
    let error = fixture.restart_owners().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("target state directory identity changed"),
        "{error}"
    );
    assert!(!identity.exists(), "reopen recreated a missing identity");
}
