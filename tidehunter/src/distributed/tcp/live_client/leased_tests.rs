use super::*;
use crate::distributed::durability::DurabilityConfig;
use crate::distributed::nvmeof::{live_metrics::LiveNvmeMetrics, live_target::LiveTargetManager};
use crate::distributed::tcp::{
    self, Client, NodeConfig, ServeShutdown, StorageNode, TlsFiles, Transport,
};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::write_timeline::WriteTimeline;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

pub(crate) struct Fixture {
    pub(crate) config: NodeConfig,
    pub(crate) node: Arc<StorageNode>,
    pub(crate) metrics: Arc<LiveNvmeMetrics>,
    pub(crate) endpoint: String,
    pub(crate) tls: TlsFiles,
    client_timeout: Duration,
    stop: Arc<ServeShutdown>,
    server: Option<thread::JoinHandle<()>>,
    _temp: tempdir::TempDir,
}

impl Fixture {
    pub(crate) fn new(fragment: u64) -> Self {
        Self::new_with_partitions(fragment, vec![2, 5])
    }

    pub(crate) fn single_partition(fragment: u64) -> Self {
        Self::new_with_partitions(fragment, vec![2])
    }
    pub(crate) fn new_with_partitions(f: u64, parts: Vec<u32>) -> Self {
        Self::new_with_file_extents(f, parts, 2)
    }

    /// One WAL file holds one extent, so the first extent's end is a file end.
    pub(crate) fn new_at_file_end(f: u64) -> Self {
        Self::new_with_file_extents(f, vec![2, 5], 1)
    }

    fn new_with_file_extents(f: u64, parts: Vec<u32>, extents_per_file: u64) -> Self {
        let temp = tempdir::TempDir::new("leased-coordinator").unwrap();
        let mut config = tcp::tests::config(&temp.path().join("node"));
        config.partition.partition = parts[0];
        config.partition.inventory.partitions = parts;
        config.partition.fragment_bytes = f;
        config.partition.wal_file_bytes = f * extents_per_file;
        config.partition.batch_limits.max_encoded_bytes = 8192;
        config.partition.group_limits.max_encoded_bytes = 16376.min(f as usize - 8);
        config.partition.max_batches = 4096;
        config.partition.max_reference_metadata_bytes = 64 * 1024 * 1024;
        // One session setup waits for an owner handshake, never for elapsed
        // time. A test binary runs several fixtures on one machine, so the
        // suite's progress cap bounds a dead peer without failing a loaded
        // one (TST-9); a test that asserts a deadline sets its own.
        Self::open(config, temp, PROGRESS_CAP, None)
    }

    /// A single-partition owner that takes values of up to `value` bytes.
    pub(crate) fn large_values(value: usize) -> Self {
        let temp = tempdir::TempDir::new("leased-large-values").unwrap();
        let mut config = tcp::tests::config(&temp.path().join("node"));
        let group = value.next_multiple_of(4096) + 8192;
        config.partition.partition = 2;
        config.partition.inventory.partitions = vec![2];
        config.partition.fragment_bytes = (group as u64 + 8).next_multiple_of(1 << 20);
        config.partition.wal_file_bytes = 2 * config.partition.fragment_bytes;
        config.partition.batch_limits.max_encoded_bytes = group - 4096;
        config.partition.group_limits.max_encoded_bytes = group;
        config.partition.max_batches = 4096;
        config.partition.max_reference_metadata_bytes = 64 * 1024 * 1024;
        Self::open(config, temp, PROGRESS_CAP, None)
    }

    pub(crate) fn native_geometry() -> Self {
        let temp = tempdir::TempDir::new("leased-native-profile").unwrap();
        let mut config = tcp::tests::config(&temp.path().join("node"));
        config.partition.fragment_bytes = 128 * 1024 * 1024;
        config.partition.wal_file_bytes = 10 * 1024 * 1024 * 1024;
        config.partition.batch_limits.max_encoded_bytes = 64 * 1024 + 1024;
        config.partition.group_limits.max_batches = 16;
        config.partition.group_limits.max_encoded_bytes = 2 * 1024 * 1024;
        config.partition.max_batches = 4096;
        config.partition.max_reference_metadata_bytes = 64 * 1024 * 1024;
        // Debug validation of a full 128 MiB backlog can exceed ten seconds.
        Self::open(config, temp, Duration::from_secs(60), None)
    }

    /// A single-partition owner whose TCP frame is `frame` bytes, smaller than
    /// its largest group.
    pub(crate) fn small_frames(frame: usize) -> Self {
        let temp = tempdir::TempDir::new("leased-small-frames").unwrap();
        let mut config = tcp::tests::config(&temp.path().join("node"));
        config.partition.partition = 2;
        config.partition.inventory.partitions = vec![2];
        config.partition.fragment_bytes = 64 * 1024;
        config.partition.wal_file_bytes = 2 * config.partition.fragment_bytes;
        config.partition.batch_limits.max_operations = 4096;
        config.partition.batch_limits.max_encoded_bytes = 32 * 1024;
        config.partition.group_limits.max_batches = 256;
        config.partition.group_limits.max_encoded_bytes = 64 * 1024 - 8;
        config.partition.max_batches = 4096;
        config.partition.max_reference_metadata_bytes = 64 * 1024 * 1024;
        Self::open(config, temp, PROGRESS_CAP, Some(frame))
    }

    /// `frame` overrides the TCP frame limit, which else holds a whole group.
    fn open(
        config: NodeConfig,
        temp: tempdir::TempDir,
        client_timeout: Duration,
        frame: Option<usize>,
    ) -> Self {
        let node = StorageNode::open(config.clone(), tcp::tests::metrics()).unwrap();
        node.set_durability(DurabilityConfig::default()).unwrap();
        let state_dir = temp.path().join("target");
        let configfs = temp.path().join("configfs");
        std::fs::create_dir(&state_dir).unwrap();
        std::fs::create_dir(&configfs).unwrap();
        for name in ["hosts", "ports", "subsystems"] {
            std::fs::create_dir(configfs.join(name)).unwrap();
        }
        let target = LiveTargetManager::open_fixture(
            super::super::tests::live_fixture_target_config(&config.partition, state_dir),
            configfs,
        )
        .unwrap();
        node.install_live_target(target).unwrap();
        let tls = TlsFiles {
            transport: Transport::TcpTrusted,
            ca: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            server_name: "trusted-test-cluster".into(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let stop = Arc::new(ServeShutdown::new().unwrap());
        let server_node = node.clone();
        let server_stop = stop.clone();
        let server_tls = tls.clone();
        let mut limits = tcp::TcpLimits {
            io_timeout: client_timeout,
            ..Default::default()
        };
        limits.max_frame_bytes = frame.unwrap_or(
            limits
                .max_frame_bytes
                .max(config.partition.group_limits.max_encoded_bytes + 512),
        );
        let server = thread::spawn(move || {
            server_node
                .serve(listener, server_tls, limits, server_stop)
                .unwrap()
        });
        Self {
            _temp: temp,
            config,
            node,
            metrics: LiveNvmeMetrics::new(),
            endpoint,
            tls,
            client_timeout,
            stop,
            server: Some(server),
        }
    }

    pub(crate) fn client(&self) -> Client {
        let shape = crate::key_shape::KeyShape::from_yaml(&self.config.shape_yaml).unwrap();
        Client::connect(
            &self.endpoint,
            &self.tls,
            self.client_timeout,
            self.config.partition.clone(),
            &shape,
        )
        .unwrap()
    }

    pub(crate) fn writer(&self) -> Client {
        let mut client = self.client();
        client.fence_to(1, Vec::new()).unwrap();
        self.configure_writer(&mut client);
        client
    }

    fn configure_writer(&self, client: &mut Client) {
        let group = self.config.partition.group_limits.max_encoded_bytes;
        // A large group needs room for its aligned frame, and time to write it.
        let large = group > 1024 * 1024;
        client
            .configure_live_nvme(
                &LiveClientConfig {
                    polled_writes: false,
                    host_nqn: "nqn.2026-01.test:leased".into(),
                    host_id: [1; 16],
                    owner_identities: Default::default(),
                    leased_write_window: Some(4),
                    max_inflight_requests: 4,
                    max_inflight_bytes: if large {
                        2 * group + 4 * 4096
                    } else {
                        (group + 4096).max(128 * 1024)
                    },
                    connect_timeout_ms: 1000,
                    io_timeout_ms: if large { 30_000 } else { 1000 },
                    queue_geometry: Default::default(),
                    archive_io_queues: None,
                    archive_queue_size: None,
                    archive_read_io_cap: None,
                },
                crate::distributed::remote_db::RemoteDatabaseConfig::MAX_OWNER_APPEND_OCCUPANCY,
            )
            .unwrap();
        client.live_write_local_fixture = true;
        client.set_live_metrics(self.metrics.clone()).unwrap();
    }

    pub(crate) fn batch(&self, sequence: u64) -> tcp::CompleteBatch {
        tcp::tests::batch(&self.config, 1, sequence)
    }

    pub(crate) fn big_batch(&self, sequence: u64) -> tcp::CompleteBatch {
        self.value_batch(sequence, 5000)
    }

    /// A batch whose frame is exactly `pages` blocks, so it shares no block
    /// with a neighbour and frame positions are block multiples.
    pub(crate) fn page_batch(&self, sequence: u64, pages: usize) -> tcp::CompleteBatch {
        let overhead = self.value_batch(sequence, 1).encoded().len() - 1;
        let batch = self.value_batch(sequence, pages * 4096 - 8 - overhead);
        assert_eq!(
            crate::distributed::group::LiveFrame::frame_len_for_batches(std::slice::from_ref(
                &batch
            ))
            .unwrap(),
            pages * 4096
        );
        batch
    }

    /// A batch with one `len`-byte value.
    pub(crate) fn value_batch(&self, sequence: u64, len: usize) -> tcp::CompleteBatch {
        let original = self.batch(sequence);
        crate::distributed::codec::CompleteBatch::new(
            &crate::key_shape::KeyShape::from_yaml(&self.config.shape_yaml).unwrap(),
            original.id().database,
            original.version(),
            vec![crate::distributed::codec::Mutation::Put {
                keyspace: crate::key_shape::KeySpace(0),
                key: b"key1"[..].into(),
                value: vec![sequence as u8; len].into(),
            }],
            self.config.partition.batch_limits,
        )
        .unwrap()
    }

    /// A batch with one 7 KiB value: the fixture's 8192 B batch cap and
    /// 16,376 B group cap admit a frame of two.
    pub(crate) fn wide_batch(&self, sequence: u64) -> tcp::CompleteBatch {
        let original = self.batch(sequence);
        crate::distributed::codec::CompleteBatch::new(
            &crate::key_shape::KeyShape::from_yaml(&self.config.shape_yaml).unwrap(),
            original.id().database,
            original.version(),
            vec![crate::distributed::codec::Mutation::Put {
                keyspace: crate::key_shape::KeySpace(0),
                key: b"key1"[..].into(),
                value: vec![sequence as u8; 7000].into(),
            }],
            self.config.partition.batch_limits,
        )
        .unwrap()
    }
}

/// Owner-side read of `reference` at the owner's serving boundary, the
/// oracle that replaced the removed owner-RPC `Client::read_records` (now a
/// live NVMe-oF read).
///
/// A leased receipt can name bytes the owner has not published yet. This
/// oracle then adopts and persists them before it reads the record.
///
/// A frame in a grant's preleased successor is acknowledged before the owner
/// promotes that successor: with lease-ahead the closing extent's close runs
/// asynchronously while the first frame of the next extent is already written.
/// The strict batch boundary keeps returning `NeedsPersistence` until that
/// close promotes the successor. The production live read resolves the
/// preleased extent directly (`resolve_live_record`), synchronizing its file
/// on the synchronous tier, so the oracle uses that path for this window
/// instead of requiring an adoption the owner cannot perform yet.
pub(crate) fn owner_read(
    fixture: &Fixture,
    reference: &crate::distributed::types::ValueRecordReference,
) -> Vec<crate::distributed::codec::Mutation> {
    use crate::distributed::storage::StorageError;
    let log = fixture.node.log_for_test(1);
    if let Err(error) = log.validate_durable_record_reference(reference) {
        assert!(
            matches!(error, StorageError::NeedsPersistence),
            "the owner rejects record {}: {error}",
            reference.batch_address.offset
        );
        // The covering barrier pair: adopt the leased frames, then publish
        // everything appended. A durable-progress nudge runs this pair on the
        // log's syncer; this test runs it inline to serve the record.
        if let Err(error) = log.self_adopt_live_extent() {
            panic!(
                "the owner cannot adopt record {} before serving it: {error}",
                reference.batch_address.offset
            );
        }
        if let Err(error) = log.persist_live_progress() {
            panic!(
                "the owner cannot persist record {} before serving it: {error}",
                reference.batch_address.offset
            );
        }
    }
    match log.validate_durable_record_reference(reference) {
        Ok(()) => vec![
            log.read_record(reference)
                .expect("the owner reads its record"),
        ],
        Err(StorageError::NeedsPersistence)
            if log.preleased_record_extent_contains_for_test(reference.batch_address) =>
        {
            let lease = log.resolve_live_record(reference).unwrap_or_else(|error| {
                panic!(
                    "the owner cannot resolve live record {}: {error}",
                    reference.batch_address.offset
                )
            });
            let mut bytes = vec![0; lease._plan.member.len];
            std::os::unix::fs::FileExt::read_exact_at(
                lease._plan.member.file.as_ref(),
                &mut bytes,
                lease._plan.member.offset,
            )
            .expect("the owner reads its live member");
            let shape = log.key_shape();
            vec![
                crate::distributed::codec::CompleteBatch::decode_record(
                    shape.as_ref(),
                    reference,
                    bytes.into(),
                )
                .expect("the owner decodes its record"),
            ]
        }
        Err(error) => panic!(
            "the owner still cannot serve record {} after persisting it: {error}",
            reference.batch_address.offset
        ),
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop.stop();
        if let Some(server) = self.server.take() {
            let result = server.join();
            // A Drop must not panic, and a panic that starts here while the
            // test already unwinds aborts the whole test binary. The server
            // panic is reported by its own thread; the test body has already
            // failed.
            assert!(
                thread::panicking() || result.is_ok(),
                "storage listener thread panicked"
            );
        }
    }
}

#[test]
fn configured_client_installs_its_partition_identity() {
    let f = Fixture::single_partition(16384);
    let mut client = f.writer();
    let mut config = client.live_config.clone().unwrap();
    let identity = super::LiveInitiatorIdentity {
        host_nqn: "nqn.2026-01.test:owner-specific".into(),
        host_id: [2; 16],
    };
    config
        .owner_identities
        .insert(client.expected.partition, identity.clone());
    let json = serde_json::to_value(&config).unwrap();
    let key = client.expected.partition.to_string();
    assert_eq!(
        json["owner_identities"][&key]["host_id"],
        serde_json::json!(vec![2; 16])
    );
    let decoded: LiveClientConfig = serde_json::from_value(json).unwrap();
    client
        .configure_live_nvme(
            &decoded,
            crate::distributed::remote_db::RemoteDatabaseConfig::MAX_OWNER_APPEND_OCCUPANCY,
        )
        .unwrap();
    let selected = client.live_config.as_ref().unwrap();
    assert_eq!(selected.host_nqn, identity.host_nqn);
    assert_eq!(selected.host_id, identity.host_id);
    assert!(selected.owner_identities.is_empty());
}

pub(crate) fn leased_latencies(
    counts: &crate::distributed::nvmeof::live_metrics::LiveNvmeCounts,
) -> [(u64, u64); 5] {
    [
        (counts.queue_samples, counts.queue_ns),
        (counts.submit_samples, counts.submit_ns),
        (counts.cq_samples, counts.cq_ns),
        (counts.leased_write_samples, counts.leased_write_ns),
        (counts.extent_switch_samples, counts.extent_switch_ns),
    ]
}

fn write(client: &mut Client, batch: &tcp::CompleteBatch) -> tcp::DurableBatch {
    client
        .submit_and_drain_leased_group(1, vec![batch.clone()], &WriteTimeline::default(), 2)
        .unwrap()[0]
}

/// The first write of a grant asks for its successor. Harvest it, so that the
/// next control exchange is the test's own.
fn write_and_settle(client: &mut Client, batch: &tcp::CompleteBatch) -> tcp::DurableBatch {
    let receipt = write(client, batch);
    client.wait_leased_control(&mut Vec::new(), None).unwrap();
    receipt
}

#[test]
fn polled_leased_frame_and_skip_complete_or_report_unsupported() {
    use crate::distributed::nvmeof::live_io::{LiveIo, LiveIoError};
    use crate::distributed::nvmeof::live_namespace::{LiveNamespace, LiveNamespaceAccess};
    let unsupported = |errno| {
        assert!(
            matches!(errno, Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS)),
            "unexpected polled writer errno: {errno:?}"
        );
        eprintln!("local filesystem or kernel rejects polled writes: errno={errno:?}");
    };
    let unsupported_write = |client: &mut Client, error: super::super::TcpError| {
        assert!(
            error.to_string().starts_with("leased write failed"),
            "unexpected polled writer error: {error}"
        );
        let io = &mut client.live_writer.as_mut().unwrap().io;
        unsupported(io.last_write_errno());
        assert_eq!(io.outstanding(), 0);
        assert!(io.shutdown().unwrap().is_empty());
    };
    {
        let fixture = Fixture::new(16384);
        let mut client = fixture.writer();
        let mut config = client.live_config.clone().unwrap();
        config.polled_writes = true;
        config.queue_geometry.poll_queues = 1;
        client
            .configure_live_nvme(
                &config,
                crate::distributed::remote_db::RemoteDatabaseConfig::MAX_OWNER_APPEND_OCCUPANCY,
            )
            .unwrap();
        let leased = client.lease_live_extent(1).unwrap();
        let path = leased.extent.segment.path.clone();
        let namespace = LiveNamespace::open_local_file(
            &path,
            leased.binding.bytes,
            leased.binding.block_size,
            LiveNamespaceAccess::ReadWrite,
        )
        .unwrap();
        client.install_leased_extent(leased).unwrap();
        // The ordinary local fixture stays interrupt-driven. Replace only
        // this test's queue so it exercises the actual leased completion path.
        client.ensure_leased_queue().unwrap();
        let io = match LiveIo::new(namespace, 4, config.max_inflight_bytes, true) {
            Ok(io) => io,
            Err(LiveIoError::Io(error)) => {
                unsupported(error.raw_os_error());
                return;
            }
            Err(error) => panic!("polled writer setup failed: {error}"),
        };
        client.live_writer.as_mut().unwrap().io = io;
        let batch = fixture.page_batch(0, 1);
        if let Err(error) = client.submit_and_drain_leased_group(
            1,
            vec![batch.clone()],
            &WriteTimeline::default(),
            2,
        ) {
            unsupported_write(&mut client, error);
            return;
        }
        let cursor = client.live_leased.current.as_ref().unwrap().cursor();
        if let Err(error) = client.write_leased_skip() {
            unsupported_write(&mut client, error);
            return;
        }
        client.drain_leased_flights(&mut Vec::new(), None).unwrap();
        assert_eq!(client.live_writer.as_ref().unwrap().io.outstanding(), 0);
        assert_eq!(fixture.metrics.snapshot().counts.completed_write_ops, 2);
        let file = std::fs::File::open(path).unwrap();
        let mut marker = [0; 8];
        std::os::unix::fs::FileExt::read_exact_at(&file, &mut marker, cursor).unwrap();
        assert_eq!(&marker, crate::crc::CrcFrame::skip_marker().as_ref());
        // Local IOPOLL can reject an already-written block at close too,
        // not just ring setup or the first write. Keep the documented
        // unsupported outcome through the final closing skip as well.
        if let Err(error) = client.close_live_writer(&mut Vec::new(), None) {
            unsupported_write(&mut client, error);
            return;
        }
        let log = fixture.node.inventory.lock().active(1).unwrap();
        assert_eq!(log.receipt_count(), 1);
    }
}

#[cfg(all(target_os = "linux", feature = "test-utils"))]
#[test]
fn mapped_residency_probe_accepts_closed_leased_extent() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write(&mut client, &fixture.batch(0));
    let log = fixture.node.inventory.lock().active(1).unwrap();
    assert_eq!(
        log.read_evidence_for_benchmark(true)
            .unwrap_err()
            .to_string(),
        "mapped residency probe unavailable during live writes"
    );
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    assert!(log.read_evidence_for_benchmark(true).is_ok());
}

#[test]
fn leased_acknowledge_cqe_and_match_owner_receipts() {
    {
        let fixture = Fixture::new(16384);
        let mut client = fixture.writer();
        for sequence in 0..3 {
            let batch = fixture.batch(sequence);
            let previous_adoptions = fixture.metrics.snapshot().counts.adoption_sync_exchanges;
            let receipt = write(&mut client, &batch);
            let reference = batch
                .record_reference(receipt.appended().address(), 0)
                .unwrap();
            // No adoption exchange is needed to acknowledge the frame.
            let counts = fixture.metrics.snapshot().counts;
            assert_eq!(
                counts.adoption_async_exchanges + counts.adoption_sync_exchanges,
                previous_adoptions
            );
            assert_eq!(owner_read(&fixture, &reference), batch.mutations());
            client.settle_leased_extent(&mut Vec::new(), None).unwrap();
            let adopted = client.live_leased.current.as_mut().unwrap().adopted;
            assert_eq!(
                adopted.end,
                client.live_leased.current.as_mut().unwrap().written_end
            );
            assert_eq!(adopted.count, sequence + 1);
        }
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(
            (
                counts.extents_leased,
                counts.leased_frames,
                counts.completed_write_ops
            ),
            (1, 3, 3)
        );
        assert_eq!(counts.lease_exchanges, 1);
        assert_eq!(counts.leased_write_samples, 3);
        client.close_leased_extent(&mut Vec::new(), None).unwrap();
        assert!(client.live_leased.current.is_none());
    }
}

#[test]
fn leased_coordinator_crash_recovers_all_acknowledged_frames() {
    {
        let fixture = Fixture::new(16384);
        let mut client = fixture.writer();
        let batches: Vec<_> = (0..3).map(|n| fixture.batch(n)).collect();
        let receipts: Vec<_> = batches
            .iter()
            .map(|batch| write(&mut client, batch))
            .collect();
        assert_eq!(fixture.metrics.snapshot().counts.adoption_sync_exchanges, 0);
        drop(client);
        let mut recovery = fixture.client();
        recovery.fence_to(2, Vec::new()).unwrap();
        let log = fixture
            .node
            .inventory
            .lock()
            .live_recovery_log(2, 1)
            .unwrap()
            .unwrap();
        assert_eq!(log.receipt_count(), receipts.len());
        for (batch, receipt) in batches.iter().zip(receipts) {
            let reference = batch
                .record_reference(receipt.appended().address(), 0)
                .unwrap();
            assert_eq!(log.read_record(&reference).unwrap(), batch.mutations()[0]);
        }
    }
}

#[test]
fn a_sequence_below_the_last_framed_one_stops_the_writer_before_it_writes() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write(&mut client, &fixture.batch(2));
    let written = fixture.metrics.snapshot().counts.completed_write_ops;
    let error = client
        .submit_and_drain_leased_group(1, vec![fixture.batch(1)], &WriteTimeline::default(), 2)
        .expect_err("a lower sequence must not be framed");
    assert!(
        error.to_string().contains("not above the last framed one"),
        "the refusal names the order: {error}"
    );
    assert_eq!(
        fixture.metrics.snapshot().counts.completed_write_ops,
        written
    );
    assert!(client.live_write_failed, "the writer must stay stopped");
}

#[test]
fn leased_duplicate_group_is_rejected_before_lease_or_submission() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    let batch = fixture.batch(0);
    assert!(
        client
            .submit_and_drain_leased_group(
                1,
                vec![batch.clone(), batch],
                &WriteTimeline::default(),
                2
            )
            .is_err()
    );
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!((counts.lease_exchanges, counts.completed_write_ops), (0, 0));
    assert!(client.live_writer.is_none());
}

#[test]
fn leased_group_limit_is_rejected_before_lease_or_buffer() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    client.expected.group_limits.max_encoded_bytes = 32;
    assert!(
        client
            .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &WriteTimeline::default(), 2)
            .is_err()
    );
    assert!(client.live_writer.is_none());
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!((counts.lease_exchanges, counts.completed_write_ops), (0, 0));
}

#[test]
fn leased_async_adoption_accepts_self_adopted_later_prefix() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write_and_settle(&mut client, &fixture.page_batch(0, 1));
    // Capture the same identity used by an asynchronous exchange.
    let pending = PendingAdoption {
        target: PendingTarget::Current,
        through: 4096,
        close: false,
    };
    write(&mut client, &fixture.page_batch(1, 1));
    let current = client.live_leased.current.as_ref().unwrap();
    let token = current.lease.extent.token;
    let epoch = current.lease.extent.segment.epoch;
    // Real owner self-adoption publishes the intermediate boundary.
    let reference = fixture
        .page_batch(1, 1)
        .record_reference(
            crate::distributed::storage::receipt_for(
                &fixture.config.partition,
                &fixture.page_batch(1, 1),
                crate::distributed::storage::member_position(
                    crate::WalPosition::new(4096, 4096),
                    8,
                    &fixture.page_batch(1, 1),
                ),
            )
            .address(),
            0,
        )
        .unwrap();
    owner_read(&fixture, &reference);
    let reply = client.adopt_live_extent(epoch, token, 4096, false).unwrap();
    write(&mut client, &fixture.page_batch(2, 1));
    assert_eq!(reply.adoption.adopted_end, 8192);
    client
        .live_leased
        .current
        .as_mut()
        .unwrap()
        .validate_adoption(pending, &reply)
        .unwrap();
    assert_eq!(
        client.live_leased.current.as_mut().unwrap().prefixes.len(),
        1
    );
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

#[test]
fn leased_extent_switch_writes_skip_and_continues_at_fragment_start() {
    use std::os::unix::fs::FileExt;
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    let first = fixture.page_batch(0, 1);
    let second = fixture.page_batch(1, 2);
    let third = fixture.page_batch(2, 2);
    let receipts = [
        write(&mut client, &first),
        write(&mut client, &second),
        write(&mut client, &third),
    ];
    assert_eq!(
        client
            .live_leased
            .current
            .as_ref()
            .unwrap()
            .lease
            .extent
            .start,
        16384
    );
    assert!(receipts[2].appended().address().offset >= 16384);
    let segment = &client
        .live_leased
        .current
        .as_ref()
        .unwrap()
        .lease
        .extent
        .segment;
    let mut marker = [0u8; 4096];
    std::fs::File::open(&segment.path)
        .unwrap()
        .read_exact_at(&mut marker, 12288)
        .unwrap();
    assert_eq!(&marker[..8], &[255; 8]);
    assert!(marker[8..].iter().all(|b| *b == 0));
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        (
            counts.extents_leased,
            counts.leased_frames,
            counts.leased_skip_markers
        ),
        (2, 3, 1)
    );
    // The switch uses the pre-leased successor: no synchronous owner request.
    assert_eq!(
        (counts.adoption_sync_exchanges, counts.extent_switch_samples),
        (0, 1)
    );
    for (batch, receipt) in [&first, &second, &third].into_iter().zip(receipts) {
        let reference = batch
            .record_reference(receipt.appended().address(), 0)
            .unwrap();
        assert_eq!(owner_read(&fixture, &reference), batch.mutations());
    }
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

#[test]
fn leased_refused_async_submission_records_no_timing() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write_and_settle(&mut client, &fixture.batch(0));
    let deadline = Instant::now() + Duration::from_secs(2);
    assert!(
        client
            .submit_control(&tcp::Request::Stats, deadline)
            .unwrap()
    );
    client.submit_leased_adoption(true).unwrap();
    assert!(!client.leased_adoption_pending());
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(counts.adoption_async_exchanges, 0);
    assert_eq!(counts.adoption_async_samples, 0);
    loop {
        client.progress_session().unwrap();
        if let Some(reply) = client.take_control() {
            reply.unwrap();
            break;
        }
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

#[test]
fn leased_bad_digest_poison_prevents_later_write_or_control() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write(&mut client, &fixture.batch(0));
    client.live_leased.current.as_mut().unwrap().prefixes[0].digest ^= 1;
    assert!(client.settle_leased_extent(&mut Vec::new(), None).is_err());
    let before = fixture.metrics.snapshot().counts;
    assert_eq!(before.adoption_async_samples, 0);
    assert_eq!(before.adoption_settle_samples, 0);
    assert_eq!(before.adoption_history_full_settles, 0);
    assert!(
        client
            .submit_and_drain_leased_group(1, vec![fixture.batch(1)], &WriteTimeline::default(), 2)
            .is_err()
    );
    assert!(client.close_leased_extent(&mut Vec::new(), None).is_err());
    let after = fixture.metrics.snapshot().counts;
    assert_eq!(after.completed_write_ops, before.completed_write_ops);
    assert_eq!(after.metadata_requests, before.metadata_requests);
    assert_eq!(after.adoption_async_samples, 0);
    assert_eq!(after.adoption_settle_samples, 0);
}

#[test]
fn leased_adoption_rejects_shortfall_nonboundary_and_future_offsets() {
    for (through, adopted_end) in [(8192, 4096), (4096, 6144), (4096, 12288)] {
        let fixture = Fixture::new(16384);
        let mut client = fixture.writer();
        write_and_settle(&mut client, &fixture.page_batch(0, 1));
        write(&mut client, &fixture.page_batch(1, 1));
        let current = client.live_leased.current.as_ref().unwrap();
        let mut reply = client
            .adopt_live_extent(1, current.lease.extent.token, 8192, false)
            .unwrap();
        reply.adoption.adopted_end = adopted_end;
        assert!(
            client
                .check_leased_adoption(
                    PendingAdoption {
                        target: PendingTarget::Current,
                        through,
                        close: false,
                    },
                    &reply,
                )
                .is_err()
        );
        assert!(client.live_write_failed);
        let before = fixture.metrics.snapshot().counts.completed_write_ops;
        assert!(
            client
                .submit_and_drain_leased_group(
                    1,
                    vec![fixture.page_batch(2, 1)],
                    &WriteTimeline::default(),
                    2
                )
                .is_err()
        );
        assert_eq!(
            fixture.metrics.snapshot().counts.completed_write_ops,
            before
        );
    }
}

#[test]
fn leased_coordinator_crash_recovers_acknowledged_prefix_and_drops_torn_tail() {
    use std::os::unix::fs::FileExt;
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    let first = fixture.batch(0);
    let receipt = write(&mut client, &first);
    let stream = crate::distributed::storage::log_stream(&fixture.config.partition);
    let frame = |sequence: u64, offset: u64| {
        let group = crate::distributed::group::CompleteGroup::new(
            &client.shape,
            vec![fixture.batch(sequence)],
            fixture.config.partition.batch_limits,
            fixture.config.partition.group_limits,
        )
        .unwrap();
        crate::distributed::nvmeof::live_storage::LiveGroupDescriptor::from_group(
            &group, &stream, offset,
        )
        .unwrap()
        .1
    };
    let current = client.live_leased.current.as_ref().unwrap();
    let (cursor, segment) = (current.cursor(), current.lease.extent.segment.clone());
    // The next frame, torn, and a whole frame after its place.
    let torn = frame(1, cursor);
    let later = frame(2, cursor + torn.len() as u64);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&segment.path)
        .unwrap();
    file.write_all_at(&torn[..torn.len() - 8], cursor % segment.bytes)
        .unwrap();
    file.write_all_at(&later, (cursor + torn.len() as u64) % segment.bytes)
        .unwrap();
    drop(file);
    drop(client); // No settle or close: owner must recover from its WAL.
    let mut recovered = fixture.client();
    recovered.fence_to(2, Vec::new()).unwrap();
    let log = fixture
        .node
        .inventory
        .lock()
        .live_recovery_log(2, 1)
        .unwrap()
        .unwrap();
    assert_eq!(log.receipt_count(), 1);
    let reference = first
        .record_reference(receipt.appended().address(), 0)
        .unwrap();
    assert_eq!(log.read_record(&reference).unwrap(), first.mutations()[0]);
}

#[test]
fn leased_async_timing_counts_only_validated_completion() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write_and_settle(&mut client, &fixture.batch(0));
    client.submit_leased_adoption(true).unwrap();
    client.submit_leased_adoption(true).unwrap();
    let submitted = fixture.metrics.snapshot().counts;
    assert_eq!(submitted.adoption_async_exchanges, 1);
    assert_eq!(submitted.adoption_async_samples, 0);
    client.wait_leased_control(&mut Vec::new(), None).unwrap();
    let completed = fixture.metrics.snapshot().counts;
    assert_eq!(completed.adoption_async_samples, 1);
    assert!(completed.adoption_async_ns > 0);
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    assert_eq!(fixture.metrics.snapshot().counts.adoption_settle_samples, 0);
}

#[test]
fn adoption_queued_behind_an_in_flight_round_records_its_wait() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write_and_settle(&mut client, &fixture.batch(0));
    client.submit_leased_adoption(true).unwrap();
    // A second batch lands while the first round is in flight: its adoption
    // waits behind that round, not behind a busy control slot.
    write(&mut client, &fixture.batch(1));
    client.submit_leased_adoption(true).unwrap();
    let queued = fixture.metrics.snapshot().counts;
    assert_eq!(
        queued.adoption_async_exchanges, 1,
        "one adoption round is in flight"
    );
    assert_eq!(
        queued.adoption_queue_deferrals, 1,
        "the queued request arms one intent"
    );
    assert_eq!(
        queued.adoption_queue_wait_samples, 0,
        "a queued request records its wait only when it submits"
    );
    client.wait_leased_control(&mut Vec::new(), None).unwrap();
    client.submit_leased_adoption(true).unwrap();
    let submitted = fixture.metrics.snapshot().counts;
    assert_eq!(
        submitted.adoption_async_exchanges, 2,
        "the queued request submits after the round completes"
    );
    assert_eq!(submitted.adoption_queue_wait_samples, 1);
    assert!(
        submitted.adoption_queue_wait_ns > 0,
        "the queued request waited behind the round"
    );
}

#[test]
fn leased_history_full_settles_before_another_submission() {
    let fixture = Fixture::new(8 * 1024 * 1024);
    let mut client = fixture.writer();
    assert_eq!(client.live_leased.prefix_buffers[0].capacity(), 1024);
    for sequence in 0..1024 {
        write(&mut client, &fixture.batch(sequence));
    }
    assert_eq!(
        client.live_leased.current.as_mut().unwrap().prefixes.len(),
        1024
    );
    assert_eq!(fixture.metrics.snapshot().counts.adoption_sync_exchanges, 0);
    write(&mut client, &fixture.batch(1024));
    assert_eq!(fixture.metrics.snapshot().counts.adoption_sync_exchanges, 1);
    assert_eq!(
        fixture
            .metrics
            .snapshot()
            .counts
            .adoption_history_full_settles,
        1
    );
    assert_eq!(fixture.metrics.snapshot().counts.adoption_settle_samples, 1);
    assert_eq!(
        client.live_leased.current.as_mut().unwrap().prefixes.len(),
        1
    );
    client.settle_leased_extent(&mut Vec::new(), None).unwrap();
    assert_eq!(fixture.metrics.snapshot().counts.adoption_settle_samples, 2);
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    assert_eq!(
        fixture
            .metrics
            .snapshot()
            .counts
            .adoption_history_full_settles,
        1
    );
    assert_eq!(fixture.metrics.snapshot().counts.adoption_settle_samples, 2);
}

#[test]
fn omitted_optional_keys_default_and_removed_write_mode_is_rejected() {
    assert!(
        LeasedWriter::default()
            .prefix_buffers
            .iter()
            .all(|buffer| buffer.capacity() == 0)
    );
    let value = serde_json::json!({
        "host_nqn": "nqn.2026-01.test:leased", "host_id": vec![1; 16],
        "max_inflight_requests": 4, "max_inflight_bytes": 65536,
        "connect_timeout_ms": 1000, "io_timeout_ms": 1000,
    });
    let config: LiveClientConfig = serde_json::from_value(value.clone()).unwrap();
    assert!(!config.polled_writes);
    for (key, refused) in [
        ("leased_durability", "synchronous"),
        ("leased_sync", "native"),
        ("leased_flush_min_frame_bytes", "native"),
    ] {
        let mut removed = value.clone();
        removed[key] = serde_json::json!(refused);
        let error = serde_json::from_value::<LiveClientConfig>(removed)
            .unwrap_err()
            .to_string();
        assert!(error.contains("was removed"), "{key}: {error}");
    }
    let mut removed = value;
    removed["write_mode"] = serde_json::json!("leased");
    let error = serde_json::from_value::<LiveClientConfig>(removed)
        .unwrap_err()
        .to_string();
    assert!(error.contains("unknown field"), "{error}");
}

#[test]
fn leased_traced_failed_and_short_completions_keep_unknown_write_contract() {
    use crate::distributed::write_timeline::WriteTimelineStage as Stage;
    for result in [-libc::EIO, 2048] {
        let fixture = Fixture::new(16384);
        let mut client = fixture.writer();
        client.leased_test_fail_write(result);
        let timeline = WriteTimeline::default();
        timeline.arm(1, 1).unwrap();
        let batch = fixture.batch(0);
        let sample = timeline.begin(0).unwrap();
        timeline.batch(sample, batch.id().operation, batch.version());
        assert!(
            client
                .submit_and_drain_leased_group(1, vec![batch], &timeline, 2)
                .is_err()
        );
        assert!(client.live_write_failed);
        let export = timeline.finish().unwrap();
        let stages: Vec<_> = export.records[0]
            .events
            .iter()
            .map(|event| event.stage)
            .collect();
        let start = stages
            .iter()
            .position(|stage| *stage == Stage::LiveIoStarted)
            .unwrap();
        assert_eq!(
            &stages[start..],
            &[
                Stage::LiveIoStarted,
                Stage::LiveFrameEncoded,
                Stage::LiveIoSubmitted,
                Stage::LiveIoCompleted,
            ]
        );
        assert_eq!(fixture.metrics.snapshot().counts.unknown_writes, 1);
        let mut failed = client.take_failed_live_writer().unwrap();
        failed.drain_failed().unwrap();
        assert_eq!(failed.io.outstanding(), 0);
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(counts.failed_write_ops, u64::from(result < 0));
        assert_eq!(counts.short_write_ops, u64::from(result == 2048));
    }
}

#[test]
fn leased_failed_short_and_timed_out_writes_are_unknown_and_never_retried() {
    for (result, timeout) in [
        (Some(-libc::EIO), false),
        (Some(2048), false),
        (None, true),
        (Some(-libc::EIO), true),
        (Some(2048), true),
    ] {
        let fixture = Fixture::new(16384);
        let mut client = fixture.writer();
        if let Some(result) = result {
            client.leased_test_fail_write(result);
        }
        if timeout {
            client.leased_test_timeout_write();
        }
        assert!(
            client
                .submit_and_drain_leased_group(
                    1,
                    vec![fixture.batch(0)],
                    &WriteTimeline::default(),
                    2
                )
                .is_err()
        );
        assert!(client.live_write_failed);
        let submitted = client
            .live_writer
            .as_ref()
            .unwrap()
            .io
            .stats()
            .write_requests;
        assert_eq!(submitted, 1);
        assert!(
            client
                .submit_and_drain_leased_group(
                    1,
                    vec![fixture.batch(1)],
                    &WriteTimeline::default(),
                    2
                )
                .is_err()
        );
        assert!(client.settle_leased_extent(&mut Vec::new(), None).is_err());
        assert_eq!(
            client
                .live_writer
                .as_ref()
                .unwrap()
                .io
                .stats()
                .write_requests,
            submitted
        );
        assert_eq!(fixture.metrics.snapshot().counts.unknown_writes, 1);
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(leased_latencies(&counts), [(0, 0); 5]);
        assert_eq!(
            counts.leased_failed_writes,
            u64::from(!timeout && result.is_some_and(|n| n < 0))
        );
        assert_eq!(
            counts.leased_short_writes,
            u64::from(!timeout && result == Some(2048))
        );
        assert_eq!(counts.leased_timed_out_writes, u64::from(timeout));
        let mut failed = client.take_failed_live_writer().unwrap();
        failed.drain_failed().unwrap();
        for retire_again in [false, true] {
            if retire_again {
                failed.drain_failed().unwrap();
            }
            let counts = fixture.metrics.snapshot().counts;
            assert_eq!(leased_latencies(&counts), [(0, 0); 5]);
            assert_eq!(
                counts.failed_write_ops,
                u64::from(result.is_some_and(|n| n < 0))
            );
            assert_eq!(counts.short_write_ops, u64::from(result == Some(2048)));
            assert_eq!(
                counts.short_write_bytes,
                if result == Some(2048) { 2048 } else { 0 }
            );
            assert_eq!(counts.completed_write_ops, u64::from(result.is_none()));
            assert_eq!(
                counts.completed_write_bytes,
                if result.is_none() { 4096 } else { 0 }
            );
        }
    }
}

#[test]
fn leased_error_completion_publishes_completed_counts_before_returning() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    client.leased_test_open_queue();
    client
        .live_writer
        .as_mut()
        .unwrap()
        .io
        .expire_after_submit();
    assert!(
        client
            .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &WriteTimeline::default(), 2)
            .is_err(),
        "a write observed past its deadline fails with an unknown outcome"
    );
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(leased_latencies(&counts), [(0, 0); 5]);
    assert_eq!(
        counts.completed_write_ops, 1,
        "the kernel completed the write before its error completion returned"
    );
    assert_eq!(counts.completed_write_bytes, 4096);
    assert_eq!((counts.failed_write_ops, counts.short_write_ops), (0, 0));
    let mut failed = client.take_failed_live_writer().unwrap();
    failed.drain_failed().unwrap();
}

#[test]
fn leased_client_drop_publishes_late_terminal_counts_without_latency() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    client.leased_test_timeout_write();
    assert!(
        client
            .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &WriteTimeline::default(), 2,)
            .is_err()
    );
    assert_eq!(client.live_writer.as_ref().unwrap().io.outstanding(), 1);
    drop(client);
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(leased_latencies(&counts), [(0, 0); 5]);
    assert_eq!(counts.completed_write_ops, 1);
    assert_eq!(counts.completed_write_bytes, 4096);
    assert_eq!((counts.failed_write_ops, counts.short_write_ops), (0, 0));
}

#[test]
fn leased_rejects_wrong_geometry_without_submitting_a_write() {
    for bad in 0..3 {
        let fixture = Fixture::new(16384);
        let mut client = fixture.writer();
        let mut leased = client.lease_live_extent(1).unwrap();
        match bad {
            0 => leased.extent.start += 1,
            1 => leased.binding.bytes += 4096,
            _ => leased.extent.end += 4096,
        }
        assert!(client.install_leased_extent(leased).is_err());
        assert!(client.live_write_failed);
        assert!(
            client
                .submit_and_drain_leased_group(
                    1,
                    vec![fixture.batch(0)],
                    &WriteTimeline::default(),
                    2
                )
                .is_err()
        );
        assert_eq!(fixture.metrics.snapshot().counts.completed_write_ops, 0);
    }
}

#[test]
fn leased_checks_epoch_before_write() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    assert!(
        client
            .submit_and_drain_leased_group(2, vec![fixture.batch(0)], &WriteTimeline::default(), 2)
            .is_err()
    );
    assert_eq!(fixture.metrics.snapshot().counts.metadata_requests, 0);
}

#[test]
fn polled_writes_require_a_poll_queue() {
    let mut config: LiveClientConfig = serde_json::from_value(serde_json::json!({
        "host_nqn": "nqn.2026-01.test:leased", "host_id": vec![1; 16],
        "max_inflight_requests": 4, "max_inflight_bytes": 65536,
        "connect_timeout_ms": 1000, "io_timeout_ms": 1000,
        "polled_writes": true,
    }))
    .unwrap();
    assert_eq!(
        config.validate(),
        Err("polled live writes require a poll queue")
    );
    config.queue_geometry.poll_queues = 1;
    assert!(config.validate().is_ok());
    config.polled_writes = false;
    config.queue_geometry.poll_queues = 0;
    assert!(config.validate().is_ok());
}

#[test]
fn leased_frame_bytes_equal_the_descriptor_path() {
    let fixture = Fixture::new(16384);
    let client = fixture.writer();
    let batches = vec![fixture.batch(0), fixture.big_batch(1)];
    let stream = crate::distributed::storage::log_stream(&fixture.config.partition);
    let offset = 4096 + 8;
    let group = crate::distributed::group::CompleteGroup::new(
        &client.shape,
        batches.clone(),
        fixture.config.partition.batch_limits,
        fixture.config.partition.group_limits,
    )
    .unwrap();
    let (_, expected) = crate::distributed::nvmeof::live_storage::LiveGroupDescriptor::from_group(
        &group, &stream, offset,
    )
    .unwrap();
    let frame = crate::distributed::group::LiveFrame::new(
        &client.shape,
        batches,
        fixture.config.partition.batch_limits,
        fixture.config.partition.group_limits,
    )
    .unwrap();
    let mut bytes = vec![0xa5; frame.len()];
    frame.encode_into(&stream, offset, &mut bytes).unwrap();
    assert_eq!(bytes, expected);
}

#[test]
fn leased_failed_rollover_skip_does_not_sample_any_latency_stage() {
    for result in [Some(-libc::EIO), Some(2048), None] {
        let fixture = Fixture::new(16384);
        let mut client = fixture.writer();
        write(&mut client, &fixture.page_batch(0, 1));
        // The worker drives the prelease before the submitting turn, so the
        // switch reaches the skip. A late prelease defers instead of blocking
        // (see `lease_ahead_switch_waits_when_prelease_is_late`).
        client.wait_closing_extent(true).unwrap();
        let before = leased_latencies(&fixture.metrics.snapshot().counts);
        if let Some(result) = result {
            client.leased_test_fail_write(result);
        } else {
            client.leased_test_timeout_write();
        }
        assert!(
            client
                .submit_and_drain_leased_group(
                    1,
                    vec![
                        fixture.big_batch(1),
                        fixture.big_batch(2),
                        fixture.big_batch(3)
                    ],
                    &WriteTimeline::default(),
                    2,
                )
                .is_err()
        );
        assert!(client.live_write_failed);
        assert_eq!(
            leased_latencies(&fixture.metrics.snapshot().counts),
            before,
            "a failed rollover skip sampled a latency stage: result={result:?}"
        );
        let mut failed = client.take_failed_live_writer().unwrap();
        failed.drain_failed().unwrap();
        assert_eq!(leased_latencies(&fixture.metrics.snapshot().counts), before);
    }
}

#[test]
fn leased_refused_successor_does_not_sample_extent_switch() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write_and_settle(&mut client, &fixture.page_batch(0, 1));
    // Without a successor the switch asks for one, and the owner refuses the
    // request after the token change.
    client.live_leased.next = None;
    client
        .live_leased
        .current
        .as_mut()
        .unwrap()
        .lease
        .extent
        .token[0] ^= 1;
    assert!(
        client
            .submit_and_drain_leased_group(
                1,
                vec![
                    fixture.big_batch(1),
                    fixture.big_batch(2),
                    fixture.big_batch(3)
                ],
                &WriteTimeline::default(),
                2,
            )
            .is_err()
    );
    let counts = fixture.metrics.snapshot().counts;
    assert!(client.live_write_failed);
    assert_eq!(
        (counts.extent_switch_samples, counts.extent_switch_ns),
        (0, 0)
    );
    // The switch writes its marker only after it has the successor: the first
    // frame is the only write.
    assert_eq!(counts.completed_write_ops, 1);
    assert_eq!(counts.leased_write_samples, 1);
}

#[test]
fn leased_switch_preserves_a_multi_block_zero_suffix() {
    use std::os::unix::fs::FileExt;
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write(&mut client, &fixture.page_batch(0, 1));
    let old_path = client
        .live_leased
        .current
        .as_ref()
        .unwrap()
        .lease
        .extent
        .segment
        .path
        .clone();
    let group = vec![
        fixture.big_batch(1),
        fixture.big_batch(2),
        fixture.big_batch(3),
    ];
    let receipts = client
        .submit_and_drain_leased_group(1, group.clone(), &WriteTimeline::default(), 2)
        .unwrap();
    assert_eq!(
        client
            .live_leased
            .current
            .as_ref()
            .unwrap()
            .lease
            .extent
            .start,
        16384
    );
    let mut suffix = vec![0; 12288];
    std::fs::File::open(old_path)
        .unwrap()
        .read_exact_at(&mut suffix, 4096)
        .unwrap();
    assert_eq!(&suffix[..8], &[255; 8]);
    assert!(suffix[8..].iter().all(|byte| *byte == 0));
    assert_eq!(fixture.metrics.snapshot().counts.leased_skip_markers, 1);
    for (batch, receipt) in group.iter().zip(receipts) {
        let reference = batch
            .record_reference(receipt.appended().address(), 0)
            .unwrap();
        assert_eq!(owner_read(&fixture, &reference), batch.mutations());
    }
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

#[test]
fn leased_lower_through_retry_uses_retired_proof() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write(&mut client, &fixture.page_batch(0, 1));
    write(&mut client, &fixture.page_batch(1, 1));
    client.settle_leased_extent(&mut Vec::new(), None).unwrap();
    assert!(
        client
            .live_leased
            .current
            .as_mut()
            .unwrap()
            .prefixes
            .is_empty()
    );
    let token = client
        .live_leased
        .current
        .as_ref()
        .unwrap()
        .lease
        .extent
        .token;
    let reply = client.adopt_live_extent(1, token, 4096, false).unwrap();
    assert_eq!(
        (reply.adoption.adopted_end, reply.adoption.receipt_count),
        (8192, 2)
    );
    client
        .check_leased_adoption(
            PendingAdoption {
                target: PendingTarget::Current,
                through: 4096,
                close: false,
            },
            &reply,
        )
        .unwrap();
    assert!(
        client
            .live_leased
            .current
            .as_mut()
            .unwrap()
            .prefixes
            .is_empty()
    );
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

#[test]
fn lease_ahead_switch_sends_no_synchronous_owner_request() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write(&mut client, &fixture.page_batch(0, 1));
    client.wait_closing_extent(true).unwrap();
    let before = fixture.metrics.snapshot().counts;
    let receipts = client
        .submit_and_drain_leased_group(
            1,
            vec![
                fixture.big_batch(1),
                fixture.big_batch(2),
                fixture.big_batch(3),
            ],
            &WriteTimeline::default(),
            2,
        )
        .unwrap();
    let after = fixture.metrics.snapshot().counts;
    assert_eq!(
        after.adoption_sync_exchanges,
        before.adoption_sync_exchanges
    );
    assert_eq!(after.extent_switch_waits, 0);
    assert!(client.live_leased.closing.is_some());
    assert_eq!(
        client.live_leased.current.as_ref().unwrap().adopted.count,
        0
    );
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    for (sequence, receipt) in (1..=3).zip(receipts) {
        let batch = fixture.big_batch(sequence);
        let reference = batch
            .record_reference(receipt.appended().address(), 0)
            .unwrap();
        assert_eq!(owner_read(&fixture, &reference), batch.mutations());
    }
}

#[test]
fn lease_ahead_switch_waits_when_prelease_is_late() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write(&mut client, &fixture.page_batch(0, 1));
    assert!(client.live_leased.next.is_none());
    // With no slot in flight the submitting thread drives the adoption step
    // itself, as the serial submit did; the wait is counted.
    client
        .submit_and_drain_leased_group(
            1,
            vec![
                fixture.big_batch(1),
                fixture.big_batch(2),
                fixture.big_batch(3),
            ],
            &WriteTimeline::default(),
            2,
        )
        .unwrap();
    assert_eq!(fixture.metrics.snapshot().counts.extent_switch_waits, 1);
    assert_eq!(fixture.metrics.snapshot().counts.adoption_sync_exchanges, 0);
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    assert_eq!(fixture.node.log_for_test(1).receipt_count(), 4);
}

#[test]
fn lease_ahead_close_releases_unused_preleased_extent() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write(&mut client, &fixture.batch(0));
    client.wait_closing_extent(true).unwrap();
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    assert!(client.live_leased.current.is_none());
    assert!(client.live_leased.closing.is_none());
    assert!(client.live_leased.next.is_none());
    assert!(
        client
            .live_leased
            .prefix_buffers
            .iter()
            .all(|buffer| buffer.capacity() == 1024)
    );
    let next = client.lease_live_extent(1).unwrap();
    assert_eq!(next.extent.start, 32768);
    client.install_leased_extent(next).unwrap();
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

#[test]
fn leased_rotation_exports_owner_profiles_and_timeline_stages() {
    for fail in [false, true] {
        let fixture = Fixture::new(16384);
        let mut client = fixture.writer();
        write_and_settle(&mut client, &fixture.page_batch(0, 1));
        if fail {
            client.leased_test_fail_write(-libc::EIO);
        }
        let timeline = WriteTimeline::default();
        timeline.arm(3, 1).unwrap();
        let batches: Vec<_> = (1..=3).map(|n| fixture.big_batch(n)).collect();
        let samples: Vec<_> = batches
            .iter()
            .enumerate()
            .map(|(index, batch)| {
                let sample = timeline.begin(index as u64).unwrap();
                timeline.batch(sample, batch.id().operation, batch.version());
                sample
            })
            .collect();
        let result = client.submit_and_drain_leased_group(1, batches, &timeline, 2);
        assert_eq!(result.is_err(), fail);
        for sample in samples {
            timeline.complete(sample, None);
        }
        let export = serde_json::to_value(timeline.finish().unwrap()).unwrap();
        assert_eq!(export["dropped_events"], 0);
        for row in export["records"].as_array().unwrap() {
            let stages: Vec<_> = row["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| event["stage"].as_str().unwrap())
                .collect();
            assert!(stages.contains(&"live_extent_switch_started"));
            assert_eq!(stages.contains(&"live_extent_switch_completed"), !fail);
            if !fail {
                let start = stages
                    .iter()
                    .position(|s| *s == "live_extent_switch_started")
                    .unwrap();
                let end = stages
                    .iter()
                    .position(|s| *s == "live_extent_switch_completed")
                    .unwrap();
                assert!(start < end);
                let io = stages.iter().position(|s| *s == "live_io_started").unwrap();
                assert_eq!(
                    &stages[io..io + 4],
                    &[
                        "live_io_started",
                        "live_frame_encoded",
                        "live_io_submitted",
                        "live_io_completed",
                    ]
                );
            }
        }
        if !fail {
            // The close of the old extent is asynchronous.
            client.wait_closing_extent(false).unwrap();
        }
        let counts = fixture.metrics.snapshot().counts;
        assert_eq!(counts.lease_profile_samples, 2);
        assert_eq!(counts.adopt_profile_samples, if fail { 0 } else { 1 });
        assert_eq!(counts.extent_preleases, 1);
        assert_eq!(counts.extent_switch_waits, 0);
        if fail {
            client
                .take_failed_live_writer()
                .unwrap()
                .drain_failed()
                .unwrap();
        } else {
            assert!(counts.adopt_owner_ns > 0);
            assert_eq!(counts.adopt_close_scan_bytes, 12288);
            client.close_leased_extent(&mut Vec::new(), None).unwrap();
        }
    }
}

#[test]
fn leased_switch_moves_a_delayed_adoption_to_the_closing_extent() {
    use crate::distributed::storage::LivePausePoint;
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write_and_settle(&mut client, &fixture.page_batch(0, 1));
    let (entered, release) = fixture
        .node
        .log_for_test(1)
        .pause_live(LivePausePoint::RoundRead);
    client.submit_leased_adoption(true).unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        client.progress_session().unwrap();
        if entered.try_recv().is_ok() {
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    let group = vec![
        fixture.big_batch(1),
        fixture.big_batch(2),
        fixture.big_batch(3),
    ];
    // The successor is already leased: the switch does not wait for the
    // delayed adoption, which now belongs to the closing extent.
    client
        .submit_and_drain_leased_group(1, group, &WriteTimeline::default(), 2)
        .unwrap();
    assert_eq!(
        client.live_leased.pending.map(|pending| pending.target),
        Some(PendingTarget::Closing)
    );
    release.send(()).unwrap();
    client.wait_closing_extent(false).unwrap();
    assert!(!client.leased_adoption_pending());
    assert_eq!(
        client
            .live_leased
            .current
            .as_ref()
            .unwrap()
            .lease
            .extent
            .start,
        16384
    );
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

#[test]
fn control_timeline_captures_leased_requests_and_owner_phases() {
    let fixture = Fixture::new(128 * 1024);
    let mut client = fixture.writer();
    let timeline = Arc::new(WriteTimeline::default());
    client.trace_controls(timeline.clone(), 2);
    client.owner_timeline_arm(32).unwrap();
    timeline.arm(32, 1).unwrap();
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &timeline, 2)
        .unwrap();
    client.wait_leased_control(&mut Vec::new(), None).unwrap();
    client.submit_leased_adoption(true).unwrap();
    client.wait_leased_control(&mut Vec::new(), None).unwrap();
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
    let (records, dropped, incomplete, error) = client.owner_timeline_fetch_partial();
    assert!(error.is_none());
    assert_eq!((dropped, incomplete), (0, 0));
    let export = timeline.finish().unwrap();
    for kind in ["lease", "prelease", "adoption", "closing_adoption"] {
        let submitted = export
            .control_events
            .iter()
            .find(|event| event.target.kind == kind && event.stage == "submit")
            .unwrap();
        let completed = export
            .control_events
            .iter()
            .find(|event| event.envelope_id == submitted.envelope_id && event.stage == "complete")
            .unwrap();
        assert_eq!(completed.success, Some(true));
        assert!(completed.elapsed_ns >= submitted.elapsed_ns);
        let owner = records
            .iter()
            .find(|record| record.envelope_id == submitted.envelope_id)
            .unwrap();
        assert!(owner.control_queue_ns.is_some());
        assert!(owner.handler_ns.is_some());
    }
}
#[test]
fn leased_eventfd_registration_failure_keeps_bounded_io_wait() {
    let fixture = Fixture::new(32768);
    let mut client = fixture.writer();
    client.leased_test_open_queue();
    client.set_worker_wake(-1);
    assert!(!client.live_leased.worker_wake_registered);
    assert_eq!(
        fixture.metrics.snapshot().counts.leased_eventfd_unavailable,
        1
    );
    let timeline = WriteTimeline::default();
    assert!(matches!(
        client
            .submit_leased_group(1, vec![fixture.batch(0)], &timeline, 2, true, false)
            .unwrap(),
        LeasedSubmit::Submitted(1)
    ));
    let mut released = Vec::new();
    let deadline = Instant::now() + PROGRESS_CAP;
    while released.is_empty() {
        assert!(Instant::now() < deadline);
        client.wait_leased_flights().unwrap();
        client.progress_leased_flights(&mut released, None).unwrap();
    }
    assert_eq!(released[0].0, 1);
    client.clear_worker_wake();
}

fn progress_until(
    client: &mut Client,
    released: &mut Vec<(u64, crate::distributed::tcp::Receipts)>,
    timeline: &WriteTimeline,
    ready: impl Fn(&Client) -> bool,
) {
    let deadline = Instant::now() + PROGRESS_CAP;
    while !ready(client) {
        assert!(
            Instant::now() < deadline,
            "leased test progress deadline expired"
        );
        client.wait_leased_flights().unwrap();
        client
            .progress_leased_flights(released, Some(timeline))
            .unwrap();
    }
}

#[test]
fn leased_window_deferred_attempts_do_not_consume_timeline_groups() {
    {
        let fixture = Fixture::new(32768);
        let mut client = fixture.writer();
        client.leased_test_set_window(1);
        let timeline = WriteTimeline::default();
        timeline.arm(1, 1).unwrap();
        assert!(matches!(
            client
                .submit_leased_group(1, vec![fixture.page_batch(0, 1)], &timeline, 2, true, false)
                .unwrap(),
            LeasedSubmit::Submitted(1)
        ));
        let batch = fixture.page_batch(1, 1);
        let call = timeline.begin(1).unwrap();
        timeline.batch(call, batch.id().operation, batch.version());
        let mut batches: crate::distributed::group::FrameBatches =
            smallvec::smallvec![std::sync::Arc::new(batch)];
        for _ in 0..3 {
            let LeasedSubmit::Deferred(returned) = client
                .submit_leased_group(1, batches, &timeline, 2, true, false)
                .unwrap()
            else {
                panic!("full window admitted another frame");
            };
            batches = returned;
        }
        client
            .drain_leased_flights(&mut Vec::new(), Some(&timeline))
            .unwrap();
        client
            .submit_and_drain_leased_group(1, batches, &timeline, 2)
            .unwrap();
        timeline.complete(call, None);
        let export = timeline.finish().unwrap();
        assert_eq!(export.live_groups.len(), 1);
        assert_eq!(export.dropped_live_groups, 0);
        assert_eq!(export.live_groups[0].wal_position, Some(4096));
        assert!(
            export.records[0]
                .events
                .windows(2)
                .all(|events| events[0].elapsed_ns <= events[1].elapsed_ns)
        );
    }
}

/// The flight id of a frame that was sealed at once. Page writes and tail
/// markers take ids from the same counter.
pub(super) fn submitted_id(submit: LeasedSubmit) -> u64 {
    match submit {
        LeasedSubmit::Submitted(id) => id,
        LeasedSubmit::Deferred(_) => panic!("the frame was deferred"),
    }
}

/// Released frame ids in id order: each frame releases when its own write
/// completes, so their release order is not fixed.
fn sorted_ids(released: &[(u64, crate::distributed::tcp::Receipts)]) -> Vec<u64> {
    let mut ids: Vec<u64> = released.iter().map(|entry| entry.0).collect();
    ids.sort_unstable();
    ids
}

#[test]
#[should_panic(expected = "matched no write")]
fn a_completion_hold_that_matches_no_write_panics() {
    let fixture = Fixture::new(32768);
    let mut client = fixture.writer();
    let _hold = client.leased_test_hold(HeldWrite::Frame(0));
}

#[test]
fn leased_window_releases_later_completions_before_the_held_front() {
    let fixture = Fixture::new(32768);
    let mut client = fixture.writer();
    client.leased_test_set_window(4);
    let _hold = client.leased_test_hold(HeldWrite::Frame(0));
    let timeline = WriteTimeline::default();
    timeline.arm(4, 1).unwrap();
    let mut calls = Vec::new();
    let mut ids = Vec::new();
    for sequence in 0..4 {
        let batch = fixture.page_batch(sequence, 1);
        let call = timeline.begin(sequence).unwrap();
        timeline.batch(call, batch.id().operation, batch.version());
        calls.push(call);
        ids.push(submitted_id(
            client
                .submit_leased_group(1, vec![batch], &timeline, 2, true, false)
                .unwrap(),
        ));
    }
    let mut released = Vec::new();
    progress_until(&mut client, &mut released, &timeline, |client| {
        client
            .live_leased
            .slots
            .iter()
            .skip(1)
            .all(|flight| flight.completed)
    });
    assert_eq!(
        sorted_ids(&released),
        ids[1..],
        "later completions release before the held front"
    );
    let current = client.live_leased.current.as_ref().unwrap();
    assert_eq!((current.cursor(), current.written_end), (16384, 0));
    assert!(
        matches!(client.submit_leased_group(1, vec![fixture.page_batch(4, 1)], &timeline, 2, true, false).unwrap(),
        LeasedSubmit::Deferred(batches) if batches.len() == 1)
    );
    client.leased_test_release_held();
    client
        .drain_leased_flights(&mut released, Some(&timeline))
        .unwrap();
    assert_eq!(sorted_ids(&released), ids);
    assert_eq!(
        client.live_leased.current.as_ref().unwrap().written_end,
        16384
    );
    client
        .settle_leased_extent(&mut Vec::new(), Some(&timeline))
        .unwrap();
    let owner = fixture.node.log_for_test(1);
    assert_eq!(owner.receipt_count(), 4);
    for (_, receipts) in &released {
        let sequence = receipts[0].appended().version().sequence;
        let batch = fixture.page_batch(sequence, 1);
        let reference = batch
            .record_reference(receipts[0].appended().address(), 0)
            .unwrap();
        assert_eq!(owner_read(&fixture, &reference), batch.mutations());
    }
    for call in calls {
        timeline.complete(call, None);
    }
    let export = timeline.finish().unwrap();
    for (sequence, group) in export.live_groups.iter().enumerate() {
        assert_eq!(group.wal_position, Some(sequence as u64 * 4096));
        assert_eq!(group.file_offset, group.wal_position);
        assert_eq!(group.frame_len, Some(4096));
        assert_eq!(group.wal_file, Some(0));
        assert_eq!(group.namespace_block_size, Some(4096));
    }
}

#[test]
fn leased_window_crash_recovers_only_contiguous_prefix() {
    use std::os::unix::fs::FileExt;
    {
        let fixture = Fixture::new(32768);
        let mut client = fixture.writer();
        let timeline = WriteTimeline::default();
        let _hold = client.leased_test_hold(HeldWrite::Frame(1));
        for sequence in 0..4 {
            assert!(matches!(
                client
                    .submit_leased_group(
                        1,
                        vec![fixture.page_batch(sequence, 1)],
                        &timeline,
                        2,
                        true,
                        false
                    )
                    .unwrap(),
                LeasedSubmit::Submitted(_)
            ));
        }
        // Frame 1's page write fails, and its completion is the held one.
        let failed = client.leased_test_submitted_ids()[1];
        client.leased_test_fail_flight(failed, -libc::EIO);
        let mut released = Vec::new();
        progress_until(&mut client, &mut released, &timeline, |client| {
            client
                .live_leased
                .slots
                .iter()
                .skip(1)
                .all(|flight| flight.completed)
                && client.live_writer.as_ref().unwrap().io.outstanding() == 0
        });
        let mut sequences: Vec<u64> = released
            .iter()
            .map(|(_, receipts)| receipts[0].appended().version().sequence)
            .collect();
        sequences.sort_unstable();
        assert_eq!(
            sequences,
            vec![0, 2, 3],
            "every completed frame behind the held failed frame releases"
        );
        let first = released
            .iter()
            .find(|(_, receipts)| receipts[0].appended().version().sequence == 0)
            .expect("frame 0 releases")
            .1[0];
        let current = client.live_leased.current.as_ref().unwrap();
        assert_eq!(current.written_end, 4096);
        // The injected failed CQE does not alter real DMA. Tear the failed frame's CRC.
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&current.lease.extent.segment.path)
            .unwrap();
        file.write_all_at(&[0xff; 4], 4100).unwrap();
        file.sync_data().unwrap();
        drop(file);
        drop(client); // No adoption or close; frames 1..3 remain unadopted.
        let mut recovery = fixture.client();
        recovery.fence_to(2, Vec::new()).unwrap();
        let log = fixture
            .node
            .inventory
            .lock()
            .live_recovery_log(2, 1)
            .unwrap()
            .unwrap();
        assert_eq!(log.receipt_count(), 1);
        let batch = fixture.page_batch(0, 1);
        let reference = batch
            .record_reference(first.appended().address(), 0)
            .unwrap();
        assert_eq!(log.read_record(&reference).unwrap(), batch.mutations()[0]);
    }
}

#[test]
fn leased_window_extent_switch_drains_before_skip_marker() {
    {
        let fixture = Fixture::new(6 * 4096);
        let mut client = fixture.writer();
        let timeline = WriteTimeline::default();
        let mut released = Vec::new();
        let _hold = client.leased_test_hold(HeldWrite::Frame(0));
        for sequence in 0..4 {
            assert!(matches!(
                client
                    .submit_leased_group(
                        1,
                        vec![fixture.page_batch(sequence, 1)],
                        &timeline,
                        2,
                        true,
                        false
                    )
                    .unwrap(),
                LeasedSubmit::Submitted(_)
            ));
        }
        progress_until(&mut client, &mut released, &timeline, |client| {
            client
                .live_leased
                .slots
                .iter()
                .skip(1)
                .all(|flight| flight.completed)
        });
        assert_eq!(fixture.metrics.snapshot().counts.leased_skip_markers, 0);
        client.leased_test_release_held();
        client.drain_leased_flights(&mut released, None).unwrap();
        // A two-block frame leaves one block. The next two-block frame needs a skip.
        for sequence in 4..7 {
            let batch = if sequence < 5 {
                fixture.page_batch(sequence, 1)
            } else {
                fixture.page_batch(sequence, 2)
            };
            loop {
                match client
                    .submit_leased_group(1, vec![batch.clone()], &timeline, 2, true, false)
                    .unwrap()
                {
                    LeasedSubmit::Submitted(_) => break,
                    LeasedSubmit::Deferred(_) => {
                        if sequence == 5 {
                            assert_eq!(fixture.metrics.snapshot().counts.leased_skip_markers, 0);
                        }
                        client.drain_leased_flights(&mut released, None).unwrap();
                    }
                }
            }
        }
        client.drain_leased_flights(&mut released, None).unwrap();
        for sequence in 7..10 {
            let batch = fixture.page_batch(sequence, 2);
            loop {
                match client
                    .submit_leased_group(1, vec![batch.clone()], &timeline, 2, true, false)
                    .unwrap()
                {
                    LeasedSubmit::Submitted(_) => break,
                    LeasedSubmit::Deferred(_) => {
                        client.drain_leased_flights(&mut released, None).unwrap()
                    }
                }
            }
        }
        client.close_leased_extent(&mut released, None).unwrap();
        assert_eq!(released.len(), 10);
        let log = fixture.node.log_for_test(1);
        assert_eq!(log.receipt_count(), 10);
        assert!(fixture.metrics.snapshot().counts.leased_skip_markers > 0);
        for (_, receipts) in &released {
            let version = receipts[0].appended().version();
            let sequence = version.sequence;
            let batch = if sequence < 5 {
                fixture.page_batch(sequence, 1)
            } else {
                fixture.page_batch(sequence, 2)
            };
            assert_eq!(batch.version(), version);
            let reference = batch
                .record_reference(receipts[0].appended().address(), 0)
                .unwrap();
            assert_eq!(owner_read(&fixture, &reference), batch.mutations());
        }
    }
}

#[test]
fn leased_periodic_adoption_coalesces_a_prefix_and_a_lifecycle_flush_does_not_wait() {
    let fixture = Fixture::single_partition(1024 * 1024);
    let mut client = fixture.writer();
    write_and_settle(&mut client, &fixture.page_batch(0, 1));
    // One frame is below both triggers: the periodic path sends no request.
    client.submit_leased_adoption(false).unwrap();
    assert!(
        !client.leased_adoption_pending(),
        "one frame must not pay a control round trip"
    );
    for sequence in 1..ADOPTION_COALESCE_FRAMES as u64 {
        write(&mut client, &fixture.page_batch(sequence, 1));
    }
    let written = client.live_leased.current.as_ref().unwrap().written_end;
    assert_eq!(written, ADOPTION_COALESCE_FRAMES as u64 * 4096);
    client.submit_leased_adoption(false).unwrap();
    let pending = client
        .live_leased
        .pending
        .expect("the frame trigger submits one request");
    assert_eq!(
        pending.through, written,
        "one `through` frontier covers the whole prefix"
    );
    assert_eq!(pending.target, PendingTarget::Current);
    client.wait_leased_control(&mut Vec::new(), None).unwrap();
    assert!(!client.leased_adoption_pending());
    assert_eq!(
        client.live_leased.current.as_ref().unwrap().adopted.end,
        written,
        "the coalesced request adopts the prefix it named"
    );
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.adoption_async_exchanges, 1,
        "one request covers the coalesced frames"
    );
    assert_eq!(
        counts.adoption_frontier_frames,
        ADOPTION_COALESCE_FRAMES as u64
    );
    assert_eq!(counts.adoption_frontier_samples, 1);
    // A lifecycle flush adopts a sub-threshold prefix at once: a checkpoint,
    // seal or close must never wait for the frame trigger.
    write(
        &mut client,
        &fixture.page_batch(ADOPTION_COALESCE_FRAMES as u64, 1),
    );
    client.submit_leased_adoption(false).unwrap();
    assert!(!client.leased_adoption_pending());
    client.submit_leased_adoption(true).unwrap();
    assert!(
        client.leased_adoption_pending(),
        "a flush submits the written prefix below the trigger"
    );
    client.wait_leased_control(&mut Vec::new(), None).unwrap();
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.adoption_frontier_frames,
        ADOPTION_COALESCE_FRAMES as u64 + 1
    );
    assert_eq!(counts.adoption_frontier_samples, 2);
    assert_eq!(
        client.live_leased.current.as_ref().unwrap().adopted.end,
        (ADOPTION_COALESCE_FRAMES as u64 + 1) * 4096
    );
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

#[test]
fn leased_control_close_flushes_the_prefix_without_waiting_for_a_coalesced_request() {
    let fixture = Fixture::single_partition(1024 * 1024);
    let mut client = fixture.writer();
    write_and_settle(&mut client, &fixture.batch(0));
    client.submit_leased_adoption(false).unwrap();
    assert!(
        !client.leased_adoption_pending(),
        "one frame stays below the coalescing trigger"
    );
    // The lifecycle path (checkpoint, seal, fence) settles the extent itself:
    // it adopts the written prefix synchronously and never waits for a
    // coalesced asynchronous request that was never submitted.
    client
        .close_leased_extent_for_control(&mut Vec::new(), None)
        .unwrap();
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(
        counts.adoption_async_exchanges, 0,
        "no asynchronous request was needed"
    );
    assert_eq!(
        counts.control_adoption_waits, 0,
        "the control waited for no pending adoption"
    );
    assert_eq!(
        counts.adoption_sync_exchanges, 2,
        "the control flushes the prefix and closes the unused successor"
    );
    assert_eq!(fixture.node.log_for_test(1).receipt_count(), 1);
}

#[test]
fn leased_control_flushes_the_prefix_before_closing_the_extent() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    write_and_settle(&mut client, &fixture.batch(0));
    // Below the coalescing trigger: no asynchronous adoption exists, so only
    // the control's own settle can flush the written frame.
    client.submit_leased_adoption(false).unwrap();
    assert!(!client.leased_adoption_pending());
    let log = fixture.node.log_for_test(1);
    // A closing control settles the leased route first and closes the extent
    // afterwards. Pin the synchronous adoption before the control returns.
    client
        .close_leased_extent_for_control(&mut Vec::new(), None)
        .unwrap();
    assert_eq!(
        log.receipt_count(),
        1,
        "the control flushed the written frame"
    );
    let counts = fixture.metrics.snapshot().counts;
    assert_eq!(counts.adoption_async_exchanges, 0);
    assert_eq!(counts.control_adoption_waits, 0);
    assert_eq!(
        counts.adoption_sync_exchanges, 2,
        "the settle flushed synchronously and closed the unused successor"
    );
    drop(client);
}

/// Frames 1 and 3 are held while 2 and 4 complete: 2 and 4 release on their
/// own completions while the written frontier stays at the grant start; when
/// the front arrives, the ring pops the contiguous prefix.
#[test]
fn leased_slot_ring_releases_completed_frames_and_pops_the_prefix() {
    let fixture = Fixture::new(32768);
    let mut client = fixture.writer();
    client.leased_test_set_window(4);
    // Two page writes are held and the frames behind them still need theirs.
    client.set_packed_page_inflight(4);
    let _holds = [0, 2].map(|frame| client.leased_test_hold(HeldWrite::Frame(frame)));
    let timeline = WriteTimeline::default();
    let mut ids = Vec::new();
    for sequence in 0..4 {
        let submit = client
            .submit_leased_group(
                1,
                vec![fixture.page_batch(sequence, 1)],
                &timeline,
                2,
                true,
                false,
            )
            .unwrap();
        let LeasedSubmit::Submitted(id) = submit else {
            panic!("frame {sequence} was not sealed");
        };
        ids.push(id);
    }
    let mut released = Vec::new();
    progress_until(&mut client, &mut released, &timeline, |client| {
        client
            .live_leased
            .slots
            .at(1)
            .is_some_and(|slot| slot.completed)
            && client
                .live_leased
                .slots
                .at(3)
                .is_some_and(|slot| slot.completed)
    });
    assert_eq!(
        sorted_ids(&released),
        vec![ids[1], ids[3]],
        "completed slots release before the held front"
    );
    let current = client.live_leased.current.as_ref().expect("an extent");
    assert_eq!(
        (current.cursor(), current.written_end),
        (16384, 0),
        "reservation advanced but the written frontier did not"
    );
    assert!(!client.live_leased.slots.at(0).unwrap().completed);
    assert!(client.live_leased.slots.at(1).unwrap().completed);
    assert!(!client.live_leased.slots.at(2).unwrap().completed);
    assert!(client.live_leased.slots.at(3).unwrap().completed);
    client.leased_test_release_held();
    client
        .drain_leased_flights(&mut released, Some(&timeline))
        .unwrap();
    let mut ordered = released.clone();
    ordered.sort_by_key(|entry| entry.0);
    assert_eq!(
        ordered.iter().map(|entry| entry.0).collect::<Vec<_>>(),
        ids,
        "every slot releases exactly once"
    );
    let mut previous_end = 0;
    for (_, receipts) in &ordered {
        let address = receipts[0].appended().address();
        assert!(
            address.offset >= previous_end,
            "released position {} is below the previous end {previous_end}",
            address.offset
        );
        previous_end = address.offset + u64::from(address.len);
    }
    assert_eq!(
        client
            .live_leased
            .current
            .as_ref()
            .expect("an extent")
            .written_end,
        16384,
        "the released frontier differs from the last slot end"
    );
    assert!(client.live_leased.slots.is_empty());
}

/// §10.2 equivalent, short of the adaptive policy (S6): with no slot in flight
/// a lone batch is sealed and submitted at once — there is no timer and no
/// batching delay — and the flight window is what stops the next seal.
#[test]
fn leased_lone_batch_seals_at_once_and_the_window_stops_the_next() {
    for window in [1usize, 2] {
        let fixture = Fixture::new(32768);
        let mut client = fixture.writer();
        client.leased_test_set_window(window);
        let _hold = client.leased_test_hold(HeldWrite::Every);
        let timeline = WriteTimeline::default();
        let mut ids = Vec::new();
        for sequence in 0..window as u64 {
            let submit = client
                .submit_leased_group(1, vec![fixture.batch(sequence)], &timeline, 2, true, false)
                .unwrap();
            let LeasedSubmit::Submitted(id) = submit else {
                panic!("window {window}: the lone frame {sequence} was not sealed at once");
            };
            ids.push(id);
        }
        assert!(
            matches!(
                client
                    .submit_leased_group(
                        1,
                        vec![fixture.batch(window as u64)],
                        &timeline,
                        2,
                        true,
                        false
                    )
                    .unwrap(),
                LeasedSubmit::Deferred(batches) if batches.len() == 1
            ),
            "window {window}: a full window admitted another frame"
        );
        assert_eq!(
            client.leased_test_slots_len(),
            window,
            "window {window}: the slot window is not full"
        );
        let mut released = Vec::new();
        client.leased_test_release_held();
        client
            .drain_leased_flights(&mut released, Some(&timeline))
            .unwrap();
        assert_eq!(
            sorted_ids(&released),
            ids,
            "window {window}: not every sealed frame released once"
        );
    }
}

/// §10.7: a rollover while the grant's page writes are in flight. It writes no
/// marker and switches nothing until they completed; the retry switches, and
/// the closing grant is recycled only after its adoption round.
#[test]
fn leased_switch_waits_for_frames_in_flight_and_recycles_after_adoption() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    client.leased_test_set_window(4);
    // Every frame needs its own page write while all of them are held.
    client.set_packed_page_inflight(4);
    let _holds = [0, 1, 2].map(|frame| client.leased_test_hold(HeldWrite::Frame(frame)));
    let timeline = WriteTimeline::default();
    // Grant the successor before the switch, as the worker's adoption step
    // does, so the switch itself is not deferred on a missing prelease.
    client.wait_closing_extent(true).unwrap();
    let mut ids = Vec::new();
    for sequence in 0..3 {
        let submit = client
            .submit_leased_group(
                1,
                vec![fixture.page_batch(sequence, 1)],
                &timeline,
                2,
                true,
                false,
            )
            .unwrap();
        let LeasedSubmit::Submitted(id) = submit else {
            panic!("frame {sequence} was not submitted on the first grant");
        };
        ids.push(id);
    }
    // A two-block frame does not fit the one block the grant has left.
    let LeasedSubmit::Deferred(batches) = client
        .submit_leased_group(1, vec![fixture.page_batch(3, 2)], &timeline, 2, true, false)
        .unwrap()
    else {
        panic!("the switch ran with page writes in flight");
    };
    assert_eq!(batches.len(), 1, "the deferred frame changed its batches");
    assert_eq!(
        fixture.metrics.snapshot().counts.leased_skip_markers,
        0,
        "the tail marker was written above unwritten frames"
    );
    assert!(client.live_leased.closing.is_none());
    assert!(
        client.live_leased.next.is_some(),
        "the deferred switch consumed the successor grant"
    );
    let mut released = Vec::new();
    client.leased_test_release_held();
    client.drain_leased_flights(&mut released, None).unwrap();
    assert_eq!(
        sorted_ids(&released),
        ids,
        "the first grant's frames did not all release"
    );
    let receipts = client
        .submit_and_drain_leased_group(1, batches, &timeline, 2)
        .unwrap();
    assert_eq!(
        fixture.metrics.snapshot().counts.leased_skip_markers,
        1,
        "the switch did not write its tail marker"
    );
    assert!(
        client.live_leased.closing.is_some(),
        "the closing grant was recycled before its adoption round"
    );
    // The close is the worker's asynchronous step; drive it here.
    client.submit_leased_adoption(true).unwrap();
    client.wait_closing_extent(false).unwrap();
    assert!(
        client.live_leased.closing.is_none(),
        "the closing grant was not recycled after its last slot"
    );
    assert_eq!(
        client
            .leased_test_write_submissions()
            .last()
            .expect("the successor frame was submitted")
            .0,
        16384,
        "the successor frame did not start at the successor grant's start"
    );
    let batch = fixture.page_batch(3, 2);
    let reference = batch
        .record_reference(receipts[0].appended().address(), 0)
        .unwrap();
    assert_eq!(owner_read(&fixture, &reference), batch.mutations());
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

/// A preleased successor that lives on another namespace binding cannot share
/// the bound queue, and a rebind is illegal while the closing grant's frames
/// still owe CQEs. The switch defers, writes no marker, keeps the successor,
/// and proceeds once the release walk has emptied the ring.
#[test]
fn leased_switch_defers_a_successor_on_another_binding_until_the_ring_is_empty() {
    let fixture = Fixture::new(16384);
    let mut client = fixture.writer();
    client.leased_test_set_window(4);
    // Every frame needs its own page write while all of them are held.
    client.set_packed_page_inflight(4);
    let _holds = [0, 1, 2].map(|frame| client.leased_test_hold(HeldWrite::Frame(frame)));
    let timeline = WriteTimeline::default();
    client.wait_closing_extent(true).unwrap();
    for sequence in 0..3 {
        let submit = client
            .submit_leased_group(
                1,
                vec![fixture.page_batch(sequence, 1)],
                &timeline,
                2,
                true,
                false,
            )
            .unwrap();
        assert!(
            matches!(submit, LeasedSubmit::Submitted(_)),
            "frame {sequence} was not submitted"
        );
    }
    // The successor names another namespace, as a file rollover onto a new
    // export does. Restored below so the post-release retry can open it.
    let successor = client.live_leased.next.as_mut().expect("a prelease");
    let original_nsid = successor.binding.nsid;
    successor.binding.nsid += 1;
    let LeasedSubmit::Deferred(batches) = client
        .submit_leased_group(1, vec![fixture.page_batch(3, 2)], &timeline, 2, true, false)
        .unwrap()
    else {
        panic!("the switch ran across a namespace rebind with slots in flight");
    };
    assert_eq!(batches.len(), 1, "the deferred frame changed its batches");
    assert!(
        client.live_leased.closing.is_none(),
        "the closing grant was retired before the rebind was legal"
    );
    assert!(
        client.live_leased.next.is_some(),
        "the deferred switch consumed the successor grant"
    );
    assert_eq!(
        fixture.metrics.snapshot().counts.leased_skip_markers,
        0,
        "the tail marker was written before the rebind was legal"
    );
    client
        .live_leased
        .next
        .as_mut()
        .expect("a prelease")
        .binding
        .nsid = original_nsid;
    let mut released = Vec::new();
    client.leased_test_release_held();
    client.drain_leased_flights(&mut released, None).unwrap();
    assert_eq!(
        released.len(),
        3,
        "the closing grant's frames did not release"
    );
    let receipts = client
        .submit_and_drain_leased_group(1, batches, &timeline, 2)
        .unwrap();
    assert_eq!(
        client
            .leased_test_write_submissions()
            .iter()
            .rev()
            .find(|(offset, len)| *offset == 16384 && *len > 0)
            .map(|(offset, _)| *offset),
        Some(16384),
        "the retried frame did not start at the successor grant"
    );
    assert!(
        !receipts.is_empty(),
        "the retried frame released no receipt"
    );
    client.close_leased_extent(&mut Vec::new(), None).unwrap();
}

#[test]
fn an_unsealed_frame_reserves_no_wal_position_and_writes_no_byte() {
    let fixture = Fixture::new(32768);
    let mut client = fixture.writer();
    let timeline = WriteTimeline::default();
    // One accepted single-member frame fixes the reservation front the next
    // frame would take.
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &timeline, 2)
        .unwrap();
    let current = client.live_leased.current.as_ref().unwrap();
    let cursor = current.cursor();
    let path = current.lease.extent.segment.path.clone();
    let before = fixture.metrics.snapshot().counts;
    // Dispatch a two-member frame's copies to the lane, then stop before the
    // seal: the lane holds the member blocks and the frame has no WAL position
    // and no submission (design test 3). Members of 8192 and 8184 encoded
    // bytes make a 16,384 B frame, the largest the group cap admits, and two
    // jobs fit one lane's `LANE_JOB_DEPTH`, so neither copy falls back inline
    // on a host with few cores.
    let overhead = fixture.value_batch(1, 1).encoded().len() - 1;
    let members = vec![
        fixture.value_batch(1, 8192 - overhead),
        fixture.value_batch(2, 8184 - overhead),
    ];
    client.live_leased.hold_dispatch = true;
    let LeasedSubmit::Deferred(returned) = client
        .submit_leased_group(1, members, &timeline, 2, true, false)
        .unwrap()
    else {
        panic!("the unsealed-frame seam admitted the frame");
    };
    assert_eq!(returned.len(), 2, "the deferred frame lost a batch");
    let staged = fixture.metrics.snapshot().counts;
    assert_eq!(
        staged.leased_copy_lane_jobs,
        before.leased_copy_lane_jobs + 2,
        "the held frame did not hand its two member copies to a lane"
    );
    assert_eq!(
        staged.leased_copy_inline, before.leased_copy_inline,
        "a member of the held frame fell back inline instead of staging"
    );
    assert_eq!(
        client.live_leased.current.as_ref().unwrap().cursor(),
        cursor,
        "an unsealed frame advanced the reservation front"
    );
    let file = std::fs::File::open(&path).unwrap();
    let mut at = vec![0xffu8; 8192];
    std::os::unix::fs::FileExt::read_exact_at(&file, &mut at, cursor).unwrap();
    assert!(
        at.iter().all(|&byte| byte == 0),
        "an unsealed frame wrote bytes at its would-be WAL position {cursor}"
    );
    // The crashed attempt left nothing behind: the same batches are accepted
    // at the same position, and their owner receipts match.
    let receipts = client
        .submit_and_drain_leased_group(1, returned, &timeline, 2)
        .unwrap();
    assert_eq!(receipts.len(), 2, "the retried frame released no receipt");
}
