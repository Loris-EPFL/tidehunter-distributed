use super::adoption::ADOPTION_COALESCE_FRAMES;
use super::*;
use crate::distributed::nvmeof::{live_metrics::LiveNvmeMetrics, live_target::LiveTargetManager};
use crate::distributed::tcp::{
    self, Client, NodeConfig, ServeShutdown, StorageNode, TlsFiles, Transport,
};
use crate::distributed::test_bounds::PROGRESS_CAP;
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
        client.fence_to(1, Default::default(), Vec::new()).unwrap();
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
/// close promotes the successor. A live read resolves the preleased extent
/// directly, so the oracle does the same (`resolve_live_record`) for this window
/// instead of requiring an adoption the owner cannot perform yet.
pub(crate) fn owner_read(
    fixture: &Fixture,
    reference: &crate::distributed::types::ValueRecordReference,
) -> Vec<crate::distributed::codec::Mutation> {
    use crate::distributed::storage::StorageError;
    let log = fixture.node.log_for_test(1);
    // Capture this before validation: a close may promote the preleased
    // successor between the strict failure and the fallback check, and the
    // acknowledged frame must remain servable through `resolve_live_record`
    // before and after that promotion.
    let preleased = log.preleased_record_extent_contains_for_test(reference.batch_address);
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
        if let Err(error) = log.sync_for_frontier() {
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
        Err(StorageError::NeedsPersistence) if preleased => {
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

fn write(client: &mut Client, batch: &tcp::CompleteBatch) -> tcp::DurableBatch {
    client
        .submit_and_drain_leased_group(1, vec![batch.clone()])
        .unwrap()[0]
}

/// The first write of a grant asks for its successor. Harvest it, so that the
/// next control exchange is the test's own.
fn write_and_settle(client: &mut Client, batch: &tcp::CompleteBatch) -> tcp::DurableBatch {
    let receipt = write(client, batch);
    client.wait_leased_control(&mut Vec::new()).unwrap();
    receipt
}

fn progress_until(
    client: &mut Client,
    released: &mut Vec<(u64, crate::distributed::tcp::Receipts)>,
    ready: impl Fn(&Client) -> bool,
) {
    let deadline = Instant::now() + PROGRESS_CAP;
    while !ready(client) {
        assert!(
            Instant::now() < deadline,
            "leased test progress deadline expired"
        );
        client.wait_leased_flights().unwrap();
        client.progress_leased_flights(released).unwrap();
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

/// Every other frame of a full window is held while the frames between
/// complete: they release on their own completions while the written frontier
/// stays at the grant start; when the held ones arrive, the ring pops the
/// contiguous prefix.
fn releases_completed_frames_and_pops_the_prefix(window: usize) {
    let fixture = Fixture::new(65536);
    let mut client = fixture.writer();
    // Queue slots for every frame and page write of the window.
    client.leased_test_no_window(2 * window);
    client.leased_test_set_window(window);
    // The held page writes leave room for those of the frames behind them.
    client.set_packed_page_inflight(window);
    let _holds: Vec<_> = (0..window as u64)
        .step_by(2)
        .map(|frame| client.leased_test_hold(HeldWrite::Frame(frame)))
        .collect();

    let mut ids = Vec::new();
    for sequence in 0..window as u64 {
        let submit = client
            .submit_test_batches(1, vec![fixture.page_batch(sequence, 1)], true)
            .unwrap();
        let LeasedSubmit::Submitted(id) = submit else {
            panic!("frame {sequence} was not sealed");
        };
        ids.push(id);
    }
    let mut released = Vec::new();
    progress_until(&mut client, &mut released, |client| {
        (1..window).step_by(2).all(|frame| {
            client
                .live_leased
                .slots
                .at(frame)
                .is_some_and(|slot| slot.completed)
        })
    });
    assert_eq!(
        sorted_ids(&released),
        ids.iter().copied().skip(1).step_by(2).collect::<Vec<_>>(),
        "completed slots release before the held front"
    );
    let end = window as u64 * 4096;
    let current = client.live_leased.current.as_ref().expect("an extent");
    assert_eq!(
        (current.cursor(), current.written_end),
        (end, 0),
        "reservation advanced but the written frontier did not"
    );
    for frame in (0..window).step_by(2) {
        assert!(
            !client.live_leased.slots.at(frame).unwrap().completed,
            "frame {frame} is held"
        );
    }
    client.leased_test_release_held();
    client.drain_leased_flights(&mut released).unwrap();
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
        end,
        "the released frontier differs from the last slot end"
    );
    assert!(client.live_leased.slots.is_empty());
}
