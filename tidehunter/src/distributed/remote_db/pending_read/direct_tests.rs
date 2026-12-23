//! Correctness tests of the direct per-thread ring read path.

use super::*;
use crate::distributed::codec::{CompleteBatch, Mutation};
use crate::distributed::hybrid::location::{LocationTable, StreamLocation};
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::read::ValueReader;
use crate::distributed::nvmeof::live_connect::{LiveConnectTarget, LiveConnectionRegistry};
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
use crate::distributed::remote_db::RemoteEndpoint;
use crate::distributed::remote_db::read_cache::ReadCache;
use crate::distributed::tcp::leased_tests::Fixture;
use crate::distributed::types::PhysicalValueAddress;
use crate::distributed::write_timeline::WriteTimeline;
use crate::key_shape::{KeyShape, KeySpace};
use std::io;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(10);

struct Case {
    _fixture: Fixture,
    pool: Arc<LiveControllerPool>,
    reads: Arc<ReadService>,
    reader: ValueReader,
    shape: Arc<KeyShape>,
    locations: Arc<LocationTable>,
    positions: Vec<VersionPosition>,
    frames: Vec<Bytes>,
    key: Bytes,
    values: Vec<Bytes>,
    _registry: tempdir::TempDir,
}

impl Case {
    fn new(batches: usize) -> Self {
        Self::build(batches, 32, WAIT)
    }

    fn with_timeout(batches: usize, read_timeout: Duration) -> Self {
        Self::build(batches, 32, read_timeout)
    }

    fn build(batches: usize, max_pending_reads: usize, read_timeout: Duration) -> Self {
        Self::try_build(batches, max_pending_reads, read_timeout).expect("read service")
    }

    fn try_build(
        batches: usize,
        max_pending_reads: usize,
        read_timeout: Duration,
    ) -> Result<Self, LocalDbError> {
        let fixture = Fixture::single_partition(16384);
        let written = (0..batches)
            .map(|sequence| fixture.batch(sequence as u64))
            .collect();
        Self::try_on(
            fixture,
            written,
            max_pending_reads,
            16 * 1024 * 1024,
            read_timeout,
        )
    }

    fn on(
        fixture: Fixture,
        written: Vec<CompleteBatch>,
        max_pending_reads: usize,
        max_pending_read_bytes: usize,
        read_timeout: Duration,
    ) -> Self {
        Self::try_on(
            fixture,
            written,
            max_pending_reads,
            max_pending_read_bytes,
            read_timeout,
        )
        .expect("read service")
    }

    /// Write `written` to `fixture`, one batch per group, and open reads on it.
    fn try_on(
        fixture: Fixture,
        written: Vec<CompleteBatch>,
        max_pending_reads: usize,
        max_pending_read_bytes: usize,
        read_timeout: Duration,
    ) -> Result<Self, LocalDbError> {
        let mut client = fixture.writer();
        client
            .set_live_metrics(Arc::clone(&fixture.metrics))
            .expect("client metrics");
        let registry_dir = tempdir::TempDir::new("direct-registry").expect("temp registry");
        let registry = LiveConnectionRegistry::open(
            &registry_dir.path().join("registry"),
            crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
        )
        .expect("registry");
        let pool = Arc::new(LiveControllerPool::new(registry, 64, 8).expect("pool"));
        client.set_live_pool(Arc::clone(&pool));
        let partition = fixture.config.partition.partition;
        let mut positions = Vec::with_capacity(written.len());
        for batch in &written {
            let receipts = client
                .submit_and_drain_leased_group(
                    1,
                    vec![batch.clone()],
                    &WriteTimeline::default(),
                    partition,
                )
                .expect("leased write");
            positions.push(position(batch, receipts[0].appended().address()));
        }
        let frames = written
            .iter()
            .zip(&positions)
            .map(|(batch, position)| member_frame(batch, position))
            .collect();
        let values = written.iter().map(put_value).collect();
        let key = put_key(&written[0]);
        client
            .wait_leased_control(&mut Vec::new(), None)
            .expect("control settled");

        let mut config = crate::distributed::remote_db::pipeline_tests::coordinator_config(
            1,
            128,
            2,
            fixture.tls.clone(),
        );
        config.storage.database = fixture.config.partition.inventory.database;
        config.storage.partitions = fixture.config.partition.inventory.partitions.clone();
        config.storage.batch_limits = fixture.config.partition.batch_limits;
        config.storage.group_limits = fixture.config.partition.group_limits;
        config.storage.fragment_bytes = fixture.config.partition.fragment_bytes;
        config.storage.wal_file_bytes = fixture.config.partition.wal_file_bytes;
        config.storage.max_batches_per_partition = fixture.config.partition.max_batches;
        config.storage.max_reference_metadata_bytes =
            fixture.config.partition.max_reference_metadata_bytes;
        config.endpoints = vec![RemoteEndpoint {
            partition,
            address: fixture.endpoint.clone(),
            server_name: fixture.tls.server_name.clone(),
        }];
        config.tls = fixture.tls.clone();
        config.max_pending_reads = max_pending_reads;
        config.max_pending_read_bytes = max_pending_read_bytes;
        config.timeout = WAIT;
        config.live_nvme = client.live_config_for_test().expect("live config");

        let mut pin_client = fixture.writer();
        pin_client
            .set_live_metrics(Arc::clone(&fixture.metrics))
            .expect("pin client metrics");
        pin_client.set_live_pool(Arc::clone(&pool));
        let clients = vec![pin_client, client];
        let reads = Arc::new(ReadService::from_clients(
            &config,
            1,
            clients,
            &mut RecoveryStats::default(),
            Arc::new(std::sync::OnceLock::new()),
        )?);
        let shape = Arc::new(KeyShape::from_yaml(&fixture.config.shape_yaml).expect("shape"));
        let locations = Arc::new(
            LocationTable::from_stored(
                &[StreamLocation {
                    partition,
                    generation: 1,
                }],
                &[partition],
            )
            .expect("locations"),
        );
        let reader = ValueReader::new(
            Arc::clone(&reads),
            Arc::new(ReadCache::new(1024 * 1024)),
            Arc::clone(&shape),
            Arc::clone(&locations),
            read_timeout,
        );
        Ok(Self {
            _fixture: fixture,
            pool,
            reads,
            reader,
            shape,
            locations,
            positions,
            frames,
            key,
            values,
            _registry: registry_dir,
        })
    }

    fn new_reader(&self, read_timeout: Duration) -> ValueReader {
        ValueReader::new(
            Arc::clone(&self.reads),
            Arc::new(ReadCache::new(1024 * 1024)),
            Arc::clone(&self.shape),
            Arc::clone(&self.locations),
            read_timeout,
        )
    }
}

impl Drop for Case {
    fn drop(&mut self) {
        let _ = self.reads.stop();
    }
}

fn register_reconnect_target(pool: &LiveControllerPool, fixture: &Fixture, file_index: u64) {
    let partition = &fixture.config.partition;
    let name = wal_export_name(
        FILES_PER_SUBSYSTEM,
        partition.inventory.database,
        partition.partition,
        1,
        file_index,
    );
    let lease = pool.cached_lease(&name.nqn).expect("cached lease");
    let binding = lease.binding();
    let target = LiveConnectTarget {
        nqn: binding.nqn.clone(),
        uuid: binding.uuid,
        nsid: binding.nsid,
        bytes: binding.bytes,
        block_size: binding.block_size,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: binding.transport,
        geometry: Default::default(),
    };
    pool.register_local_target(&target, binding.access, binding.namespace_path.clone())
        .expect("local reconnect target registers");
}

fn position(batch: &CompleteBatch, batch_address: PhysicalValueAddress) -> VersionPosition {
    let descriptor = batch.record_descriptors()[0];
    VersionPosition::member(batch.version(), 0, batch_address, 0, descriptor)
        .expect("valid position")
}

fn member_frame(batch: &CompleteBatch, position: &VersionPosition) -> Bytes {
    let descriptor = batch.record_descriptors()[0];
    assert_eq!(
        descriptor.len,
        position.len(),
        "the position names this member"
    );
    Bytes::copy_from_slice(
        &batch.encoded()[descriptor.offset as usize..(descriptor.offset + descriptor.len) as usize],
    )
}

fn only_put(batch: &CompleteBatch) -> (&Bytes, &Bytes) {
    match &batch.mutations()[0] {
        Mutation::Put { key, value, .. } => (key, value),
        other => panic!("the fixture batch is not a put: {other:?}"),
    }
}

fn put_value(batch: &CompleteBatch) -> Bytes {
    only_put(batch).1.clone()
}

fn put_key(batch: &CompleteBatch) -> Bytes {
    only_put(batch).0.clone()
}

#[test]
fn direct_batch_and_scalar_reads_return_values_in_input_order() {
    let case = Case::new(8);
    let order = [3usize, 0, 5, 3, 1];
    let rows: Vec<(Bytes, VersionPosition)> = order
        .iter()
        .map(|&index| (case.key.clone(), case.positions[index]))
        .collect();
    let batch = case
        .reader
        .read_many(KeySpace(0), &rows)
        .expect("direct batch reads");
    assert_eq!(batch.len(), order.len(), "every requested slot returns");
    for (slot, &index) in order.iter().enumerate() {
        assert_eq!(
            batch[slot].as_ref(),
            Some(&case.values[index]),
            "batch slot {slot} carries the value of position {index}"
        );
    }
    let created = case.reads.direct_rings_created_for_test();
    assert!(
        (1..=32).contains(&created),
        "lazy ring creation stays inside the configured bound: {created}"
    );

    let fresh = case.new_reader(WAIT);
    for index in [2usize, 4, 6, 0] {
        let value = fresh
            .read(KeySpace(0), &case.key, case.positions[index])
            .expect("direct scalar read")
            .expect("the member is a put");
        assert_eq!(
            value, case.values[index],
            "scalar read returns the value of position {index}"
        );
    }
}

#[test]
fn direct_thread_reuses_its_ring_across_sequential_reads() {
    let case = Case::new(4);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    for index in 0..4 {
        let frames = case
            .reads
            .read_member_before(0, &address, Instant::now() + WAIT, None)
            .expect("direct read");
        assert_eq!(frames.len(), 1, "read {index} returns one member");
    }
    assert_eq!(
        case.reads.direct_rings_created_for_test(),
        1,
        "one sequential calling thread keeps its checked-out ring"
    );
}

#[test]
fn direct_deadline_error_is_transient_and_the_next_read_succeeds() {
    let case = Case::with_timeout(1, Duration::from_nanos(1));
    let error = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .expect_err("an expired deadline rejects the read");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "the deadline keeps its typed kind: {error}"
    );
    case.reads
        .ensure_healthy()
        .expect("a deadline does not poison the authority");
    let fresh = case.new_reader(WAIT);
    let value = fresh
        .read(KeySpace(0), &case.key, case.positions[0])
        .expect("the next read succeeds")
        .expect("the member is a put");
    assert_eq!(
        value, case.values[0],
        "the successful read returns the value"
    );
}

#[test]
fn direct_read_records_completed_read_metrics() {
    let case = Case::new(1);
    let before = case._fixture.metrics.snapshot().counts.completed_read_ops;
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let frames = case
        .reads
        .read_member_before(0, &address, Instant::now() + WAIT, None)
        .expect("direct read");
    assert_eq!(frames.len(), 1, "one member returns");
    assert_eq!(frames[0], case.frames[0], "the read returns the member");
    let after = case._fixture.metrics.snapshot().counts;
    assert!(
        after.completed_read_ops > before,
        "a direct read records completed read operations: before={before} after={}",
        after.completed_read_ops
    );
    assert!(
        after.completed_read_bytes > 0,
        "a direct read records completed read bytes: {}",
        after.completed_read_bytes
    );
}

#[test]
fn direct_read_resumes_after_controller_loss_single_key() {
    let case = Case::new(1);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    // Populate the grant snapshot before the loss.
    let first = case
        .reads
        .read_member_before(0, &address, Instant::now() + WAIT, None)
        .expect("first direct read");
    assert_eq!(first[0], case.frames[0], "first read returns the member");
    let file = address.offset / case._fixture.config.partition.wal_file_bytes;
    register_reconnect_target(&case.pool, &case._fixture, file);
    case.reads
        .direct
        .as_ref()
        .force_next_controller_loss_for_test()
        .expect("inject lost controller");
    let resumed = case
        .reads
        .read_member_before(0, &address, Instant::now() + WAIT, None)
        .expect("direct read resumes after controller loss");
    assert_eq!(resumed[0], case.frames[0], "resumed read returns the value");
    let counts = case._fixture.metrics.snapshot().counts;
    assert!(
        counts.read_controller_resumes > 0,
        "the lost controller resume is recorded: {}",
        counts.read_controller_resumes
    );
}

struct MultiOwnerCase {
    _fixtures: Vec<Fixture>,
    _registries: Vec<tempdir::TempDir>,
    reads: Arc<ReadService>,
    _pools: Vec<Arc<LiveControllerPool>>,
    positions: Vec<(usize, PhysicalValueAddress)>,
    frames: Vec<Bytes>,
}

impl MultiOwnerCase {
    fn new(owners: usize, batches_per_owner: usize) -> Self {
        Self::with_timeout(owners, batches_per_owner, WAIT)
    }

    fn with_timeout(owners: usize, batches_per_owner: usize, read_timeout: Duration) -> Self {
        Self::on(
            owners,
            || Fixture::single_partition(16384),
            |fixture, owner| {
                (0..batches_per_owner)
                    .map(|sequence| fixture.batch((owner * batches_per_owner + sequence) as u64))
                    .collect()
            },
            read_timeout,
        )
    }

    /// Each owner writes the batches `batches` gives it, one per group.
    fn on(
        owners: usize,
        fixture: impl Fn() -> Fixture,
        batches: impl Fn(&Fixture, usize) -> Vec<CompleteBatch>,
        read_timeout: Duration,
    ) -> Self {
        assert!(owners >= 2, "multi-owner fixture needs at least two owners");
        let mut fixtures = Vec::with_capacity(owners);
        let mut registries = Vec::with_capacity(owners);
        let mut pools = Vec::with_capacity(owners);
        let mut clients = Vec::with_capacity(owners * 2);
        let mut positions = Vec::new();
        let mut frames = Vec::new();
        let mut config = None;
        for owner in 0..owners {
            let fixture = fixture();
            let registry_dir = tempdir::TempDir::new("direct-multi-registry").expect("registry");
            let registry = LiveConnectionRegistry::open(
                &registry_dir.path().join("registry"),
                crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
            )
            .expect("registry");
            let pool = Arc::new(LiveControllerPool::new(registry, 64, 8).expect("pool"));
            registries.push(registry_dir);
            pools.push(Arc::clone(&pool));
            let mut control = fixture.writer();
            control
                .set_live_metrics(Arc::clone(&fixture.metrics))
                .expect("control metrics");
            control.set_live_pool(Arc::clone(&pool));
            let mut pin = fixture.writer();
            pin.set_live_metrics(Arc::clone(&fixture.metrics))
                .expect("pin metrics");
            pin.set_live_pool(Arc::clone(&pool));
            let partition = fixture.config.partition.partition;
            let locations = Arc::new(
                LocationTable::from_stored(
                    &[StreamLocation {
                        partition,
                        generation: 1,
                    }],
                    &[partition],
                )
                .expect("locations"),
            );
            for batch in batches(&fixture, owner) {
                let receipts = control
                    .submit_and_drain_leased_group(
                        1,
                        vec![batch.clone()],
                        &WriteTimeline::default(),
                        partition,
                    )
                    .expect("leased write");
                let version_position = position(&batch, receipts[0].appended().address());
                let address = version_position
                    .resolve_address(&locations)
                    .expect("position resolves");
                positions.push((owner, address));
                frames.push(member_frame(&batch, &version_position));
            }
            control
                .wait_leased_control(&mut Vec::new(), None)
                .expect("control settled");
            if config.is_none() {
                let mut coordinator =
                    crate::distributed::remote_db::pipeline_tests::coordinator_config(
                        1,
                        128,
                        2,
                        fixture.tls.clone(),
                    );
                coordinator.storage.database = fixture.config.partition.inventory.database;
                coordinator.storage.partitions =
                    fixture.config.partition.inventory.partitions.clone();
                coordinator.storage.batch_limits = fixture.config.partition.batch_limits;
                coordinator.storage.group_limits = fixture.config.partition.group_limits;
                coordinator.storage.fragment_bytes = fixture.config.partition.fragment_bytes;
                coordinator.storage.wal_file_bytes = fixture.config.partition.wal_file_bytes;
                coordinator.storage.max_batches_per_partition =
                    fixture.config.partition.max_batches;
                coordinator.storage.max_reference_metadata_bytes =
                    fixture.config.partition.max_reference_metadata_bytes;
                coordinator.tls = fixture.tls.clone();
                coordinator.live_nvme = control.live_config_for_test().expect("live config");
                coordinator.max_pending_reads = 64;
                coordinator.max_pending_read_bytes = 32 * 1024 * 1024;
                coordinator.timeout = read_timeout;
                coordinator.endpoints.clear();
                config = Some(coordinator);
            }
            config
                .as_mut()
                .expect("config")
                .endpoints
                .push(RemoteEndpoint {
                    partition,
                    address: fixture.endpoint.clone(),
                    server_name: fixture.tls.server_name.clone(),
                });
            clients.push(pin);
            clients.push(control);
            fixtures.push(fixture);
        }
        let config = config.expect("at least one owner config");
        let reads = Arc::new(
            ReadService::from_clients(
                &config,
                1,
                clients,
                &mut RecoveryStats::default(),
                Arc::new(std::sync::OnceLock::new()),
            )
            .expect("read service"),
        );
        Self {
            _fixtures: fixtures,
            _registries: registries,
            reads,
            _pools: pools,
            positions,
            frames,
        }
    }
}

/// The read timeout of the deadline blame tests: an owner is blamed when it
/// had at least half of it to answer.
const BLAME_TIMEOUT: Duration = Duration::from_secs(4);

#[test]
fn a_read_deadline_blames_only_the_owner_that_did_not_answer() {
    let case = MultiOwnerCase::with_timeout(2, 1, BLAME_TIMEOUT);
    let stalled = case.reads.direct.stall_control_for_test(0);
    let error = case
        .reads
        .read_members_before(&case.positions, Instant::now() + BLAME_TIMEOUT, None)
        .expect_err("the stalled owner misses the deadline");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    assert_eq!(
        error.late_owners(),
        [0],
        "the owner that answered is not blamed"
    );
    drop(stalled);
}

#[test]
fn a_cold_page_asks_every_owner_at_once() {
    let case = MultiOwnerCase::with_timeout(2, 1, BLAME_TIMEOUT);
    let stalled = [
        case.reads.direct.stall_control_for_test(0),
        case.reads.direct.stall_control_for_test(1),
    ];
    let error = case
        .reads
        .read_members_before(&case.positions, Instant::now() + BLAME_TIMEOUT, None)
        .expect_err("no owner answers");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    assert_eq!(error.late_owners(), [0, 1], "both owners were asked");
    drop(stalled);
}

#[test]
fn a_cold_page_asks_once_per_file() {
    let case = MultiOwnerCase::new(2, 3);
    case.reads
        .read_members_before(&case.positions, Instant::now() + WAIT, None)
        .expect("the page reads");
    assert_eq!(
        case.reads.direct.resolves_sent_for_test(),
        2,
        "each owner's three members are in one file"
    );
}

/// A resolve that finds the pins or the pool full sends its reader to wait.
/// A wake that arrives after the answer ends the wait at once, and the answer
/// itself wakes nobody: blocked readers must not wake each other.
#[test]
fn a_wake_after_a_blocked_resolve_is_not_lost() {
    let case = MultiOwnerCase::new(2, 1);
    case.reads
        .direct
        .arm_resolve_error_for_test(0, io::ErrorKind::WouldBlock);
    case.reads.direct.wake_before_next_blocked_wait_for_test();
    let generation = case.reads.direct.wake_generation_for_test(0);
    let resolves = case.reads.direct.resolves_sent_for_test();
    case.reads
        .read_members_before(&case.positions[..1], Instant::now() + WAIT, None)
        .expect("the second resolve attaches the file");
    assert_eq!(case.reads.direct.resolves_sent_for_test(), resolves + 2);
    assert_eq!(case.reads.direct.slept_blocked_waits_for_test(), 0);
    // The injected wake and the answer that attached the file.
    assert_eq!(
        case.reads.direct.wake_generation_for_test(0),
        generation + 2
    );
}

#[test]
fn a_full_mailbox_is_blamed_and_holds_no_other_owner_back() {
    let case = MultiOwnerCase::with_timeout(2, 1, BLAME_TIMEOUT);
    let stalled = case.reads.direct.stall_control_for_test(0);
    case.reads.direct.fill_mailbox_for_test(0);
    let error = case
        .reads
        .read_members_before(&case.positions, Instant::now() + BLAME_TIMEOUT, None)
        .expect_err("the first owner takes no question");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    assert_eq!(error.late_owners(), [0], "the full owner is named");
    drop(stalled);
    // The second owner was asked: its file is attached and needs no actor.
    let _second = case.reads.direct.stall_control_for_test(1);
    case.reads
        .read_members_before(&case.positions[1..], Instant::now() + BLAME_TIMEOUT, None)
        .expect("the second owner's file was attached");
}

#[test]
fn a_full_mailbox_behind_a_silent_owner_is_blamed_too() {
    let case = MultiOwnerCase::with_timeout(2, 1, BLAME_TIMEOUT);
    let stalled = [
        case.reads.direct.stall_control_for_test(0),
        case.reads.direct.stall_control_for_test(1),
    ];
    case.reads.direct.fill_mailbox_for_test(1);
    let error = case
        .reads
        .read_members_before(&case.positions, Instant::now() + BLAME_TIMEOUT, None)
        .expect_err("no owner answers");
    assert_eq!(error.late_owners(), [0, 1], "both owners are silent");
    drop(stalled);
}

#[test]
fn an_owner_asked_with_little_time_left_is_not_blamed() {
    let case = MultiOwnerCase::with_timeout(2, 1, BLAME_TIMEOUT);
    let stalled = case.reads.direct.stall_control_for_test(0);
    // Less than half of the read timeout is left when the owner is asked.
    let error = case
        .reads
        .read_members_before(
            &case.positions,
            Instant::now() + BLAME_TIMEOUT * 3 / 8,
            None,
        )
        .expect_err("the owner gets too little time");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    assert!(
        error.late_owners().is_empty(),
        "an owner without time is not blamed: {:?}",
        error.late_owners()
    );
    drop(stalled);
}

#[test]
fn direct_read_resumes_after_controller_loss_across_owners() {
    let case = MultiOwnerCase::new(2, 2);
    let first = case
        .reads
        .read_members_before(&case.positions, Instant::now() + WAIT, None)
        .expect("initial multi-owner read");
    assert_eq!(first, case.frames, "initial multi-owner frames match");
    for (owner, address) in &case.positions {
        let fixture = &case._fixtures[*owner];
        let file = address.offset / fixture.config.partition.wal_file_bytes;
        register_reconnect_target(&case._pools[*owner], fixture, file);
    }
    case.reads
        .direct
        .as_ref()
        .force_next_controller_loss_for_test()
        .expect("inject lost controllers");
    let resumed = case
        .reads
        .read_members_before(&case.positions, Instant::now() + WAIT, None)
        .expect("multi-owner read resumes after controller loss");
    assert_eq!(resumed, case.frames, "resumed multi-owner frames match");
    let resumes: u64 = case
        ._fixtures
        .iter()
        .map(|fixture| fixture.metrics.snapshot().counts.read_controller_resumes)
        .sum();
    assert!(
        resumes > 0,
        "multi-owner controller loss records a resume: {resumes}"
    );
}

impl Drop for MultiOwnerCase {
    fn drop(&mut self) {
        let _ = self.reads.stop();
    }
}

#[test]
fn two_hundred_fifty_six_callers_complete_with_bounded_lazy_rings() {
    let case = Case::build(1, 256, WAIT);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let expected = case.frames[0].clone();
    let reads = Arc::clone(&case.reads);
    let barrier = Arc::new(Barrier::new(256));
    let mut handles = Vec::with_capacity(256);
    for _ in 0..256 {
        let reads = Arc::clone(&reads);
        let barrier = Arc::clone(&barrier);
        let expected = expected.clone();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            let frames = reads
                .read_member_before(0, &address, Instant::now() + WAIT, None)
                .expect("caller read completes");
            assert_eq!(frames.len(), 1, "one member returns");
            assert_eq!(frames[0], expected, "the caller reads the exact frame");
        }));
    }
    for handle in handles {
        handle.join().expect("caller thread completes");
    }
    let created = case.reads.direct_rings_created_for_test();
    assert!(
        (1..=256).contains(&created),
        "ring creation stays bounded by max_pending_reads: {created}"
    );
}

#[test]
fn a_resolve_deadline_names_its_owner_only_while_time_was_left() {
    let case = Case::new(2);
    case.reads
        .direct
        .arm_resolve_error_for_test(0, io::ErrorKind::TimedOut);
    let error = read_first(&case).expect_err("the owner does not answer");
    assert_eq!(error.late_owners(), [0], "the owner waited for is named");

    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let error = case
        .reads
        .read_member_before(0, &address, Instant::now(), None)
        .expect_err("the deadline is already spent");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    assert!(
        error.late_owners().is_empty(),
        "a deadline spent before the resolve names no owner"
    );
}

#[test]
fn a_broken_pin_session_is_replaced_and_the_next_read_works() {
    let case = Case::new(2);
    read_first(&case).expect("the first read pins and attaches the file");
    case.reads.direct.break_pin_session_for_test(0);
    read_first(&case).expect("the next read replaces the session and pins again");
    assert_eq!(
        case.reads.direct.lost_pin_sessions_for_test(0),
        1,
        "the loss of the referenced session is counted once"
    );
    assert_next_reads_serve(&case);
}

/// One read of `case`'s first position.
fn read_first(case: &Case) -> Result<super::Frames, LocalDbError> {
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    case.reads
        .read_member_before(0, &address, Instant::now() + WAIT, None)
}

/// After a failed read the authority still serves every member of the same
/// subsystem: the failed one, and a second one.
fn assert_next_reads_serve(case: &Case) {
    assert!(
        !case.reads.failed(),
        "a failed read does not poison the authority"
    );
    for (position, expected) in case.positions.iter().zip(&case.frames).rev() {
        let address = position
            .resolve_address(&case.locations)
            .expect("position resolves");
        let frames = case
            .reads
            .read_member_before(0, &address, Instant::now() + WAIT, None)
            .expect("the next read tries the device again");
        assert_eq!(&frames[0], expected, "the next read returns the member");
    }
}

/// The read profile sample counts a failed read as selected and not completed.
/// A retired member takes no sample, for its second read takes it.
#[test]
fn a_failed_read_takes_a_sample_and_a_retired_member_none() {
    let case = Case::new(2);
    let diagnostics = &case.reads.state.diagnostics;
    let sample = || {
        (
            diagnostics.remaining.load(Ordering::Relaxed),
            diagnostics.completed.load(Ordering::Relaxed),
        )
    };
    diagnostics.remaining.store(4, Ordering::Relaxed);
    case.reads.direct.arm_next_completion_result_for_test(512);
    read_first(&case).expect_err("the short read fails");
    assert_eq!(
        sample(),
        (3, 0),
        "(samples left, completed) after a failure"
    );
    diagnostics.record_read::<()>(&Err(LocalDbError::with_kind(
        std::io::ErrorKind::NotFound,
        "retired member",
    )));
    assert_eq!(sample(), (3, 0), "a retired member takes no sample");
    read_first(&case).expect("the next read returns the member");
    assert_eq!(sample(), (2, 1), "(samples left, completed) after a read");
}

#[test]
fn direct_short_read_on_a_live_controller_fails_only_that_read() {
    let case = Case::new(2);
    case.reads.direct.arm_next_completion_result_for_test(512);
    let error = read_first(&case).expect_err("the short read fails");
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof, "{error}");
    assert!(
        error.to_string().contains("short namespace read"),
        "the error names the short read: {error}"
    );
    assert_next_reads_serve(&case);
}

#[test]
fn direct_exhausted_eio_fails_only_that_read() {
    let case = Case::new(2);
    case.reads.direct.arm_next_read_eio_exhausted_for_test();
    let error = read_first(&case).expect_err("the exhausted EIO fails the read");
    assert_eq!(
        error.kind(),
        io::Error::from_raw_os_error(libc::EIO).kind(),
        "the device error keeps its kind: {error}"
    );
    assert!(
        error.to_string().contains("os error 5"),
        "the error names the device error: {error}"
    );
    assert!(
        case._fixture.metrics.snapshot().counts.read_eio_exhausted > 0,
        "the EIO retry was exhausted"
    );
    assert_next_reads_serve(&case);
}

#[test]
fn direct_control_resolve_errors_fail_only_that_read() {
    let case = Case::new(2);
    for kind in [
        std::io::ErrorKind::Other,
        std::io::ErrorKind::NotConnected,
        std::io::ErrorKind::OutOfMemory,
    ] {
        case.reads.direct.arm_resolve_error_for_test(0, kind);
        let error = read_first(&case).expect_err("the refused resolve fails the read");
        assert_eq!(error.kind(), kind, "{error}");
        assert_next_reads_serve(&case);
    }
}

#[test]
fn a_failed_enter_fails_the_read_and_drops_the_ring() {
    // One ring: the next read needs the slot of the failed one.
    let case = Case::build(2, 1, WAIT);
    case.reads.direct.arm_next_enter_result_for_test(libc::EIO);
    let error = read_first(&case).expect_err("the refused enter fails the read");
    assert!(
        error.to_string().contains("live read ring enter"),
        "the error names the enter: {error}"
    );
    // The kernel took no entry, so nothing waits and the slot is free at once.
    assert_next_reads_serve(&case);
    assert_eq!(
        case.reads.direct_rings_created_for_test(),
        2,
        "the failed ring was dropped and a new one built"
    );
}

#[test]
fn a_deadline_with_nothing_sent_blames_no_owner() {
    // One ring: the next read needs it back.
    let case = Case::build(2, 1, WAIT);
    read_first(&case).expect("warm the grant");
    case.reads
        .direct
        .arm_next_ring_for_test(|ring| ring.refuse_enters(libc::EAGAIN));
    let timeouts = || {
        case.reads
            .state
            .diagnostics
            .read_timeouts
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let timeouts_before = timeouts();
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let deadline = Instant::now() + Duration::from_millis(500);
    let error = case
        .reads
        .read_member_before(0, &address, deadline, None)
        .expect_err("the refused submission misses the deadline");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    assert!(
        error.late_owners().is_empty(),
        "an owner that got nothing is not blamed: {:?}",
        error.late_owners()
    );
    assert_eq!(timeouts(), timeouts_before, "no owner timeout is counted");
    // The ring was dropped with its entry: the slot is free.
    assert_next_reads_serve(&case);
    assert_eq!(
        case.reads.direct_rings_created_for_test(),
        2,
        "a new ring replaced the dropped one"
    );
}

#[test]
fn entries_taken_before_a_failed_enter_wait_in_the_reaper() {
    // Two owners: one ring holds one entry for each.
    let case = MultiOwnerCase::new(2, 1);
    let read = || {
        case.reads
            .read_members_before(&case.positions, Instant::now() + WAIT, None)
    };
    read().expect("warm the grants");
    // A ring holds 4 KiB of this budget: the page takes the rest from the gate.
    case.reads.set_limits_for_test(Some(512 * 1024));
    let direct = &case.reads.direct;
    direct.hold_reaper_for_test(true);
    direct.arm_next_ring_for_test(|ring| ring.take_then_fail_enter(1, libc::EIO));
    let error = read().expect_err("the failed enter fails the read");
    assert!(
        error.to_string().contains("live read ring enter"),
        "the error names the enter: {error}"
    );
    assert_eq!(
        case.reads.direct_checked_out_rings_for_test(),
        1,
        "the taken entry keeps the ring slot"
    );
    assert!(
        case.reads.state.gate.used() > 0,
        "the taken entry keeps the gate bytes"
    );
    direct.hold_reaper_for_test(false);
    let deadline = Instant::now() + WAIT;
    while case.reads.direct_checked_out_rings_for_test() > 0 || case.reads.state.gate.used() > 0 {
        assert!(
            Instant::now() < deadline,
            "the reaper harvests the entry and frees the slot and bytes"
        );
        std::thread::yield_now();
    }
    assert_eq!(
        read().expect("the next read serves"),
        case.frames,
        "both owners serve again"
    );
    case.reads.stop().expect("nothing is left in flight");
}

#[test]
fn entries_never_sent_leave_the_reaper_with_the_sent_ones() {
    // Two owners: one entry is taken, the other is refused for good.
    let case = MultiOwnerCase::new(2, 1);
    let read = || {
        case.reads
            .read_members_before(&case.positions, Instant::now() + WAIT, None)
    };
    read().expect("warm the grants");
    case.reads.direct.arm_next_ring_for_test(|ring| {
        ring.take_then_fail_enter(1, libc::EIO);
        ring.refuse_enters(libc::EIO);
    });
    read().expect_err("the failed enter fails the read");
    // Well before the 30 s drain bound, which would stop the process.
    let deadline = Instant::now() + Duration::from_secs(10);
    while case.reads.direct_checked_out_rings_for_test() > 0 {
        assert!(
            Instant::now() < deadline,
            "the reaper releases the ring slot"
        );
        std::thread::yield_now();
    }
    assert_eq!(
        read().expect("the next read serves"),
        case.frames,
        "both owners serve again"
    );
    case.reads.stop().expect("nothing is left in flight");
}

#[test]
fn direct_resolve_replaces_a_broken_control_session() {
    let case = Case::new(1);
    case.reads.direct.break_control_session_for_test(0);
    let frames = read_first(&case).expect("the resolve replaces the session and reads");
    assert_eq!(frames[0], case.frames[0], "the read returns the member");
    assert!(
        !case.reads.direct.control_session_broken_for_test(0),
        "the broken control session was replaced"
    );
    assert!(!case.reads.failed(), "a broken session does not poison");
}

#[test]
fn direct_short_read_on_a_lost_controller_recovers() {
    let case = Case::new(1);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let first = case
        .reads
        .read_member_before(0, &address, Instant::now() + WAIT, None)
        .expect("first direct read");
    assert_eq!(first[0], case.frames[0], "first read returns the member");
    let file = address.offset / case._fixture.config.partition.wal_file_bytes;
    register_reconnect_target(&case.pool, &case._fixture, file);
    let direct = case.reads.direct.as_ref();
    direct
        .force_next_controller_loss_for_test()
        .expect("inject lost controller");
    direct.arm_next_completion_result_for_test(512);
    let before = case
        ._fixture
        .metrics
        .snapshot()
        .counts
        .read_controller_resumes;
    let resumed = case
        .reads
        .read_member_before(0, &address, Instant::now() + WAIT, None)
        .expect("a short read on a lost controller recovers");
    assert_eq!(resumed[0], case.frames[0], "resumed read returns the value");
    assert!(
        !case.reads.failed(),
        "a short read of a lost controller does not poison the authority"
    );
    assert_eq!(
        case._fixture
            .metrics
            .snapshot()
            .counts
            .read_controller_resumes
            - before,
        1,
        "exactly one controller resume is counted"
    );
}

#[test]
fn direct_eio_is_retried_by_the_ring_without_poisoning() {
    let case = Case::new(1);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    case.reads
        .direct
        .as_ref()
        .arm_next_completion_result_for_test(-libc::EIO);
    let frames = case
        .reads
        .read_member_before(0, &address, Instant::now() + WAIT, None)
        .expect("the ring re-reads the failed page");
    assert_eq!(
        frames[0], case.frames[0],
        "the retried page returns the member"
    );
    assert!(
        !case.reads.failed(),
        "a retried EIO page does not poison the authority"
    );
    assert!(
        case._fixture.metrics.snapshot().counts.read_eio_retries > 0,
        "the EIO page retry is recorded"
    );
}

#[test]
fn direct_eagain_enter_is_retried_without_poisoning() {
    let case = Case::new(1);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    case.reads
        .direct
        .as_ref()
        .arm_next_enter_result_for_test(libc::EAGAIN);
    let frames = case
        .reads
        .read_member_before(0, &address, Instant::now() + WAIT, None)
        .expect("an EAGAIN enter is retried");
    assert_eq!(
        frames[0], case.frames[0],
        "the retried enter returns the member"
    );
    assert!(
        !case.reads.failed(),
        "an EAGAIN enter does not poison the authority"
    );
}

/// A budget under which the ring of a one-ring case holds no whole block, so
/// every read takes its blocks from the gate.
const GATED: usize = 16_000;

#[test]
fn a_wait_for_gate_bytes_is_bounded_by_the_read_deadline() {
    let case = Case::build(1, 1, WAIT);
    case.reads.set_limits_for_test(Some(GATED));
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let held = case.reads.hold_gate_for_test().expect("hold the gate");
    let started = Instant::now();
    let error = case
        .reads
        .read_member_before(0, &address, started + Duration::from_millis(50), None)
        .expect_err("a read waiting for bytes observes its deadline");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "the wait keeps the deadline kind: {error}"
    );
    assert_eq!(
        case.reads.direct_checked_out_rings_for_test(),
        0,
        "a read waiting for bytes holds no ring"
    );
    drop(held);
    let frames = read_first(&case).expect("the next read admits and completes");
    assert_eq!(
        frames[0], case.frames[0],
        "the admitted read returns the member"
    );
    assert_eq!(case.reads.state.gate.used(), 0, "every byte is released");
    assert!(
        !case.reads.failed(),
        "a bounded wait does not poison the authority"
    );
}

#[test]
fn direct_one_device_read_per_get_and_per_distinct_position() {
    let case = Case::new(8);
    for index in 0..8 {
        let before = case._fixture.metrics.snapshot().counts.completed_read_ops;
        let fresh = case.new_reader(WAIT);
        let value = fresh
            .read(KeySpace(0), &case.key, case.positions[index])
            .expect("the direct read succeeds")
            .expect("the member is a put");
        assert_eq!(value, case.values[index], "the read returns value {index}");
        let after = case._fixture.metrics.snapshot().counts.completed_read_ops;
        assert_eq!(
            after - before,
            1,
            "scalar get {index} issues one device read"
        );
    }
    let fresh = case.new_reader(WAIT);
    let rows = vec![
        (case.key.clone(), case.positions[0]),
        (case.key.clone(), case.positions[0]),
    ];
    let before = case._fixture.metrics.snapshot().counts.completed_read_ops;
    let values = fresh
        .read_many(KeySpace(0), &rows)
        .expect("the duplicate batch succeeds");
    assert_eq!(values.len(), 2, "every requested slot returns");
    assert!(
        values
            .iter()
            .all(|value| value.as_ref() == Some(&case.values[0])),
        "both duplicate slots return the value"
    );
    let after = case._fixture.metrics.snapshot().counts.completed_read_ops;
    assert_eq!(
        after - before,
        1,
        "duplicate positions in one call share one device read"
    );
    let fresh = case.new_reader(WAIT);
    let rows = vec![(case.key.clone(), case.positions[0]); 40];
    let before = case._fixture.metrics.snapshot().counts.completed_read_ops;
    let values = fresh
        .read_many(KeySpace(0), &rows)
        .expect("the hash-indexed duplicate batch succeeds");
    assert_eq!(values.len(), rows.len(), "every duplicate slot returns");
    assert!(
        values
            .iter()
            .all(|value| value.as_ref() == Some(&case.values[0])),
        "the hash-indexed duplicates return the value"
    );
    let after = case._fixture.metrics.snapshot().counts.completed_read_ops;
    assert_eq!(
        after - before,
        1,
        "forty duplicate positions share one device read"
    );
}

#[test]
fn direct_byte_budget_splits_a_page_and_preserves_order() {
    let case = Case::new(2);
    let addresses = [
        case.positions[0]
            .resolve_address(&case.locations)
            .expect("first position resolves"),
        case.positions[1]
            .resolve_address(&case.locations)
            .expect("second position resolves"),
    ];
    let wal_file_bytes = case._fixture.config.partition.wal_file_bytes;
    let blocks = |address: &PhysicalValueAddress| -> usize {
        let block = 4096u64;
        let offset = address.offset % wal_file_bytes;
        let aligned = (offset % block + u64::from(address.len)).div_ceil(block) * block;
        usize::try_from(aligned).expect("block length") + 4095
    };
    let one = blocks(&addresses[0]).max(blocks(&addresses[1]));
    // The gate keeps half the budget, less than one member's blocks: the two
    // members split, and each runs alone.
    case.reads.set_limits_for_test(Some(one * 3 / 2));
    let before = case.reads.live_read_submissions_for_test();
    let fresh = case.new_reader(WAIT);
    let rows = vec![
        (case.key.clone(), case.positions[0]),
        (case.key.clone(), case.positions[1]),
    ];
    let values = fresh
        .read_many(KeySpace(0), &rows)
        .expect("a page above the byte budget splits into waves");
    assert_eq!(values.len(), 2, "both slots return");
    assert_eq!(
        values[0].as_ref(),
        Some(&case.values[0]),
        "the first slot keeps input order"
    );
    assert_eq!(
        values[1].as_ref(),
        Some(&case.values[1]),
        "the second slot keeps input order"
    );
    assert_eq!(
        case.reads.live_read_submissions_for_test() - before,
        2,
        "the page ran as two waves"
    );
    assert!(
        !case.reads.failed(),
        "a byte-budget split does not poison the authority"
    );
}

#[test]
fn adjacent_members_of_a_page_share_their_blocks_in_one_wave() {
    // Eight small members in neighbouring blocks: one merged buffer of them
    // fits this budget with one ring, eight padded buffers would not.
    let case = Case::build(8, 1, WAIT);
    case.reads.set_limits_for_test(Some(40 * 1024));
    let members: Vec<_> = case
        .positions
        .iter()
        .map(|position| {
            let address = position
                .resolve_address(&case.locations)
                .expect("position resolves");
            (0, address)
        })
        .collect();
    let before = case.reads.live_read_submissions_for_test();
    let frames = case
        .reads
        .read_members_before(&members, Instant::now() + WAIT, None)
        .expect("the page reads");
    assert_eq!(frames, case.frames, "every member in input order");
    assert_eq!(
        case.reads.live_read_submissions_for_test() - before,
        1,
        "one wave"
    );
}

#[test]
fn large_values_are_written_and_read_back() {
    // The largest is the frame bound less the headers and padding.
    for len in [32 * 1024 * 1024, 64 * 1024 * 1024 - 16 * 1024] {
        let fixture = Fixture::large_values(len);
        let batch = fixture.value_batch(1, len);
        let case = Case::on(fixture, vec![batch], 256, 64 * 1024 * 1024, WAIT);
        let frames = read_first(&case).expect("the value reads with the default budget");
        assert!(frames[0] == case.frames[0], "{len} bytes read back");
        // A budget below the value: the read takes all of it and runs alone.
        case.reads.set_limits_for_test(Some(1 << 20));
        let frames = read_first(&case).expect("the value reads alone");
        assert!(frames[0] == case.frames[0], "{len} bytes read back alone");
        assert_eq!(case.reads.state.gate.used(), 0, "every byte is released");
    }
}

#[test]
fn concurrent_reads_hold_at_most_the_budget_or_one_oversized_read() {
    const MIB: usize = 1 << 20;
    const BUDGET: usize = 4 * MIB;
    const LARGE: usize = 6 * MIB;
    // Five owners with a 1 MiB value each; the first also has one above the
    // budget, and a page of all six is above it too.
    let case = MultiOwnerCase::on(
        5,
        || Fixture::large_values(LARGE),
        |fixture, owner| {
            let mut batches = vec![fixture.value_batch(2 * owner as u64, MIB)];
            if owner == 0 {
                batches.push(fixture.value_batch(1, LARGE));
            }
            batches
        },
        WAIT,
    );
    case.reads.set_limits_for_test(Some(BUDGET));
    let barrier = Barrier::new(64);
    std::thread::scope(|scope| {
        for caller in 0..64 {
            let (case, barrier) = (&case, &barrier);
            scope.spawn(move || {
                barrier.wait();
                for round in 0..4 {
                    let range = match caller % 16 {
                        0 => 0..case.positions.len(),
                        1 => 1..2,
                        _ => {
                            let index = (caller + round) % case.positions.len();
                            index..index + 1
                        }
                    };
                    let frames = case
                        .reads
                        .read_members_before(
                            &case.positions[range.clone()],
                            Instant::now() + 6 * WAIT,
                            None,
                        )
                        .expect("every read is admitted in time");
                    assert!(frames == case.frames[range.clone()], "members {range:?}");
                }
            });
        }
    });
    let peak = case.reads.direct.peak_blocks_for_test();
    assert!(
        (LARGE..=LARGE + 4 * 4096).contains(&peak),
        "the large read ran alone and nothing above it: {peak} bytes held"
    );
    assert_eq!(case.reads.state.gate.used(), 0, "every byte is released");
}

/// Reads that do not end hold every ring they may claim: all the shared
/// rings, and owner 0's reserve. A page of the other owners still ends, split
/// over their reserves; a page with owner 0 ends at its deadline.
#[test]
fn reads_of_one_owner_leave_the_reserves_of_the_others() {
    let case = MultiOwnerCase::new(3, 1);
    let read = |members: &[(usize, PhysicalValueAddress)], deadline: Duration| {
        case.reads
            .read_members_before(members, Instant::now() + deadline, None)
    };
    read(&case.positions, WAIT).expect("warm the grants");
    let owner0 = case.reads.direct.hold_rings_for_test(Some(0));
    assert_eq!(
        read(&case.positions[1..], WAIT).expect("the other owners read"),
        case.frames[1..],
        "their page splits over their reserves"
    );
    let error = read(
        &[case.positions[1], case.positions[0]],
        Duration::from_millis(200),
    )
    .expect_err("owner 0's part waits for its reserve to its deadline");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    drop(owner0);
    assert_eq!(
        read(&case.positions, WAIT).expect("the rings are back"),
        case.frames,
        "a page over every owner reads again"
    );
}

#[test]
fn direct_oversized_requests_fail_before_device_io() {
    let case = Case::new(1);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let before = case._fixture.metrics.snapshot().counts.completed_read_ops;
    let too_many = vec![(0usize, address); 257];
    let error = case
        .reads
        .read_members_before(&too_many, Instant::now() + WAIT, None)
        .expect_err("a request above the page bound fails");
    assert!(
        error.message().contains("page bound"),
        "the oversized request names the page bound: {}",
        error.message()
    );
    let after = case._fixture.metrics.snapshot().counts.completed_read_ops;
    assert_eq!(after, before, "an oversized request issues no device read");
    assert!(
        !case.reads.failed(),
        "an oversized request does not poison the authority"
    );
}

/// A read that is counted but holds no ring, no admission credit and no lock:
/// only its call count keeps `stop` waiting.
#[test]
fn stop_waits_for_a_read_that_holds_no_ring() {
    let case = Case::build(1, 1, WAIT);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let (parked, resume) = case.reads.direct_pause_next_read_entry();
    let reads = Arc::clone(&case.reads);
    let reader = std::thread::spawn(move || {
        reads.read_member_before(0, &address, Instant::now() + WAIT, None)
    });
    parked.recv_timeout(WAIT).expect("reader parks");
    assert_eq!(case.reads.direct_checked_out_rings_for_test(), 0);
    let stopped = Arc::clone(&case.reads);
    let stopper = std::thread::spawn(move || stopped.stop());
    // Two polls of the wait loop, or a stop that returned without waiting.
    while case.reads.direct_stop_polls_for_test() < 2 && !stopper.is_finished() {
        std::thread::yield_now();
    }
    assert!(
        !stopper.is_finished(),
        "stop must wait for the read that holds no ring"
    );
    resume.send(()).expect("release the parked read");
    let error = reader
        .join()
        .expect("reader thread completes")
        .expect_err("the stopped read fails");
    assert!(
        error.message().contains("poisoned or closed"),
        "the active read observes stop: {}",
        error.message()
    );
    stopper
        .join()
        .expect("stop thread completes")
        .expect("stop succeeds");
}

#[test]
fn stop_wakes_a_read_waiting_for_bytes() {
    let case = Case::build(1, 1, WAIT);
    case.reads.set_limits_for_test(Some(GATED));
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let held = case.reads.hold_gate_for_test().expect("hold the gate");
    let reads = Arc::clone(&case.reads);
    let reader = std::thread::spawn(move || {
        reads.read_member_before(0, &address, Instant::now() + WAIT, None)
    });
    let deadline = Instant::now() + WAIT;
    while case.reads.state.gate.waiting() == 0 {
        assert!(Instant::now() < deadline, "the read waits for bytes");
        std::thread::yield_now();
    }
    case.reads.stop().expect("stop succeeds");
    let error = reader
        .join()
        .expect("reader thread completes")
        .expect_err("the stopped read fails");
    assert!(
        error.message().contains("poisoned or closed"),
        "the waiting read observes stop: {}",
        error.message()
    );
    drop(held);
    assert!(
        !case.reads.failed(),
        "a read stopped by clean shutdown does not poison the service"
    );
}

#[test]
fn a_failed_construction_leaves_no_control_actor() {
    direct::fail_start::arm(0);
    let error = Case::try_build(1, 4, WAIT)
        .err()
        .expect("the injected failure fails the construction");
    assert!(
        error.to_string().contains("injected construction failure"),
        "unexpected error: {error}"
    );
    let clients = direct::fail_start::clients();
    assert_eq!(clients.len(), 1, "one control actor had started");
    assert_eq!(
        clients[0].strong_count(),
        0,
        "the actor was joined, so it holds its client no longer"
    );
}

/// Read position `index` on the calling thread of a new thread.
fn spawn_read(
    case: &Case,
    index: usize,
) -> std::thread::JoinHandle<Result<super::Frames, LocalDbError>> {
    let address = case.positions[index]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let reads = Arc::clone(&case.reads);
    std::thread::spawn(move || reads.read_member_before(0, &address, Instant::now() + WAIT, None))
}

#[test]
fn more_callers_than_rings_each_read_their_own_member() {
    let case = Case::build(8, 2, WAIT);
    let barrier = Arc::new(Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|index| {
            let address = case.positions[index]
                .resolve_address(&case.locations)
                .expect("position resolves");
            let expected = case.frames[index].clone();
            let reads = Arc::clone(&case.reads);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..32 {
                    let frames = reads
                        .read_member_before(0, &address, Instant::now() + WAIT, None)
                        .expect("a caller waits for a ring and reads");
                    assert_eq!(frames[0], expected, "each caller gets its own member");
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().expect("caller thread completes");
    }
    assert!(
        case.reads.direct_rings_created_for_test() <= 2,
        "the pool bound holds"
    );
}

#[test]
fn the_reaper_releases_a_read_that_timed_out_in_flight() {
    // One ring: the next read needs it back.
    let case = Case::build(2, 1, WAIT);
    let (paused, resume) = case.reads.direct.pause_next_submitted_read_for_test();
    let reader = spawn_read(&case, 0);
    paused.recv_timeout(WAIT).expect("the read submits");
    resume.send(true).expect("abandon the read");
    let error = reader
        .join()
        .expect("reader thread completes")
        .expect_err("the abandoned read times out");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    assert_next_reads_serve(&case);
    case.reads.stop().expect("nothing is left in flight");
}

#[test]
fn a_file_retired_under_a_read_in_flight_serves_that_read_and_later_ones() {
    let case = Case::build(2, 4, WAIT);
    let (paused, resume) = case.reads.direct.pause_next_submitted_read_for_test();
    let in_flight = spawn_read(&case, 0);
    paused.recv_timeout(WAIT).expect("the read submits");
    // A failed read of the same file retires it while the first one holds it.
    case.reads.direct.arm_next_read_eio_exhausted_for_test();
    spawn_read(&case, 1)
        .join()
        .expect("reader thread completes")
        .expect_err("the exhausted EIO fails its read");
    let later = spawn_read(&case, 1);
    resume.send(false).expect("resume the read");
    let first = in_flight
        .join()
        .expect("reader thread completes")
        .expect("the read in flight completes");
    assert_eq!(first[0], case.frames[0], "it returns its member");
    let later = later
        .join()
        .expect("reader thread completes")
        .expect("the file opens again");
    assert_eq!(
        later[0], case.frames[1],
        "the later read returns its member"
    );
    assert_next_reads_serve(&case);
    case.reads.stop().expect("nothing is left in flight");
}
