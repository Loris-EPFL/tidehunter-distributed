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
        let fixture = Fixture::single_partition(16384);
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
        let mut written = Vec::with_capacity(batches);
        let mut positions = Vec::with_capacity(batches);
        for sequence in 0..batches {
            let batch = fixture.batch(sequence as u64);
            let receipts = client
                .submit_and_drain_leased_group(
                    1,
                    vec![batch.clone()],
                    &WriteTimeline::default(),
                    partition,
                )
                .expect("leased write");
            positions.push(position(&batch, receipts[0].appended().address()));
            written.push(batch);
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
        config.max_pending_read_bytes = 16 * 1024 * 1024;
        config.timeout = WAIT;
        config.live_nvme = client.live_config_for_test().expect("live config");

        let mut pin_client = fixture.writer();
        pin_client
            .set_live_metrics(Arc::clone(&fixture.metrics))
            .expect("pin client metrics");
        pin_client.set_live_pool(Arc::clone(&pool));
        let clients = vec![pin_client, client];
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
        Self {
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
        }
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
    let entry = &batch.encoded()
        [descriptor.offset as usize + 8..(descriptor.offset + descriptor.len) as usize];
    VersionPosition::member(
        batch.version(),
        0,
        batch_address,
        0,
        descriptor,
        crc32fast::hash(entry),
    )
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
            .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
fn direct_reads_resume_after_retirement_pause() {
    let case = Case::new(1);
    let pause = case
        .reads
        .pause_live_for_retirement()
        .expect("idle direct service pauses");
    drop(pause);
    let fresh = case.new_reader(WAIT);
    let value = fresh
        .read(KeySpace(0), &case.key, case.positions[0])
        .expect("read after resume")
        .expect("the member is a put");
    assert_eq!(value, case.values[0], "the resumed read returns the value");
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
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
        assert!(owners >= 2, "multi-owner fixture needs at least two owners");
        let mut fixtures = Vec::with_capacity(owners);
        let mut registries = Vec::with_capacity(owners);
        let mut pools = Vec::with_capacity(owners);
        let mut clients = Vec::with_capacity(owners * 2);
        let mut positions = Vec::with_capacity(owners * batches_per_owner);
        let mut frames = Vec::with_capacity(owners * batches_per_owner);
        let mut config = None;
        for owner in 0..owners {
            let fixture = Fixture::single_partition(16384);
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
            for sequence in 0..batches_per_owner {
                let batch = fixture.batch((owner * batches_per_owner + sequence) as u64);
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
        "the owner never asked is not blamed"
    );
    drop(stalled);
}

#[test]
fn an_owner_asked_with_little_time_left_is_not_blamed() {
    let case = MultiOwnerCase::with_timeout(2, 1, BLAME_TIMEOUT);
    let slow = case.reads.direct.stall_control_for_test(0);
    let stalled = case.reads.direct.stall_control_for_test(1);
    let reads = Arc::clone(&case.reads);
    let positions = case.positions.clone();
    let reader = std::thread::spawn(move || {
        reads.read_members_before(&positions, Instant::now() + BLAME_TIMEOUT, None)
    });
    // The first owner answers only after more than half of the deadline has
    // passed: the passing time is the condition under test.
    std::thread::sleep(BLAME_TIMEOUT * 5 / 8);
    drop(slow);
    let error = reader
        .join()
        .expect("reader thread completes")
        .expect_err("the second owner gets too little time");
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
                .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
        .read_member_before(0, &address, 0, Instant::now(), None)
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
fn read_first(case: &Case) -> Result<Vec<Bytes>, LocalDbError> {
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    case.reads
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
            .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
            .expect("the next read tries the device again");
        assert_eq!(&frames[0], expected, "the next read returns the member");
    }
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
    // One ring and one request credit: the next read needs both back.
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
        .read_member_before(0, &address, 0, deadline, None)
        .expect_err("the refused submission misses the deadline");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
    assert!(
        error.late_owners().is_empty(),
        "an owner that got nothing is not blamed: {:?}",
        error.late_owners()
    );
    assert_eq!(timeouts(), timeouts_before, "no owner timeout is counted");
    // The ring was dropped with its entry: the slot and the credit are free.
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
    let direct = &case.reads.direct;
    direct.hold_reaper_for_test(true);
    direct.arm_next_ring_for_test(|ring| ring.take_then_fail_enter(1, libc::EIO));
    let error = read().expect_err("the failed enter fails the read");
    assert!(
        error.to_string().contains("live read ring enter"),
        "the error names the enter: {error}"
    );
    assert!(
        case.reads.state.retained_requests() > 0,
        "the taken entry keeps the credits"
    );
    assert_eq!(
        case.reads.direct_checked_out_rings_for_test(),
        1,
        "the taken entry keeps the ring slot"
    );
    direct.hold_reaper_for_test(false);
    let deadline = Instant::now() + WAIT;
    while case.reads.state.retained_requests() > 0
        || case.reads.direct_checked_out_rings_for_test() > 0
    {
        assert!(
            Instant::now() < deadline,
            "the reaper harvests the entry: {} requests retained",
            case.reads.state.retained_requests()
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
    while case.reads.state.retained_requests() > 0
        || case.reads.direct_checked_out_rings_for_test() > 0
    {
        assert!(
            Instant::now() < deadline,
            "the reaper releases the ring: {} requests retained",
            case.reads.state.retained_requests()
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
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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

#[test]
fn direct_admission_park_is_bounded_by_the_read_deadline() {
    let case = Case::build(1, 1, WAIT);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let held = case
        .reads
        .state
        .reserve(1, 1, 1, 1)
        .expect("hold the only request credit");
    let started = Instant::now();
    let error = case
        .reads
        .read_member_before(0, &address, 0, started + Duration::from_millis(50), None)
        .expect_err("a parked admission observes its read deadline");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "the parked admission keeps the deadline kind: {error}"
    );
    assert!(
        started.elapsed() < WAIT,
        "the admission park is bounded by the read deadline"
    );
    drop(held);
    let frames = case
        .reads
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
        .expect("the next read admits and completes");
    assert_eq!(
        frames[0], case.frames[0],
        "the admitted read returns the member"
    );
    assert!(
        !case.reads.failed(),
        "a bounded admission park does not poison the authority"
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
    let single_charge = |address: &PhysicalValueAddress| -> usize {
        let block = 4096u64;
        let offset = address.offset % wal_file_bytes;
        let start = offset / block * block;
        let end = offset + u64::from(address.len);
        let aligned_end = end.div_ceil(block) * block;
        let plan = usize::try_from(aligned_end - start).expect("plan length") + 4095;
        512 + super::member_charge(address).expect("member charge") + plan
    };
    let limit = single_charge(&addresses[0]).max(single_charge(&addresses[1]));
    case.reads.set_limits_for_test(Some(limit));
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
    assert!(
        !case.reads.failed(),
        "a byte-budget split does not poison the authority"
    );
}

#[test]
fn direct_reads_refuse_outstanding_pause_and_block_new_admission() {
    let case = Case::new(1);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let held = case
        .reads
        .state
        .reserve(1, 1, 1, 1)
        .expect("hold one read credit");
    let error = case
        .reads
        .pause_live_for_retirement()
        .err()
        .expect("retirement refuses while a read credit is held");
    assert!(
        error.message().contains("outstanding reads"),
        "the refusal names outstanding reads: {}",
        error.message()
    );
    drop(held);
    let pause = case
        .reads
        .pause_live_for_retirement()
        .expect("an idle direct service pauses");
    let error = case
        .reads
        .read_member_before(
            0,
            &address,
            0,
            Instant::now() + Duration::from_millis(50),
            None,
        )
        .expect_err("a paused admission waits to its deadline");
    assert_eq!(
        error.kind(),
        io::ErrorKind::TimedOut,
        "the paused admission keeps the deadline kind: {error}"
    );
    drop(pause);
    let frames = case
        .reads
        .read_member_before(0, &address, 0, Instant::now() + WAIT, None)
        .expect("the resumed admission serves the read");
    assert_eq!(
        frames[0], case.frames[0],
        "the resumed read returns the member"
    );
    assert!(
        !case.reads.failed(),
        "a clean retirement pause does not poison the authority"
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
    let error = case
        .reads
        .read_member_before(0, &address, 16 * 1024 * 1024, Instant::now() + WAIT, None)
        .expect_err("a request above the byte budget fails");
    assert!(
        error.message().contains("byte budget"),
        "the oversized request names the byte budget: {}",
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
        reads.read_member_before(0, &address, 0, Instant::now() + WAIT, None)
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
fn stop_waits_for_an_active_read_waiter() {
    let case = Case::build(1, 1, WAIT);
    let address = case.positions[0]
        .resolve_address(&case.locations)
        .expect("position resolves");
    let held = case
        .reads
        .state
        .reserve(1, 1, 1, 1)
        .expect("hold the only request credit");
    let (parked, resume) = case.reads.pause_admission_wait();
    let reads = Arc::clone(&case.reads);
    let reader = std::thread::spawn(move || {
        reads.read_member_before(0, &address, 0, Instant::now() + WAIT, None)
    });
    let _observed = parked.recv_timeout(WAIT).expect("reader parks");
    let stopped = Arc::clone(&case.reads);
    let (stop_done, stop_result) = std::sync::mpsc::sync_channel(1);
    let stopper = std::thread::spawn(move || {
        let result = stopped.stop();
        let _ = stop_done.send(result);
    });
    // The parked reader holds the park lock, so stop cannot pass its wake yet.
    while !case
        .reads
        .state
        .stopped
        .load(std::sync::atomic::Ordering::Acquire)
    {
        std::thread::yield_now();
    }
    assert!(
        stop_result.try_recv().is_err(),
        "stop must wait for the active read waiter"
    );
    resume.send(()).expect("release the parked admission wait");
    drop(held);
    let error = reader
        .join()
        .expect("reader thread completes")
        .expect_err("the stopped read fails");
    assert!(
        error.message().contains("poisoned or closed"),
        "the active read observes stop: {}",
        error.message()
    );
    stop_result
        .recv_timeout(WAIT)
        .expect("stop completes after the read exits")
        .expect("stop succeeds");
    stopper.join().expect("stop thread completes");
    assert!(
        !case.reads.failed(),
        "a read stopped by clean shutdown does not poison the service"
    );
}
