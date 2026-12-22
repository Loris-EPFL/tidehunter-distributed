//! Lane-level coverage of the hybrid value path: `ValueReader` over the real
//! leased read service, its two admission routes (caller-inline and reactor
//! lane), coalescing of one immutable position, byte-budget wave splitting, and
//! the retirement pause.
//!
//! These tests recreate the coverage the S8 read-path re-cut dropped when the
//! old `pending_read/{tests,live_inline_tests}.rs` were left undeclared. They
//! are written against the post-hybrid interfaces only — `ValueReader`,
//! `ReadService`, `ReadBatch`, `ReadRequest` — so they stay valid once S6 wires
//! the table and S11 deletes the exact index.
//!
//! Harness shape: one owner from the leased ordinary-file fixture, written
//! through the production leased client so the value WAL holds real member
//! frames; the position of each member is derived from the batch encoding and
//! the owner's returned address, never from the file the lane will read, so a
//! wrong offset in `VersionPosition::member` moves the read and the oracle
//! apart and fails. `payload_crc` is `crc32` of the member's native entry, the
//! slice a publisher CRCs, not the identity `MemberChecksum`.
//!
//! Negative-control ledger (each test names the production line whose removal
//! makes it fail; a control that only hangs is marked as such):
//!
//! | Test | Removed production line | Effect |
//! |---|---|---|
//! | `inline_read_serves_a_cached_grant_and_skips_the_actor` | `ReadService::read_inline`'s `self.read_live_inline(..)` dispatch (`pending_read.rs`) | the read takes the actor, `live_inline == 0` |
//! | `inline_fallback_serves_through_the_lane_worker` | `read_live_inline`'s `if !cache.inline_ready(position)` fallback (`live_inline.rs`) | a grantless lane attempts I/O inline, the grant fallback counter stays 0 |
//! | `admission_park_is_bounded_by_the_read_deadline` | `Some(deadline)` in `ValueReader::fetch`'s `wait_admission` (`hybrid/read.rs`) | the read parks until `WAIT`; the test then fails at its `expect`, it does not hang |
//! | `coalesced_submissions_share_one_flight` | the `flights.find_lane(node, position)` reuse arm of `submit_until_planned` (`pending_read.rs`) | a second flight is allocated, `coalesced_members == 0` |
//! | `byte_limited_dispatch_splits_waves_and_preserves_order` | the per-member charge check in `ReadBatch::dispatch_traced` (`pending_read.rs`) | all members are admitted in one wave |
//! | `retirement_pause_refuses_outstanding_reads_and_blocks_admission` | `retained.0 != 0` in `pause_idle_nvme` (`pending_read.rs`) | retirement starts while a caller still holds a read |
//! | `a_batch_read_i_o_deadline_must_stay_typed_and_retryable` | the `TimedOut` arm in `Request::complete_nvme` (`pending_read.rs`), reached through `LiveReadCache::admit`'s early return on a spent remaining budget (`tcp/live_read.rs`) | the lane completion poisons the authority, so the stored result reaches the caller as "read authority is poisoned or closed" and the second read fails |
//! | `a_published_completion_outlives_the_call_deadline` | the ready check before the deadline in `ReadRequest::finish` (`pending_read.rs`) | the published frame is reported as `TimedOut` and never decoded |
//! | `a_copied_flight_result_keeps_its_error_kind` | `error.kind()` in `copied_read_error` (`pending_read.rs`) | the stored deadline reaches the caller as `Other` |
//! | `an_inline_read_i_o_deadline_must_stay_typed_and_retryable` | `live_error`'s `Timeout` arm (`tcp/live_read.rs`) and the `TimedOut` arm in `read_live_inline` (`live_inline.rs`) | the error is `Other` and the inline path poisons the authority |
//! | `a_submission_time_timeout_is_retried_within_the_call_deadline` | the retry loop in `LiveReadCache::advance` (`tcp/live_read.rs`) | the forced timeout surfaces and `read_retries == 0` |
//! | `a_held_control_turn_does_not_stall_the_owners_other_lane` | the `lane.control_turn.held()` skip in `read_live_inline`'s lane selection (`live_inline.rs`) | the joining read waits on the held lane's driver, so it does not return before the hold is released and the test fails at its `recv_timeout` |
//! | `a_read_declines_a_held_control_turn_before_the_registry` | `ControlTurn::enter` in the lane worker's idle close (`live_lane.rs`) and the pre-registry hold check of `read_live_inline` (`live_inline.rs`) | no hold is published, `live_inline_fallback_busy` stays 0, and the test fails at its bound instead of parking |
//! | `a_lane_start_waits_for_the_lent_cache_instead_of_building_one` | `CacheOwner::acquire` in `live_lane::start` (the old `acquire_or_create` built `unwrap_or_default`) | the start returns while the token is lent and reports "built a second cache instead of waiting for the lent one" |
//! | `an_inline_caller_bounded_waits_for_a_peer_ring_token` | `CacheOwner::try_acquire` refusal fallback in `read_live_inline` (`live_inline.rs`) | the caller does not decline on the busy token, so the ring-fallback assertion and the below-half-deadline bound fail |
//! | `a_lane_inline_retirement_wakes_the_admission_waiter` | `release_inline`'s retirement notify and `LaneScheduling::wait_inline_retired` (`pending_read.rs`) | the waiter returns only at its patience bound instead of when the inline flight retires |
//! | `a_ring_declined_read_retries_when_the_lane_retires` | `lane_inline_refusal`'s own arm in `ValueReader::fetch` (`hybrid/read.rs`) | the refused read parks on the admission generation, which no refusal moved, so it returns `TimedOut` only at its read deadline instead of being served after the peer retires |
//! | `a_page_wave_refused_by_an_inline_lane_retries_when_the_lane_retires` | the lane-inline refusal arm of `ValueReader::drain` (`hybrid/read.rs`) | the wave parks on the admission generation, which no refusal moved, so it returns `TimedOut` only at its page deadline instead of being served after the peer retires |

use super::*;
use crate::distributed::codec::{CompleteBatch, Mutation};
use crate::distributed::durability::DurabilityTier;
use crate::distributed::hybrid::location::{LocationTable, StreamLocation};
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::read::ValueReader;
use crate::distributed::nvmeof::live_connect::LiveConnectionRegistry;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::remote_db::RemoteEndpoint;
use crate::distributed::remote_db::read_cache::ReadCache;
use crate::distributed::tcp::leased_tests::Fixture;
use crate::distributed::tcp::live_read::tests::{OWNER_LOCAL_PIN, owner_holds_live_pin};
use crate::distributed::types::PhysicalValueAddress;
use crate::distributed::write_timeline::WriteTimeline;
use crate::key_shape::{KeyShape, KeySpace};
use std::sync::Arc;
use std::time::Duration;

/// Read deadline used by the cases that expect a bounded park.
const SHORT_READ_TIMEOUT: Duration = Duration::from_millis(100);
/// The one patience bound of this module: how long a test waits for work that
/// must happen. A deliberate short timeout (`SHORT_READ_TIMEOUT`) is the only
/// other duration; neither is raised to make a slow run pass.
const WAIT: Duration = Duration::from_secs(10);

/// One owner, its written members and the read service over it.
struct Case {
    fixture: Fixture,
    reads: Arc<ReadService>,
    reader: ValueReader,
    /// The keyspace shape, so a test can decode a returned frame the same way
    /// the value path does.
    shape: Arc<KeyShape>,
    locations: Arc<LocationTable>,
    positions: Vec<VersionPosition>,
    /// The member frame each position names, derived from the batch encoding.
    frames: Vec<Bytes>,
    key: Bytes,
    /// The index key of each batch, so a test can read distinct positions
    /// without tripping the member's key check.
    keys: Vec<Bytes>,
    values: Vec<Bytes>,
    /// Keeps the controller registry alive for the pool the lanes use.
    _registry: tempdir::TempDir,
}

impl Case {
    fn new(batches: usize) -> Self {
        Self::with_timeout(batches, WAIT)
    }

    fn with_timeout(batches: usize, read_timeout: Duration) -> Self {
        Self::with_inline_limit(
            batches,
            read_timeout,
            crate::distributed::remote_db::RemoteDatabaseConfig::DEFAULT_MAX_INLINE_READS_PER_LANE,
        )
    }

    fn with_inline_limit(batches: usize, read_timeout: Duration, inline_limit: usize) -> Self {
        Self::with_lanes(batches, read_timeout, inline_limit, 1)
    }

    /// One owner with `lanes` read lanes, each on its own connection over the
    /// fixture partition, as a production open builds them.
    fn with_lanes(
        batches: usize,
        read_timeout: Duration,
        inline_limit: usize,
        lanes: usize,
    ) -> Self {
        Self::build(batches, read_timeout, inline_limit, lanes, false)
    }

    /// A case whose members hold a 5000-byte value, so a page can cross the
    /// decode pool's measured payload break-even.
    fn with_big_values(batches: usize) -> Self {
        Self::build(
            batches,
            WAIT,
            crate::distributed::remote_db::RemoteDatabaseConfig::DEFAULT_MAX_INLINE_READS_PER_LANE,
            1,
            true,
        )
    }

    fn build(
        batches: usize,
        read_timeout: Duration,
        inline_limit: usize,
        lanes: usize,
        big_value: bool,
    ) -> Self {
        assert!(lanes >= 1, "an owner has at least one read lane");
        let fixture = Fixture::single_partition(DurabilityTier::Native, 16384);
        let mut client = fixture.writer();
        // The pool must exist before the first submission: the write route
        // registers each leased extent's ordinary-file namespace in it, and
        // the read lane's permanent-export grant reuses that entry.
        let registry_dir = tempdir::TempDir::new("lane-registry").unwrap();
        let registry = LiveConnectionRegistry::open(
            &registry_dir.path().join("registry"),
            crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
        )
        .unwrap();
        let pool = Arc::new(LiveControllerPool::new(registry, 64, 8).unwrap());
        client.set_live_pool(Arc::clone(&pool));
        let partition = fixture.config.partition.partition;
        let mut batches_written = Vec::with_capacity(batches);
        let mut positions = Vec::with_capacity(batches);
        for sequence in 0..batches {
            let batch = if big_value {
                fixture.big_batch(sequence as u64)
            } else {
                fixture.batch(sequence as u64)
            };
            let receipts = client
                .submit_and_drain_leased_group(
                    1,
                    vec![batch.clone()],
                    &WriteTimeline::default(),
                    partition,
                )
                .unwrap();
            positions.push(position(&batch, receipts[0].appended().address()));
            batches_written.push(batch);
        }
        let frames = batches_written
            .iter()
            .zip(&positions)
            .map(|(batch, position)| member_frame(batch, position))
            .collect();
        let values = batches_written.iter().map(put_value).collect();
        let keys = batches_written.iter().map(put_key).collect();
        let key = put_key(&batches_written[0]);
        // The leased write route leaves its prelease exchange outstanding on
        // the control channel; a read lane's own control exchange would then
        // be refused. Complete it before the client moves to the read service,
        // as the leased fixtures do after a group write.
        client.wait_leased_control(&mut Vec::new(), None).unwrap();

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
        config.read_lanes = Some(lanes);
        config.max_inline_reads_per_lane = inline_limit;
        config.max_pending_reads = 32;
        config.max_pending_read_bytes = 8 * 1024 * 1024;
        config.timeout = WAIT;
        config.live_nvme = client.live_config_for_test().unwrap();

        // Additional read lanes connect like the production read set: one
        // connection each over the same owner, sharing the controller pool.
        let mut clients = Vec::with_capacity(lanes + 1);
        let mut pin_client = fixture.writer();
        pin_client.set_live_pool(Arc::clone(&pool));
        clients.push(pin_client);
        clients.push(client);
        for _ in 1..lanes {
            let mut lane_client = fixture.writer();
            lane_client.set_live_pool(Arc::clone(&pool));
            clients.push(lane_client);
        }
        let reads = Arc::new(
            ReadService::from_clients(
                &config,
                1,
                clients,
                &mut RecoveryStats::default(),
                Arc::new(std::sync::OnceLock::new()),
            )
            .unwrap(),
        );
        // Arm the finite read-profile sample. `actor_completed` counts only
        // sampled requests, so without it the counter stays 0 whichever route
        // served a read and "the actor did not run" would assert nothing.
        let diagnostics = &reads.state.diagnostics;
        diagnostics.limit.store(1024, Ordering::Relaxed);
        diagnostics.remaining.store(1024, Ordering::Relaxed);
        let shape = Arc::new(KeyShape::from_yaml(&fixture.config.shape_yaml).unwrap());
        let locations = Arc::new(
            LocationTable::from_stored(
                &[StreamLocation {
                    partition,
                    generation: 1,
                }],
                &[partition],
            )
            .expect("test location table"),
        );
        let cache = Arc::new(ReadCache::new(1024 * 1024));
        let reader = ValueReader::new(
            Arc::clone(&reads),
            cache,
            Arc::clone(&shape),
            Arc::clone(&locations),
            read_timeout,
        );
        Self {
            fixture,
            reads,
            reader,
            shape,
            locations,
            positions,
            frames,
            key,
            keys,
            values,
            _registry: registry_dir,
        }
    }

    fn inline_reads(&self) -> u64 {
        self.reads
            .state
            .diagnostics
            .live_inline
            .load(Ordering::Relaxed)
    }

    fn actor_reads(&self) -> u64 {
        self.reads.state.diagnostics.actor_completed()
    }

    /// Whether one lane's cached grant can serve `position` inline right now:
    /// the same predicate `begin_inline` uses before it submits.
    fn address(&self, position: VersionPosition) -> PhysicalValueAddress {
        position
            .resolve_address(&self.locations)
            .expect("test position resolves")
    }

    fn lane_ready(&self, lane: usize, position: &PhysicalValueAddress) -> bool {
        let lanes = self.reads.lanes[0].read();
        let driver = lanes[lane].driver.lock();
        driver
            .live_cache
            .as_ref()
            .is_some_and(|cache| cache.inline_ready(position))
    }

    fn grant_fallbacks(&self) -> u64 {
        self.reads
            .state
            .diagnostics
            .live_inline_fallback_grant
            .load(Ordering::Relaxed)
    }

    fn busy_fallbacks(&self) -> u64 {
        self.reads
            .state
            .diagnostics
            .live_inline_fallback_busy
            .load(Ordering::Relaxed)
    }

    fn ring_fallbacks(&self) -> u64 {
        self.reads
            .state
            .diagnostics
            .live_inline_fallback_ring
            .load(Ordering::Relaxed)
    }

    fn lane_work_waiters(&self, lane: usize) -> usize {
        let lanes = self.reads.lanes[0].read();
        lanes[lane]
            .scheduling
            .priority_waiters
            .load(Ordering::SeqCst)
    }

    fn coalesced(&self) -> u64 {
        self.reads.state.coalesced_members.load(Ordering::Relaxed)
    }

    fn pooled_decodes(&self) -> u64 {
        self.reads
            .state
            .diagnostics
            .decode_pool_batches
            .load(Ordering::Relaxed)
    }

    fn inline_decodes(&self) -> u64 {
        self.reads
            .state
            .diagnostics
            .decode_inline_batches
            .load(Ordering::Relaxed)
    }

    /// Members the long-request hash index coalesced; zero proves the scan ran.
    fn indexed_coalesced(&self) -> usize {
        self.reads.state.flights[0].indexed_coalesced() as usize
    }
}

impl Drop for Case {
    fn drop(&mut self) {
        let _ = self.reads.stop();
    }
}

/// Member position of a fixture batch's first record at its owner address.
///
/// `payload_crc` is `crc32` of the member's native entry: the slice the
/// publisher CRCs and the reader recomputes.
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
    .expect("valid test position")
}

/// The member frame `position` names, derived from the batch encoding rather
/// than from the file the lane will read.
fn member_frame(batch: &CompleteBatch, position: &VersionPosition) -> Bytes {
    let descriptor = batch.record_descriptors()[0];
    assert_eq!(
        descriptor.len,
        position.len(),
        "the position names this member's frame"
    );
    Bytes::copy_from_slice(
        &batch.encoded()[descriptor.offset as usize..(descriptor.offset + descriptor.len) as usize],
    )
}

/// The key and value of the fixture batch's only mutation.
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

/// Verify a returned member frame and decode it exactly as the value path
/// does: the length header, the position's payload CRC and the native entry.
fn decoded_value(case: &Case, position: &VersionPosition, frame: &Bytes) -> Bytes {
    let header = frame.get(..8).expect("a member frame carries its header");
    let declared = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let payload = frame.slice(8..);
    assert_eq!(
        declared,
        payload.len(),
        "the member frame length matches its header"
    );
    assert_eq!(
        crc32fast::hash(&payload),
        position.payload_crc(),
        "the member payload matches the publisher's CRC"
    );
    let (key, value) = crate::db::decode_record_frame(
        case.shape.ks(KeySpace(0)),
        &case.key,
        Bytes::copy_from_slice(&payload),
    )
    .expect("the member decodes as a native entry")
    .expect("the member is a put");
    assert_eq!(
        key, case.key,
        "the member names the key the index asked for"
    );
    value
}

/// A stored result reaches each consumer through `try_result`'s copy, so the
/// copy must keep the class: a caller that classifies by kind cannot tell a
/// deadline from a broken lane once the kind is flattened to `Other`.
#[test]
fn a_copied_flight_result_keeps_its_error_kind() {
    let stored = LocalDbError::with_kind(
        std::io::ErrorKind::TimedOut,
        "remote read I/O deadline expired",
    );
    let copy = copied_read_error(&stored);
    assert_eq!(
        copy.kind(),
        std::io::ErrorKind::TimedOut,
        "a copied deadline stays a deadline: {copy}"
    );
    assert_eq!(
        copy.to_string(),
        stored.to_string(),
        "the copy keeps the stored message"
    );
}

/// A cached grant lets the caller read on the lane it already owns; the actor
/// never sees the request.
#[test]
fn inline_read_serves_a_cached_grant_and_skips_the_actor() {
    let case = Case::new(1);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    let value = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .unwrap()
        .expect("a put member returns its value");
    drop(parked);
    assert_eq!(value, case.values[0]);
    assert_eq!(case.inline_reads(), 1, "the caller-inline route served it");
    assert_eq!(case.actor_reads(), 0, "no reactor lane touched the request");
}

/// Without a cached grant the inline route must decline for that grant, not
/// fail: the same value read completes through the lane worker.
///
/// The worker is parked at its loop-top test hook first. At that point it owns
/// neither `lane.driver` nor `lane.client`, so the decline cannot be the
/// scheduling-dependent `busy` reason: the test proves the missing-grant
/// premise, and the busy counter is a control.
#[test]
fn inline_fallback_serves_through_the_lane_worker() {
    let case = Case::new(1);
    let parked = case.reads.bench_park_live_lane(0);
    let inline = case
        .reads
        .read_inline(0, &case.address(case.positions[0]), 0)
        .expect("a missing grant is a decline, not a failure");
    assert!(
        inline.is_none(),
        "no cached grant: the inline route hands the member back"
    );
    assert_eq!(
        case.grant_fallbacks(),
        1,
        "the missing grant is the recorded decline"
    );
    assert_eq!(
        case.busy_fallbacks(),
        0,
        "the parked worker owns no lane lock, so busy cannot be the reason"
    );
    drop(parked);
    let value = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .unwrap()
        .expect("a put member returns its value");
    assert_eq!(value, case.values[0]);
    assert_eq!(case.inline_reads(), 0, "no grant means no inline serve");
    assert_eq!(case.actor_reads(), 1, "the lane worker served the read");
}

/// A batch whose lane is free and whose cached grants cover every member runs
/// inline on the caller thread: one ring request for the whole wave, no lane
/// worker completion, and the caller drives progress itself.
#[test]
fn get_many_uses_the_caller_inline_route_when_the_lane_is_free() {
    let case = Case::new(2);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    let submissions_before = case
        .reads
        .state
        .live_read_submissions
        .load(Ordering::Relaxed);
    let inline_before = case
        .reads
        .state
        .diagnostics
        .live_inline
        .load(Ordering::Relaxed);
    let owner_inline_before = case.reads.state.owner_diagnostics[0]
        .1
        .live_inline
        .load(Ordering::Relaxed);
    let groups = vec![vec![
        (0usize, case.address(case.positions[0])),
        (1, case.address(case.positions[1])),
    ]];
    let mut batch = ReadBatch::new(
        &case.reads,
        vec![None; 2],
        groups,
        Instant::now() + case.reads.timeout(),
    )
    .unwrap();
    batch.dispatch(&case.reads).unwrap();
    assert!(
        !batch.inline_waves.is_empty(),
        "a free cached lane drives the batch inline"
    );
    assert_eq!(
        case.reads
            .state
            .live_read_submissions
            .load(Ordering::Relaxed),
        submissions_before + 1,
        "the inline wave counts as one remote read submission"
    );
    assert_eq!(
        case.reads
            .state
            .diagnostics
            .live_inline
            .load(Ordering::Relaxed),
        inline_before + 1,
        "the inline wave is visible in the global inline route counter"
    );
    assert_eq!(
        case.reads.state.owner_diagnostics[0]
            .1
            .live_inline
            .load(Ordering::Relaxed),
        owner_inline_before + 1,
        "the inline wave is attributed to its owner"
    );
    assert!(
        case.reads
            .state
            .diagnostics
            .live_inline_max_per_lane
            .load(Ordering::Relaxed)
            >= 1,
        "the inline high-water mark observes the wave"
    );
    assert!(
        case.reads.state.owner_diagnostics[0]
            .1
            .live_inline_max_per_lane
            .load(Ordering::Relaxed)
            >= 1,
        "the per-owner high-water mark observes the wave"
    );
    while !batch.complete() {
        batch.finish_one().unwrap();
    }
    drop(parked);
    assert_eq!(batch.values[0], Some(case.frames[0].clone()));
    assert_eq!(batch.values[1], Some(case.frames[1].clone()));
    assert_eq!(
        case.actor_reads(),
        0,
        "the lane worker did not serve the wave"
    );
}

/// Dropping a batch while its inline wave still owns the ring must complete
/// the request and retire its flight slot exactly once, not strand the slot.
#[test]
fn a_dropped_inline_batch_retires_its_flight_slot() {
    let case = Case::new(2);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    {
        let mut driver = lane.driver.lock();
        let cache = driver.live_cache.as_mut().expect("parked lane cache");
        let id = cache.next_inline_id();
        cache.hold_inline_completions(&[id]);
    }
    let groups = vec![vec![
        (0usize, case.address(case.positions[0])),
        (1, case.address(case.positions[1])),
    ]];
    let mut batch = ReadBatch::new(
        &case.reads,
        vec![None; 2],
        groups,
        Instant::now() + case.reads.timeout(),
    )
    .unwrap();
    batch.dispatch(&case.reads).unwrap();
    assert!(!batch.inline_waves.is_empty());
    let slot = batch.inline_waves[0]
        .request
        .as_ref()
        .expect("active inline wave")
        .flight
        .slot;
    assert!(
        !case.reads.state.flight_ready[slot].is_ready(),
        "the inline wave owns its flight slot before the drop"
    );
    drop(batch);
    assert!(
        case.reads.state.flight_ready[slot].is_ready(),
        "dropping the inline wave retires the same flight slot"
    );
    {
        let mut driver = lane.driver.lock();
        if let Some(cache) = driver.live_cache.as_mut() {
            cache.release_inline_held();
        }
    }
    drop(parked);
}

/// A lost controller on a get_many inline wave declines the admitted wave to
/// the lane instead of poisoning the read authority; the lane reconnects and
/// serves the same flight.
#[test]
fn a_lost_inline_batch_controller_declines_to_the_lane_without_poison() {
    let case = Case::new(1);
    let parked = case.reads.bench_park_live_lane(0);
    assert!(
        case.reads
            .bench_install_owner_local_leased(&case.fixture.node, case.address(case.positions[0])),
        "the fixture installs the owner's WAL with a pooled lease"
    );
    assert!(
        case.reads
            .bench_arm_inline_short_read_loss(0, &case.address(case.positions[0])),
        "the cached grant holds a controller lease to report lost"
    );
    let groups = vec![vec![(0usize, case.address(case.positions[0]))]];
    let mut batch = ReadBatch::new(
        &case.reads,
        vec![None; 1],
        groups,
        Instant::now() + case.reads.timeout(),
    )
    .unwrap();
    batch.dispatch(&case.reads).unwrap();
    assert!(
        !batch.inline_waves.is_empty(),
        "the batch starts on the caller inline route"
    );
    drop(parked);
    while !batch.complete() {
        batch.finish_one().unwrap();
    }
    assert_eq!(batch.values[0], Some(case.frames[0].clone()));
    assert!(
        !case.reads.failed(),
        "a handled batch controller loss must not poison the read authority"
    );
    assert_eq!(
        case.inline_reads(),
        1,
        "the wave took the inline route once"
    );
    assert!(
        case.reads
            .state
            .diagnostics
            .live_lane_depth_max
            .load(Ordering::Relaxed)
            >= 1,
        "the declined wave entered the lane inbox for reconnect and retry"
    );
}

/// A peer inline flight admitted on the same lane must not turn the batch's
/// handback into a refusal: the inline-to-lane conversion is one CAS, and the
/// lane serves the wave once the peer retires.
#[test]
fn inline_batch_handback_converts_atomically_while_a_peer_inline_holds_the_lane() {
    let case = Case::new(1);
    let parked = case.reads.bench_park_live_lane(0);
    assert!(
        case.reads
            .bench_install_owner_local_leased(&case.fixture.node, case.address(case.positions[0])),
        "the fixture installs the owner's WAL with a pooled lease"
    );
    assert!(
        case.reads
            .bench_arm_inline_short_read_loss(0, &case.address(case.positions[0])),
        "the cached grant holds a controller lease to report lost"
    );
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    assert!(
        lane.scheduling.try_admit_inline(8).is_some(),
        "the peer admits one inline flight"
    );
    let peer = InlineLaneReservation(Arc::clone(&lane.scheduling));
    let groups = vec![vec![(0usize, case.address(case.positions[0]))]];
    let mut batch = ReadBatch::new(
        &case.reads,
        vec![None; 1],
        groups,
        Instant::now() + case.reads.timeout(),
    )
    .unwrap();
    batch.dispatch(&case.reads).unwrap();
    assert!(
        !batch.inline_waves.is_empty(),
        "the batch starts on the caller inline route"
    );
    let deadline = Instant::now() + WAIT;
    loop {
        batch.drive_inline_waves();
        if lane.scheduling.inline_count() == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the wave converts its inline reservation into lane work"
        );
        std::thread::yield_now();
    }
    drop(peer);
    drop(parked);
    while !batch.complete() {
        batch.finish_one().unwrap();
    }
    assert_eq!(batch.values[0], Some(case.frames[0].clone()));
    assert!(
        !case.reads.failed(),
        "an atomic handback under peer inline contention must not poison the authority"
    );
}

/// Once a wave is handed back, its flight is no longer inline-only: a lane
/// caller of the same position coalesces onto the handed-back flight instead
/// of starting a duplicate owner read.
#[test]
fn a_handed_back_inline_batch_flight_coalesces_with_a_lane_caller() {
    let case = Case::new(1);
    let parked = case.reads.bench_park_live_lane(0);
    assert!(
        case.reads
            .bench_install_owner_local_leased(&case.fixture.node, case.address(case.positions[0])),
        "the fixture installs the owner's WAL with a pooled lease"
    );
    assert!(
        case.reads
            .bench_arm_inline_short_read_loss(0, &case.address(case.positions[0])),
        "the cached grant holds a controller lease to report lost"
    );
    let groups = vec![vec![(0usize, case.address(case.positions[0]))]];
    let mut batch = ReadBatch::new(
        &case.reads,
        vec![None; 1],
        groups,
        Instant::now() + case.reads.timeout(),
    )
    .unwrap();
    batch.dispatch(&case.reads).unwrap();
    assert!(
        !batch.inline_waves.is_empty(),
        "the batch starts on the caller inline route"
    );
    let flight = Arc::clone(
        &batch.inline_waves[0]
            .request
            .as_ref()
            .expect("active inline wave")
            .flight,
    );
    let mut handed_back = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        batch.drive_inline_waves();
        if case.reads.state.flights[0]
            .find(0, &case.address(case.positions[0]), true)
            .is_some()
        {
            handed_back = true;
            break;
        }
        std::thread::yield_now();
    }
    assert!(
        handed_back,
        "a handed-back flight must be visible to lane-route coalescing"
    );
    let coalesced = case
        .reads
        .submit_positions(0, &[case.address(case.positions[0])], None)
        .expect("a lane caller joins the handed-back flight");
    assert!(
        Arc::ptr_eq(&coalesced.parts[0].0, &flight),
        "the lane caller shares the handed-back flight rather than opening a duplicate"
    );
    assert_eq!(
        case.reads.state.coalesced_members.load(Ordering::Relaxed),
        1,
        "the lane caller coalesces onto the handed-back flight"
    );
    drop(coalesced);
    drop(parked);
    while !batch.complete() {
        batch.finish_one().unwrap();
    }
    assert_eq!(batch.values[0], Some(case.frames[0].clone()));
    assert!(!case.reads.failed());
}

/// With the lane token held by a peer, the same batch hands off to the lane
/// inbox with no timed wait and the lane worker completes it.
#[test]
fn get_many_hands_off_to_the_lane_when_the_token_is_busy() {
    let case = Case::new(2);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    let token = loop {
        if let Some(owner) = CacheOwner::try_acquire(&lane) {
            break owner;
        }
        std::thread::yield_now();
    };
    let groups = vec![vec![
        (0usize, case.address(case.positions[0])),
        (1, case.address(case.positions[1])),
    ]];
    let mut batch = ReadBatch::new(
        &case.reads,
        vec![None; 2],
        groups,
        Instant::now() + case.reads.timeout(),
    )
    .unwrap();
    batch.dispatch(&case.reads).unwrap();
    assert!(
        batch.inline_waves.is_empty(),
        "a held token declines inline and hands the wave to the lane"
    );
    drop(token);
    drop(parked);
    while !batch.complete() {
        batch.finish_one().unwrap();
    }
    assert_eq!(batch.values[0], Some(case.frames[0].clone()));
    assert_eq!(batch.values[1], Some(case.frames[1].clone()));
    assert!(
        case.actor_reads() >= 1,
        "the lane worker completed the handed-off wave"
    );
}

/// A caller that cannot be admitted parks on admission progress with the read
/// deadline as its bound, and reports a typed timeout rather than waiting.
#[test]
fn admission_park_is_bounded_by_the_read_deadline() {
    let case = Case::with_timeout(2, SHORT_READ_TIMEOUT);
    let charge = member_charge(&case.address(case.positions[0])).unwrap();
    // One request fits, the second does not: a request charges 512 of framing
    // plus the member charge, so with a limit of one and a half member charges
    // beyond the framing the second request (512 + charge) exceeds what is left
    // after the first (half a charge).
    case.reads
        .set_limits_for_test(Some(512 + charge + charge / 2), None);
    // Park the lane before it submits, so the first request keeps its credit
    // without completing and the second cannot be admitted.
    let parked = case.reads.bench_park_live_lane(0);
    let held = case
        .reads
        .submit_positions(0, &[case.address(case.positions[0])], None)
        .unwrap();
    // The read runs on a scoped thread and the test waits with its own bound,
    // so a missing deadline in the value path fails here instead of hanging.
    let (done, outcome) = mpsc::channel();
    let result = std::thread::scope(|scope| {
        scope.spawn(|| {
            done.send(case.reader.read(KeySpace(0), &case.key, case.positions[1]))
                .expect("the receiver outlives the scope");
        });
        let result = outcome.recv_timeout(WAIT);
        // Release the credit and the lane so the thread ends whichever way
        // the wait went.
        drop(held);
        drop(parked);
        result
    });
    let refused = result
        .expect("the read ended within the bound instead of parking without a deadline")
        .unwrap_err();
    assert_eq!(
        refused.kind(),
        std::io::ErrorKind::TimedOut,
        "a full authority must end the park with a typed timeout: {refused}"
    );
}

/// Two callers of the same immutable position share one owner flight and one
/// result, so the second costs no transport work.
#[test]
fn coalesced_submissions_share_one_flight() {
    let case = Case::new(1);
    let parked = case.reads.bench_park_live_lane(0);
    let first = case
        .reads
        .submit_positions(0, &[case.address(case.positions[0])], None)
        .unwrap();
    let second = case
        .reads
        .submit_positions(0, &[case.address(case.positions[0])], None)
        .unwrap();
    assert_eq!(case.coalesced(), 1, "the second caller joined the flight");
    drop(parked);
    assert_eq!(first.finish_member().unwrap(), case.frames[0]);
    assert_eq!(second.finish_member().unwrap(), case.frames[0]);
    assert_eq!(
        case.reads.state.retained_requests(),
        0,
        "both callers released their credits"
    );
}

/// The lane worker's completion records the owner request exactly once: the
/// histogram counts completed owner requests, not callers, so a coalesced
/// second caller on the same flight adds nothing.
#[test]
fn a_lane_completion_records_the_owner_request_once() {
    let case = Case::new(1);
    let parked = case.reads.bench_park_live_lane(0);
    let first = case
        .reads
        .submit_positions(0, &[case.address(case.positions[0])], None)
        .unwrap();
    let second = case
        .reads
        .submit_positions(0, &[case.address(case.positions[0])], None)
        .unwrap();
    assert_eq!(case.coalesced(), 1, "the second caller joined the flight");
    assert_eq!(
        case.reads.state.diagnostics.owner_request_count(),
        0,
        "a parked lane has not completed the request yet"
    );
    drop(parked);
    first.finish_member().unwrap();
    second.finish_member().unwrap();
    assert_eq!(
        case.reads.state.diagnostics.owner_request_count(),
        1,
        "the lane worker recorded the one owner request both callers shared"
    );
    assert_eq!(
        case.reads.state.retained_requests(),
        0,
        "both callers released their credits"
    );
}

/// A batch is submitted as the largest admitted waves the byte budget allows,
/// and completed frames land in their caller slots, preserving order.
#[test]
fn byte_limited_dispatch_splits_waves_and_preserves_order() {
    let case = Case::new(3);
    let charge = member_charge(&case.address(case.positions[0])).unwrap();
    // Exactly two members fit: 512 of framing plus two charges, and less than
    // one more.
    case.reads
        .set_limits_for_test(Some(512 + 2 * charge + charge / 2), None);
    let parked = case.reads.bench_park_live_lane(0);
    // Permuted slots: a result stored by completion index instead of by slot
    // would come back in the wrong order.
    let rows: Vec<(usize, PhysicalValueAddress)> = vec![
        (2, case.address(case.positions[0])),
        (0, case.address(case.positions[1])),
        (1, case.address(case.positions[2])),
    ];
    let mut batch = ReadBatch::new(
        &case.reads,
        vec![None; 3],
        vec![rows],
        Instant::now() + WAIT,
    )
    .unwrap();
    batch.dispatch(&case.reads).unwrap();
    assert_eq!(batch.reads.len(), 1, "one wave is one owner request");
    assert_eq!(
        batch.reads[0].0.len(),
        2,
        "one wave admits only the members that fit its byte budget"
    );
    assert!(
        batch.has_unsubmitted(),
        "the remaining member waits for released credit"
    );
    drop(parked);
    let deadline = Instant::now() + WAIT;
    while !batch.complete() {
        let generation = case.reads.admission_generation();
        match batch.dispatch(&case.reads) {
            Ok(()) => {
                if batch.is_idle() {
                    case.reads
                        .wait_admission(generation, Some(deadline))
                        .unwrap();
                } else {
                    batch.finish_one().unwrap();
                }
            }
            Err(error) if admission_error(&error) => {
                case.reads
                    .wait_admission(generation, Some(deadline))
                    .unwrap();
            }
            Err(error) => panic!("read batch dispatch failed: {error}"),
        }
    }
    assert_eq!(
        batch.values,
        vec![
            Some(case.frames[1].clone()),
            Some(case.frames[2].clone()),
            Some(case.frames[0].clone()),
        ],
        "values land in their caller slots, not in completion order"
    );
}

/// Retirement is refused while a caller holds read credit, and while it is in
/// progress every new admission is load, not failure.
#[test]
fn retirement_pause_refuses_outstanding_reads_and_blocks_admission() {
    let case = Case::new(1);
    let held = case
        .reads
        .submit_positions(0, &[case.address(case.positions[0])], None)
        .unwrap();
    let Err(refused) = case.reads.pause_live_for_retirement() else {
        panic!("an outstanding read must refuse the retirement pause");
    };
    assert!(
        refused
            .to_string()
            .contains("finish or drop outstanding reads"),
        "an outstanding read keeps the NVMe-oF grants: {refused}"
    );
    held.finish_member().unwrap();
    let pause = case
        .reads
        .pause_live_for_retirement()
        .expect("an idle authority can retire its grants");
    let blocked = case
        .reads
        .submit_positions(0, &[case.address(case.positions[0])], None);
    let Err(blocked) = blocked else {
        panic!("a paused authority must refuse the submission");
    };
    assert!(
        admission_error(&blocked),
        "a paused authority reports admission load: {blocked}"
    );
    drop(pause);
    let value = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .unwrap()
        .expect("the same lanes serve after the pause");
    assert_eq!(value, case.values[0]);
}

/// An idle lane keeps its owner pin for the reuse window of the next grant
/// and then releases the pins no grant serves. The bound matters for the
/// owner: a poisoned owner reaches terminal authority only when `live_pins`
/// drains, so an idle lane must not hold pins without bound. The reuse after
/// the release is a cache-level case (`tcp::live_read::pin_table_tests`).
#[test]
fn an_idle_lane_releases_its_unserved_pins_after_the_bound() {
    let case = Case::new(1);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    let value = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .unwrap();
    assert_eq!(
        value.as_ref(),
        Some(&case.values[0]),
        "the fixture grant serves the member"
    );
    assert!(
        owner_holds_live_pin(&case.fixture.node, OWNER_LOCAL_PIN),
        "premise: the lane owns the fixture grant's pin"
    );
    // The production window is `LANE_PIN_IDLE_RELEASE`, which the Sui replay's
    // one-to-two-second grant reuse never exceeds; a test shortens it.
    case.reads
        .bench_set_pin_idle_release(0, Some(Duration::from_millis(1)));
    // The idle close drops the grant; the bound then releases its pin.
    wait_for(&case, "the idle lane to release its pin", |case| {
        !owner_holds_live_pin(&case.fixture.node, OWNER_LOCAL_PIN)
    });
    let _ = case.reads.stop();
}

/// A transport deadline is a transient, idempotent-read failure, not a
/// permanent authority failure.
///
/// The submission is admitted with a spent call deadline, so `admit` returns
/// early on the spent remaining budget and the lane's terminal completion is a
/// typed `TimedOut`. The terminal completion is held inside `Request::complete_nvme`
/// after the result is stored, so the test reaches the lane completion and its
/// `TimedOut` exemption instead of the batch's own deadline branch. The first
/// read must report `io::ErrorKind::TimedOut`, and the next read must still be
/// served: a deadline is not a broken lane. The old code flattened it to
/// `Other` and poisoned the whole service, which is the observed
/// `drop_cells_tests` flake.
#[test]
fn a_batch_read_i_o_deadline_must_stay_typed_and_retryable() {
    let case = Case::new(1);
    let (held, completion) = case.reads.bench_hold_completion();
    let mut request = case
        .reads
        .submit_positions_before(0, &[case.address(case.positions[0])], None, Instant::now())
        .expect("admission does not consume the call deadline");
    held.recv_timeout(WAIT)
        .expect("the lane reaches its timed-out terminal completion");
    let signal = Arc::new(BatchSignal::new());
    request.subscribe(&signal);
    completion.release();
    {
        // Wait for the flight to retire before the result is read, so its slot
        // is reusable and the next read cannot coalesce onto it.
        let deadline = Instant::now() + WAIT;
        for (flight, _) in &request.parts {
            assert!(
                flight._credit.state.flight_ready[flight.slot].wait_until(deadline),
                "the timed-out flight retires within the test bound"
            );
        }
    }
    let error = request
        .finish()
        .expect_err("a spent call deadline cannot serve the member");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "the lane deadline must keep its class: {error}"
    );
    // The deadline poisoned nothing: the same authority serves the member.
    let value = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .unwrap()
        .expect("one expired deadline must not fail-stop the read authority");
    assert_eq!(value, case.values[0], "the retried read returns the value");
}

/// A flight whose CQE was accepted and published is a success even when the
/// caller observes it at or after the call deadline. The payload is in hand,
/// so reporting `TimedOut` would drop it and repeat the I/O.
///
/// The terminal completion is held inside `Request::complete_nvme` after the
/// result is stored and before the slot retires. The caller's deadline
/// therefore passes with an accepted CQE and no sleep or load decides the
/// outcome; the release and the readiness wait are the only signals.
#[test]
fn a_published_completion_outlives_the_call_deadline() {
    let case = Case::new(1);
    let (held, completion) = case.reads.bench_hold_completion();
    let mut request = case
        .reads
        .submit_positions_before(
            0,
            &[case.address(case.positions[0])],
            None,
            Instant::now() + WAIT,
        )
        .expect("the fixture admits one member");
    held.recv_timeout(WAIT)
        .expect("the lane reaches its terminal completion");
    // The caller's budget is spent while the accepted CQE is still held.
    request.deadline = Instant::now();
    let signal = Arc::new(BatchSignal::new());
    request.subscribe(&signal);
    completion.release();
    {
        let deadline = Instant::now() + WAIT;
        for (flight, _) in &request.parts {
            assert!(
                flight._credit.state.flight_ready[flight.slot].wait_until(deadline),
                "the published flight wakes its caller within the test bound"
            );
        }
    }
    let frames = request
        .finish()
        .expect("a published completion is returned, not discarded at the deadline");
    assert_eq!(
        frames,
        vec![case.frames[0].clone()],
        "the frame the flight read"
    );
    assert_eq!(
        decoded_value(&case, &case.positions[0], &frames[0]),
        case.values[0],
        "the returned frame decodes to the value the fixture wrote"
    );
    assert_eq!(
        case.reads
            .state
            .diagnostics
            .read_timeouts
            .load(Ordering::Relaxed),
        0,
        "a read that returned its data is not a timeout"
    );
}

/// The caller-inline path has its own error mapping and its own poison site.
/// A deadline there must also stay typed and leave the authority usable.
#[test]
fn an_inline_read_i_o_deadline_must_stay_typed_and_retryable() {
    let case = Case::with_timeout(1, Duration::ZERO);
    // Own the lane so the reads cannot fall back to its worker: the cached
    // grant is installed while the worker is parked, and the park handle stays
    // alive across both reads.
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    let error = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .expect_err("a spent call deadline cannot serve the member");
    assert_eq!(
        error.kind(),
        std::io::ErrorKind::TimedOut,
        "the inline transport deadline must keep its class: {error}"
    );
    assert_eq!(
        case.inline_reads(),
        1,
        "the caller-inline route served the attempt"
    );
    assert_eq!(case.actor_reads(), 0, "no reactor lane touched the request");
    assert_eq!(
        case.reads
            .state
            .diagnostics
            .read_timeouts
            .load(Ordering::Relaxed),
        1,
        "one caller-visible timeout is counted once"
    );
    let again = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .expect_err("the fixture keeps the call deadline at zero");
    assert_eq!(
        again.kind(),
        std::io::ErrorKind::TimedOut,
        "one expired inline deadline must not fail-stop the read authority: {again}"
    );
    assert_eq!(
        case.inline_reads(),
        2,
        "the second read takes the same caller-inline route"
    );
    assert_eq!(
        case.reads
            .state
            .diagnostics
            .read_timeouts
            .load(Ordering::Relaxed),
        2,
        "each caller-visible timeout is counted once"
    );
    drop(parked);
}

/// A submission-time timeout that never reached the ring is retried inside the
/// caller's deadline, and the retry is counted. The hook fails exactly one
/// member submission before any SQE exists, which is the only retry-safe
/// timeout: no buffer can still receive DMA.
#[test]
fn a_submission_time_timeout_is_retried_within_the_call_deadline() {
    let case = Case::new(1);
    {
        let lanes = case.reads.lanes[0].read();
        let mut driver = lanes[0].driver.lock();
        driver
            .live_cache
            .as_mut()
            .expect("the lane owns its read cache")
            .fail_next_read_submission();
    }
    let value = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .expect("the retry inside the call deadline serves the member")
        .expect("the member holds a value");
    assert_eq!(value, case.values[0]);
    let diagnostics = &case.reads.state.diagnostics;
    assert_eq!(
        diagnostics.read_retries.load(Ordering::Relaxed),
        1,
        "one submission-time timeout is retried once"
    );
    assert_eq!(
        diagnostics.read_timeouts.load(Ordering::Relaxed),
        0,
        "the retried read is not a caller-visible timeout"
    );
}

/// A lane read that completes short is not a read-authority verdict when the
/// controller it used was verifiably deleted: the lane requeues the member,
/// evicts the dead controller, reconnects and the value path returns the
/// value. `reads.failed()` stays false, so the write core keeps accepting
/// writes after the healed read.
#[test]
fn a_short_read_on_a_lost_controller_does_not_poison_the_authority() {
    let case = Case::new(1);
    let position = case.positions[0];
    let address = case.address(position);
    // The lane route owns the quarantine and the retry budget; the inline
    // route's decline is covered by `tcp::live_read`.
    case.reads.set_inline_reads_for_test(false);
    let path =
        crate::distributed::tcp::live_read::tests::owner_local_path(&case.fixture.node, address);
    // The ordinary-file fixture has no kernel target: register the owner's
    // export as a local namespace, then make the grant the lane opens report
    // the deletion the kernel would report and complete its read short.
    let parked = case.reads.bench_park_live_lane(0);
    case.reads.bench_register_permanent_local(0, address, &path);
    case.reads.bench_arm_short_read_after_open(0, true);
    drop(parked);
    let before = case
        .fixture
        .metrics
        .snapshot()
        .counts
        .read_controller_resumes;
    let value = case
        .reader
        .read(KeySpace(0), &case.key, position)
        .expect("a resumed short read serves the value")
        .expect("a put member returns its value");
    assert_eq!(
        value, case.values[0],
        "the retried read returns the identical member bytes"
    );
    assert!(
        !case.reads.failed(),
        "a short read of a verifiably lost controller must not poison the read authority"
    );
    assert_eq!(
        case.fixture
            .metrics
            .snapshot()
            .counts
            .read_controller_resumes
            - before,
        1,
        "exactly one controller resume is counted"
    );
}

/// The same short completion with a controller the probe reports live is a
/// media or namespace verdict, not a resumable loss: the read fails, the
/// authority is poisoned and later reads are refused. This pins the
/// unverified-means-fatal contract at the poison site.
#[test]
fn an_unexplained_short_read_still_poisons_the_authority() {
    let case = Case::new(1);
    let position = case.positions[0];
    let address = case.address(position);
    case.reads.set_inline_reads_for_test(false);
    let path =
        crate::distributed::tcp::live_read::tests::owner_local_path(&case.fixture.node, address);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads.bench_register_permanent_local(0, address, &path);
    case.reads.bench_arm_short_read_after_open(0, false);
    drop(parked);
    let before = case
        .fixture
        .metrics
        .snapshot()
        .counts
        .read_controller_resumes;
    let error = case
        .reader
        .read(KeySpace(0), &case.key, position)
        .expect_err("a short read on a live controller is fatal");
    assert!(
        error.to_string().contains("short namespace read"),
        "the fatal verdict names the short read: {error}"
    );
    assert!(
        case.reads.failed(),
        "an unexplained short read must poison the read authority"
    );
    assert_eq!(
        case.fixture
            .metrics
            .snapshot()
            .counts
            .read_controller_resumes,
        before,
        "an unverified short read is never counted as a resume"
    );
    let refused = case
        .reader
        .read(KeySpace(0), &case.key, position)
        .expect_err("a poisoned authority refuses later reads");
    assert!(
        refused
            .to_string()
            .contains("read authority is poisoned or closed"),
        "the later read names the poison: {refused}"
    );
}

/// Wait until the joining reader has reached the lane path and been refused the
/// lane, because the inline producer holds its reservation.
///
/// A reader that coalesced onto the inline flight never reaches that decision,
/// so this stays zero until lane work skips inline flights. It is observed
/// progress with the module's one patience bound, never a latency premise.
fn wait_for_lane_refusal(case: &Case) {
    let deadline = Instant::now() + WAIT;
    let diagnostics = &case.reads.state.diagnostics;
    while diagnostics.admission_retry_lane.load(Ordering::Relaxed) == 0 {
        assert!(
            Instant::now() < deadline,
            "a reader joining an inline read never reached the lane: it coalesced onto the \
             inline flight"
        );
        std::thread::yield_now();
    }
}

/// One parked inline producer, one joining reader, and the controller loss the
/// producer's inline attempt meets. Both callers must end with their member.
fn coalesced_inline_loss_case<J: Send>(
    case: &Case,
    position: VersionPosition,
    join: impl FnOnce() -> Result<J, LocalDbError> + Send,
) -> (Option<Bytes>, Result<J, LocalDbError>) {
    let address = case.address(position);
    let parked = case.reads.bench_park_live_lane(0);
    assert!(
        case.reads
            .bench_install_owner_local_leased(&case.fixture.node, address),
        "the fixture installs the owner's WAL with a pooled controller lease"
    );
    assert!(
        case.reads.bench_arm_inline_short_read_loss(0, &address),
        "the cached grant holds a controller lease to report lost"
    );
    let (inline_entered, wait_entered) = mpsc::sync_channel(1);
    let (resume_inline, wait_resume) = mpsc::sync_channel(1);
    *case.reads.state.inline_pause.lock() = Some((inline_entered, wait_resume));
    let (a, joined) = std::thread::scope(|scope| {
        // Both release handles move into the callback, so a failing wait drops
        // them (worker first, then the producer's pause) before the scope
        // joins the spawned readers.
        let resume_inline = resume_inline;
        let parked = parked;
        let a = scope.spawn(|| case.reader.read(KeySpace(0), &case.key, position));
        wait_entered
            .recv_timeout(WAIT)
            .expect("the inline producer registered its flight before its I/O");
        let joined = scope.spawn(join);
        wait_for_lane_refusal(case);
        resume_inline
            .send(())
            .expect("the inline producer is waiting to submit");
        // The producer's inline attempt still owns the lane; the worker serves
        // the lane request once that attempt has returned or declined.
        drop(parked);
        (
            a.join().expect("the inline producer did not panic"),
            joined.join().expect("the joining reader did not panic"),
        )
    });
    assert_eq!(case.inline_reads(), 1, "the producer took the inline route");
    assert!(
        case.reads
            .state
            .diagnostics
            .live_inline_fallback_grant
            .load(Ordering::Relaxed)
            >= 1,
        "the producer's inline attempt declined its lost controller to the lane"
    );
    assert!(
        !case.reads.failed(),
        "a handled inline controller loss must not poison the read authority"
    );
    (a.expect("the inline producer returns the member"), joined)
}

/// A scalar reader that joins while an inline read is in flight must not
/// receive that read's intentional controller-loss decline as its own failure.
#[test]
fn a_coalesced_reader_does_not_join_an_inline_controller_decline() {
    let case = Case::new(1);
    let position = case.positions[0];
    let (a, b) = coalesced_inline_loss_case(&case, position, || {
        case.reader.read(KeySpace(0), &case.key, position)
    });
    assert!(
        case.reads
            .state
            .diagnostics
            .live_inline_fallback_coalesced
            .load(Ordering::Relaxed)
            >= 1,
        "the joining reader saw the inline flight and declined at its joiner"
    );
    assert_eq!(
        a,
        Some(case.values[0].clone()),
        "the producer's read returns the member after the lane reconnect"
    );
    assert_eq!(
        b.expect("the joining reader returns the member"),
        Some(case.values[0].clone()),
        "the joining reader reads the member through the lane"
    );
}

/// The batch route must not coalesce a page onto an inline flight either: a
/// page whose rows all name the in-flight member (a caller may ask twice) is
/// then the pure-coalesced shape, and it must return the value twice, not the
/// producer's decline.
#[test]
fn a_coalesced_page_does_not_join_an_inline_controller_decline() {
    let case = Case::new(1);
    let position = case.positions[0];
    let rows = vec![(case.key.clone(), position), (case.key.clone(), position)];
    let (a, page) = coalesced_inline_loss_case(&case, position, || {
        case.reader.read_many(KeySpace(0), &rows)
    });
    assert_eq!(
        a,
        Some(case.values[0].clone()),
        "the producer's read returns the member after the lane reconnect"
    );
    assert_eq!(
        page.expect("the joining page returns its values"),
        vec![Some(case.values[0].clone()), Some(case.values[0].clone())],
        "the page reads the member twice through the lane"
    );
}

/// A page at or above the decode payload break-even decodes on the fixed pool,
/// and its values land in caller slot order.
#[test]
fn a_large_page_decodes_on_the_pool_in_slot_order() {
    // 128 members of 5000 bytes cross the 512 KiB break-even.
    let case = Case::with_big_values(128);
    let rows: Vec<(Bytes, VersionPosition)> = case
        .positions
        .iter()
        .map(|position| (case.key.clone(), *position))
        .collect();
    let values = case
        .reader
        .read_many(KeySpace(0), &rows)
        .expect("the page reads");
    let expected: Vec<Option<Bytes>> = case.values.iter().cloned().map(Some).collect();
    assert_eq!(
        values, expected,
        "values land in their caller slots, not in completion order"
    );
    assert_eq!(
        case.pooled_decodes(),
        1,
        "a page above the payload break-even takes the decode pool"
    );
    assert_eq!(
        case.inline_decodes(),
        0,
        "a pooled page must not decode inline as well"
    );
}

/// A page below both decode thresholds decodes on the caller: no handoff is
/// added where it cannot pay for itself.
#[test]
fn a_small_page_decodes_inline_on_the_caller() {
    let case = Case::new(3);
    let rows: Vec<(Bytes, VersionPosition)> = case
        .positions
        .iter()
        .map(|position| (case.key.clone(), *position))
        .collect();
    let values = case
        .reader
        .read_many(KeySpace(0), &rows)
        .expect("the small page reads");
    let expected: Vec<Option<Bytes>> = case.values.iter().cloned().map(Some).collect();
    assert_eq!(values, expected, "the small page answers every slot");
    assert_eq!(
        case.inline_decodes(),
        1,
        "a small page decodes on the caller"
    );
    assert_eq!(
        case.pooled_decodes(),
        0,
        "a small page must not take the decode pool"
    );
}

/// A point read never takes the decode pool: it is not a batch and decodes on
/// the caller.
#[test]
fn a_point_read_never_uses_the_decode_pool() {
    let case = Case::new(1);
    let value = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .expect("the point read succeeds")
        .expect("the member is a put");
    assert_eq!(value, case.values[0], "the point read returns the value");
    assert_eq!(
        case.pooled_decodes(),
        0,
        "a point read is not a decode batch"
    );
    assert_eq!(
        case.inline_decodes(),
        0,
        "a point read is not a decode batch either"
    );
}

/// A pooled page names the member whose frame fails, and fails only that read:
/// the error carries the corrupted slot's position.
#[test]
fn a_pooled_page_names_the_member_that_fails() {
    // 128 members of 5000 bytes cross the 512 KiB break-even.
    let case = Case::with_big_values(128);
    let mut rows: Vec<(Bytes, VersionPosition)> = case
        .positions
        .iter()
        .map(|position| (case.key.clone(), *position))
        .collect();
    let corrupt = 5;
    let position = rows[corrupt].1;
    rows[corrupt].1 = rows[corrupt]
        .1
        .with_payload_crc(position.payload_crc() ^ 0xFFFF_FFFF);
    let failures = case.reader.decode_failure_count();
    let error = case
        .reader
        .read_many(KeySpace(0), &rows)
        .expect_err("a corrupted member fails the page");
    assert!(
        error.message().contains(&format!(
            "version {}:{}",
            position.batch().epoch,
            position.batch().sequence
        )),
        "the error names the corrupted slot's position: {error}"
    );
    assert_eq!(
        case.reader.decode_failure_count() - failures,
        1,
        "one member check failed"
    );
    assert_eq!(
        case.pooled_decodes(),
        1,
        "the failing page still decoded on the pool"
    );
}

/// A 256-member request whose positions repeat coalesces onto one flight
/// member per distinct position: one owner read per position and every slot
/// answered in request order. 256 members is above the scan threshold, so the
/// preallocated hash index does the coalescing.
#[test]
fn a_duplicate_heavy_page_coalesces_to_one_member_per_position() {
    let case = Case::new(2);
    let parked = case.reads.bench_park_live_lane(0);
    let members = 256;
    let distinct = case.positions.len();
    let positions: Vec<PhysicalValueAddress> = (0..members)
        .map(|index| case.address(case.positions[index % distinct]))
        .collect();
    let request = case
        .reads
        .submit_positions(0, &positions, None)
        .expect("the page is admitted");
    assert_eq!(
        case.coalesced(),
        (members - distinct) as u64,
        "every duplicate joined its distinct position"
    );
    assert_eq!(
        case.indexed_coalesced(),
        members,
        "a request above the threshold coalesces through the hash index"
    );
    drop(parked);
    let frames = request.finish().expect("the page completes");
    assert_eq!(frames.len(), members, "one frame per request slot");
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(
            frame,
            &case.frames[index % distinct],
            "slot {index} answers from its own distinct position"
        );
    }
}

/// A short duplicate request coalesces with the scan of its distinct prefix,
/// not the hash index: one flight member per distinct position and every slot
/// answered in request order.
#[test]
fn a_short_duplicate_page_coalesces_by_scanning_its_distinct_prefix() {
    let case = Case::new(2);
    let parked = case.reads.bench_park_live_lane(0);
    let members = 26;
    let distinct = case.positions.len();
    let positions: Vec<PhysicalValueAddress> = (0..members)
        .map(|index| case.address(case.positions[index % distinct]))
        .collect();
    let request = case
        .reads
        .submit_positions(0, &positions, None)
        .expect("the short page is admitted");
    assert_eq!(
        case.coalesced(),
        (members - distinct) as u64,
        "every duplicate joined its distinct position"
    );
    assert_eq!(
        case.indexed_coalesced(),
        0,
        "a request at or below the threshold scans, it does not hash"
    );
    drop(parked);
    let frames = request.finish().expect("the page completes");
    assert_eq!(frames.len(), members, "one frame per request slot");
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(
            frame,
            &case.frames[index % distinct],
            "slot {index} answers from its own distinct position"
        );
    }
}

/// Observed-progress wait with the module's one patience bound.
fn wait_for(case: &Case, what: &str, mut ready: impl FnMut(&Case) -> bool) {
    let deadline = Instant::now() + WAIT;
    while !ready(case) {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::yield_now();
    }
}

/// A3: several callers run inline reads on one lane at the same time, and the
/// lane worker never sees a request.
///
/// The rendezvous is the grant ring itself: the burst's inline completions are
/// held, so a submitted flight cannot finish and release its lane admission
/// until the test lets it. Every caller of the burst is therefore submitted
/// and outstanding at once, and the wait for the K-th submission is a bounded
/// progress wait in the test (`WAIT`), never a park inside the read path. A
/// caller that leaves the inline route is reported by that wait instead of
/// stranding the callers already in flight.
#[test]
fn k_inline_reads_share_one_lane_without_the_worker() {
    let case = Case::new(4);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    // Hold the next inline completions of every cached grant. A submission
    // whose `begin_inline` fails is retried by the value path and takes the
    // next id, so the window is wider than the burst it must cover.
    let first = case.reads.bench_next_inline_id();
    let held = (0..32u64).map(|offset| first + offset).collect::<Vec<_>>();
    case.reads.bench_hold_inline_completions(&held);
    let results = std::thread::scope(|scope| {
        let case = &case;
        let handles = (0..4)
            .map(|index| {
                scope.spawn(move || {
                    case.reader
                        .read(KeySpace(0), &case.keys[index], case.positions[index])
                })
            })
            .collect::<Vec<_>>();
        let deadline = Instant::now() + WAIT;
        while case.inline_reads() < 4 {
            if Instant::now() >= deadline {
                break;
            }
            std::thread::yield_now();
        }
        let all_inline = case.inline_reads();
        // Release the ring before joining or failing: a read must never be
        // left waiting for its deadline by this test.
        case.reads.bench_release_inline_held();
        assert_eq!(
            all_inline,
            4,
            "every read of the burst reached the inline route; \
             busy fallbacks {}, ring fallbacks {}",
            case.busy_fallbacks(),
            case.ring_fallbacks()
        );
        handles
            .into_iter()
            .map(|handle| handle.join().expect("an inline reader does not panic"))
            .collect::<Vec<_>>()
    });
    drop(parked);
    for (index, result) in results.into_iter().enumerate() {
        assert_eq!(
            result.expect("an inline flight returns its member"),
            Some(case.values[index].clone()),
            "reader {index} returns the value its position names"
        );
    }
    assert_eq!(
        case.inline_reads(),
        4,
        "all four reads took the inline route"
    );
    assert_eq!(
        case.busy_fallbacks(),
        0,
        "short contention between inline callers is not a control turn: every caller stays inline"
    );
    assert_eq!(case.actor_reads(), 0, "no reactor lane touched a read");
    let depth = case
        .reads
        .state
        .diagnostics
        .live_inline_max_per_lane
        .load(Ordering::Relaxed);
    assert_eq!(depth, 4, "four inline flights were in flight together");
}

/// A3 with the exclusive-limit value: K = 1 admits at most one inline flight
/// at a time. It is the old behavior's bound.
///
/// The bound is the admission high-water mark, not the route a caller takes: a
/// caller that meets the limit may legitimately be served by the lane worker,
/// so this requires every caller's member and at most one concurrent inline
/// flight, never that all four happened to go inline.
#[test]
fn one_inline_flight_at_a_time_is_the_exclusive_limit() {
    let case = Case::with_inline_limit(4, WAIT, 1);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    let results = std::thread::scope(|scope| {
        let case = &case;
        let handles = (0..4)
            .map(|index| {
                scope.spawn(move || {
                    case.reader
                        .read(KeySpace(0), &case.keys[index], case.positions[index])
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("an inline reader does not panic"))
            .collect::<Vec<_>>()
    });
    for (index, result) in results.into_iter().enumerate() {
        assert_eq!(
            result.expect("a serialized inline flight returns its member"),
            Some(case.values[index].clone()),
            "reader {index} returns the value its position names"
        );
    }
    let max = case
        .reads
        .state
        .diagnostics
        .live_inline_max_per_lane
        .load(Ordering::Relaxed);
    assert!(
        max <= 1,
        "K = 1 admits at most one inline flight per lane, observed {max}"
    );
}

/// A poison fails an inline waiter instead of leaving it to its deadline. The
/// CQE is held, so the flight cannot complete on its own.
#[test]
fn poison_wakes_an_inline_waiter() {
    let case = Case::new(1);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    // Hold the terminal completion of the flight the next inline read takes,
    // so it cannot complete on its own.
    let id = case.reads.bench_next_inline_id();
    case.reads.bench_hold_inline_completions(&[id]);
    let error = std::thread::scope(|scope| {
        let case = &case;
        let reader = scope.spawn(move || {
            case.reader
                .read(KeySpace(0), &case.keys[0], case.positions[0])
        });
        wait_for(case, "the inline flight to start", |case| {
            case.inline_reads() == 1
        });
        case.reads.poison();
        reader.join().expect("the inline reader does not panic")
    });
    case.reads.bench_release_inline_held();
    drop(parked);
    let error = error.expect_err("a poisoned authority fails the inline read");
    assert!(
        error.to_string().contains("poisoned"),
        "the waiter reports the poison, not a timeout: {error}"
    );
}

/// A3: a leader that finishes while another flight is pending hands the reap
/// turn to that flight, and the handed-off flight completes on its CQE.
#[test]
fn inline_reap_hands_off_to_a_pending_flight() {
    let case = Case::new(2);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    // The second inline flight cannot retire until the test releases it.
    let first_id = case.reads.bench_next_inline_id();
    case.reads.bench_hold_inline_completions(&[first_id + 1]);
    let (leader_entered, leader_waiting) = mpsc::sync_channel(1);
    let (leader_resume, leader_release) = mpsc::sync_channel(1);
    *case.reads.state.inline_leader_pause.lock() = Some((leader_entered, leader_release));
    let (first, second) = std::thread::scope(|scope| {
        let case = &case;
        let first = scope.spawn(move || {
            case.reader
                .read(KeySpace(0), &case.keys[0], case.positions[0])
        });
        leader_waiting
            .recv_timeout(WAIT)
            .expect("the first inline flight becomes the reap leader");
        let second = scope.spawn(move || {
            case.reader
                .read(KeySpace(0), &case.keys[1], case.positions[1])
        });
        wait_for(case, "the second inline flight to start", |case| {
            case.inline_reads() == 2
        });
        leader_resume.send(()).expect("the paused leader resumes");
        let first = first
            .join()
            .expect("the first inline reader does not panic");
        // The first flight left while the second was pending: one handoff.
        assert!(
            case.reads
                .state
                .diagnostics
                .live_inline_reap_handoffs
                .load(Ordering::Relaxed)
                >= 1,
            "the reaper handed its turn to the pending flight"
        );
        case.reads.bench_release_inline_held();
        let second = second
            .join()
            .expect("the second inline reader does not panic");
        (first, second)
    });
    drop(parked);
    let first = first.expect("the first flight returns its member");
    let second = second.expect("the handed-off flight returns its member");
    assert_eq!(first, Some(case.values[0].clone()), "the first value");
    assert_eq!(second, Some(case.values[1].clone()), "the second value");
}

/// A stopping lane worker must keep its cache reachable while an inline caller
/// still owns a flight. Taking the cache would fail the drain and drop the
/// ring with the caller's DMA outstanding, which aborts the process.
#[test]
fn shutdown_keeps_the_cache_until_an_inline_call_retires_its_flight() {
    let case = Case::new(1);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    let (leader_entered, leader_waiting) = mpsc::sync_channel(1);
    let (leader_resume, leader_release) = mpsc::sync_channel(1);
    *case.reads.state.inline_leader_pause.lock() = Some((leader_entered, leader_release));
    let error = std::thread::scope(|scope| {
        let case = &case;
        let reader = scope.spawn(move || {
            case.reader
                .read(KeySpace(0), &case.keys[0], case.positions[0])
        });
        leader_waiting
            .recv_timeout(WAIT)
            .expect("the inline flight claims the reap turn");
        assert!(
            owner_holds_live_pin(&case.fixture.node, OWNER_LOCAL_PIN),
            "the owner pin is held while the inline flight owns its grant"
        );
        case.reads.poison();
        // Let the parked worker run its exit path while the flight is still
        // registered and its CQE unharvested.
        drop(parked);
        wait_for(
            case,
            "the worker to keep the cache for the inline flight",
            |case| case.reads.state.worker_shutdown_waiting[0].load(Ordering::Acquire),
        );
        assert_eq!(
            case.inline_reads(),
            1,
            "the flight is still registered when the worker waits"
        );
        leader_resume.send(()).expect("the paused leader resumes");
        reader.join().expect("the inline reader does not panic")
    });
    // Joining the reactor joins the worker; the cache must have drained the
    // real CQE after the caller retired its flight.
    let _ = case.reads.stop();
    assert!(
        !owner_holds_live_pin(&case.fixture.node, OWNER_LOCAL_PIN),
        "the lane releases the owner pin after its final drain"
    );
    let error = error.expect_err("a poisoned authority fails the inline read");
    assert!(
        error.to_string().contains("poisoned"),
        "the waiter reports the poison, not a timeout: {error}"
    );
}

/// A3: a follower samples its wake epoch under the driver lock, so a handoff
/// that lands between the role claim and the wait is not missed. The leader
/// hands its reap turn to the follower and wakes it; the follower must observe
/// that wake instead of sleeping until its read deadline.
#[test]
fn a_follower_handoff_wake_is_not_missed() {
    let case = Case::new(2);
    let parked = case.reads.bench_park_live_lane(0);
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    // A missed wake would sleep up to this slice. Make it larger than the
    // follower's deliberate short deadline, so the bug reports a timeout
    // instead of a delay the follower can still absorb.
    case.reads
        .bench_set_inline_wake_slice(WAIT + Duration::from_secs(20));
    // The follower reads with a short deadline, shorter than the leader's
    // one-second I/O timeout, so its own deadline is the earliest on the
    // grant and a missed wake cannot wake before it.
    let short = ValueReader::new(
        Arc::clone(&case.reads),
        Arc::new(ReadCache::new(1024 * 1024)),
        Arc::clone(&case.shape),
        Arc::clone(&case.locations),
        SHORT_READ_TIMEOUT,
    );
    let first_id = case.reads.bench_next_inline_id();
    // The follower's completion is held, so only a handoff can make it the
    // reaper after the leader leaves.
    case.reads.bench_hold_inline_completions(&[first_id + 1]);
    let (leader_entered, leader_waiting) = mpsc::sync_channel(1);
    let (leader_resume, leader_release) = mpsc::sync_channel(1);
    *case.reads.state.inline_leader_pause.lock() = Some((leader_entered, leader_release));
    let (follower_entered, follower_resume) = case.reads.bench_pause_inline_follower();
    let (first, second) = std::thread::scope(|scope| {
        let case = &case;
        let first = scope.spawn(move || {
            case.reader
                .read(KeySpace(0), &case.keys[0], case.positions[0])
        });
        leader_waiting
            .recv_timeout(WAIT)
            .expect("the first inline flight claims the reap turn");
        let second = scope.spawn(move || short.read(KeySpace(0), &case.keys[1], case.positions[1]));
        follower_entered
            .recv_timeout(WAIT)
            .expect("the second inline flight waits as a follower");
        // The leader leaves while the follower is parked between its epoch
        // sample and its wait, so the handoff wake lands after that sample.
        leader_resume.send(()).expect("the paused leader resumes");
        wait_for(case, "the leader to hand off its reap turn", |case| {
            case.reads
                .state
                .diagnostics
                .live_inline_reap_handoffs
                .load(Ordering::Relaxed)
                >= 1
        });
        follower_resume
            .send(())
            .expect("the parked follower resumes");
        // The handed-off flight is now the only reaper. Release its held
        // completion; the wake makes it reap instead of sleeping to its
        // deadline.
        case.reads.bench_release_inline_held();
        let first = first
            .join()
            .expect("the first inline reader does not panic");
        let second = second
            .join()
            .expect("the second inline reader does not panic");
        (first, second)
    });
    drop(parked);
    let first = first.expect("the first flight returns its member");
    let second = second.expect("the follower returns its member after the handoff");
    assert_eq!(first, Some(case.values[0].clone()), "the first value");
    assert_eq!(second, Some(case.values[1].clone()), "the second value");
}

/// Releases a paused control turn on drop, so a failing assertion cannot
/// strand the lane's worker or inline leader inside the hold.
struct HeldControlTurn(Option<mpsc::SyncSender<()>>);

impl HeldControlTurn {
    fn release(mut self) {
        Self::clear(&mut self.0);
    }

    fn clear(release: &mut Option<mpsc::SyncSender<()>>) {
        if let Some(release) = release.take() {
            let _ = release.try_send(());
        }
    }
}

impl Drop for HeldControlTurn {
    fn drop(&mut self) {
        Self::clear(&mut self.0);
    }
}

/// A lane held by a controller-loss eviction keeps its driver for the whole
/// teardown bound. A read of the same owner must not wait for that driver: its
/// first lane candidate is the held lane, it skips it, and the owner's other
/// lane serves the read inline while the hold is still in place.
#[test]
fn a_held_control_turn_does_not_stall_the_owners_other_lane() {
    /// The second lane's owner pin: the inventory keeps one pin per token.
    const OTHER_LANE_PIN: [u8; 16] = [43; 16];
    let case = Case::with_lanes(
        2,
        WAIT,
        crate::distributed::remote_db::RemoteDatabaseConfig::DEFAULT_MAX_INLINE_READS_PER_LANE,
        2,
    );
    let held_position = case.positions[0];
    let other_position = case.positions[1];
    let held_address = case.address(held_position);
    let other_address = case.address(other_position);
    // Park both lanes so each cache is in its driver for the fixture grants.
    let held_lane = case.reads.bench_park_live_lane(0);
    let idle_lane = case.reads.bench_park_live_lane(1);
    assert!(
        case.reads
            .bench_install_owner_local_leased(&case.fixture.node, held_address),
        "the fixture installs the owner's WAL on the first lane"
    );
    assert!(
        case.reads.bench_install_owner_local_leased_on(
            &case.fixture.node,
            1,
            other_address,
            OTHER_LANE_PIN,
        ),
        "the fixture installs the owner's WAL on the second lane"
    );
    assert!(
        case.reads
            .bench_arm_inline_short_read_loss(0, &held_address),
        "the first lane's cached grant holds a controller lease to report lost"
    );
    // The leader's eviction publishes a control turn; the hold keeps lane 0's
    // driver until the test releases it.
    let (entered, release) = case.reads.bench_pause_control_turn(0, 0);
    let held = HeldControlTurn(Some(release));
    let (first, second) = std::thread::scope(|scope| {
        case.reads.next[0].store(0, Ordering::Relaxed);
        let first = scope.spawn(|| case.reader.read(KeySpace(0), &case.key, held_position));
        entered
            .recv_timeout(WAIT)
            .expect("the inline leader entered its controller-loss control turn");
        assert!(
            case.reads.bench_control_turn_held(0, 0),
            "the eviction published its hold before the teardown"
        );
        // The joining read's first lane candidate is the held lane.
        case.reads.next[0].store(0, Ordering::Relaxed);
        let (done, outcome) = mpsc::sync_channel(1);
        let reader = &case.reader;
        let key = &case.keys[1];
        scope.spawn(move || {
            let _ = done.send(reader.read(KeySpace(0), key, other_position));
        });
        let second = outcome.recv_timeout(WAIT).expect(
            "a read of the held owner completes on the idle lane while the control turn is held",
        );
        held.release();
        // Both lane workers are parked; each read's declined or queued lane
        // request needs only its own worker once the hold has ended.
        drop(held_lane);
        drop(idle_lane);
        let first = first.join().expect("the inline reader does not panic");
        (first, second)
    });
    assert_eq!(
        second.expect("the idle lane returns its member"),
        Some(case.values[1].clone()),
        "the second lane served its position inline during the hold"
    );
    assert_eq!(
        first.expect("the leader's declined attempt reaches the same member"),
        Some(case.values[0].clone()),
        "the leader returns its member after the lane reconnect"
    );
    assert!(
        case.inline_reads() >= 2,
        "both reads took the inline route, the second on the idle lane"
    );
    assert!(
        case.grant_fallbacks() >= 1,
        "the leader's lost controller declined to its own lane"
    );
    assert_eq!(
        case.busy_fallbacks(),
        0,
        "an idle lane was available, so no read declined for busy"
    );
    assert!(
        !case.reads.failed(),
        "a held control turn must not poison the read authority"
    );
}

/// With one lane of the owner in a held control turn (here the worker's grant
/// close), a read declines at the published hold before the owner's flight
/// registry and completes through the lane once the hold ends.
#[test]
fn a_read_declines_a_held_control_turn_before_the_registry() {
    let case = Case::new(1);
    let (entered, release) = case.reads.bench_pause_control_turn(0, 0);
    entered
        .recv_timeout(WAIT)
        .expect("the idle lane worker entered its grant-close control turn");
    assert!(
        case.reads.bench_control_turn_held(0, 0),
        "the close published its hold before taking the driver"
    );
    let held = HeldControlTurn(Some(release));
    let (done, outcome) = mpsc::sync_channel(1);
    let value = std::thread::scope(|scope| {
        let reader = &case.reader;
        let key = &case.key;
        let position = case.positions[0];
        scope.spawn(move || {
            let _ = done.send(reader.read(KeySpace(0), key, position));
        });
        let deadline = Instant::now() + WAIT;
        while case.busy_fallbacks() == 0 {
            assert!(
                Instant::now() < deadline,
                "the read never declined the held lane"
            );
            std::thread::yield_now();
        }
        held.release();
        outcome
            .recv_timeout(WAIT)
            .expect("the declined read completes through the lane worker")
    });
    assert_eq!(
        value.expect("the lane serves the declined read"),
        Some(case.values[0].clone()),
        "the read returns its member after the hold ended"
    );
}

/// A single sequential caller over a two-lane owner takes the caller-inline
/// route for every read after each lane's cache holds its grant.
///
/// The inline selector and the lane admission share one round-robin index per
/// owner. If each read consumes an index in the inline attempt and another one
/// in the lane admission, a sequential caller probes one lane inline while the
/// worker opens its grant on the other lane, so the inline route never sees a
/// ready grant (`fallback_grant` = every read) even though every read resolves
/// a cached grant on the lane route. Consuming one index per read, by whichever
/// route serves it, lets the first two reads warm one lane each and the rest go
/// inline.
#[test]
fn a_sequential_caller_reads_inline_once_both_lanes_are_warm() {
    let case = Case::with_lanes(
        6,
        WAIT,
        crate::distributed::remote_db::RemoteDatabaseConfig::DEFAULT_MAX_INLINE_READS_PER_LANE,
        2,
    );
    let mut values = Vec::new();
    for slot in 0..6 {
        let value = case
            .reader
            .read(KeySpace(0), &case.keys[slot], case.positions[slot])
            .unwrap()
            .expect("a put member returns its value");
        values.push(value);
    }
    for (slot, value) in values.iter().enumerate() {
        assert_eq!(
            value, &case.values[slot],
            "read {slot} returns the member's exact bytes"
        );
    }
    assert_eq!(
        case.inline_reads(),
        4,
        "the first read on each lane resolves its grant, the other four go inline"
    );
    assert_eq!(
        case.grant_fallbacks(),
        2,
        "only the two cold lanes decline for a missing grant"
    );
    assert_eq!(
        case.actor_reads(),
        2,
        "the actor serves only the two cold-lane reads"
    );
}

/// A cold lane has no cached grant: the inline route declines, the lane worker
/// opens the grant and returns the member's exact bytes, and the next read on
/// that lane is served inline.
///
/// The cold probe runs while the lane worker is parked outside the ring token
/// (`bench_park_live_lane`), so it observes the lane's cache in its lending
/// slot. Without the park the probe races the worker's startup and short
/// ownership turns: a probe that loses the token records `fallback_ring`, not
/// `fallback_grant`.
#[test]
fn an_inline_decline_without_a_grant_serves_the_exact_bytes_and_warms_the_lane() {
    let case = Case::new(2);
    let parked = case.reads.bench_park_live_lane(0);
    // The worker increments this counter only after it dropped the ring token
    // and returned to its idle wait. Record it while the worker is parked so
    // the warm probe below cannot race the worker's post-completion turn. The
    // worker then waits up to `IDLE_GRANT_RELEASE` before it closes the grant
    // the cold read warmed, so the probe stays inside the warm window.
    let idle_before = case.reads.state.idle_wait_enters.entered(0);
    let first = std::thread::scope(|scope| {
        let case = &case;
        let reader = &case.reader;
        let (done, outcome) = mpsc::sync_channel(1);
        scope.spawn(move || {
            let _ = done.send(reader.read(KeySpace(0), &case.keys[0], case.positions[0]));
        });
        wait_for(
            case,
            "the cold inline probe to decline its missing grant",
            |case| case.grant_fallbacks() != 0,
        );
        assert_eq!(
            case.grant_fallbacks(),
            1,
            "the missing grant is the recorded decline"
        );
        // The parked worker serves the declined member once it has the token.
        drop(parked);
        outcome
            .recv_timeout(WAIT)
            .expect("the lane worker serves the declined read")
    });
    let first = first
        .expect("the first read returns its member")
        .expect("the fallback returns the member");
    assert_eq!(
        first, case.values[0],
        "the fallback returns the member's exact bytes"
    );
    assert_eq!(
        case.inline_reads(),
        0,
        "no cached grant yet, so the first read took the lane"
    );
    assert_eq!(
        case.grant_fallbacks(),
        1,
        "the missing grant is the recorded decline"
    );
    // The worker drops the ring token as soon as its last flight completes.
    // Wait for its next idle entry, which proves it did, so this probe cannot
    // race the worker's post-completion turn.
    wait_for(
        &case,
        "the lane worker back in its idle wait after the cold read",
        |case| case.reads.state.idle_wait_enters.entered(0) > idle_before,
    );
    let second = case
        .reader
        .read(KeySpace(0), &case.keys[1], case.positions[1])
        .unwrap()
        .expect("the second read returns its member");
    assert_eq!(
        second, case.values[1],
        "the inline read returns the member's exact bytes"
    );
    assert_eq!(
        case.inline_reads(),
        1,
        "the lane's cached grant serves the next read inline"
    );
    assert_eq!(
        case.grant_fallbacks(),
        1,
        "no further grant decline once the lane is warm"
    );
}

/// Per-lane readiness for the round-robin split: the inline probe and the lane
/// fallback must agree on one lane per read. A decline leaves the lane it
/// probed cold and the fallback warms that same lane; consuming two slots per
/// declined read would warm the *other* lane, so the inline probe would stay
/// cold forever (the c1 `fallback_grant`-on-every-read signature).
#[test]
fn a_declined_inline_probe_and_its_fallback_share_one_lane() {
    let case = Case::with_lanes(
        2,
        WAIT,
        crate::distributed::remote_db::RemoteDatabaseConfig::DEFAULT_MAX_INLINE_READS_PER_LANE,
        2,
    );
    let position = case.positions[0];
    assert!(
        !case.lane_ready(0, &case.address(position)),
        "lane 0 is cold before its first read"
    );
    assert!(
        !case.lane_ready(1, &case.address(position)),
        "lane 1 is cold before its first read"
    );
    let value = case
        .reader
        .read(KeySpace(0), &case.keys[0], position)
        .unwrap()
        .expect("a put member returns its value");
    assert_eq!(
        value, case.values[0],
        "the fallback returns the exact bytes"
    );
    assert_eq!(
        case.grant_fallbacks(),
        1,
        "the cold probe declined for its grant"
    );
    assert!(
        case.lane_ready(0, &case.address(position)),
        "the fallback warmed the lane the inline probe peeked"
    );
    assert!(
        !case.lane_ready(1, &case.address(position)),
        "no other lane was warmed, so both routes consumed one slot"
    );
}

/// The caller hands a lane request straight into its lane's inbox: with the
/// owner's reactor handle cleared (a stale submission path) the lane route
/// still serves the read.
///
/// Negative control: restoring the reactor `try_send` in
/// `submit_until_planned` fails this read with "read reactor stopped".
#[test]
fn a_lane_read_does_not_need_the_owner_reactor() {
    let case = Case::new(1);
    case.reads.reactors[0].clear();
    let value = case
        .reader
        .read(KeySpace(0), &case.key, case.positions[0])
        .expect("the lane worker is independent of the owner reactor");
    assert_eq!(
        case.inline_reads(),
        0,
        "a grantless caller takes the lane route"
    );
    assert_eq!(
        value,
        Some(case.values[0].clone()),
        "the lane worker returns the written member"
    );
}

/// A stop does not wait for an idle lane worker's grant-release timeout: the
/// worker is woken through its inbox and rechecks `stopped` at once.
///
/// Both workers must first signal an entry into the grant-release wait, i.e.
/// they passed the authority-state check. Without that, a stop could be seen
/// by that first check and the test would pass without the wake.
///
/// Negative control: removing the per-lane `LiveLaneCommand::Wake` in
/// `stop_actor` leaves both waiters in `wait_one(IDLE_GRANT_RELEASE)`, so
/// `stop()` blocks for that timeout and this bound fails.
#[test]
fn stop_wakes_an_idle_lane_without_the_grant_release_timeout() {
    // Two lanes: a wake missing for either one leaves a worker asleep for its
    // grant-release timeout, and the reactor joins both.
    let case = Case::with_lanes(
        1,
        WAIT,
        crate::distributed::remote_db::RemoteDatabaseConfig::DEFAULT_MAX_INLINE_READS_PER_LANE,
        2,
    );
    wait_for(
        &case,
        "both idle lane workers to park in the grant-release wait",
        |case| {
            let waits = &case.reads.state.idle_wait_enters;
            waits.parked(0) == 1 && waits.parked(1) == 1
        },
    );
    let _ = case.reads.stop();
    assert!(
        case.reads.state.stopped.load(Ordering::Acquire),
        "the stop published its state before it returned"
    );
    // Both workers were parked when the stop began, and the stop joined
    // them. The event that ends a parked wait is its wake, so the accepted
    // per-lane stop wake, not the elapsed time, is what proves the worker was
    // not left to its grant-release timeout.
    let waits = &case.reads.state.idle_wait_enters;
    for lane in 0..2 {
        assert!(
            waits.stop_wake_sent(lane) >= 1,
            "lane {lane} was parked in its idle wait but the stop sent it no wake, so it could only leave on the {:?} grant-release timeout",
            live_lane::IDLE_GRANT_RELEASE
        );
    }
}

/// The ring-owner token is tried, never parked on: while one owner holds it a
/// second inline attempt is refused immediately, and the returned cache is
/// usable again.
#[test]
fn the_ring_token_never_parks_an_inline_caller() {
    let case = Case::new(1);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    let deadline = Instant::now() + WAIT;
    let owner = loop {
        if let Some(owner) = CacheOwner::try_acquire(&lane) {
            break owner;
        }
        assert!(
            Instant::now() < deadline,
            "the idle lane never lent its read cache"
        );
        std::thread::yield_now();
    };
    let started = Instant::now();
    assert!(
        CacheOwner::try_acquire(&lane).is_none(),
        "a held ring token refuses a second inline owner"
    );
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "the refused attempt parked on the ring token: {:?}",
        started.elapsed()
    );
    drop(owner);
    let mut returned = CacheOwner::acquire(&lane);
    assert!(
        returned.cache().is_some(),
        "the returned cache is usable by the next owner"
    );
}

/// A caller that cannot admit lane work while an inline flight runs is woken
/// when that flight retires, not at its park timeout.
///
/// Interleaving forced by the test: one inline admission is held, a second
/// thread parks on the lane's retirement signal with the full patience bound,
/// and the reservation is dropped only after that thread has had a floor to
/// reach the park. A lost wake would return at the patience bound.
#[test]
fn a_lane_inline_retirement_wakes_the_admission_waiter() {
    let scheduling = Arc::new(LaneScheduling::new());
    assert!(
        scheduling.try_admit_inline(8).is_some(),
        "the inline flight is admitted"
    );
    let held = InlineLaneReservation(Arc::clone(&scheduling));
    let waiter = Arc::clone(&scheduling);
    let (ready, reached) = mpsc::sync_channel(1);
    let (finished, waited) = mpsc::sync_channel(1);
    let thread = std::thread::spawn(move || {
        let _ = ready.send(());
        let began = Instant::now();
        waiter.wait_inline_retired(WAIT);
        let _ = finished.send(began.elapsed());
    });
    reached
        .recv_timeout(WAIT)
        .expect("the waiting thread starts");
    // Floor after the start signal: the waiter must reach the park before the
    // reservation drops, or it would observe the retired lane without waiting.
    std::thread::sleep(Duration::from_millis(20));
    drop(held);
    let waited = waited
        .recv_timeout(WAIT)
        .expect("the waiter returns after the inline flight retires");
    thread.join().expect("the waiting thread joins");
    assert!(
        waited < WAIT,
        "the retirement wake was lost: the waiter returned after {waited:?}"
    );
}

/// Another lane's free ring token is tried before the inline route declines:
/// a busy token on the round-robin lane does not force a lane fallback while
/// a sibling lane can take the inline read.
#[test]
fn inline_selection_tries_another_lanes_free_ring_token() {
    let case = Case::with_lanes(1, WAIT, 8, 2);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    case.reads
        .bench_install_owner_local(&case.fixture.node, case.address(case.positions[0]));
    let patience = Instant::now() + WAIT;
    let token = loop {
        if let Some(owner) = CacheOwner::try_acquire(&lane) {
            break owner;
        }
        assert!(
            Instant::now() < patience,
            "the idle lane never lent its read cache"
        );
        std::thread::yield_now();
    };
    case.reads.next[0].store(0, Ordering::Relaxed);
    let ring_before = case.ring_fallbacks();
    let grant_before = case.grant_fallbacks();
    let result = case.reads.read_inline_before(
        0,
        &case.address(case.positions[0]),
        0,
        Instant::now() + WAIT,
    );
    drop(token);
    assert!(
        result
            .expect("a missing grant on the free-token lane is a decline")
            .is_none(),
        "the inline route declines on the second lane's missing grant"
    );
    assert_eq!(
        case.ring_fallbacks(),
        ring_before,
        "the busy first-lane token did not force a ring fallback"
    );
    assert_eq!(
        case.grant_fallbacks(),
        grant_before + 1,
        "the read moved to the second lane and declined on its missing grant"
    );
}

/// A peer's ring token parks the waiter on the driver condition until the
/// token returns, then wakes it without spinning.
#[test]
fn ring_token_waiter_parks_and_wakes_on_return() {
    let case = Case::new(1);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    let patience = Instant::now() + WAIT;
    let token = loop {
        if let Some(owner) = CacheOwner::try_acquire(&lane) {
            break owner;
        }
        assert!(
            Instant::now() < patience,
            "the idle lane never lent its read cache"
        );
        std::thread::yield_now();
    };
    let deadline = Instant::now() + WAIT;
    let (started_tx, started_rx) = mpsc::sync_channel(1);
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let waiter_lane = lane.clone();
    let waiter = std::thread::spawn(move || {
        let _ = started_tx.send(());
        let acquired = CacheOwner::acquire_until(&waiter_lane, deadline);
        let _ = done_tx.send(acquired.is_some());
        drop(acquired);
    });
    started_rx
        .recv_timeout(WAIT)
        .expect("the token waiter starts");
    while lane.driver_waiters.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < patience,
            "the waiter never parked on the driver condition"
        );
        std::thread::yield_now();
    }
    drop(token);
    assert!(
        done_rx
            .recv_timeout(WAIT)
            .expect("the returned token wakes the parked waiter"),
        "the waiter acquired the returned token"
    );
    waiter.join().expect("the token waiter joins");
}

/// An inline token waiter parks while a peer inline turn holds the ring and
/// wakes when that turn returns it.
#[test]
fn inline_token_waiter_parks_on_peer_inline_and_wakes() {
    let case = Case::new(1);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    let patience = Instant::now() + WAIT;
    let token = loop {
        if let Some(owner) = CacheOwner::try_acquire_inline(&lane) {
            break owner;
        }
        assert!(
            Instant::now() < patience,
            "the idle lane never lent its read cache"
        );
        std::thread::yield_now();
    };
    let deadline = Instant::now() + WAIT;
    let (started_tx, started_rx) = mpsc::sync_channel(1);
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let waiter_lane = lane.clone();
    let waiter = std::thread::spawn(move || {
        let _ = started_tx.send(());
        let acquired = CacheOwner::acquire_inline_until(&waiter_lane, deadline);
        let _ = done_tx.send(acquired.is_some());
        drop(acquired);
    });
    started_rx
        .recv_timeout(WAIT)
        .expect("the inline token waiter starts");
    while lane.driver_waiters.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < patience,
            "the inline waiter never parked on the driver condition"
        );
        std::thread::yield_now();
    }
    drop(token);
    assert!(
        done_rx
            .recv_timeout(WAIT)
            .expect("the returned token wakes the inline waiter"),
        "the inline waiter acquired the peer's returned token"
    );
    waiter.join().expect("the inline token waiter joins");
}

/// An inline token waiter declines at once when a non-inline owner holds the
/// ring, rather than parking behind a worker or control turn.
#[test]
fn inline_token_waiter_declines_a_non_inline_owner() {
    let case = Case::new(1);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    let patience = Instant::now() + WAIT;
    let token = loop {
        if let Some(owner) = CacheOwner::try_acquire(&lane) {
            break owner;
        }
        assert!(
            Instant::now() < patience,
            "the idle lane never lent its read cache"
        );
        std::thread::yield_now();
    };
    let acquired = CacheOwner::acquire_inline_until(&lane, Instant::now() + WAIT);
    drop(token);
    assert!(
        acquired.is_none(),
        "a non-inline token owner makes an inline submitter decline"
    );
    assert_eq!(
        lane.driver_park_count.load(Ordering::Relaxed),
        0,
        "the non-inline decline must not enter the driver-token park"
    );
}

/// A caller whose peer holds the ring token declines immediately instead of
/// waiting for a fixed token slice; the peer's flight is then refused lane
/// work, which parks on the lane's inline-retirement condition.
///
/// Interleaving forced by hand: the test holds the ring token, so
/// `try_acquire` must fail, and admits one peer inline turn, so the caller
/// under test takes a ring decline and then a lane refusal.
#[test]
fn an_inline_caller_declines_a_busy_ring_token_without_waiting() {
    let case = Case::with_inline_limit(1, SHORT_READ_TIMEOUT, 8);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    let patience = Instant::now() + WAIT;
    let token = loop {
        if let Some(owner) = CacheOwner::try_acquire(&lane) {
            break owner;
        }
        assert!(
            Instant::now() < patience,
            "the idle lane never lent its read cache"
        );
        std::thread::yield_now();
    };
    assert!(
        lane.scheduling.try_admit_inline(8).is_some(),
        "a peer inline admission is available"
    );
    // The real guard, so the peer admission is released on drop the way the
    // production inline path releases it.
    let peer = InlineLaneReservation(Arc::clone(&lane.scheduling));
    assert_eq!(
        lane.scheduling.inline_count(),
        1,
        "only the peer holds an inline admission before the call"
    );
    let ring_before = case.ring_fallbacks();
    let started = Instant::now();
    let result = loop {
        let result = case.reads.read_inline_before(
            0,
            &case.address(case.positions[0]),
            0,
            Instant::now() + SHORT_READ_TIMEOUT,
        );
        if case.ring_fallbacks() > ring_before {
            break result;
        }
        // A lane control turn was held: the read declined before the token
        // wait, which is not the path under test. Retry within the patience
        // bound instead of asserting on that interleaving.
        assert!(
            started.elapsed() < WAIT,
            "the lane never reached its ring-token wait; busy fallbacks {}",
            case.busy_fallbacks()
        );
    };
    drop(peer);
    drop(token);
    assert!(
        result
            .expect("a held ring token is a decline, not an error")
            .is_none(),
        "the inline route hands the member back to the lane"
    );
    assert_eq!(
        case.ring_fallbacks(),
        ring_before + 1,
        "the caller left the inline route on the ring token"
    );
}

/// A read refused the ring token while a peer inline flight holds the lane
/// retries at that flight's retirement, not at the admission generation.
///
/// Interleaving forced by hand: the test owns the ring token as a peer inline
/// submission does, and admits one peer inline flight, so a read declines the
/// token and is then refused lane work. Neither refusal publishes admission
/// progress — a refused reservation only subtracts its pair, and no credit was
/// ever committed — so a wait on the generation would park for the whole read
/// deadline even after the peer retires. The read must park on the lane's
/// retirement condition and retry there.
#[test]
fn a_ring_declined_read_retries_when_the_lane_retires() {
    let case = Case::new(1);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    let patience = Instant::now() + WAIT;
    let token = loop {
        if let Some(owner) = CacheOwner::try_acquire(&lane) {
            break owner;
        }
        assert!(
            Instant::now() < patience,
            "the idle lane never lent its read cache"
        );
        std::thread::yield_now();
    };
    assert!(
        lane.scheduling.try_admit_inline(8).is_some(),
        "a peer inline admission is available"
    );
    let peer = InlineLaneReservation(Arc::clone(&lane.scheduling));
    let refused = match case
        .reads
        .submit_positions(0, &[case.address(case.positions[0])], None)
    {
        Ok(_) => panic!("lane work is refused while an inline flight holds the lane"),
        Err(error) => error,
    };
    assert!(
        lane_inline_refusal(&refused),
        "a lane held by an inline flight is its own refusal: {refused}"
    );
    assert!(
        admission_error(&refused),
        "the refusal is load, not failure: {refused}"
    );
    // Sample after the probe: the probe itself refused lane work once.
    let lane_refusals = case
        .reads
        .state
        .diagnostics
        .admission_retry_lane
        .load(Ordering::Relaxed);
    let ring = case.ring_fallbacks();
    let result = std::thread::scope(|scope| {
        let case = &case;
        let reader = scope.spawn(move || {
            case.reader
                .read(KeySpace(0), &case.keys[0], case.positions[0])
        });
        // Release nothing before the read has taken both refusals: a ring
        // decline first (the token is held here), then a lane refusal (the
        // peer holds the lane). A peer released before the lane refusal lets
        // the plain lane route serve the read, which would not exercise the
        // wait under test.
        wait_for(
            case,
            "the ring decline, the lane refusal and lane-work priority",
            |case| {
                case.ring_fallbacks() > ring
                    && case
                        .reads
                        .state
                        .diagnostics
                        .admission_retry_lane
                        .load(Ordering::Relaxed)
                        > lane_refusals
                    && case.lane_work_waiters(0) > 0
            },
        );
        assert!(
            case.ring_fallbacks() > ring,
            "the read declined the ring token before the lane refusal"
        );
        assert!(
            lane.scheduling.try_admit_inline(8).is_none(),
            "waiting lane work blocks new inline admission on its lane"
        );
        // Retire the peer flight and the token together. No credit is released
        // by either, so only the lane's retirement can wake the read.
        drop(peer);
        drop(token);
        reader.join().expect("the retried read does not panic")
    });
    assert_eq!(
        result.expect("the read is served once the peer retires"),
        Some(case.values[0].clone())
    );
    assert_eq!(
        case.inline_reads(),
        0,
        "the read was served by the lane route, not by an inline flight"
    );
}

/// A page wave refused by a lane whose inline flight holds it retries at that
/// flight's retirement, not at the admission generation.
///
/// Same interleaving as `a_ring_declined_read_retries_when_the_lane_retires`,
/// on the batch route: the test admits one peer inline flight, so the wave is
/// refused lane work. That refusal commits no credit, so a wait on the
/// generation parks for the whole page deadline even after the peer retires.
#[test]
fn a_page_wave_refused_by_an_inline_lane_retries_when_the_lane_retires() {
    let case = Case::new(1);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    assert!(
        lane.scheduling.try_admit_inline(8).is_some(),
        "a peer inline admission is available"
    );
    let peer = InlineLaneReservation(Arc::clone(&lane.scheduling));
    let refusals = case
        .reads
        .state
        .diagnostics
        .admission_retry_lane
        .load(Ordering::Relaxed);
    let row = (case.keys[0].clone(), case.positions[0]);
    let result = std::thread::scope(|scope| {
        let case = &case;
        let page = scope.spawn(move || case.reader.read_many(KeySpace(0), &[row]));
        wait_for(case, "the page wave to be refused the lane", |case| {
            case.reads
                .state
                .diagnostics
                .admission_retry_lane
                .load(Ordering::Relaxed)
                > refusals
                && case.lane_work_waiters(0) > 0
        });
        assert!(
            lane.scheduling.try_admit_inline(8).is_none(),
            "waiting page wave blocks new inline admission on its lane"
        );
        // Retire the peer flight. No credit is released, so only the lane's
        // retirement can wake the wave.
        drop(peer);
        page.join().expect("the retried page does not panic")
    });
    assert_eq!(
        result.expect("the page is served once the peer retires"),
        vec![Some(case.values[0].clone())]
    );
}

/// A lane start that overlaps an inline turn keeps exactly one cache: the
/// start parks on the lending slot and takes the cache the inline turn
/// returns, and it never builds a second one.
///
/// Interleaving forced by hand: the test owns the ring token, as an inline
/// submission does, and a second thread runs the lane's startup. A start that
/// built its own cache would return at once and install it in the empty slot,
/// so the returning inline turn would overwrite a resident cache and drop a
/// ring the lane still lends.
#[test]
fn a_lane_start_waits_for_the_lent_cache_instead_of_building_one() {
    let case = Case::new(1);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    let deadline = Instant::now() + WAIT;
    let owner = loop {
        if let Some(owner) = CacheOwner::try_acquire(&lane) {
            break owner;
        }
        assert!(
            Instant::now() < deadline,
            "the idle lane never lent its read cache"
        );
        std::thread::yield_now();
    };
    let (ready, reached) = mpsc::sync_channel(1);
    let (finished, done) = mpsc::sync_channel(1);
    let starter_lane = lane.clone();
    let starter = std::thread::spawn(move || {
        // Order the check: the starter calls `start` only after the test has
        // the notice and still owns the token.
        let _ = ready.send(());
        let result = live_lane::start(&starter_lane);
        let _ = finished.send(());
        result
    });
    reached
        .recv_timeout(WAIT)
        .expect("the lane start thread reaches the lane start");
    let started_early = done.recv_timeout(Duration::from_millis(50)).is_ok();
    if started_early {
        // The slot holds a second cache and dropping either turn can free a
        // ring with DMA, so keep this turn out of the slot to report.
        std::mem::forget(owner);
    } else {
        drop(owner);
        done.recv_timeout(WAIT)
            .expect("the lane start takes the cache the inline turn returned");
    }
    assert!(
        !started_early,
        "the lane start built a second cache instead of waiting for the lent one"
    );
    starter
        .join()
        .expect("the lane start thread returns")
        .expect("the repeated lane start succeeds");
}

/// High owner inline occupancy routes the next read to the batched lane route,
/// and the inline route resumes once occupancy falls below the threshold.
#[test]
fn high_inline_occupancy_routes_to_lane_work_and_resumes_inline_when_clear() {
    let case = Case::with_lanes(1, WAIT, 8, 2);
    let lanes = {
        let lanes = case.reads.lanes[0].read();
        lanes.clone()
    };
    let mut reservations = Vec::new();
    for lane in &lanes {
        for _ in 0..6 {
            assert!(
                lane.scheduling.try_admit_inline(8).is_some(),
                "the lane has inline capacity for six reservations"
            );
            reservations.push(InlineLaneReservation(Arc::clone(&lane.scheduling)));
        }
    }
    let busy_before = case.busy_fallbacks();
    let ring_before = case.ring_fallbacks();
    let result = case
        .reads
        .read_inline_before(
            0,
            &case.address(case.positions[0]),
            0,
            Instant::now() + WAIT,
        )
        .expect("a high-occupancy inline attempt is a decline, not an error");
    assert!(
        result.is_none(),
        "the high-occupancy owner routes the read to the lane route"
    );
    assert_eq!(
        case.busy_fallbacks(),
        busy_before + 1,
        "the owner occupancy bias takes the busy fallback arm"
    );
    assert_eq!(
        case.ring_fallbacks(),
        ring_before,
        "the owner occupancy bias declines before claiming a ring token"
    );
    assert!(
        case.reads.state.lane_work[0]
            .lane_bias
            .load(Ordering::Acquire),
        "high inline occupancy sets the owner lane bias"
    );
    drop(reservations);
    let grant_before = case.grant_fallbacks();
    let result = case
        .reads
        .read_inline_before(
            0,
            &case.address(case.positions[0]),
            0,
            Instant::now() + WAIT,
        )
        .expect("the inline route resumes after occupancy clears");
    assert!(
        result.is_none(),
        "the resumed inline route declines at the missing grant"
    );
    assert_eq!(
        case.grant_fallbacks(),
        grant_before + 1,
        "the cleared occupancy returned the read to the inline route"
    );
    assert!(
        !case.reads.state.lane_work[0]
            .lane_bias
            .load(Ordering::Acquire),
        "the lane bias clears once inline load and lane-routed outstanding retire"
    );
}

/// Low inline occupancy keeps the inline route even when a sibling lane
/// carries lane work; work state is not a latch.
#[test]
fn low_inline_occupancy_keeps_the_inline_route_with_lane_work_active() {
    let case = Case::with_lanes(1, WAIT, 8, 2);
    let lane = {
        let lanes = case.reads.lanes[0].read();
        lanes[0].clone()
    };
    assert_eq!(
        lane.scheduling.try_admit_lane_work(),
        LaneWork::Admitted,
        "the first lane admits one lane-worker request"
    );
    let busy_before = case.busy_fallbacks();
    let grant_before = case.grant_fallbacks();
    let result = case
        .reads
        .read_inline_before(
            0,
            &case.address(case.positions[0]),
            0,
            Instant::now() + WAIT,
        )
        .expect("a lane-work sibling is not an inline error");
    assert!(
        result.is_none(),
        "the inline route declines at the missing grant"
    );
    assert_eq!(
        case.busy_fallbacks(),
        busy_before,
        "low occupancy did not take the high-occupancy fallback"
    );
    assert_eq!(
        case.grant_fallbacks(),
        grant_before + 1,
        "the read selected the free inline sibling lane"
    );
    lane.scheduling.release_lane_work();
}

/// Once high occupancy sets the lane bias, an active lane-work flight keeps
/// reads on the lane route even below three quarters inline occupancy, and
/// the bias clears only after that lane work retires.
#[test]
fn lane_bias_persists_while_lane_work_is_active_and_clears_when_idle() {
    let case = Case::with_lanes(1, WAIT, 8, 2);
    let lanes = {
        let lanes = case.reads.lanes[0].read();
        lanes.clone()
    };
    let mut reservations = Vec::new();
    for lane in &lanes {
        for _ in 0..6 {
            assert!(
                lane.scheduling.try_admit_inline(8).is_some(),
                "the lane has inline capacity for six reservations"
            );
            reservations.push(InlineLaneReservation(Arc::clone(&lane.scheduling)));
        }
    }
    let result = case
        .reads
        .read_inline_before(
            0,
            &case.address(case.positions[0]),
            0,
            Instant::now() + WAIT,
        )
        .expect("a high-occupancy inline attempt is a decline, not an error");
    assert!(
        result.is_none(),
        "the high-occupancy read routes to the lane route"
    );
    drop(reservations);
    assert_eq!(
        lanes[0].scheduling.try_admit_lane_work(),
        LaneWork::Admitted,
        "the lane admits one lane-worker request"
    );
    lanes[0].outstanding.fetch_add(1, Ordering::AcqRel);
    let lane_credit = LaneCredit {
        outstanding: lanes[0].outstanding.clone(),
        work: Some(lanes[0].scheduling.clone()),
        inline: false,
    };
    let busy_before = case.busy_fallbacks();
    let ring_before = case.ring_fallbacks();
    let result = case
        .reads
        .read_inline_before(
            0,
            &case.address(case.positions[0]),
            0,
            Instant::now() + WAIT,
        )
        .expect("a biased inline attempt is a decline, not an error");
    assert!(
        result.is_none(),
        "the lane bias keeps the read on the lane route while lane work is active"
    );
    assert_eq!(
        case.busy_fallbacks(),
        busy_before + 1,
        "the active lane bias takes the busy fallback arm"
    );
    assert_eq!(
        case.ring_fallbacks(),
        ring_before,
        "the active lane bias does not touch the ring token"
    );
    drop(lane_credit);
    let grant_before = case.grant_fallbacks();
    let result = case
        .reads
        .read_inline_before(
            0,
            &case.address(case.positions[0]),
            0,
            Instant::now() + WAIT,
        )
        .expect("the cleared bias returns to the inline route");
    assert!(
        result.is_none(),
        "the inline route declines at the missing grant"
    );
    assert_eq!(
        case.grant_fallbacks(),
        grant_before + 1,
        "the cleared lane bias returned the read to the inline route"
    );
    assert!(
        !case.reads.state.lane_work[0]
            .lane_bias
            .load(Ordering::Acquire),
        "the lane bias clears once lane-routed outstanding retires"
    );
}

/// High current inline occupancy routes an inline batch to the lane-worker
/// path instead of admitting another inline wave.
#[test]
fn inline_batch_honors_high_occupancy_route() {
    let case = Case::with_lanes(1, WAIT, 8, 2);
    let lanes = {
        let lanes = case.reads.lanes[0].read();
        lanes.clone()
    };
    let mut reservations = Vec::new();
    for lane in &lanes {
        for _ in 0..6 {
            assert!(
                lane.scheduling.try_admit_inline(8).is_some(),
                "the lane has inline capacity for six reservations"
            );
            reservations.push(InlineLaneReservation(Arc::clone(&lane.scheduling)));
        }
    }
    let plans = [MemberPlan { charge: 4096 }];
    let result = try_submit_inline_batch(
        &case.reads,
        0,
        &[case.address(case.positions[0])],
        &plans,
        None,
        Instant::now() + WAIT,
    )
    .expect("the batch route check is not an error");
    assert!(
        result.is_none(),
        "high inline occupancy must not admit an inline batch"
    );
    drop(reservations);
}
