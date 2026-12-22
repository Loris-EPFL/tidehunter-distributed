use super::*;
use crate::distributed::codec::CompleteBatch;
use crate::distributed::nvmeof::live_namespace::LiveNamespace;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::types::PhysicalValueAddress;
use std::collections::BTreeMap;
use std::io::{Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;

#[path = "subsystem_tests.rs"]
mod subsystem_tests;

#[path = "reconnect_tests.rs"]
mod reconnect_tests;

#[path = "pin_table_tests.rs"]
mod pin_table_tests;

#[test]
fn namespace_device_is_owned_before_the_cached_grant_is_retired() {
    let mut lane = lane(4);
    let device = lane.cache.namespace_device().unwrap().unwrap();
    assert_eq!(
        device,
        std::fs::canonicalize(lane._dir.path().join("wal-0")).unwrap()
    );
    lane.cache.close(&mut lane.client).unwrap();
    assert!(lane.cache.namespace_device().is_none());
}

#[test]
fn failed_grant_drains_error_cqe_before_releasing_flights() {
    let mut lane = lane(4);
    let token = lane.submit(vec![lane.a]);
    assert_eq!(lane.cache.grants[0].active, 1);
    lane.cache
        .ring
        .as_mut()
        .unwrap()
        .override_next_completion_result(-libc::EIO);
    lane.cache
        .fail_ring(&lane.client, &TcpError::new("injected ring failure"));
    assert!(lane.cache.ring.is_none());
    assert_eq!(lane.cache.grants[0].active, 0);
    assert!(lane.cache.grants.iter().all(|grant| grant.broken));
    assert_eq!(lane.cache.active_requests, 0);
    let state = lane.cache.requests.remove(&token).unwrap();
    assert_eq!(state.flights, 0);
    let done = LiveReadCache::finish(&lane.client, token, state);
    assert!(done.result.is_err());
}

pub(crate) fn configure_local_client(client: &mut Client) {
    client.live_config = Some(super::super::live_client::LiveClientConfig {
        lease_ahead: true,
        polled_writes: false,
        host_nqn: "nqn.2026-01.test:inline".into(),
        host_id: [1; 16],
        owner_identities: Default::default(),
        leased_write_window: Some(4),
        leased_sync: Default::default(),
        leased_flush_min_frame_bytes: 0,
        max_inflight_requests: 4,
        max_inflight_bytes: 65536,
        connect_timeout_ms: 1000,
        io_timeout_ms: 10_000,
        leased_durability: crate::distributed::durability::DurabilityTier::Native,
        inline_reads: true,
        queue_geometry: Default::default(),
        archive_io_queues: None,
        archive_queue_size: None,
        archive_read_io_cap: None,
    });
}

/// The owner's live lease of the member `position` names. No descriptor or
/// read plan exists for a bare position, so the lease names the frame itself.
fn owner_member_lease(
    node: &super::super::StorageNode,
    position: PhysicalValueAddress,
) -> crate::distributed::nvmeof::live_storage::LiveRecordLease {
    let member = position;
    let inventory = node.inventory.lock();
    inventory
        .active(member.segment_generation)
        .unwrap()
        .resolve_live_member(member)
        .unwrap()
}

/// The owner WAL file path that holds `position`'s member bytes.
pub(crate) fn owner_local_path(
    node: &super::super::StorageNode,
    position: PhysicalValueAddress,
) -> std::path::PathBuf {
    owner_member_lease(node, position).segment.path.clone()
}

/// The permanent per-owner export target that serves `position`, as the lane
/// derives it from the client's export list.
fn permanent_local_target(client: &Client, position: &PhysicalValueAddress) -> LiveConnectTarget {
    let config = client
        .live_config
        .as_ref()
        .expect("the lane client is configured");
    let (epoch, info, _) = client
        .live_exports
        .as_ref()
        .expect("the lane opened its live exports");
    let name = wal_export_name(
        FILES_PER_SUBSYSTEM,
        client.expected.inventory.database,
        client.expected.partition,
        *epoch,
        position.offset / client.expected.wal_file_bytes,
    );
    LiveConnectTarget {
        nqn: name.nqn,
        uuid: name.uuid,
        nsid: name.nsid,
        bytes: client.expected.wal_file_bytes,
        block_size: info.block_size,
        address: info.address.clone(),
        service: info.service,
        transport: info.transport,
        geometry: config.queue_geometry,
    }
}

/// Register the fixture namespace of the permanent per-owner export that
/// serves `position`, so the lane's `open_permanent` connects the owner's WAL
/// file instead of a kernel controller. Recovery registers the same target for
/// the pages it reads.
pub(crate) fn register_permanent_local(
    client: &Client,
    position: &PhysicalValueAddress,
    path: &std::path::Path,
) {
    let pool = client
        .live_pool
        .as_ref()
        .expect("the lane client has a controller pool");
    let target = permanent_local_target(client, position);
    pool.register_local_target(
        &target,
        crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess::ReadShared,
        path.to_owned(),
    )
    .unwrap();
}

/// Install the owner's local WAL grant for `position` with a pooled controller
/// lease, and register that controller's fixture namespace so the lane retry
/// reconnects it. Drives the inline route and its controller verdict without a
/// kernel controller and without depending on a warm lane read.
///
/// `token` is this lane's owner pin: the inventory keeps one live pin per
/// token, so two lanes of one owner pass two tokens.
#[cfg_attr(test, allow(dead_code, reason = "lane-only test hook until lane removal"))]
pub(crate) fn install_owner_local_leased(
    cache: &mut LiveReadCache,
    client: &Client,
    node: &super::super::StorageNode,
    position: PhysicalValueAddress,
    token: [u8; 16],
) -> bool {
    let path = install_owner_local_token(cache, node, position, token);
    register_permanent_local(client, &position, &path);
    let config = client
        .live_config
        .as_ref()
        .expect("the lane client is configured");
    let pool = client
        .live_pool
        .as_ref()
        .expect("the lane client has a controller pool");
    let target = permanent_local_target(client, &position);
    if pool
        .cache_local_shared_namespace(&target, &config.host_nqn, config.host_id, &path)
        .is_err()
    {
        return false;
    }
    let Some(lease) = pool.cached_lease(&target.nqn) else {
        return false;
    };
    let Some(grant) = cache.grants.last_mut() else {
        return false;
    };
    grant.lease = Some(lease);
    true
}

/// Arm the next completion of the cached grant's inline queue as the short read
/// of a controller the probe reports gone. A grant without its own inline queue
/// shares the lane queue, so the caller must hold the lane (no lane submission
/// in flight) until the inline attempt consumes the armed completion.
#[cfg_attr(test, allow(dead_code, reason = "lane-only test hook until lane removal"))]
pub(crate) fn arm_inline_short_read_loss(
    cache: &mut LiveReadCache,
    position: &PhysicalValueAddress,
) -> bool {
    let Some((index, _)) = cache.find_grant(position) else {
        return false;
    };
    let grant = &mut cache.grants[index];
    let Some(lease) = grant.lease.clone() else {
        return false;
    };
    grant.controller_lost = Some(true);
    // A local-file lease has no kernel controller: report the deletion.
    lease.force_controller_lost(true);
    if let Some(io) = cache.inline_io_mut() {
        io.override_next_completion_result(0);
    }
    true
}

/// The owner pin token `install_owner_local` inserts. A test outside this
/// module can check that the lane releases the real pin, not only its grant.
pub(crate) const OWNER_LOCAL_PIN: [u8; 16] = [42; 16];

/// Whether the owner's inventory still holds this live pin token.
#[cfg_attr(test, allow(dead_code, reason = "lane-only test hook until lane removal"))]
pub(crate) fn owner_holds_live_pin(node: &super::super::StorageNode, token: [u8; 16]) -> bool {
    node.inventory.lock().live_pins.contains_key(&token)
}

/// Pin the owner's real WAL inode and open it as a local namespace. Only
/// target/controller setup is replaced; validation and pin release are real.
pub(crate) fn install_owner_local(
    cache: &mut LiveReadCache,
    node: &super::super::StorageNode,
    position: PhysicalValueAddress,
) -> std::path::PathBuf {
    install_owner_local_token(cache, node, position, OWNER_LOCAL_PIN)
}

/// [`install_owner_local`] with an explicit owner pin token. The inventory
/// keeps one live pin per token, so two lanes of one owner need two tokens.
pub(crate) fn install_owner_local_token(
    cache: &mut LiveReadCache,
    node: &super::super::StorageNode,
    position: PhysicalValueAddress,
    token: [u8; 16],
) -> std::path::PathBuf {
    use crate::distributed::nvmeof::live_storage::LiveTargetBinding;
    // The position names the member frame itself: no descriptor to derive it from.
    let member = position;
    let generation = member.segment_generation;
    let lease = owner_member_lease(node, position);
    let segment = lease.segment.clone();
    let path = segment.path.clone();
    let location = LiveRecordLocation {
        member,
        offset: lease.offset,
        len: u64::from(lease.len),
        binding: LiveTargetBinding {
            nqn: "nqn.2026-01.test:wal".into(),
            uuid: [1; 16],
            nsid: 1,
            bytes: segment.bytes,
            block_size: segment.block_size,
            address: "127.0.0.1".into(),
            service: 4420,
            transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
            readonly: true,
            permanent: false,
        },
        segment,
    };
    let mut inventory = node.inventory.lock();
    // A repeated install is legal: the lane keeps an owner pin past its idle
    // close, so the token of an earlier install may still be live here. The
    // fixture guarantees one live pin per token, which `insert` replaces.
    drop(inventory.live_pins.insert(
        token,
        crate::distributed::nvmeof::live_storage::LiveEpochPin {
            epoch: generation,
            session: 0,
            files: vec![lease.into_read_pin()],
        },
    ));
    drop(inventory);
    install_existing_local(cache, location, token);
    path
}

pub(crate) fn install_existing_local(
    cache: &mut LiveReadCache,
    location: LiveRecordLocation,
    token: [u8; 16],
) {
    let segment = &location.segment;
    let namespace = Arc::new(
        LiveNamespace::open_local_file(
            &segment.path,
            segment.bytes,
            segment.block_size,
            LiveNamespaceAccess::ReadOnly,
        )
        .unwrap(),
    );
    let ring = cache
        .ring
        .get_or_insert_with(|| LiveIo::new_shared(segment.block_size, 4, 65536, false).unwrap());
    let slot = ring.attach(namespace).unwrap();
    let authority = location.segment.epoch;
    // The grant no longer owns the pin: the lane table does, so this fixture
    // puts the token a resolve would have returned in the table too. The
    // session is the lane's adopted one; a fresh cache starts at 1
    // (`connect_shared` starts there).
    let session = if cache.client_session == 0 {
        1
    } else {
        cache.client_session
    };
    let generation = segment.generation;
    let file = segment.file_index;
    let key = (authority, segment.partition, generation, file);
    cache.owner_pins.install_test_pin(
        key,
        token,
        PinLocation {
            bytes: segment.bytes,
            block_size: segment.block_size,
            address: "127.0.0.1".into(),
            service: 4420,
            transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
            path: Some(segment.path.clone()),
        },
        session,
    );
    assert!(
        cache.owner_pins.attach(key),
        "the installed fixture pin is attachable"
    );
    cache.grants.push(Grant {
        id: cache.next_grant,
        scope: GrantScope {
            generation,
            partition: segment.partition,
            subsystem: file,
            files_per_subsystem: 1,
            file_bytes: segment.bytes,
            slots: vec![Some(slot)],
            archive_slots: None,
        },
        authority,
        session,
        active: 0,
        inline_ops: 0,
        ring_epoch: 0,
        last_used: 0,
        broken: false,
        retirement: None,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    });
    cache.next_grant += 1;
}

#[test]
fn cached_scalar_matches_lane_and_preserves_grant_credit() {
    let mut lane = lane(4);
    let before = local_snapshot(&lane.cache);
    assert!(lane.cache.inline_ready(&lane.a));
    assert!(lane.cache.inline_credit(&lane.a));
    let inline = lane
        .cache
        .read_inline_cached(
            &lane.client,
            &lane.a,
            Instant::now() + Duration::from_secs(10),
            None,
        )
        .unwrap();
    assert_eq!(local_snapshot(&lane.cache), before);
    let token = lane.submit(vec![lane.a]);
    assert!(!lane.cache.inline_ready(&lane.a));
    let mut done = lane.collect(1);
    assert_eq!(done[0].token, token);
    assert_eq!(done.pop().unwrap().result.unwrap(), inline);
    assert_eq!(local_snapshot(&lane.cache), before);
}

#[test]
fn cached_scalar_uses_separate_inline_queue_and_folds_stats() {
    let mut lane = lane(4);
    // An interrupt fixture exercises the same ring selection on filesystems
    // that reject IOPOLL. The LiveIo test probes IOPOLL itself.
    dedicated_inline_ring(&mut lane, 0);
    assert!(lane.cache.inline_ready(&lane.a));
    assert!(lane.cache.inline_credit(&lane.a));
    let inline = lane
        .cache
        .read_inline_cached(
            &lane.client,
            &lane.a,
            Instant::now() + Duration::from_secs(10),
            None,
        )
        .unwrap();
    assert_eq!(
        lane.cache.ring.as_ref().unwrap().stats().read_requests,
        0,
        "the inline read did not touch the lane ring"
    );
    assert_eq!(
        lane.cache
            .inline_ring
            .as_ref()
            .unwrap()
            .stats()
            .read_requests,
        1
    );
    assert_eq!(lane.cache.grants[0].outstanding(), 0);
    lane.submit(vec![lane.a]);
    let mut done = lane.collect(1);
    assert_eq!(done.pop().unwrap().result.unwrap(), inline);
    assert_eq!(lane.cache.ring.as_ref().unwrap().stats().read_requests, 1);
}

#[test]
fn cached_scalar_inline_read_uses_a_single_ring_enter() {
    let mut lane = lane(4);
    // The interrupt fixture is the one every host can run: no IOPOLL probe.
    dedicated_inline_ring(&mut lane, 0);
    assert!(lane.cache.inline_ready(&lane.a));
    let before = lane.cache.inline_ring.as_ref().unwrap().stats();
    let inline = lane
        .cache
        .read_inline_cached(
            &lane.client,
            &lane.a,
            Instant::now() + Duration::from_secs(10),
            None,
        )
        .unwrap();
    let after = lane.cache.inline_ring.as_ref().unwrap().stats();
    assert_eq!(
        after.enters - before.enters,
        1,
        "one inline read must issue exactly one io_uring enter"
    );
    assert_eq!(after.submissions - before.submissions, 1);
    assert_eq!(after.submit_calls - before.submit_calls, 1);
    lane.submit(vec![lane.a]);
    let mut done = lane.collect(1);
    assert_eq!(done.pop().unwrap().result.unwrap(), inline);
}

#[test]
fn cached_scalar_corruption_returns_credit_and_the_hybrid_decode_refuses() {
    let mut lane = lane(4);
    let before = local_snapshot(&lane.cache);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(lane._dir.path().join("wal-0"))
        .unwrap();
    let offset = lane.a.offset % 8192 + u64::from(lane.a.len) - 1;
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&[0xff]).unwrap();
    // The primitive returns the bytes and releases the credit; the payload
    // CRC is refused upstream by `hybrid::read::decode_entry_at`.
    let frame = lane
        .cache
        .read_inline_cached(
            &lane.client,
            &lane.a,
            Instant::now() + Duration::from_secs(10),
            None,
        )
        .expect("the primitive returns the corrupted member bytes");
    assert_ne!(crc32fast::hash(&frame[0][8..]), lane.a_crc);
    assert_eq!(local_snapshot(&lane.cache), before);
}

#[test]
fn cached_scalar_expired_deadline_does_not_submit_or_drop_pin() {
    let mut lane = lane(4);
    let before = local_snapshot(&lane.cache);
    assert!(
        lane.cache
            .read_inline_cached(&lane.client, &lane.a, Instant::now(), None)
            .is_err()
    );
    assert_eq!(local_snapshot(&lane.cache), before);
    assert_eq!(lane.metrics.snapshot().counts.completed_read_ops, 0);
}

/// A read whose CQE reports success is a success even when the queue
/// observes it past the flight deadline. The grant keeps its credit and
/// pin until that terminal CQE, and the late observation is not counted
/// as a timeout.
#[test]
fn cached_scalar_late_success_holds_credit_until_terminal_cqe() {
    let mut lane = lane(4);
    let before = local_snapshot(&lane.cache);
    let (entered, waiting) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel(1);
    lane.cache.inline_submitted_pause = Some((entered, resume));
    let worker = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_millis(20);
        let result = lane
            .cache
            .read_inline_cached(&lane.client, &lane.a, deadline, None);
        (lane, result)
    });
    // The pause handshake follows worker progress.
    waiting.recv_timeout(PROGRESS_CAP).unwrap();
    // The read's 20 ms deadline was taken before the worker entered the
    // pause, so 30 ms after entry is strictly past it. A floor: machine
    // load only lengthens the overdue window, never shortens it.
    std::thread::sleep(Duration::from_millis(30));
    release.send(()).unwrap();
    let (lane, result) = worker.join().unwrap();
    let frames = result.expect("a terminal success stays a success");
    assert_eq!(frames, vec![member_frame(&lane.first, &lane.a)]);
    assert_eq!(local_snapshot(&lane.cache), before);
    assert_eq!(
        lane.cache
            .ring
            .as_ref()
            .map_or(0, |ring| ring.stats().timeouts),
        0,
        "a late success is not a timeout"
    );
}

pub(crate) fn local_snapshot(cache: &LiveReadCache) -> (usize, usize, usize) {
    let (bytes, outstanding) = cache
        .ring
        .as_ref()
        .map_or((0, 0), |ring| (ring.credit().1, ring_outstanding(ring)));
    (cache.grants.len(), bytes, outstanding)
}

#[test]
fn local_file_reads_decode_order_duplicates_and_corruption() {
    let dir = tempdir::TempDir::new("live-read-members").unwrap();
    let config = super::super::tests::config(dir.path());
    let first = super::super::tests::batch(&config, 1, 0);
    let second = super::super::tests::batch(&config, 1, 1);
    let address = |offset, batch: &CompleteBatch| PhysicalValueAddress {
        partition: 2,
        segment_generation: 1,
        offset,
        len: (batch.encoded().len() + 8) as u32,
    };
    let a = position(address(0, &first), &first);
    let b = position(address(2048, &second), &second);
    let path = dir.path().join("wal");
    let mut file = std::fs::File::create(&path).unwrap();
    file.set_len(8192).unwrap();
    file.seek(SeekFrom::Start(8)).unwrap();
    file.write_all(first.encoded()).unwrap();
    file.seek(SeekFrom::Start(2056)).unwrap();
    file.write_all(second.encoded()).unwrap();
    drop(file);
    let namespace =
        LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadOnly).unwrap();
    let mut io = LiveIo::new(namespace, 4, 65536, false).unwrap();
    let positions = [b, a, b];
    let ranges: Vec<_> = positions
        .iter()
        .map(|p| (p.offset % 8192, p.len as usize))
        .collect();
    let deadline = Instant::now() + Duration::from_secs(10);
    assert_eq!(
        io.submit_reads(1, &ranges, deadline).unwrap(),
        LiveSubmitOutcome::Submitted
    );
    let completion = loop {
        if let Some(completion) = io.progress().unwrap().pop() {
            break completion;
        }
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    };
    let LiveIoResult::Reads(records) = completion.result.unwrap() else {
        panic!("expected member reads")
    };
    // The transport returns exactly the member frame of each requested
    // position, in request order. Expectation comes from the batch encoding,
    // not from the file the lane reads, so an address bug cannot move both.
    let expected = vec![
        member_frame(&second, &b),
        member_frame(&first, &a),
        member_frame(&second, &b),
    ];
    assert_eq!(records, expected);
    // Each fetched frame carries a length header that matches its payload;
    // bytes 4..8 are the identity checksum, not a plain CRC of the entry.
    let batches = [&second, &first, &second];
    for (frame, batch) in records.iter().zip(batches) {
        let declared = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
        assert_eq!(declared, frame.len() - 8);
        match crate::db::WalEntry::from_bytes(Bytes::copy_from_slice(&frame[8..])) {
            crate::db::WalEntry::Record(_, key, value, _) => {
                let crate::distributed::codec::Mutation::Put {
                    key: expected_key,
                    value: expected_value,
                    ..
                } = &batch.mutations()[0]
                else {
                    panic!("fixture batch holds a put");
                };
                assert_eq!(&key, expected_key);
                assert_eq!(&value, expected_value);
            }
            _ => panic!("member entry is a record"),
        }
    }
    let mut corrupt = records[0].to_vec();
    let last = corrupt.len() - 1;
    corrupt[last] ^= 1;
    // The reader's integrity check is the payload CRC over `frame[8..]`.
    assert_ne!(
        crc32fast::hash(&corrupt[8..]),
        crc32fast::hash(&records[0][8..])
    );
    assert!(io.shutdown().unwrap().is_empty());
}

#[test]
fn least_recently_used_idle_grant_is_the_victim() {
    // (index, evictable, last_used): a busy or broken grant is never chosen,
    // and a recently used one outlives an older one.
    let grants = [(0, true, 5), (1, true, 2), (2, false, 1), (3, true, 9)];
    assert_eq!(lru_victim(grants.into_iter()), Some(1));
    assert_eq!(lru_victim([(0, false, 1), (1, false, 2)].into_iter()), None);
    assert_eq!(lru_victim(std::iter::empty()), None);
}

fn thread_cpu() -> Duration {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `now` is a valid timespec and the clock id is a constant.
    let read = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut now) };
    assert_eq!(read, 0);
    Duration::new(now.tv_sec as u64, now.tv_nsec as u32)
}

#[test]
fn idle_wait_blocks_without_spinning_and_a_waker_ends_it() {
    let mut cache = LiveReadCache::default();
    let cpu = thread_cpu();
    let started = Instant::now();
    assert_eq!(
        cache.wait(Duration::from_millis(200)).unwrap(),
        LiveReadWait::TimedOut
    );
    assert!(started.elapsed() >= Duration::from_millis(190));
    // A spin would use about 200 ms of CPU; a sleeping thread uses almost none.
    assert!(thread_cpu() - cpu < Duration::from_millis(40));

    let waker = cache.waker().unwrap();
    let sender = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        waker.wake().unwrap();
    });
    // `Woken` (not `TimedOut` after the wait's own 10 s deadline) proves
    // the wake ended the wait; no clock threshold is asserted because heavy
    // load may delay the waker thread arbitrarily.
    assert_eq!(
        cache.wait(Duration::from_secs(10)).unwrap(),
        LiveReadWait::Woken
    );
    sender.join().unwrap();
    // The wake was consumed: the next wait blocks again.
    assert_eq!(
        cache.wait(Duration::from_millis(30)).unwrap(),
        LiveReadWait::TimedOut
    );
}

struct Lane {
    // Fields drop in declaration order, so the cache goes before the client.
    // A cached grant holds a controller lease; the pool is owned by the client
    // and aborts in `Drop` while a lease user exists. Production stops every
    // lane (`LiveReadCache::shutdown`) before its clients and pool go.
    cache: LiveReadCache,
    client: Client,
    metrics: Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics>,
    first: CompleteBatch,
    second: CompleteBatch,
    a: PhysicalValueAddress,
    b: PhysicalValueAddress,
    a_crc: u32,
    // Keeps the node behind the client alive.
    _running: super::super::tests::multiplexed::Running,
    // Last: the controller pool's fixture controllers unlink their files from
    // this directory in `Drop`.
    _dir: tempdir::TempDir,
}

/// The member position of a fixture batch's first record at `batch_address`.
///
/// `payload_crc` is `crc32` of the member's native entry — the slice a
/// publisher CRCs and the slice the reader recomputes — not the identity
/// `MemberChecksum` stored at bytes 4..8 of the member frame, which binds
/// identity, version, bounds and the entry and is not a plain CRC.
fn position(batch_address: PhysicalValueAddress, batch: &CompleteBatch) -> PhysicalValueAddress {
    let descriptor = batch.record_descriptors()[0];
    crate::distributed::types::OwnerPosition::member_address(batch_address, descriptor)
        .expect("valid member address")
}

fn payload_crc(batch: &CompleteBatch) -> u32 {
    let descriptor = batch.record_descriptors()[0];
    let entry = &batch.encoded()
        [descriptor.offset as usize + 8..(descriptor.offset + descriptor.len) as usize];
    crc32fast::hash(entry)
}

/// The member frame `position` names, derived from the batch encoding
/// rather than from the file the lane will read.
///
/// Deriving it here is what makes the oracle independent: a wrong `+8` in
/// `PhysicalValueAddress::member` would otherwise move the read and the
/// expectation together and still pass. The descriptor is the same one the
/// position was built from, so the length must agree as well.
fn member_frame(batch: &CompleteBatch, position: &PhysicalValueAddress) -> Bytes {
    let descriptor = batch.record_descriptors()[0];
    assert_eq!(
        descriptor.len, position.len,
        "the position names this member's frame"
    );
    Bytes::copy_from_slice(
        &batch.encoded()[descriptor.offset as usize..(descriptor.offset + descriptor.len) as usize],
    )
}

/// A lane over two local-file grants: `a` lives in file 0, `b` in file 1.
fn lane(slots: usize) -> Lane {
    use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
    use crate::distributed::storage::WalMemberReadPolicy;
    let running = super::super::tests::multiplexed::Running::new(
        super::super::Transport::Tcp,
        WalMemberReadPolicy::Async,
    );
    let dir = tempdir::TempDir::new("live-lane").unwrap();
    let first = super::super::tests::batch(&running.config, 1, 0);
    let second = super::super::tests::batch(&running.config, 1, 1);
    let address = |offset, batch: &CompleteBatch| PhysicalValueAddress {
        partition: 2,
        segment_generation: 1,
        offset,
        len: (batch.encoded().len() + 8) as u32,
    };
    let a = position(address(0, &first), &first);
    let b = position(address(8192, &second), &second);
    let a_crc = payload_crc(&first);
    let mut client = running.client();
    let metrics = LiveNvmeMetrics::new();
    client.live_counters = Some(metrics.register().unwrap());
    client.live_config = Some(super::super::live_client::LiveClientConfig {
        lease_ahead: true,
        polled_writes: false,
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [1; 16],
        owner_identities: Default::default(),
        leased_write_window: Some(4),
        leased_sync: Default::default(),
        leased_flush_min_frame_bytes: 0,
        max_inflight_requests: slots,
        max_inflight_bytes: 16 * (4096 + 4095),
        connect_timeout_ms: 1000,
        io_timeout_ms: 10_000,
        leased_durability: crate::distributed::durability::DurabilityTier::Native,
        inline_reads: true,
        queue_geometry: Default::default(),
        archive_io_queues: None,
        archive_queue_size: None,
        archive_read_io_cap: None,
    });
    let mut cache = LiveReadCache::with_max_requests(4);
    let mut shared_ring = LiveIo::new_shared(4096, slots, 16 * (4096 + 4095), false).unwrap();
    for (file, (batch, position)) in [(&first, a), (&second, b)].into_iter().enumerate() {
        let path = dir.path().join(format!("wal-{file}"));
        let mut data = std::fs::File::create(&path).unwrap();
        data.set_len(8192).unwrap();
        data.seek(SeekFrom::Start(8)).unwrap();
        data.write_all(batch.encoded()).unwrap();
        drop(data);
        let namespace = Arc::new(
            LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadOnly)
                .unwrap(),
        );
        let namespace_slot = shared_ring.attach(namespace).unwrap();
        let _ = position;
        cache.grants.push(Grant {
            id: file as u64 + 1,
            scope: GrantScope {
                generation: 1,
                partition: 2,
                subsystem: file as u64,
                files_per_subsystem: 1,
                file_bytes: 8192,
                slots: vec![Some(namespace_slot)],
                archive_slots: None,
            },
            authority: 1,
            session: 1,
            active: 0,
            inline_ops: 0,
            ring_epoch: 0,
            last_used: 0,
            broken: false,
            retirement: None,
            lost: false,
            #[cfg(test)]
            controller_lost: None,
            lease: None,
        });
    }
    cache.ring = Some(shared_ring);
    cache.ring_polled = Some(false);
    Lane {
        _dir: dir,
        client,
        cache,
        metrics,
        first,
        second,
        a,
        b,
        a_crc,
        _running: running,
    }
}

#[test]
fn subsystem_timeout_cancel_and_decode_errors_do_not_quarantine() {
    let mut lane = subsystem_lane();
    let expired = Instant::now() - Duration::from_secs(1);
    assert!(
        lane.cache
            .read_inline_cached(&lane.client, &lane.a, expired, None)
            .is_err()
    );
    assert!(lane.cache.failed_subsystems.is_empty());
    let a = lane.a;
    let token = lane.submit(vec![a]);
    lane.cache.cancel_flights(token);
    assert!(lane.collect(1)[0].result.is_err());
    assert!(lane.cache.failed_subsystems.is_empty());
    assert!(!lane.cache.grants[0].broken);
    // The real ring returns these corrupted fixture bytes. The lane transfers
    // them; the reader's CRC over the frame is what rejects them, so the
    // corruption must not quarantine the subsystem.
    use std::os::unix::fs::FileExt;
    std::fs::OpenOptions::new()
        .write(true)
        .open(lane._dir.path().join("wal-0"))
        .unwrap()
        .write_all_at(&vec![0; a.len as usize], a.offset % 8192)
        .unwrap();
    let corrupt = lane
        .cache
        .read_inline_cached(
            &lane.client,
            &a,
            Instant::now() + Duration::from_secs(1),
            None,
        )
        .expect("the transfer completes");
    assert_ne!(crc32fast::hash(&corrupt[0][8..]), lane.a_crc);
    assert!(lane.cache.failed_subsystems.is_empty());
    assert!(!lane.cache.grants[0].broken);
}

#[test]
fn subsystem_io_errors_quarantine_inline_and_lane_reads() {
    for inline in [false, true] {
        let mut lane = subsystem_lane();
        let a = lane.a;
        if inline {
            let id = lane.cache.next_flight;
            for _ in 0..2 {
                lane.cache
                    .ring
                    .as_mut()
                    .unwrap()
                    .override_read_eio_exhausted(id);
            }
            assert!(
                lane.cache
                    .read_inline_cached(
                        &lane.client,
                        &a,
                        Instant::now() + Duration::from_secs(1),
                        None
                    )
                    .is_err()
            );
        } else {
            let flight = lane.cache.next_flight;
            for _ in 0..2 {
                lane.cache
                    .ring
                    .as_mut()
                    .unwrap()
                    .override_read_eio_exhausted(flight);
            }
            let b = lane.b;
            lane.submit(vec![a, b]);
            assert!(lane.collect(1)[0].result.is_err());
        }
        assert!(lane.cache.failed_subsystems.contains(&(1, 0)));
        assert_eq!(lane.metrics.snapshot().counts.metadata_requests, 0);
    }
}

fn subsystem_lane() -> Lane {
    let mut lane = lane(4);
    lane.cache.grants.clear();
    let mut handles = Vec::new();
    for file in 0..2 {
        handles.push(Arc::new(
            LiveNamespace::open_local_file(
                &lane._dir.path().join(format!("wal-{file}")),
                8192,
                4096,
                LiveNamespaceAccess::ReadShared,
            )
            .unwrap(),
        ));
    }
    let mut io = LiveIo::new_shared(4096, 4, 65536, false).unwrap();
    let mut slots = vec![None; 1024];
    for (file, handle) in handles.into_iter().enumerate() {
        slots[file] = Some(io.attach(handle).unwrap());
    }
    lane.cache.ring = Some(io);
    lane.cache.ring_polled = Some(false);
    lane.cache.grants.push(Grant {
        id: 1,
        scope: GrantScope {
            generation: 1,
            partition: 2,
            subsystem: 0,
            files_per_subsystem: 1024,
            file_bytes: 8192,
            slots,
            archive_slots: None,
        },
        authority: 1,
        session: 1,
        active: 0,
        inline_ops: 0,
        ring_epoch: 0,
        last_used: 0,
        broken: false,
        retirement: None,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    });
    lane.client.expected.wal_file_bytes = 8192;
    // This fixture fakes the owner's permanent export with a local pool; there
    // is no live target to grant a real pin.
    lane.client.synthetic_permanent_pin = true;
    lane
}

/// One subsystem grant covers all 16 WAL namespaces with one grant lookup:
/// no capacity eviction and no grant miss across a full page of files.
#[test]
fn one_subsystem_grant_reuses_all_sixteen_namespaces_without_eviction() {
    let mut lane = lane(4);
    let source = std::fs::read(lane._dir.path().join("wal-0")).unwrap();
    for file in 2..16u64 {
        std::fs::write(lane._dir.path().join(format!("wal-{file}")), &source).unwrap();
    }
    lane.cache.grants.clear();
    let mut ring = LiveIo::new_shared(4096, 4, 16 * (4096 + 4095), false).unwrap();
    let mut slots = vec![None; 1024];
    for file in 0..16u64 {
        let namespace = Arc::new(
            LiveNamespace::open_local_file(
                &lane._dir.path().join(format!("wal-{file}")),
                8192,
                4096,
                LiveNamespaceAccess::ReadOnly,
            )
            .unwrap(),
        );
        slots[file as usize] = Some(ring.attach(namespace).unwrap());
    }
    lane.cache.ring = Some(ring);
    lane.cache.ring_polled = Some(false);
    lane.cache.ring_recorded = LiveIoStats::default();
    lane.cache.grants.push(Grant {
        id: 1,
        scope: GrantScope {
            generation: 1,
            partition: 2,
            subsystem: 0,
            files_per_subsystem: 1024,
            file_bytes: 8192,
            slots,
            archive_slots: None,
        },
        authority: 1,
        session: 1,
        active: 0,
        inline_ops: 0,
        ring_epoch: 0,
        last_used: 0,
        broken: false,
        retirement: None,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    });
    for file in 0..16u64 {
        let mut position = lane.a;
        position.offset += file * 8192;
        let token = lane.submit(vec![position]);
        let done = lane.collect(1);
        assert_eq!(done[0].token, token);
        assert!(
            done[0].result.is_ok(),
            "file {file} read failed: {:?}",
            done[0].result
        );
    }
    assert_eq!(
        lane.cache.grants.len(),
        1,
        "every file shared the one subsystem grant"
    );
    let counts = lane.metrics.snapshot().counts;
    assert_eq!((counts.grant_hits, counts.grant_misses), (16, 0));
    assert_eq!(counts.grant_evictions, 0, "no capacity eviction occurred");
}

/// Twelve live subsystem grants with concurrent flights stay within the
/// 32-grant capacity and 32-request ring: no `NoCapacity` and no eviction.
#[test]
fn twelve_live_subsystems_under_load_stay_within_capacity() {
    let mut lane = lane(4);
    let source = std::fs::read(lane._dir.path().join("wal-0")).unwrap();
    for file in 2..12u64 {
        std::fs::write(lane._dir.path().join(format!("wal-{file}")), &source).unwrap();
    }
    lane.cache.grants.clear();
    let mut ring = LiveIo::new_shared(4096, 32, 32 * (4096 + 4095), false).unwrap();
    for file in 0..12u64 {
        let namespace = Arc::new(
            LiveNamespace::open_local_file(
                &lane._dir.path().join(format!("wal-{file}")),
                8192,
                4096,
                LiveNamespaceAccess::ReadOnly,
            )
            .unwrap(),
        );
        let slot = ring.attach(namespace).unwrap();
        lane.cache.grants.push(Grant {
            id: file + 1,
            scope: GrantScope {
                generation: 1,
                partition: 2,
                subsystem: file,
                files_per_subsystem: 1,
                file_bytes: 8192,
                slots: vec![Some(slot)],
                archive_slots: None,
            },
            authority: 1,
            session: 1,
            active: 0,
            inline_ops: 0,
            ring_epoch: 0,
            last_used: 0,
            broken: false,
            retirement: None,
            lost: false,
            #[cfg(test)]
            controller_lost: None,
            lease: None,
        });
    }
    lane.cache.ring = Some(ring);
    lane.cache.ring_polled = Some(false);
    lane.cache.ring_recorded = LiveIoStats::default();
    lane.cache.set_grant_capacity(32);
    lane.cache.max_requests = 32;
    let mut tokens = Vec::new();
    for file in 0..12u64 {
        let mut position = lane.a;
        position.offset += file * 8192;
        tokens.push(lane.submit(vec![position]));
    }
    let done = lane.collect(tokens.len());
    assert_eq!(done.len(), tokens.len());
    assert!(
        done.iter().all(|finished| finished.result.is_ok()),
        "every live subsystem completed under load"
    );
    assert_eq!(lane.cache.grants.len(), 12);
    let counts = lane.metrics.snapshot().counts;
    assert_eq!(counts.grant_evictions, 0);
    assert_eq!(counts.grant_misses, 0);
}

/// The controller-pool capacity eventfd ends the lane wait at once and is
/// drained, so a pool-full request wakes on the releasing side, not a timer.
#[test]
fn wait_ready_wakes_on_the_pool_capacity_eventfd() {
    let pool_wake = crate::distributed::sys::eventfd().expect("test eventfd");
    let fd = pool_wake.as_raw_fd();
    let one = 1u64;
    // SAFETY: fd is a live eventfd and one is eight readable bytes.
    let written = unsafe { libc::write(fd, (&raw const one).cast(), 8) };
    assert_eq!(written, 8);
    let started = Instant::now();
    let waited = super::wait_ready(
        std::iter::empty::<&mut LiveIo>(),
        None,
        Some(fd),
        None,
        Duration::from_secs(5),
    )
    .expect("pool wake wait returns");
    assert_eq!(waited, LiveReadWait::Woken);
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "the eventfd must wake immediately, not at the five-second timeout"
    );
    assert!(
        !readable(fd),
        "the wait drains the capacity wake it consumed"
    );
}

/// A recreated shared ring starts slot numbers from zero; retiring a grant
/// from the dropped ring must not detach the new ring's live namespace.
#[test]
fn an_old_grant_never_detaches_a_slot_of_a_recreated_ring() {
    let mut lane = lane(4);
    lane.cache
        .fail_ring(&lane.client, &TcpError::new("drop ring"));
    assert!(
        lane.cache
            .grants
            .iter()
            .all(|grant| grant.scope.slots.iter().all(Option::is_none)),
        "dropping a ring clears every grant's slots immediately"
    );
    let path = lane._dir.path().join("wal-0");
    let namespace = Arc::new(
        LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadOnly).unwrap(),
    );
    let mut ring = LiveIo::new_shared(4096, 4, 65536, false).unwrap();
    let slot = ring.attach(namespace).unwrap();
    lane.cache.ring = Some(ring);
    lane.cache.ring_polled = Some(false);
    let epoch = lane.cache.ring_epoch;
    lane.cache.grants.push(Grant {
        id: 100,
        scope: GrantScope {
            generation: 1,
            partition: 2,
            subsystem: 0,
            files_per_subsystem: 1,
            file_bytes: 8192,
            slots: vec![Some(slot)],
            archive_slots: None,
        },
        authority: 1,
        session: 1,
        active: 0,
        inline_ops: 0,
        ring_epoch: epoch,
        last_used: 0,
        broken: false,
        retirement: None,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    });
    // A grant from the dropped ring still names the old slot number; it must
    // not detach the new ring's slot when it retires.
    lane.cache.grants.push(Grant {
        id: 99,
        scope: GrantScope {
            generation: 1,
            partition: 2,
            subsystem: 1,
            files_per_subsystem: 1,
            file_bytes: 8192,
            slots: vec![Some(slot)],
            archive_slots: None,
        },
        authority: 1,
        session: 1,
        active: 0,
        inline_ops: 0,
        ring_epoch: epoch.wrapping_sub(1),
        last_used: 0,
        broken: false,
        retirement: None,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    });
    let stale = lane
        .cache
        .grants
        .iter()
        .position(|grant| grant.id == 99)
        .expect("stale grant planted");
    lane.cache
        .retire(&mut lane.client, stale)
        .expect("the stale-epoch grant retires");
    let a = lane.a;
    let token = lane.submit(vec![a]);
    let done = lane.collect(1);
    assert_eq!(done[0].token, token);
    assert!(
        done[0].result.is_ok(),
        "the new grant's namespace stays attached after old grants retire"
    );
    assert_eq!(lane.cache.grants.len(), 1);
}

/// A ring-level failure must not quarantine the healthy subsystem: a later
/// read reopens the same subsystem on a fresh ring.
#[test]
fn a_ring_failure_reopens_the_same_subsystem_on_a_fresh_ring() {
    use crate::distributed::nvmeof::NvmeofTransport;
    use crate::distributed::nvmeof::live_connect::LiveConnectionRegistry;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
    let mut lane = lane(4);
    lane.cache.grants.clear();
    lane.cache.ring = None;
    lane.cache.ring_polled = None;
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(
                &lane._dir.path().join("registry"),
                crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
            )
            .unwrap(),
            8,
            4,
        )
        .unwrap(),
    );
    lane.client.set_live_pool(pool.clone());
    lane.client.synthetic_permanent_pin = true;
    let config = lane.client.live_config.clone().unwrap();
    let partition = lane.client.expected.partition;
    let database = lane.client.expected.inventory.database;
    let name = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 1, 0);
    let target = crate::distributed::nvmeof::live_connect::LiveConnectTarget {
        nqn: name.nqn,
        uuid: name.uuid,
        nsid: name.nsid,
        bytes: 8192,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: config.queue_geometry,
    };
    pool.register_local_target(
        &target,
        LiveNamespaceAccess::ReadShared,
        lane._dir.path().join("wal-0"),
    )
    .unwrap();
    lane.client.live_exports = Some((
        1,
        crate::distributed::tcp::LiveExportInfo {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            wal_file_bytes: 8192,
            block_size: 4096,
            exported_files: 1,
        },
        1,
    ));
    let a = lane.a;
    let expected = member_frame(&lane.first, &a);
    lane.submit(vec![a]);
    let done = lane.collect(1);
    assert_eq!(done[0].result.as_ref().unwrap(), &vec![expected.clone()]);
    lane.cache
        .fail_ring(&lane.client, &TcpError::new("injected ring failure"));
    assert!(
        lane.cache.failed_subsystems.is_empty(),
        "a ring failure does not quarantine the healthy subsystem"
    );
    lane.submit(vec![a]);
    let done = lane.collect(1);
    assert_eq!(
        done[0].result.as_ref().unwrap(),
        &vec![expected],
        "the same subsystem reopens on a fresh ring"
    );
    assert!(lane.cache.failed_subsystems.is_empty());
    lane.cache
        .close(&mut lane.client)
        .expect("the fixture close releases the fresh grant");
    lane.client.live_pool = None;
    pool.shutdown(Instant::now() + Duration::from_secs(1))
        .unwrap();
}

/// Per-lane pool-capacity eventfds: one lane draining its wake must not consume
/// another lane's notification, even if the second lane polls later.
#[test]
fn two_lane_pool_capacity_waiters_both_wake_on_release() {
    use crate::distributed::nvmeof::live_connect::LiveConnectionRegistry;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let dir = tempdir::TempDir::new("pool-waiters").unwrap();
    let pool = LiveControllerPool::new(
        LiveConnectionRegistry::open(
            &dir.path().join("registry"),
            crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
        )
        .unwrap(),
        2,
        1,
    )
    .unwrap();
    let first = pool.register_waiter().unwrap();
    let second = pool.register_waiter().unwrap();
    pool.wake_waiters();
    let started = Instant::now();
    let first_wait = wait_ready(
        std::iter::empty::<&mut LiveIo>(),
        None,
        Some(first.wake_fd()),
        None,
        Duration::from_secs(5),
    )
    .unwrap();
    let second_wait = wait_ready(
        std::iter::empty::<&mut LiveIo>(),
        None,
        Some(second.wake_fd()),
        None,
        Duration::from_secs(5),
    )
    .unwrap();
    assert_eq!(first_wait, LiveReadWait::Woken);
    assert_eq!(second_wait, LiveReadWait::Woken);
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "both lanes wake on release, not at the five-second timeout"
    );
    assert!(!readable(first.wake_fd()), "the first wake was drained");
    assert!(!readable(second.wake_fd()), "the second wake was drained");
    pool.shutdown(Instant::now() + Duration::from_secs(1))
        .unwrap();
}

/// per_owner: one controller serves both WAL members. A grant opened for
/// member 2 must name member 2, not the member the controller connected with.
#[test]
fn shared_grant_route_names_the_opened_member() {
    use crate::distributed::nvmeof::NvmeofTransport;
    use crate::distributed::nvmeof::live_connect::{LiveConnectTarget, LiveConnectionRegistry};
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let mut lane = subsystem_lane();
    lane.cache.grants.clear();
    lane.client.live_metrics = Some(lane.metrics.clone());
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(
                &lane._dir.path().join("registry"),
                crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
            )
            .unwrap(),
            8,
            4,
        )
        .unwrap(),
    );
    lane.client.set_live_pool(pool.clone());
    let config = lane.client.live_config.clone().unwrap();
    let member = |nsid: u32| LiveConnectTarget {
        nqn: "nqn.2026-01.test:wal".into(),
        uuid: [nsid as u8; 16],
        nsid,
        bytes: 8192,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: config.queue_geometry,
    };
    for nsid in [1, 2] {
        pool.cache_local_shared_namespace(
            &member(nsid),
            &config.host_nqn,
            config.host_id,
            &lane._dir.path().join(format!("wal-{}", nsid - 1)),
        )
        .unwrap();
    }
    let Ok(grant) = lane.cache.connect_scope(
        &lane.client,
        1,
        member(2),
        GrantScope {
            generation: 1,
            partition: 2,
            subsystem: 0,
            files_per_subsystem: 1024,
            file_bytes: 8192,
            slots: vec![None; 1024],
            archive_slots: None,
        },
        7,
        LiveNamespaceAccess::ReadShared,
        Instant::now() + Duration::from_secs(1),
        true,
        true,
    ) else {
        panic!("shared grant setup failed");
    };
    let routes = lane.metrics.snapshot().routes;
    assert_eq!(routes.len(), 1);
    let identity = &routes[0].namespace_identity;
    assert!(routes[0].writer.is_none());
    assert_eq!((identity.nsid, identity.uuid), (2, [2; 16]));
    assert_eq!(identity.namespace_path, lane._dir.path().join("wal-1"));
    drop(grant);
}

#[test]
fn subsystem_grant_reads_two_files_in_one_flight_and_checks_generation() {
    let mut lane = subsystem_lane();
    assert!(lane.cache.inline_ready(&lane.a));
    assert!(lane.cache.inline_ready(&lane.b));
    let mut unattached = lane.a;
    unattached.offset += 2 * 8192;
    assert!(!lane.cache.inline_ready(&unattached));
    // A member whose address names another generation is not covered by a
    // grant of this generation, however its logical batch compares.
    let mut other_generation = lane.a;
    other_generation.segment_generation = 2;
    assert_eq!(
        member_range(&lane.cache.grants[0].scope, &other_generation)
            .unwrap_err()
            .to_string(),
        "invalid cached live member geometry"
    );
    // The positive half of decision (a): a position whose *batch* epoch is
    // older than its address generation, served by that generation's grant.
    // The second grant covers the same file range in generation 2, so the
    // only difference from the refused case is which grant is asked.
    let second_generation = GrantScope {
        generation: 2,
        partition: 2,
        subsystem: 0,
        files_per_subsystem: 1024,
        file_bytes: 8192,
        slots: vec![None; 1024],
        archive_slots: None,
    };
    let second = Grant {
        id: lane.cache.grants[0].id + 100,
        scope: second_generation,
        authority: 1,
        session: 1,
        active: 0,
        inline_ops: 0,
        ring_epoch: 0,
        last_used: 0,
        broken: false,
        retirement: None,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    };
    lane.cache.grants.push(second);
    let served = &lane.cache.grants[1];
    // `batch.epoch = 1` is older than the address generation 2 and must not
    // matter: the grant is selected by the address.
    assert!(member_range(&served.scope, &other_generation).is_ok());
    assert!(served.scope.covers(&other_generation));
    let (a, b) = (lane.a, lane.b);
    let token = lane.submit(vec![a, b, a]);
    assert_eq!(
        lane.cache.flights.len(),
        1,
        "one subsystem flight covers both files"
    );
    let done = lane.collect(1);
    assert_eq!(done[0].token, token);
    assert_eq!(
        done[0].result.as_ref().unwrap(),
        &vec![
            member_frame(&lane.first, &a),
            member_frame(&lane.second, &b),
            member_frame(&lane.first, &a)
        ]
    );
    assert_eq!(lane.metrics.snapshot().counts.completed_read_ops, 2);
    assert_eq!(lane.metrics.snapshot().counts.metadata_requests, 0);
    lane.cache.close(&mut lane.client).unwrap();
    assert!(!lane.cache.owner_pins.has_unreleased());
}

#[test]
fn failed_subsystem_is_not_reopened_and_new_epoch_drops_old_failures() {
    let mut lane = subsystem_lane();
    lane.cache.fail_grant(&lane.client, 0, &"test I/O failure");
    lane.cache.retire_broken(&mut lane.client);
    assert!(lane.cache.grants.is_empty());
    assert!(lane.cache.failed_subsystems.contains(&(1, 0)));
    let before = lane.metrics.snapshot().counts;
    let a = lane.a;
    let token = lane.submit(vec![a]);
    let done = lane.collect(1);
    assert_eq!(done[0].token, token);
    assert_eq!(
        done[0].result.as_ref().unwrap_err().to_string(),
        "live subsystem failed; reopen the database"
    );
    let after = lane.metrics.snapshot().counts;
    assert_eq!(after.metadata_requests, before.metadata_requests);
    assert_eq!(after.namespace_connects, before.namespace_connects);
    let mut state = InFlightRequest {
        positions: vec![a],
        deadline: Instant::now() + Duration::from_secs(1),
        retries: 0,
        controller_losses: 0,
        io_deadline: None,
        trace: None,
        members: vec![MemberState {
            slot: Slot::Pending,
            resolved: None,
        }],
        output: vec![None],
        pending: 1,
        first_pending: 0,
        flights: 0,
        error: None,
        submitted_at: None,
        last_cqe: None,
        waiting_pool: false,
        waiting_pins: false,
        open_controller_loss: false,
        connect_retries: 0,
        connect_since: None,
    };
    state.positions[0].segment_generation = 2;
    let _ = lane
        .cache
        .open_permanent(&mut lane.client, 2, &mut state, 0, Duration::from_secs(1));
    assert!(
        !lane
            .cache
            .failed_subsystems
            .iter()
            .any(|(generation, _)| *generation == 1)
    );
}

#[test]
fn healthy_subsystem_retirement_does_not_block_later_use() {
    let mut lane = subsystem_lane();
    lane.cache.retire(&mut lane.client, 0).unwrap();
    assert!(lane.cache.failed_subsystems.is_empty());
    assert!(!lane.cache.owner_pins.has_unreleased());
    use crate::distributed::nvmeof::{
        NvmeofTransport, live_connect::LiveConnectionRegistry, live_pool::LiveControllerPool,
    };
    let registry = LiveConnectionRegistry::open(
        &lane._dir.path().join("registry"),
        crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
    )
    .unwrap();
    let pool = Arc::new(LiveControllerPool::new(registry, 8, 4).unwrap());
    let config = lane.client.live_config.as_ref().unwrap();
    let name = wal_export_name(1024, lane.client.expected.inventory.database, 2, 1, 0);
    let target = LiveConnectTarget {
        nqn: name.nqn,
        uuid: name.uuid,
        nsid: name.nsid,
        bytes: 8192,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: config.queue_geometry,
    };
    pool.cache_local_shared_namespace(
        &target,
        &config.host_nqn,
        config.host_id,
        &lane._dir.path().join("wal-0"),
    )
    .unwrap();
    let mut second = target.clone();
    second.nsid = 2;
    second.uuid = wal_export_name(1024, lane.client.expected.inventory.database, 2, 1, 1).uuid;
    pool.cache_local_shared_namespace(
        &second,
        &config.host_nqn,
        config.host_id,
        &lane._dir.path().join("wal-1"),
    )
    .unwrap();
    lane.client.live_pool = Some(pool.clone());
    lane.client.live_exports = Some((
        1,
        super::super::LiveExportInfo {
            address: target.address.clone(),
            service: target.service,
            transport: target.transport,
            wal_file_bytes: 8192,
            block_size: 4096,
            exported_files: 2,
        },
        2,
    ));
    for _ in 0..2 {
        let a = lane.a;
        let frame = member_frame(&lane.first, &a);
        lane.submit(vec![a]);
        let done = lane.collect(1);
        assert_eq!(done[0].result.as_ref().unwrap(), &vec![frame]);
        assert!(!lane.cache.inline_ready(&lane.b));
        let b = lane.b;
        let frame = member_frame(&lane.second, &b);
        lane.submit(vec![b]);
        let done = lane.collect(1);
        assert_eq!(done[0].result.as_ref().unwrap(), &vec![frame]);
        assert!(lane.cache.inline_ready(&lane.b));
        lane.cache.retire(&mut lane.client, 0).unwrap();
        assert!(lane.cache.failed_subsystems.is_empty());
    }
    let counts = lane.metrics.snapshot().counts;
    assert_eq!(counts.grant_misses, 4);
    assert_eq!(counts.namespace_connects, 0);
    assert_eq!(counts.metadata_requests, 0);
    lane.client.live_pool = None;
    pool.shutdown(Instant::now() + Duration::from_secs(1))
        .unwrap();
}

impl Lane {
    fn submit(&mut self, positions: Vec<PhysicalValueAddress>) -> LiveReadToken {
        let request = LiveReadRequest {
            positions,
            deadline: Instant::now() + Duration::from_secs(10),
            trace: None,
        };
        match self.cache.submit(&mut self.client, 1, request) {
            Ok(token) => token,
            Err(_) => panic!("lane rejected the request"),
        }
    }
    fn collect(&mut self, count: usize) -> Vec<LiveReadDone> {
        let mut done = Vec::new();
        for _ in 0..1000 {
            self.cache.poll(&mut self.client, 1, &mut done).unwrap();
            if done.len() >= count {
                return done;
            }
            self.cache.wait(Duration::from_secs(1)).unwrap();
        }
        panic!("requests did not finish")
    }
}

#[test]
fn lane_runs_requests_for_different_files_in_flight_together() {
    let mut lane = lane(4);
    let (a, b) = (lane.a, lane.b);
    let first = lane.submit(vec![a]);
    let second = lane.submit(vec![b, a, b]);
    // Both are on the rings before any CQE is harvested.
    assert_eq!(lane.cache.in_flight(), 2);
    assert_eq!(lane.cache.active_requests, 2);
    assert_eq!(lane.cache.grants[0].active, 2);
    assert_eq!(lane.cache.grants[1].active, 1);
    let counts = lane.metrics.snapshot().counts;
    assert_eq!(counts.lane_inflight_request_max, 2);
    assert_eq!(counts.lane_inflight_op_max, 3);

    let done = lane.collect(2);
    let result = |token| {
        let found = done.iter().find(|d| d.token == token).unwrap();
        found.result.as_ref().ok().unwrap().clone()
    };
    let (one, two) = (
        member_frame(&lane.first, &a),
        member_frame(&lane.second, &b),
    );
    assert_eq!(result(first), vec![one.clone()]);
    assert_eq!(result(second), vec![two.clone(), one, two]);
    assert_eq!(lane.cache.in_flight(), 0);
    assert_eq!(lane.cache.active_requests, 0);
    let counts = lane.metrics.snapshot().counts;
    assert_eq!(counts.completed_read_ops, 3);
    assert_eq!((counts.grant_hits, counts.grant_misses), (3, 0));
    assert_eq!(counts.delivery_samples, 2);
    assert!(counts.copy_bytes_avoided > 0);
    assert_eq!(counts.errors, 0);
    // A hit refreshes recency: reading file 0 again makes it newest.
    lane.submit(vec![b]);
    lane.submit(vec![a]);
    lane.collect(2);
    assert!(lane.cache.grants[0].last_used > lane.cache.grants[1].last_used);
}

#[test]
fn lane_admits_a_request_larger_than_the_grant_credit_in_waves() {
    let mut lane = lane(1);
    let a = lane.a;
    let token = lane.submit(vec![a; 65]);
    let state = &lane.cache.requests[&token];
    // One SQE fits 32 duplicate members; 33 remain for later waves.
    assert_eq!((state.flights, state.pending), (1, 33));
    // A second request on the full grant parks without failing.
    let other = lane.submit(vec![a]);
    assert_eq!(lane.cache.requests[&other].pending, 1);
    let done = lane.collect(2);
    let one = member_frame(&lane.first, &a);
    for finished in &done {
        let values = finished.result.as_ref().ok().unwrap();
        assert!(values.iter().all(|value| *value == one));
        assert_eq!(values.len(), if finished.token == token { 65 } else { 1 });
    }
    assert_eq!(lane.cache.grants[0].active, 0);
    assert!(
        lane.cache
            .ring
            .as_ref()
            .is_some_and(|ring| ring.stats().read_requests >= 3)
    );
}

#[test]
fn lane_merged_members_fit_one_block_budget() {
    let mut lane = lane(1);
    let namespace = Arc::new(
        LiveNamespace::open_local_file(
            &lane._dir.path().join("wal-0"),
            8192,
            4096,
            LiveNamespaceAccess::ReadOnly,
        )
        .unwrap(),
    );
    let mut io = LiveIo::new_shared(4096, 1, 4096 + 4095, false).unwrap();
    let slot = io.attach(namespace).unwrap();
    lane.cache.ring = Some(io);
    lane.cache.ring_recorded = LiveIoStats::default();
    lane.cache.grants[0].scope.slots[0] = Some(slot);
    let token = lane.submit(vec![lane.a; 8]);
    let request = &lane.cache.requests[&token];
    assert_eq!((request.pending, request.flights), (0, 1));
    assert_eq!(lane.cache.grants[0].active, 1);
    let mut done = lane.collect(1);
    let one = member_frame(&lane.first, &lane.a);
    assert_eq!(done.pop().unwrap().result.unwrap(), vec![one; 8]);
    let ring = lane.cache.ring.as_ref().unwrap();
    assert_eq!(ring.stats().completed_read_ops, 1);
    assert_eq!(ring.credit(), (1, 4096 + 4095));
}

#[test]
fn lane_rejects_invalid_cached_member_geometry_before_io() {
    let mut lane = lane(4);
    let mut outside = lane.a;
    // A member that would run past the end of its WAL file is not read: the
    // lane rejects the geometry before submitting any I/O.
    outside.offset = 8192 - u64::from(outside.len) + 1;
    let invalid = lane.submit(vec![outside]);
    assert!(
        lane.cache
            .ring
            .as_ref()
            .is_none_or(|ring| ring.outstanding() == 0)
    );
    let valid = lane.submit(vec![lane.b]);
    let done = lane.collect(2);
    assert!(
        done.iter()
            .find(|result| result.token == invalid)
            .unwrap()
            .result
            .is_err()
    );
    assert!(
        done.iter()
            .find(|result| result.token == valid)
            .unwrap()
            .result
            .is_ok()
    );
    assert_eq!(lane.metrics.snapshot().counts.completed_read_ops, 1);
}

#[test]
fn lane_keeps_serving_after_a_corrupt_member_and_the_reader_rejects_it() {
    let mut lane = lane(4);
    let (a, b) = (lane.a, lane.b);
    // The lane transfers bytes; integrity is the reader's CRC over the
    // fetched frame. Corrupt one byte of `a`'s entry in the owner file.
    let offset = a.offset % 8192 + u64::from(a.len) - 1;
    std::fs::OpenOptions::new()
        .write(true)
        .open(lane._dir.path().join("wal-0"))
        .unwrap()
        .write_all_at(&[0xff], offset)
        .unwrap();
    let bad = lane.submit(vec![a]);
    let good = lane.submit(vec![b]);
    let done = lane.collect(2);
    let corrupt = done.iter().find(|d| d.token == bad).unwrap();
    let frame = corrupt.result.as_ref().expect("the transfer completes");
    assert_ne!(crc32fast::hash(&frame[0][8..]), lane.a_crc);
    assert!(
        done.iter()
            .find(|d| d.token == good)
            .unwrap()
            .result
            .is_ok()
    );
    // The grant survived the corrupted member and serves the next read.
    let again = lane.submit(vec![b]);
    let done = lane.collect(1);
    assert_eq!(done[0].token, again);
    assert!(done[0].result.is_ok());
    assert_eq!(lane.cache.grants.len(), 2);
}

#[test]
fn lane_rejects_when_full() {
    let mut lane = lane(4);
    let a = lane.a;
    for _ in 0..4 {
        lane.submit(vec![a]);
    }
    let request = LiveReadRequest {
        positions: vec![a],
        deadline: Instant::now() + Duration::from_secs(10),
        trace: None,
    };
    match lane.cache.submit(&mut lane.client, 1, request) {
        Err(LiveReadSubmitError::Full(request)) => assert_eq!(request.positions.len(), 1),
        _ => panic!("a full lane must hand the request back"),
    }
    lane.collect(4);
    assert_eq!(lane.cache.grants[0].active, 0);
}

/// Native parity: a member parked for grant credit owns no flight, so it
/// has no I/O deadline. Its flight timer starts at submission; the
/// caller's absolute deadline is the only bound on how long it may park.
#[test]
fn parked_member_has_no_flight_deadline_until_submission() {
    // One queue slot: the first request's flight holds the grant credit.
    let mut lane = lane(1);
    let a = lane.a;
    let first = lane.submit(vec![a]);
    let wait = Duration::from_millis(50);
    let request = LiveReadRequest {
        positions: vec![a],
        deadline: Instant::now() + Duration::from_secs(10),
        trace: None,
    };
    let Ok(parked) = lane.cache.submit(&mut lane.client, 1, request) else {
        panic!("lane rejected the request")
    };
    assert_eq!(lane.cache.requests[&parked].pending, 1);
    assert!(lane.cache.io_deadline(first).is_some());
    assert_eq!(lane.cache.io_deadline(parked), None);
    std::thread::sleep(3 * wait);
    let done = lane.collect(2);
    let one = member_frame(&lane.first, &a);
    for finished in &done {
        assert_eq!(finished.result.as_ref().unwrap(), &vec![one.clone()]);
    }
    assert_eq!(lane.cache.grants[0].active, 0);
}

#[test]
fn drain_cancels_in_flight_requests_and_waits_for_every_cqe() {
    let mut lane = lane(4);
    let (a, b) = (lane.a, lane.b);
    lane.submit(vec![a, a]);
    lane.submit(vec![b]);
    let mut done = Vec::new();
    lane.cache.drain(&mut lane.client, 1, &mut done).unwrap();
    assert_eq!(done.len(), 2);
    assert!(done.iter().all(|d| d.result.is_err()));
    // No operation, and so no DMA buffer, is left when drain returns.
    assert!(
        lane.cache
            .ring
            .as_ref()
            .is_none_or(|ring| ring.outstanding() == 0)
    );
    assert_eq!(lane.cache.in_flight(), 0);
    // Closing with requests in flight is refused.
    lane.submit(vec![a]);
    assert!(lane.cache.close(&mut lane.client).is_err());
    lane.collect(1);
}

#[test]
fn owner_release_control_retires_real_file_pin_and_rejects_wrong_epoch() {
    use super::super::{Request, Response, StorageNode, TcpLimits};
    let dir = tempdir::TempDir::new("live-pin-release").unwrap();
    let config = super::super::tests::config(&dir.path().join("node"));
    let node = StorageNode::open(config.clone(), super::super::tests::metrics()).unwrap();
    node.inventory.lock().fence_to(1).unwrap();
    let batch = super::super::tests::batch(&config, 1, 0);
    let log = node.inventory.lock().active(1).unwrap();
    let appended = log
        .append_complete_batch(
            crate::distributed::types::RequestAuthority { epoch: 1 },
            &batch,
        )
        .unwrap();
    let reference = batch.record_reference(appended.address(), 0).unwrap();
    // The removed owner-RPC append returned a durable receipt.
    log.persist_through(appended).unwrap();
    let lease = log.resolve_live_record(&reference).unwrap();
    let token = [42; 16];
    node.inventory.lock().live_pins.insert(
        token,
        crate::distributed::nvmeof::live_storage::LiveEpochPin {
            epoch: 1,
            session: 0,
            files: vec![lease.into_read_pin()],
        },
    );
    assert!(
        node.handle(
            Request::ReleaseLiveEpochPin { epoch: 2, token },
            TcpLimits::default()
        )
        .is_err()
    );
    assert!(node.inventory.lock().live_pins.contains_key(&token));
    assert!(matches!(
        node.handle(
            Request::ReleaseLiveEpochPin { epoch: 1, token },
            TcpLimits::default()
        ),
        Ok(Response::NvmeofEpochReleased)
    ));
    assert!(!node.inventory.lock().live_pins.contains_key(&token));
}

#[test]
fn failed_release_retains_token_for_later_cleanup() {
    use crate::distributed::storage::WalMemberReadPolicy;
    let running = super::super::tests::multiplexed::Running::new(
        super::super::Transport::Tcp,
        WalMemberReadPolicy::Async,
    );
    let mut client = running.client();
    client.fence_to(1).unwrap();
    let batch = super::super::tests::batch(&running.config, 1, 0);
    let appended = running
        .node
        .inventory
        .lock()
        .active(1)
        .unwrap()
        .append_complete_batch(
            crate::distributed::types::RequestAuthority { epoch: 1 },
            &batch,
        )
        .unwrap();
    let reference = batch.record_reference(appended.address(), 0).unwrap();
    let log = running.node.inventory.lock().active(1).unwrap();
    // The removed owner-RPC append returned a durable receipt.
    log.persist_through(appended).unwrap();
    // The native WAL mapper extends the file to its final size on its own
    // thread, and a live lease requires the final size. Wait for that
    // condition instead of assuming the mapper already ran.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let lease = loop {
        match log.resolve_live_record(&reference) {
            Ok(lease) => break lease,
            Err(crate::distributed::storage::StorageError::Invalid(message))
                if message == "invalid live namespace geometry"
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::yield_now();
            }
            Err(error) => panic!("live record did not resolve: {error:?}"),
        }
    };
    let token = [43; 16];
    running.node.inventory.lock().live_pins.insert(
        token,
        crate::distributed::nvmeof::live_storage::LiveEpochPin {
            epoch: 1,
            session: 0,
            files: vec![lease.into_read_pin()],
        },
    );
    let cache = LiveReadCache::default();
    // The token is recorded under the wrong authority: the owner refuses the
    // release and the owner pin set retains the token for a later attempt.
    cache
        .owner_pins
        .push_unreleased(2, client.read_session(), token);
    cache.owner_pins.flush_unreleased(&mut client);
    assert_eq!(cache.owner_pins.unreleased_len(), 1);
    assert!(running.node.inventory.lock().live_pins.contains_key(&token));
    // A later attempt that names the authority the owner stored succeeds.
    cache.owner_pins.retarget_unreleased(0, 1);
    cache.owner_pins.flush_unreleased(&mut client);
    assert_eq!(cache.owner_pins.unreleased_len(), 0);
    assert!(!running.node.inventory.lock().live_pins.contains_key(&token));
}

#[test]
fn io_counter_deltas_do_not_recount_prior_completions() {
    use crate::distributed::nvmeof::live_io::LiveIoStats;
    use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
    let metrics = LiveNvmeMetrics::new();
    let producer = metrics.register().unwrap();
    let before = LiveIoStats {
        completed_read_ops: 2,
        completed_read_bytes: 4096,
        submissions: 2,
        completions: 2,
        queue_ns: 10,
        submit_ns: 20,
        submit_to_cq_ns: 30,
        ..Default::default()
    };
    let after = LiveIoStats {
        completed_read_ops: 3,
        completed_read_bytes: 8192,
        submissions: 3,
        completions: 3,
        queue_ns: 17,
        submit_ns: 28,
        submit_to_cq_ns: 39,
        ..Default::default()
    };
    record_read_io_stats(&producer, &before, &after, false);
    let counts = metrics.snapshot().counts;
    assert_eq!(
        (counts.completed_read_ops, counts.completed_read_bytes),
        (1, 4096)
    );
    assert_eq!((counts.queue_ns, counts.queue_samples), (7, 1));
    assert_eq!((counts.submit_ns, counts.submit_samples), (8, 1));
    assert_eq!((counts.cq_ns, counts.cq_samples), (9, 1));
    assert_eq!(counts.recovery_read_ops, 0);
}

/// A configured pin/grant bound allocates only that many entries, matching
/// the per-lane memory validation charge instead of a fixed default table.
#[test]
fn configured_small_grant_and_pin_tables_allocate_their_bounds() {
    let mut cache = LiveReadCache::with_max_requests(4);
    cache.set_grant_capacity(2);
    let pins = Arc::new(OwnerPins::new(1, None).unwrap());
    cache.set_owner_pins(pins);
    assert_eq!(cache.grants.capacity(), 2);
    assert_eq!(cache.owner_pins.capacity(), 1);
}

/// One old-generation subsystem grant (files 0 and 1 of 1024) opened through
/// one pooled controller lease tagged with the retired generation.
fn pooled_file_grants() -> (
    Lane,
    Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>,
) {
    use crate::distributed::nvmeof::NvmeofTransport;
    use crate::distributed::nvmeof::live_connect::LiveConnectionRegistry;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
    let mut lane = lane(4);
    lane.cache.grants.clear();
    lane.cache
        .set_authority_handle(Arc::new(std::sync::atomic::AtomicU64::new(2)));
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(
                &lane._dir.path().join("registry"),
                crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
            )
            .unwrap(),
            8,
            4,
        )
        .unwrap(),
    );
    lane.client.set_live_pool(pool.clone());
    let config = lane.client.live_config.clone().unwrap();
    let partition = lane.client.expected.partition;
    let database = lane.client.expected.inventory.database;
    let deadline = Instant::now() + Duration::from_secs(1);
    let path0 = lane._dir.path().join("wal-0");
    let path1 = lane._dir.path().join("wal-1");
    let name0 = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 1, 0);
    let target = LiveConnectTarget {
        nqn: name0.nqn,
        uuid: name0.uuid,
        nsid: name0.nsid,
        bytes: 8192,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: config.queue_geometry,
    };
    pool.register_local_target(&target, LiveNamespaceAccess::ReadShared, path0)
        .unwrap();
    // The serving authority is 2; the grant names generation 1, so the
    // controller acquisition tags its WAL subsystem for retirement eviction.
    let scope = GrantScope {
        generation: 1,
        partition,
        subsystem: 0,
        files_per_subsystem: FILES_PER_SUBSYSTEM,
        file_bytes: 8192,
        slots: vec![None; FILES_PER_SUBSYSTEM as usize],
        archive_slots: None,
    };
    let Ok(mut grant) = lane.cache.connect_scope(
        &lane.client,
        2,
        target.clone(),
        scope,
        1,
        LiveNamespaceAccess::ReadShared,
        deadline,
        true,
        true,
    ) else {
        panic!("subsystem grant setup failed");
    };
    let name1 = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 1, 1);
    let mut target1 = target;
    target1.nsid = name1.nsid;
    target1.uuid = name1.uuid;
    pool.cache_local_member_for_test(&target1, LiveNamespaceAccess::ReadShared, &path1)
        .unwrap();
    let lease = grant.lease.clone().expect("the pooled lease");
    let (handle, _) = lease
        .namespace(
            name1.nsid,
            name1.uuid,
            LiveNamespaceAccess::ReadShared,
            deadline,
        )
        .unwrap();
    let slot = lane
        .cache
        .ring
        .as_mut()
        .expect("shared lane ring")
        .attach(handle)
        .unwrap();
    grant.scope.slots[1] = Some(slot);
    lane.cache.grants.push(grant);
    (lane, pool)
}

/// An idle cached grant of sibling file B keeps the shared subsystem lease
/// live, so retiring file A must release B's grant too. Otherwise the pooled
/// controller of one subsystem can never be evicted while B stays cached.
#[test]
fn idle_sibling_grant_of_the_victim_subsystem_does_not_defer_retirement() {
    use crate::distributed::tcp::checkpoint::RetirementResult;
    let (mut lane, pool) = pooled_file_grants();
    let partition = lane.client.expected.partition;
    let deadline = Instant::now() + Duration::from_secs(5);
    assert_eq!(
        pool.evict_files(partition, 1, 8192, &[0], deadline)
            .unwrap(),
        RetirementResult::Busy,
        "both idle grants still pin the shared subsystem lease"
    );
    lane.cache
        .evict_retirement_files(
            &mut lane.client,
            1,
            &super::WalFileOffsets::from_offsets(vec![0]),
        )
        .unwrap();
    let ids: Vec<u64> = lane.cache.grants.iter().map(|grant| grant.id).collect();
    assert!(
        ids.is_empty(),
        "an idle cached grant of sibling file 1 must not defer retiring file 0: {ids:?}"
    );
    assert_eq!(
        pool.evict_files(partition, 1, 8192, &[0], deadline)
            .unwrap(),
        RetirementResult::Completed,
        "retirement completes once the idle subsystem grants are released"
    );
}

/// An in-flight read of the victim file still pins its namespace, so the
/// pooled controller stays busy until that read drains.
#[test]
fn in_flight_victim_read_still_defers_retirement() {
    use crate::distributed::tcp::checkpoint::RetirementResult;
    let (mut lane, pool) = pooled_file_grants();
    let partition = lane.client.expected.partition;
    let deadline = Instant::now() + Duration::from_secs(5);
    let _token = lane.submit(vec![lane.a]);
    assert_eq!(
        lane.cache.grants[0].outstanding(),
        1,
        "the victim read is in flight"
    );
    lane.cache
        .evict_retirement_files(
            &mut lane.client,
            1,
            &super::WalFileOffsets::from_offsets(vec![0]),
        )
        .unwrap();
    let ids: Vec<u64> = lane.cache.grants.iter().map(|grant| grant.id).collect();
    assert_eq!(
        ids,
        vec![1],
        "only the in-flight victim grant keeps the subsystem: {ids:?}"
    );
    assert_eq!(
        pool.evict_files(partition, 1, 8192, &[0], deadline)
            .unwrap(),
        RetirementResult::Busy,
        "an in-flight read of the victim still defers the retirement"
    );
    // The read drains naturally, then retirement completes on the next pass.
    let done = lane.collect(1);
    assert!(
        done[0].result.is_ok(),
        "the in-flight victim read completes before retirement"
    );
    lane.cache
        .evict_retirement_files(
            &mut lane.client,
            1,
            &super::WalFileOffsets::from_offsets(vec![0]),
        )
        .unwrap();
    assert_eq!(
        pool.evict_files(partition, 1, 8192, &[0], deadline)
            .unwrap(),
        RetirementResult::Completed,
        "retirement completes once the victim read is drained"
    );
}

#[test]
fn archive_retirement_detaches_in_flight_slot_when_read_completes() {
    let mut lane = lane(4);
    lane.cache
        .set_owner_pins(Arc::new(OwnerPins::new(1, None).unwrap()));
    let slot = lane.cache.grants[0].scope.slots[0].take().unwrap();
    lane.cache.grants[0].scope = GrantScope {
        generation: ARCHIVE_GENERATION,
        partition: 2,
        subsystem: 0,
        files_per_subsystem: 1024,
        file_bytes: 8192,
        slots: vec![None; 1024],
        archive_slots: Some([((2, 0), 0)].into_iter().collect()),
    };
    lane.cache.grants[0].scope.slots[0] = Some(slot);
    lane.cache.archive_lookup.insert(
        (2, 0),
        ArchiveSlot {
            shard: 0,
            slot_index: 0,
        },
    );
    lane.cache.rebuild_grant_lookup();
    let archive_position = PhysicalValueAddress {
        partition: 2,
        segment_generation: 2,
        offset: 0,
        len: 64,
    };
    let _token = lane.submit(vec![archive_position]);
    assert_eq!(
        lane.cache.grants[0].outstanding(),
        1,
        "the archive read is in flight"
    );
    let released = lane
        .cache
        .evict_retirement_files(
            &mut lane.client,
            2,
            &super::WalFileOffsets::from_offsets(vec![0]),
        )
        .unwrap();
    assert!(
        !released,
        "the in-flight archive grant defers the retirement"
    );
    assert!(
        lane.cache.grants[0].scope.slots[0].is_some(),
        "the slot stays attached while the read is in flight"
    );
    let done = lane.collect(1);
    assert!(done[0].result.is_ok(), "the archive read completes");
    assert!(
        lane.cache.grants[0].scope.slots[0].is_none(),
        "the victim slot is detached when the grant becomes idle"
    );
    let fd = lane
        .cache
        .owner_pins
        .retirement_wake_fd()
        .expect("the lane's owner pin set has a retirement waiter eventfd");
    assert!(
        readable(fd),
        "the retirement eventfd wakes when the grant becomes idle"
    );
}

/// Reap an abandoned inline operation with observed progress, bounded by the
/// module's one patience constant.
fn wait_for_inline_residue(lane: &mut Lane, id: u64) {
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        let mut done = Vec::new();
        lane.cache
            .poll(&mut lane.client, 1, &mut done)
            .expect("the residue poll succeeds");
        if !lane.cache.inline_pending_ids.contains(&id) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the abandoned inline CQE did not arrive within the test bound"
        );
        lane.cache
            .wait(Duration::from_millis(10))
            .expect("the residue wait succeeds");
    }
}

/// A3: a registered inline flight keeps the lane from draining or closing.
#[test]
fn drain_and_close_refuse_while_an_inline_flight_is_registered() {
    let mut lane = lane(4);
    let handle = lane
        .cache
        .begin_inline(&lane.a, Instant::now() + Duration::from_secs(10), None)
        .expect("the cached grant starts an inline flight");
    let mut done = Vec::new();
    let error = lane
        .cache
        .drain(&mut lane.client, 1, &mut done)
        .expect_err("a registered inline flight blocks the drain");
    assert!(
        error.to_string().contains("inline reads in flight"),
        "the drain names the inline flight: {error}"
    );
    let before_close = lane.cache.grants.len();
    lane.cache
        .close(&mut lane.client)
        .expect("a close that races an inline flight defers its grant release");
    assert_eq!(
        lane.cache.grants.len(),
        before_close,
        "the deferred close keeps the grant the inline flight reads"
    );
    let (stored, handed) = lane.cache.finish_inline(&handle);
    assert!(stored.is_none(), "the flight had no terminal result");
    assert!(!handed, "the only flight has no successor");
    lane.cache
        .drain(&mut lane.client, 1, &mut done)
        .expect("the drained lane retires the abandoned ring operation");
}

/// A3: retiring a grant waits until no inline flight references it.
#[test]
fn grant_retirement_waits_for_the_inline_refcount() {
    let mut lane = lane(4);
    let grant_id = lane.cache.grants[0].id;
    let index = |lane: &Lane| {
        lane.cache
            .grants
            .iter()
            .position(|grant| grant.id == grant_id)
            .expect("the inline grant is cached")
    };
    let handle = lane
        .cache
        .begin_inline(&lane.a, Instant::now() + Duration::from_secs(10), None)
        .expect("the cached grant starts an inline flight");
    let at = index(&lane);
    let error = lane
        .cache
        .retire(&mut lane.client, at)
        .expect_err("a grant with a registered inline flight stays pinned");
    assert!(
        error.to_string().contains("I/O in flight"),
        "the refusal names the in-flight read: {error}"
    );
    assert!(
        lane.cache.grants.iter().any(|grant| grant.id == grant_id),
        "the grant with an inline flight keeps its pin"
    );
    let (stored, handed) = lane.cache.finish_inline(&handle);
    assert!(stored.is_none(), "the flight had no terminal result");
    assert!(!handed, "the only flight has no successor");
    // Abandoning the caller removes the flight record but not its DMA: the
    // grant stays pinned until the terminal CQE retires.
    let at = index(&lane);
    let error = lane
        .cache
        .retire(&mut lane.client, at)
        .expect_err("an abandoned inline CQE keeps the grant pinned");
    assert!(
        error.to_string().contains("I/O in flight"),
        "the abandoned CQE still counts as in-flight I/O: {error}"
    );
    assert!(
        lane.cache.grants.iter().any(|grant| grant.id == grant_id),
        "the grant survives while its abandoned CQE is outstanding"
    );
    let id = handle.flight.id();
    wait_for_inline_residue(&mut lane, id);
    // The refcount gate now passes. This fixture's synthetic pin token has no
    // owner-side pin, so the release itself may fail; the gate must not.
    let at = index(&lane);
    match lane.cache.retire(&mut lane.client, at) {
        Ok(()) => {}
        Err(error) => assert!(
            !error.to_string().contains("I/O in flight"),
            "the refcount gate refused after the flight retired: {error}"
        ),
    }
    assert!(
        !lane.cache.grants.iter().any(|grant| grant.id == grant_id),
        "the grant retires once no inline flight references it"
    );
}

/// One abandoned inline batch spanning two grants keeps both grants and the
/// file pin until its terminal CQE; retirement eviction cannot outrun DMA.
#[test]
fn abandoned_inline_batch_keeps_every_grant_and_pin_until_the_cqe() {
    let mut lane = lane(4);
    let key = (1, lane.a.partition, 1, 0);
    lane.cache.owner_pins.install_test_pin(
        key,
        [0x77; 16],
        PinLocation {
            bytes: 8192,
            block_size: 4096,
            address: "127.0.0.1".into(),
            service: 4420,
            transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
            path: None,
        },
        lane.client.read_session(),
    );
    assert!(lane.cache.owner_pins.attach(key));
    let handle = lane
        .cache
        .begin_inline_batch(
            &[lane.a, lane.b],
            Instant::now() + Duration::from_secs(10),
            None,
        )
        .expect("both cached grants start one inline batch");
    let id = handle.flight.id();
    assert_eq!(
        lane.cache
            .grants
            .iter()
            .map(|grant| grant.inline_ops)
            .collect::<Vec<_>>(),
        vec![1, 1],
        "the batch charges both grants"
    );
    let (stored, handed) = lane.cache.finish_inline(&handle);
    assert!(
        stored.is_none(),
        "the abandoned batch has no terminal result"
    );
    assert!(!handed, "the only flight has no successor");
    lane.cache
        .evict_retirement_files(
            &mut lane.client,
            1,
            &super::WalFileOffsets::from_offsets(vec![0, 8192]),
        )
        .expect("the retirement eviction defers");
    assert_eq!(
        lane.cache.grants.len(),
        2,
        "neither grant is retired while the abandoned CQE is outstanding"
    );
    assert!(
        lane.cache.owner_pins.contains(key),
        "the file pin stays while its grant still owns inline DMA"
    );
    wait_for_inline_residue(&mut lane, id);
    assert!(
        lane.cache.grants.iter().all(|grant| grant.inline_ops == 0),
        "harvesting the terminal CQE releases both grant counts"
    );
}

/// A3: a caller that leaves before its CQE keeps the ring operation and its
/// buffer charged; a later progress call discards the result and returns the
/// credit. A deadline never frees or reuses the DMA buffer.
#[test]
fn abandoned_inline_flight_keeps_its_credit_until_the_cqe() {
    let mut lane = lane(4);
    let before = lane.cache.inline_io().expect("lane inline ring").credit();
    let handle = lane
        .cache
        .begin_inline(&lane.a, Instant::now() + Duration::from_secs(10), None)
        .expect("the cached grant starts an inline flight");
    let charged = lane.cache.inline_io().expect("lane inline ring").credit();
    assert!(
        charged.0 < before.0 || charged.1 < before.1,
        "the submitted flight takes ring credit: before {before:?}, after {charged:?}"
    );
    let id = handle.flight.id();
    let (stored, _) = lane.cache.finish_inline(&handle);
    assert!(stored.is_none(), "the caller left before its CQE");
    assert!(
        lane.cache.inline_pending_ids.contains(&id),
        "the abandoned id stays reserved so its late CQE is not a lane flight"
    );
    let still_charged = lane.cache.inline_io().expect("lane inline ring").credit();
    assert_eq!(
        still_charged, charged,
        "the terminal CQE has not retired, so the credit stays charged"
    );
    wait_for_inline_residue(&mut lane, id);
    assert!(
        !lane.cache.inline_pending_ids.contains(&id),
        "the observed CQE releases the abandoned id"
    );
    assert_eq!(
        lane.cache.inline_io().expect("lane inline ring").credit(),
        before,
        "the ring credit returns after the terminal CQE"
    );
}

/// Install a dedicated inline ring on one cached file grant, as a lane with
/// `poll_queues > 0` does. Inline flights then no longer share the lane ring.
fn dedicated_inline_ring(lane: &mut Lane, _file: usize) {
    if lane.cache.inline_ring.is_some() {
        return;
    }
    let mut io =
        LiveIo::new_shared(4096, 4, 16 * (4096 + 4095), false).expect("the inline ring builds");
    for file in 0..2 {
        let path = lane._dir.path().join(format!("wal-{file}"));
        let namespace =
            LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadOnly)
                .expect("the grant file opens as a read namespace");
        io.attach(Arc::new(namespace)).unwrap();
    }
    lane.cache.inline_ring = Some(io);
    lane.cache.inline_ring_recorded = LiveIoStats::default();
}

/// A3: one failed inline completion must not poison the lane through another
/// flight's late CQE. The failed leader force-completes every flight of its
/// grant, but a CQE that has not been harvested keeps its id reserved, so the
/// lane discards it instead of reporting an unknown completion.
#[test]
fn a_force_failed_inline_flight_keeps_its_id_until_the_cqe() {
    let mut lane = lane(4);
    let position = lane.a;
    let deadline = Instant::now() + Duration::from_secs(10);
    let first_id = lane.cache.next_inline_id();
    // Hold the second flight's terminal completion: the ring retired it, but
    // the cache has not harvested it, like a CQE still in the queue.
    lane.cache
        .ring
        .as_mut()
        .unwrap()
        .hold_completions(&[first_id + 1]);
    let first = lane
        .cache
        .begin_inline(&position, deadline, None)
        .expect("the cached grant starts the first inline flight");
    let second = lane
        .cache
        .begin_inline(&position, deadline, None)
        .expect("the cached grant starts the second inline flight");
    assert_eq!(
        (first.flight.id(), second.flight.id()),
        (first_id, first_id + 1),
        "the flights take consecutive inline ids"
    );
    lane.cache
        .ring
        .as_mut()
        .unwrap()
        .override_read_eio_exhausted(first_id);
    // The first caller is the leader. Drive its ring until the failing CQE is
    // harvested, which force-completes the second flight.
    let bound = Instant::now() + PROGRESS_CAP;
    loop {
        let _ = lane.cache.inline_progress(&first, None);
        if first.flight.is_done() {
            break;
        }
        assert!(
            Instant::now() < bound,
            "the injected failing completion did not arrive"
        );
        let _ = lane.cache.wait(Duration::from_millis(10));
    }
    assert!(
        second.flight.is_done(),
        "one failed completion force-completes every flight of the grant"
    );
    // Harvest the second operation into the held slot, so the release below
    // delivers a completion the cache has not seen, exactly like a late CQE.
    let bound = Instant::now() + PROGRESS_CAP;
    while lane
        .cache
        .inline_io()
        .is_some_and(|io| io.outstanding() != 0)
    {
        let _ = lane.cache.inline_progress(&second, None);
        assert!(
            Instant::now() < bound,
            "the second completion did not retire into its held slot"
        );
        let _ = lane.cache.wait(Duration::from_millis(10));
    }
    let (first_result, _) = lane.cache.finish_inline(&first);
    let (second_result, _) = lane.cache.finish_inline(&second);
    assert!(
        first_result
            .expect("the first flight carries a result")
            .is_err(),
        "the injected EIO fails the first flight"
    );
    assert!(
        second_result
            .expect("the second flight carries a result")
            .is_err(),
        "the second flight fails with the grant"
    );
    assert!(
        lane.cache.inline_pending_ids.contains(&(first_id + 1)),
        "the unharvested CQE keeps its id reserved"
    );
    // Harvest the held CQE with a lane request outstanding, so `poll` runs
    // its main loop exactly as the worker does.
    lane.cache.ring.as_mut().unwrap().release_held();
    lane.submit(vec![lane.b]);
    let done = lane.collect(1);
    assert!(
        !lane.cache.inline_pending_ids.contains(&(first_id + 1)),
        "the harvested late CQE releases its id"
    );
    assert!(
        done[0].result.is_ok(),
        "the lane request is served, not poisoned by the late inline CQE"
    );
}

/// A3: an abandoned inline flight on one dedicated ring is reaped while a live
/// flight exists on another ring. Only the grant with a live flight defers to
/// its leader; without this, the abandoned ring keeps its slot, DMA buffer and
/// owner pin until every inline flight of the lane ends.
///
/// The lane worker does not poll while an inline flight holds the lane, so the
/// live flight's leader turn is the only reaper. This test drives that turn.
#[test]
fn abandoned_inline_residue_is_reaped_beside_a_live_flight() {
    let mut lane = lane(4);
    dedicated_inline_ring(&mut lane, 0);
    dedicated_inline_ring(&mut lane, 1);
    let deadline = Instant::now() + Duration::from_secs(10);
    let abandoned = lane
        .cache
        .begin_inline(&lane.a, deadline, None)
        .expect("the first grant starts an inline flight");
    let abandoned_id = abandoned.flight.id();
    let (stored, _) = lane.cache.finish_inline(&abandoned);
    assert!(stored.is_none(), "the abandoned caller left before its CQE");
    assert!(
        lane.cache.inline_pending_ids.contains(&abandoned_id),
        "the abandoned id stays reserved until its CQE"
    );
    let live = lane
        .cache
        .begin_inline(&lane.b, deadline, None)
        .expect("the second grant starts a live inline flight");
    let live_id = live.flight.id();
    // Keep the live flight pending, so its leader turn cannot finish it and
    // the lane stays in the inline-active epoch.
    lane.cache.hold_inline_completions(&[live_id]);
    assert!(
        !lane.cache.inline_grants.is_empty(),
        "the live flight is registered while the residue is reaped"
    );
    let bound = Instant::now() + PROGRESS_CAP;
    loop {
        let _ = lane.cache.inline_progress(&live, None);
        if !lane.cache.inline_pending_ids.contains(&abandoned_id) {
            break;
        }
        assert!(
            Instant::now() < bound,
            "the abandoned ring was not reaped on the leader turn"
        );
        let _ = lane.cache.wait(Duration::from_millis(10));
    }
    assert!(
        !lane.cache.inline_pending_ids.contains(&abandoned_id),
        "the abandoned ring is reaped"
    );
    assert!(
        lane.cache
            .inline_io()
            .expect("the shared inline ring")
            .outstanding()
            <= 1,
        "only the live flight may own an operation on the shared inline ring"
    );
    assert!(
        lane.cache.inline_pending_ids.contains(&live_id),
        "the live flight's completion is left to its leader"
    );
    assert!(
        !live.flight.is_done(),
        "the reap did not complete the live flight"
    );
    match lane.cache.retire(&mut lane.client, 0) {
        Ok(()) => {}
        Err(error) => assert!(
            !error.to_string().contains("I/O in flight"),
            "the reaped grant retires beside the live flight: {error}"
        ),
    }
    assert!(
        lane.cache.grants.iter().all(|grant| grant.id != 1),
        "the abandoned grant is released"
    );
    // Harvest the live flight so the cache owns no DMA at drop.
    lane.cache.release_inline_held();
    let bound = Instant::now() + PROGRESS_CAP;
    loop {
        let _ = lane.cache.inline_progress(&live, None);
        if live.flight.is_done() {
            break;
        }
        assert!(
            Instant::now() < bound,
            "the live inline completion did not arrive"
        );
        let _ = lane.cache.wait(Duration::from_millis(10));
    }
    let (live_result, _) = lane.cache.finish_inline(&live);
    assert_eq!(
        live_result
            .expect("the live flight carries a result")
            .expect("the live flight succeeds")
            .len(),
        1,
        "the live flight returns its member"
    );
    assert_eq!(
        lane.cache
            .inline_io()
            .expect("the shared inline ring")
            .outstanding(),
        0,
        "the shared inline ring owns no operation after both flights finish"
    );
}

/// A3: an inline submission records the grant hit and the lane occupancy, as
/// the exclusive route did, so the multi-flight route stays observable.
#[test]
fn inline_submission_records_the_grant_hit_and_lane_occupancy() {
    let mut lane = lane(4);
    let counters = lane
        .metrics
        .register()
        .expect("the lane registers counters");
    lane.cache
        .set_lane_context(
            Some(Arc::clone(&counters)),
            Some(Duration::from_secs(10)),
            None,
            0,
        )
        .expect("lane context registers");
    let handle = lane
        .cache
        .begin_inline(&lane.a, Instant::now() + Duration::from_secs(10), None)
        .expect("the cached grant starts an inline flight");
    let counts = lane.metrics.snapshot().counts;
    assert_eq!(counts.grant_hits, 1, "the inline submission is a grant hit");
    assert_eq!(
        counts.lane_inflight_samples, 1,
        "the inline submission samples the lane occupancy"
    );
    assert_eq!(
        counts.lane_inflight_request_max, 1,
        "one inline flight is in flight on the lane"
    );
    assert_eq!(
        counts.lane_inflight_op_max, 1,
        "the inline flight owns one ring operation"
    );
    // Harvest and retire the flight so the cache owns no DMA at drop.
    let bound = Instant::now() + PROGRESS_CAP;
    loop {
        let _ = lane.cache.inline_progress(&handle, None);
        if handle.flight.is_done() {
            break;
        }
        assert!(
            Instant::now() < bound,
            "the inline completion did not arrive"
        );
        let _ = lane.cache.wait(Duration::from_millis(10));
    }
    let (result, _) = lane.cache.finish_inline(&handle);
    assert!(
        result.expect("the flight carries a result").is_ok(),
        "the inline read succeeds"
    );
}

/// Whether `poll(2)` reports `fd` readable now.
fn readable(fd: RawFd) -> bool {
    let mut entry = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one initialized pollfd for a descriptor that stays open for the
    // call; a zero timeout does not block.
    let ready = unsafe { libc::poll(&mut entry, 1, 0) };
    ready > 0 && entry.revents != 0
}

/// Harvest and retire one inline flight so the cache owns no DMA at drop.
fn retire_inline(lane: &mut Lane, handle: &InlineHandle) -> Vec<Bytes> {
    let bound = Instant::now() + PROGRESS_CAP;
    loop {
        let _ = lane.cache.inline_progress(handle, None);
        if handle.flight.is_done() {
            break;
        }
        assert!(
            Instant::now() < bound,
            "the inline completion did not arrive"
        );
        let _ = lane.cache.wait(Duration::from_millis(10));
    }
    let (result, _) = lane.cache.finish_inline(handle);
    result
        .expect("the flight carries a result")
        .expect("the inline read succeeds")
}

/// C4: a wake with no registered sleeper must not write the eventfd, and a
/// registered sleeper must be woken through it.
#[test]
fn a_wake_writes_the_eventfd_only_for_a_registered_sleeper() {
    let mut lane = lane(4);
    let _ = lane.cache.waker().expect("the lane creates its waker");
    let fd = lane
        .cache
        .inline_waker_fd()
        .expect("the lane has an eventfd");
    let handle = lane
        .cache
        .begin_inline(&lane.a, Instant::now() + Duration::from_secs(10), None)
        .expect("the cached grant starts an inline flight");
    handle.flight.wake();
    assert!(
        !readable(fd),
        "a wake with no poll sleeper writes no eventfd"
    );
    handle.flight.begin_poll_wait();
    handle.flight.wake();
    assert!(
        readable(fd),
        "a registered sleeper is woken through the eventfd"
    );
    handle.flight.end_poll_wait();
    super::drain_eventfd(fd).expect("the test drains the wake it caused");
    assert_eq!(
        retire_inline(&mut lane, &handle),
        vec![member_frame(&lane.first, &lane.a)],
        "the flight still completes with its member"
    );
}

/// C4: the waker can read the sleeper count before the registration becomes
/// visible. The sleeper's final epoch check must then see the wake, so no
/// wake is lost. The order is forced here, not slept for.
#[test]
fn a_wake_before_the_sleeper_registers_is_seen_by_its_final_check() {
    let mut lane = lane(4);
    let _ = lane.cache.waker().expect("the lane creates its waker");
    let handle = lane
        .cache
        .begin_inline(&lane.a, Instant::now() + Duration::from_secs(10), None)
        .expect("the cached grant starts an inline flight");
    let observed = handle.flight.wake_epoch();
    // The wake runs before the registration: it reads a zero count and writes
    // no eventfd.
    handle.flight.wake();
    handle.flight.begin_poll_wait();
    assert_ne!(
        handle.flight.wake_epoch(),
        observed,
        "the final check observes a wake the sleeper count missed"
    );
    handle.flight.end_poll_wait();
    assert_eq!(
        retire_inline(&mut lane, &handle),
        vec![member_frame(&lane.first, &lane.a)],
        "the flight still completes with its member"
    );
}

/// A CQE the kernel posts ends the lane wait with `Ready`; the wait never
/// reports a timeout while the request it waits for is outstanding.
#[test]
fn wait_ready_returns_ready_for_a_posted_completion() {
    let mut lane = lane(4);
    lane.submit(vec![lane.a]);
    let waited = super::wait_ready(
        std::iter::once(lane.cache.ring.as_mut().unwrap()),
        None,
        None,
        None,
        Duration::from_millis(50),
    )
    .expect("the wait returns without an error");
    assert_eq!(
        waited,
        LiveReadWait::Ready,
        "the posted CQE must end the wait"
    );
    // Harvest before the grant drops: `LiveIo::drop` aborts on an unretired
    // operation, and the wait must never leave one behind.
    let done = lane.collect(1);
    assert_eq!(
        done.len(),
        1,
        "the waited-on completion is harvested by the normal poll"
    );
}

/// A wake that fired before the wait is drained instead of slept through; the
/// waker check also runs before the enter, so a queued request is admitted
/// without waiting for a completion.
#[test]
fn wait_ready_returns_woken_for_a_pending_lane_wake() {
    let mut lane = lane(4);
    let waker = lane.cache.waker().expect("the lane creates its waker");
    let waker_fd = waker.0.as_raw_fd();
    waker.wake().expect("the test fires the waker");
    let waited = super::wait_ready(
        std::iter::once(lane.cache.ring.as_mut().unwrap()),
        Some(&waker),
        None,
        None,
        Duration::from_millis(20),
    )
    .expect("the waker wait returns without an error");
    assert_eq!(
        waited,
        LiveReadWait::Woken,
        "a pending wake must end the wait"
    );
    assert!(
        !readable(waker_fd),
        "the wait must drain the wake it observed"
    );
}

/// Without a completion or a wake the wait sleeps for its timeout and reports
/// it, so the lane does not spin.
#[test]
fn wait_ready_times_out_when_nothing_completes() {
    let mut lane = lane(4);
    let timeout = Duration::from_micros(50);
    let started = Instant::now();
    let waited = super::wait_ready(
        std::iter::once(lane.cache.ring.as_mut().unwrap()),
        None,
        None,
        None,
        timeout,
    )
    .expect("the wait times out without an error");
    let elapsed = started.elapsed();
    assert_eq!(
        waited,
        LiveReadWait::TimedOut,
        "an idle ring must report its timeout"
    );
    assert!(
        elapsed >= timeout,
        "the wait must sleep for its timeout: {elapsed:?} < {timeout:?}"
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "the wait must stop at its timeout: {elapsed:?}"
    );
}

#[test]
fn polled_lane_geometry_requires_the_configured_poll_queues() {
    use crate::distributed::nvmeof::live_metrics::LiveControllerEvidence;
    let geometry = crate::distributed::nvmeof::LiveQueueGeometry {
        io_queues: 1,
        queue_size: 32,
        poll_queues: 4,
    };
    let controller = |queue_count, sqsize| LiveControllerEvidence {
        queue_count,
        sqsize,
        keep_alive_tmo: 30,
        sysfs_device: 1,
        sysfs_inode: 1,
    };
    assert!(super::polled_geometry_matches(
        &geometry,
        &controller(6, 31)
    ));
    assert!(!super::polled_geometry_matches(
        &geometry,
        &controller(2, 31)
    ));
    assert!(!super::polled_geometry_matches(
        &geometry,
        &controller(6, 127)
    ));
}

/// A polled lane ring has no POLLIN wakeup: the spin branch must return on a
/// pending waker and cap an idle wait far below the caller's 100 ms timeout.
#[test]
fn wait_ready_polled_lane_ring_wakes_and_caps_idle_spin() {
    let mut lane = lane(4);
    if polled_lane_ring(&mut lane, 0).is_none() {
        return;
    }
    let waker = lane.cache.waker().expect("the lane creates its waker");
    let waker_fd = waker.0.as_raw_fd();
    waker.wake().expect("the test fires the waker");
    let waited = super::wait_ready(
        std::iter::once(lane.cache.ring.as_mut().unwrap()),
        Some(&waker),
        None,
        None,
        Duration::from_millis(100),
    )
    .expect("the polled wait returns without an error");
    assert_eq!(waited, LiveReadWait::Woken, "a pending wake ends the spin");
    assert!(!readable(waker_fd), "the spin drains the wake it observed");

    let started = Instant::now();
    let waited = super::wait_ready(
        std::iter::once(lane.cache.ring.as_mut().unwrap()),
        None,
        None,
        None,
        Duration::from_millis(100),
    )
    .expect("the idle polled wait returns without an error");
    assert_eq!(
        waited,
        LiveReadWait::TimedOut,
        "an idle polled ring times out"
    );
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "the polled spin is capped well below the caller timeout: {:?}",
        started.elapsed()
    );

    // `LiveIo::wait` leaves the CQE in the ring; the lane wait must see it
    // without sleeping, then the normal progress pass retires it.
    lane.cache
        .ring
        .as_mut()
        .unwrap()
        .submit_reads(1, &[(0, 64)], Instant::now() + Duration::from_secs(10))
        .expect("the ready probe is accepted");
    assert!(
        lane.cache
            .ring
            .as_mut()
            .unwrap()
            .wait(Duration::from_secs(5))
            .expect("the ready probe waits"),
        "the polled ring posted a completion"
    );
    let waited = super::wait_ready(
        std::iter::once(lane.cache.ring.as_mut().unwrap()),
        None,
        None,
        None,
        Duration::from_millis(100),
    )
    .expect("the ready wait returns without an error");
    assert_eq!(waited, LiveReadWait::Ready, "a posted CQE ends the spin");
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        let completions = lane
            .cache
            .ring
            .as_mut()
            .unwrap()
            .progress()
            .expect("the ready completion is harvested");
        if !completions.is_empty()
            || lane
                .cache
                .ring
                .as_ref()
                .is_some_and(|ring| ring.outstanding() == 0)
        {
            break;
        }
        assert!(Instant::now() < deadline, "the ready probe did not retire");
        let _ = lane
            .cache
            .ring
            .as_mut()
            .unwrap()
            .wait(Duration::from_millis(1))
            .expect("the ready probe waits");
    }
}

/// C4: `inline_wait_ready` drains the lane eventfd only when `poll(2)` reports
/// it readable, so a wait the ring ends costs no eventfd read.
#[test]
fn inline_wait_ready_drains_only_a_reported_waker() {
    let waker = LiveReadWaker::new().expect("the test creates an eventfd");
    let ring = crate::distributed::sys::eventfd().expect("the test creates a ring eventfd");
    let ring_fd = ring.as_raw_fd();
    let waker_fd = waker.0.as_raw_fd();
    // The ring fires and the waker is silent: the wait returns and no eventfd
    // read happens.
    waker.wake().expect("the test fires the waker");
    super::drain_eventfd(waker_fd).expect("the test drains its own wake");
    super::drain_eventfd(ring_fd).expect("the ring eventfd starts empty");
    let one = 1u64;
    // SAFETY: the descriptor is a live eventfd owned by `ring`; the buffer is
    // eight readable bytes.
    let written = unsafe { libc::write(ring_fd, (&raw const one).cast(), 8) };
    assert_eq!(written, 8, "the test writes one ring wake");
    super::inline_wait_ready(ring_fd, Some(waker_fd), Duration::from_millis(10))
        .expect("the ring wake returns without an error");
    assert!(
        !readable(waker_fd),
        "a waker poll did not report stays drained"
    );
    // The waker fires: the wait returns and drains exactly that wake.
    waker.wake().expect("the test fires the waker");
    super::inline_wait_ready(ring_fd, Some(waker_fd), Duration::from_secs(5))
        .expect("the waker wake returns without an error");
    assert!(
        !readable(waker_fd),
        "a reported waker is drained by the wait"
    );
    super::drain_eventfd(ring_fd).expect("the test drains the ring wake");
}

/// Replace a lane grant's interrupt ring with a polled one, as a lane with
/// `poll_queues > 0` runs. `None` means this filesystem or kernel refuses
/// polled I/O, so the caller reports a skip rather than falling back.
fn polled_lane_ring(lane: &mut Lane, _file: usize) -> Option<()> {
    let path0 = lane._dir.path().join("wal-0");
    let namespace =
        LiveNamespace::open_local_file(&path0, 8192, 4096, LiveNamespaceAccess::ReadOnly)
            .expect("the grant file opens as a read namespace");
    let mut io = match LiveIo::new(namespace, 4, 16 * (4096 + 4095), true) {
        Ok(io) => io,
        Err(LiveIoError::Io(error)) if iopoll_refused(error.raw_os_error()) => {
            eprintln!("local filesystem or kernel rejects polled I/O: {error}");
            return None;
        }
        Err(error) => panic!("polled lane ring setup failed: {error}"),
    };
    io.submit_reads(1, &[(0, 64)], Instant::now() + Duration::from_secs(10))
        .expect("the probe read is accepted");
    let deadline = Instant::now() + PROGRESS_CAP;
    let mut done = false;
    loop {
        let mut completions = io.progress().expect("the probe completion is harvested");
        while let Some(completion) = completions.pop() {
            match completion.result {
                Ok(LiveIoResult::Reads(_)) => done = true,
                Err(LiveIoError::Io(error)) if iopoll_refused(error.raw_os_error()) => {
                    eprintln!("local filesystem or kernel rejects polled I/O: {error}");
                    return None;
                }
                result => panic!("unexpected polled lane probe result: {result:?}"),
            }
        }
        if done {
            break;
        }
        if Instant::now() >= deadline {
            panic!("polled lane probe did not complete");
        }
        let _ = io
            .wait(Duration::from_millis(1))
            .expect("the probe wait runs");
    }
    assert_eq!(io.outstanding(), 0, "the probe ring is clean");
    for file in 0..2 {
        let path = lane._dir.path().join(format!("wal-{file}"));
        let namespace =
            LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadOnly)
                .expect("the grant file opens as a read namespace");
        io.attach(Arc::new(namespace)).unwrap();
    }
    lane.cache.ring = Some(io);
    lane.cache.ring_polled = Some(true);
    Some(())
}

/// Whether this filesystem or kernel refuses polled I/O.
fn iopoll_refused(errno: Option<i32>) -> bool {
    matches!(errno, Some(libc::EINVAL | libc::EOPNOTSUPP | libc::ENOSYS))
}

/// Install a dedicated inline ring on one cached file grant, as a lane with
/// `poll_queues > 0` does. `None` means this filesystem or kernel refuses
/// polled I/O: the caller reports the skip instead of falling back silently.
fn polled_inline_ring(lane: &mut Lane, _file: usize) -> Option<()> {
    let path0 = lane._dir.path().join("wal-0");
    let namespace =
        LiveNamespace::open_local_file(&path0, 8192, 4096, LiveNamespaceAccess::ReadOnly)
            .expect("the grant file opens as a read namespace");
    let mut io = match LiveIo::new(namespace, 4, 16 * (4096 + 4095), true) {
        Ok(io) => io,
        Err(LiveIoError::Io(error)) if iopoll_refused(error.raw_os_error()) => {
            eprintln!("local filesystem or kernel rejects polled I/O: {error}");
            return None;
        }
        Err(error) => panic!("polled inline ring setup failed: {error}"),
    };
    // Probe one polled read before the ring serves flights: a filesystem can
    // accept the ring and refuse the operation.
    io.submit_reads(1, &[(0, 64)], Instant::now() + Duration::from_secs(10))
        .expect("the probe read is accepted");
    let mut completions = match io.progress() {
        Ok(completions) => completions,
        Err(LiveIoError::Io(error)) if iopoll_refused(error.raw_os_error()) => {
            eprintln!("local filesystem or kernel rejects polled I/O: {error}");
            return None;
        }
        Err(error) => panic!("polled inline probe failed: {error}"),
    };
    let mut done = false;
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        if let Some(completion) = completions.pop() {
            match completion.result {
                Ok(LiveIoResult::Reads(_)) => done = true,
                Err(LiveIoError::Io(error)) if iopoll_refused(error.raw_os_error()) => {
                    eprintln!("local filesystem or kernel rejects polled I/O: {error}");
                    return None;
                }
                result => panic!("unexpected polled inline probe result: {result:?}"),
            }
            break;
        }
        // The wait follows observed progress up to the module's patience
        // bound. One empty 1 ms slice is not a failure: a loaded host can post
        // a polled completion after several slices, and the next pass enters
        // and harvests again.
        if Instant::now() >= deadline {
            break;
        }
        let _ = io
            .wait(Duration::from_millis(1))
            .expect("the probe wait runs");
        completions = io.progress().expect("the probe completion is harvested");
    }
    assert!(done, "the polled probe read completed");
    assert_eq!(io.outstanding(), 0, "the probe ring is clean");
    for file in 0..2 {
        let path = lane._dir.path().join(format!("wal-{file}"));
        let namespace =
            LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadOnly)
                .expect("the grant file opens as a read namespace");
        io.attach(Arc::new(namespace)).unwrap();
    }
    lane.cache.inline_ring = Some(io);
    lane.cache.inline_ring_recorded = LiveIoStats::default();
    Some(())
}

/// M2: the inline I/O stage reaches a scrape under its own names, beside the
/// lane route's `read_io` and never merged with it.
#[test]
fn the_inline_io_stage_is_exported_beside_read_io() {
    use crate::distributed::nvmeof::live_metrics::{LiveNvmeMetrics, LiveTimingStage};
    let metrics = LiveNvmeMetrics::new();
    let counters = metrics.register().expect("the test registers a producer");
    counters.record_timing(LiveTimingStage::ReadIo, 7_000, 1);
    counters.record_timing(LiveTimingStage::ReadIoInline, 11_000, 3);
    let registry = prometheus::Registry::new();
    crate::distributed::nvmeof::live_prometheus::register(&registry, Arc::clone(&metrics))
        .expect("the test registers the collector");
    let families = registry.gather();
    let value = |name: &str| {
        families
            .iter()
            .find(|family| family.name() == name)
            .map(|family| family.metric[0].counter.as_ref().unwrap().value())
    };
    let lane = value("tidehunter_nvmeof_live_read_io_seconds_total")
        .expect("the lane route keeps its own stage");
    let inline = value("tidehunter_nvmeof_live_read_io_inline_seconds_total")
        .expect("the inline stage is exported");
    assert!(
        (lane - 7e-6).abs() < 1e-12,
        "the lane stage keeps its own sum: {lane}"
    );
    assert!(
        (inline - 11e-6).abs() < 1e-12,
        "the inline stage carries its own sum: {inline}"
    );
    assert_eq!(
        value("tidehunter_nvmeof_live_read_io_inline_samples_total"),
        Some(3.0),
        "the inline stage counts its own samples"
    );
}

/// Start four inline flights on the grant's dedicated ring and reap them the
/// way `wait_inline_flight` does: one leader, one non-blocking reap pass per
/// loop, every flight finished before the caller's deadline.
fn start_and_reap_four_inline_flights(lane: &mut Lane) -> (bool, Vec<Vec<Bytes>>) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut handles = Vec::new();
    for _ in 0..4 {
        match lane.cache.begin_inline(&lane.a, deadline, None) {
            Ok(handle) => handles.push(handle),
            Err(InlineBeginError::Credit) => break,
            Err(InlineBeginError::Busy | InlineBeginError::Grant | InlineBeginError::Io(_)) => {
                panic!("the dedicated inline ring refused a flight")
            }
        }
    }
    assert_eq!(
        handles.len(),
        4,
        "four concurrent inline flights fit the ring credit"
    );
    let polled = lane.cache.inline_grant_polled(&handles[0]);
    let bound = Instant::now() + PROGRESS_CAP;
    let leader = &handles[0];
    while handles.iter().any(|handle| !handle.flight.is_done()) {
        assert!(
            Instant::now() < bound,
            "the dedicated ring did not complete every flight"
        );
        match lane.cache.inline_progress(leader, None) {
            Ok(()) | Err(InlineProgressError::Flights(_)) => {}
            Err(InlineProgressError::Ring(_)) => {
                panic!("the dedicated ring reaps without a ring error")
            }
        }
        if handles.iter().all(|handle| handle.flight.is_done()) {
            break;
        }
        // A polled ring's reap pass already entered the kernel; a stuck
        // operation must never hold the leader past its deadline, so each
        // pass returns and the loop re-checks the bound.
        std::hint::spin_loop();
    }
    let mut frames = Vec::with_capacity(handles.len());
    for handle in &handles {
        let (result, _) = lane.cache.finish_inline(handle);
        frames.push(
            result
                .expect("the flight carries a result")
                .expect("the inline read succeeds"),
        );
    }
    (polled, frames)
}

/// A3 + L1: the leader's reap loop completes every flight of several
/// concurrent inline callers on a dedicated ring, so no flight waits for its
/// deadline.
#[test]
fn a_dedicated_inline_ring_reaps_every_concurrent_flight() {
    let mut lane = lane(4);
    dedicated_inline_ring(&mut lane, 0);
    let (polled, frames) = start_and_reap_four_inline_flights(&mut lane);
    assert!(!polled, "this grant owns an interrupt inline ring");
    let expected = member_frame(&lane.first, &lane.a);
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(
            *frame,
            vec![expected.clone()],
            "flight {index} returns its member"
        );
    }
}

/// L1: the same reap on the polled ring a lane with `poll_queues > 0` uses.
/// Each pass enters with `GETEVENTS, min_complete=0`, so a stuck operation
/// cannot hold the leader past its deadline. Polled I/O needs a pollable block
/// device; a filesystem that refuses it reports the skip instead of falling
/// back.
#[test]
fn a_polled_inline_ring_reaps_every_concurrent_flight() {
    let mut lane = lane(4);
    let Some(()) = polled_inline_ring(&mut lane, 0) else {
        return;
    };
    let (polled, frames) = start_and_reap_four_inline_flights(&mut lane);
    assert!(polled, "the grant owns a polled inline ring");
    let expected = member_frame(&lane.first, &lane.a);
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(
            *frame,
            vec![expected.clone()],
            "flight {index} returns its member"
        );
    }
}

/// The 4 us spin budget and its clock chunk, copied from the leased write
/// wait (`live_client.rs`) so these measurements of a candidate read-path spin
/// stay independent of production code that does not use one.
const BENCH_SPIN_BUDGET: Duration = Duration::from_micros(4);
const BENCH_SPIN_CHUNK: u32 = 64;

/// Spin until `ready` or `budget`, as the candidate read-path wait would.
fn bench_spin_until(budget: Duration, mut ready: impl FnMut() -> bool) -> bool {
    let started = Instant::now();
    let mut spins = 0u32;
    loop {
        if ready() {
            return true;
        }
        if spins == BENCH_SPIN_CHUNK {
            if started.elapsed() >= budget {
                return false;
            }
            spins = 0;
        }
        spins += 1;
        std::hint::spin_loop();
    }
}

/// In-process measurement of item 5: the `poll(2)` the lane wait uses and the
/// timed `io_uring_enter(GETEVENTS)` it could use, on one real ring, plus what
/// a spin miss costs. The enter measured 7-8x the poll call, which is why the
/// lane wait keeps `poll`. Ignored: it prints numbers instead of asserting a
/// threshold, so it never runs in the suite.
///
/// Run with `cargo test -p tidehunter --features experimental-distributed,test-utils
/// --lib -- --exact distributed::tcp::live_read::tests::bench_lane_wait_enter_versus_poll
/// --ignored --nocapture`.
///
/// Limits: a local-file ring, one thread, no coordinator, no fabric, dev
/// profile. It measures the per-wait syscall cost, not the end-to-end read
/// latency of a c1/c16 cell.
#[test]
#[ignore]
fn bench_lane_wait_enter_versus_poll() {
    let mut lane = lane(4);
    const N: u64 = 20_000;
    let fd = lane.cache.ring.as_ref().unwrap().ring_fd();
    let started = Instant::now();
    for _ in 0..N {
        let mut descriptor = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one initialized pollfd for a descriptor the grant owns, with
        // a zero timeout so poll does not wait.
        let _ = unsafe { libc::poll(&mut descriptor, 1, 0) };
    }
    let poll_ns = started.elapsed().as_nanos() as f64 / N as f64;
    let started = Instant::now();
    for _ in 0..N {
        lane.cache
            .ring
            .as_mut()
            .unwrap()
            .wait(Duration::ZERO)
            .expect("a zero-timeout enter on an idle ring");
    }
    let enter_ns = started.elapsed().as_nanos() as f64 / N as f64;
    const SPINS: u64 = 2_000;
    let started = Instant::now();
    for _ in 0..SPINS {
        assert!(
            !bench_spin_until(BENCH_SPIN_BUDGET, || false),
            "an unready spin must report no completion"
        );
    }
    let spin_miss_ns = started.elapsed().as_nanos() as f64 / SPINS as f64;
    println!(
        "lane wait bench: poll(0) {poll_ns:.0} ns, enter(0) {enter_ns:.0} ns, \
         spin miss {spin_miss_ns:.0} ns (budget {} ns)",
        BENCH_SPIN_BUDGET.as_nanos()
    );
}

/// In-process value of the pre-park spin on a real lane.
///
/// A spin only pays where the old wait would have parked: the CQE must become
/// ready *inside* the budget, not already be posted when the check starts (the
/// existing `wait_ready` readiness check covers that). This bench separates
/// the two and reports the spin time of the genuine hits. Ignored: it prints
/// numbers, and a dev profile makes the spin time pessimistic.
///
/// Run with `cargo test -p tidehunter --features experimental-distributed,test-utils
/// --lib -- --exact distributed::tcp::live_read::tests::bench_wait_spin_hit_rate
/// --ignored --nocapture`.
#[test]
#[ignore]
fn bench_wait_spin_hit_rate() {
    let mut lane = lane(4);
    // What the worker's pre-park spin would test: a lane ring that still owes
    // an operation and already holds its CQE.
    let ready = |cache: &mut LiveReadCache| {
        cache
            .ring
            .as_mut()
            .is_some_and(|ring| ring_outstanding(ring) > 0 && ring.completion_ready())
    };
    for depth in [1usize, 4] {
        const ROUNDS: usize = 200;
        let mut attempts = 0u64;
        let mut ready_at_entry = 0u64;
        let mut during = Vec::new();
        for _ in 0..ROUNDS {
            for _ in 0..depth {
                lane.submit(vec![lane.a]);
            }
            let mut done = Vec::new();
            lane.cache
                .poll(&mut lane.client, 1, &mut done)
                .expect("poll");
            if done.is_empty() {
                attempts += 1;
                let spun = Instant::now();
                if ready(&mut lane.cache) {
                    ready_at_entry += 1;
                } else if bench_spin_until(BENCH_SPIN_BUDGET, || ready(&mut lane.cache)) {
                    during.push(spun.elapsed().as_nanos());
                }
            }
            while done.len() < depth {
                lane.cache
                    .wait(Duration::from_secs(1))
                    .expect("the lane wait");
                lane.cache
                    .poll(&mut lane.client, 1, &mut done)
                    .expect("poll");
            }
        }
        during.sort_unstable();
        let p50 = during.get(during.len() / 2).copied().unwrap_or(0);
        let max = during.last().copied().unwrap_or(0);
        println!(
            "lane spin depth {depth}: waits {attempts}, ready before the spin {ready_at_entry}, \
             completed during the spin {} (spin p50 {p50} ns, max {max} ns, budget {} ns)",
            during.len(),
            BENCH_SPIN_BUDGET.as_nanos()
        );
    }
}

#[test]
fn block_io_poll_capability_is_read_per_grant() {
    let dir = tempdir::TempDir::new("block-io-poll").unwrap();
    let ns = dir.path().join("nvme9n1");
    std::fs::create_dir_all(ns.join("queue")).unwrap();
    std::fs::write(ns.join("queue/io_poll"), "0\n").unwrap();
    assert_eq!(
        super::block_io_poll_at(dir.path(), &ns),
        Some(false),
        "a device with io_poll=0 must not get an IOPOLL ring"
    );
    std::fs::write(ns.join("queue/io_poll"), "1\n").unwrap();
    assert_eq!(super::block_io_poll_at(dir.path(), &ns), Some(true));
    std::fs::remove_file(ns.join("queue/io_poll")).unwrap();
    assert_eq!(super::block_io_poll_at(dir.path(), &ns), None);
}

#[test]
fn a_grant_without_a_poll_capable_device_uses_the_interrupt_ring() {
    assert!(super::grant_ring_polled(true, Some(true)));
    assert!(!super::grant_ring_polled(true, Some(false)));
    assert!(!super::grant_ring_polled(true, None));
    assert!(!super::grant_ring_polled(false, None));
    let counters = crate::distributed::nvmeof::live_metrics::LiveNvmeCounters::default();
    counters.record_lane_poll_unsupported_grant();
    assert_eq!(counters.counts().lane_poll_unsupported_grants, 1);
}

#[test]
fn archive_grant_is_keyed_by_shard_and_serves_every_generation() {
    let mut cache = LiveReadCache::with_max_requests(4);
    cache.wal_file_bytes = 8192;
    cache.archive_lookup.insert(
        (2, 0),
        ArchiveSlot {
            shard: 0,
            slot_index: 0,
        },
    );
    cache.archive_lookup.insert(
        (3, 0),
        ArchiveSlot {
            shard: 0,
            slot_index: 1,
        },
    );
    let scope = GrantScope {
        generation: ARCHIVE_GENERATION,
        partition: 1,
        subsystem: 0,
        files_per_subsystem: 1024,
        file_bytes: 8192,
        slots: vec![None; 1024],
        archive_slots: Some([((2, 0), 0), ((3, 0), 1)].into_iter().collect()),
    };
    let grant = Grant {
        id: 1,
        scope,
        authority: 4,
        session: 1,
        active: 0,
        inline_ops: 0,
        ring_epoch: 0,
        last_used: 0,
        broken: false,
        retirement: None,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    };
    cache.push_grant(grant);
    cache.grants[0].scope.slots[0] = Some(NamespaceSlot(0));
    cache.grants[0].scope.slots[1] = Some(NamespaceSlot(1));
    let position = |generation: u64, file: u64| PhysicalValueAddress {
        partition: 1,
        segment_generation: generation,
        offset: file * 8192,
        len: 64,
    };
    assert_eq!(cache.find_grant(&position(2, 0)), Some((0, 0)));
    assert_eq!(cache.find_grant(&position(3, 0)), Some((0, 1)));
    assert_eq!(
        cache.grants.len(),
        1,
        "one archive shard grant serves every generation in the shard"
    );
}

#[test]
fn archive_grant_scope_maps_file_indices_to_archive_nsid_slots() {
    let scope = GrantScope {
        generation: ARCHIVE_GENERATION,
        partition: 1,
        subsystem: 4,
        files_per_subsystem: 1024,
        file_bytes: 8192,
        slots: vec![None; 1024],
        archive_slots: Some([((2, 7), 7), ((3, 900), 1023)].into_iter().collect()),
    };
    assert_eq!(scope.slot_index(2, 7), Some(7));
    assert_eq!(scope.slot_index(3, 900), Some(1023));
    assert_eq!(scope.slot_index(2, 900), None);
    assert!(!scope.has_slot(2, 7));
    assert_eq!(scope.slot_identity(7), Some((2, 7)));
    assert_eq!(scope.slot_identity(1023), Some((3, 900)));
    assert!(
        !scope.covers_retirement(2, &[7]),
        "archive retirement revokes namespaces, never the shard controller"
    );
}

#[derive(Clone, Copy)]
struct ArchiveEntry {
    generation: u64,
    file: u64,
    shard: u32,
    slot_index: u64,
}

struct ShardBuild {
    archive_slots: BTreeMap<(u64, u64), u64>,
    slots: Vec<Option<NamespaceSlot>>,
}

struct ArchiveLane {
    cache: LiveReadCache,
    client: Client,
    _metrics: Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics>,
    _running: super::super::tests::multiplexed::Running,
    _dir: tempdir::TempDir,
    batches: Vec<CompleteBatch>,
    positions: Vec<PhysicalValueAddress>,
    paths: Vec<std::path::PathBuf>,
}

impl ArchiveLane {
    fn submit(&mut self, positions: Vec<PhysicalValueAddress>) -> LiveReadToken {
        let request = LiveReadRequest {
            positions,
            deadline: Instant::now() + Duration::from_secs(10),
            trace: None,
        };
        match self.cache.submit(&mut self.client, 1, request) {
            Ok(token) => token,
            Err(_) => panic!("lane rejected the request"),
        }
    }

    fn collect(&mut self, count: usize) -> Vec<LiveReadDone> {
        let mut done = Vec::new();
        for _ in 0..1000 {
            self.cache.poll(&mut self.client, 1, &mut done).unwrap();
            if done.len() >= count {
                return done;
            }
            self.cache.wait(Duration::from_secs(1)).unwrap();
        }
        panic!("requests did not finish")
    }
}

fn pending_member_state(
    position: PhysicalValueAddress,
    resolved: Option<ResolvedMember>,
) -> InFlightRequest {
    InFlightRequest {
        positions: vec![position],
        deadline: Instant::now() + Duration::from_secs(10),
        retries: 0,
        controller_losses: 0,
        io_deadline: None,
        trace: None,
        members: vec![MemberState {
            slot: Slot::Pending,
            resolved,
        }],
        output: vec![None],
        pending: 1,
        first_pending: 0,
        flights: 0,
        error: None,
        submitted_at: None,
        last_cqe: None,
        waiting_pool: false,
        waiting_pins: false,
        open_controller_loss: false,
        connect_retries: 0,
        connect_since: None,
    }
}

fn archive_grant(
    id: u64,
    shard: u32,
    archive_slots: BTreeMap<(u64, u64), u64>,
    slots: Vec<Option<NamespaceSlot>>,
) -> Grant {
    Grant {
        id,
        scope: GrantScope {
            generation: ARCHIVE_GENERATION,
            partition: 2,
            subsystem: u64::from(shard),
            files_per_subsystem: FILES_PER_SUBSYSTEM,
            file_bytes: 8192,
            slots,
            archive_slots: Some(archive_slots),
        },
        authority: 1,
        session: 1,
        active: 0,
        inline_ops: 0,
        ring_epoch: 0,
        last_used: 0,
        broken: false,
        retirement: None,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    }
}

/// Build a lane over archive grants. Each entry gets its own local WAL file
/// and ring namespace slot; entries of one shard share one archive grant.
fn archive_lane(entries: &[ArchiveEntry], ring_slots: usize) -> ArchiveLane {
    use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
    use crate::distributed::storage::WalMemberReadPolicy;
    let running = super::super::tests::multiplexed::Running::new(
        super::super::Transport::Tcp,
        WalMemberReadPolicy::Async,
    );
    let dir = tempdir::TempDir::new("live-archive-lane").unwrap();
    let mut client = running.client();
    let metrics = LiveNvmeMetrics::new();
    client.live_counters = Some(metrics.register().unwrap());
    client.live_config = Some(super::super::live_client::LiveClientConfig {
        lease_ahead: true,
        polled_writes: false,
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [1; 16],
        owner_identities: Default::default(),
        leased_write_window: Some(4),
        leased_sync: Default::default(),
        leased_flush_min_frame_bytes: 0,
        max_inflight_requests: ring_slots,
        max_inflight_bytes: 16 * (4096 + 4095),
        connect_timeout_ms: 1000,
        io_timeout_ms: 10_000,
        leased_durability: crate::distributed::durability::DurabilityTier::Native,
        inline_reads: true,
        queue_geometry: Default::default(),
        archive_io_queues: None,
        archive_queue_size: None,
        archive_read_io_cap: None,
    });
    let mut cache = LiveReadCache::with_max_requests(4);
    let mut ring = LiveIo::new_shared(4096, ring_slots, 16 * (4096 + 4095), false).unwrap();
    let mut batches = Vec::with_capacity(entries.len());
    let mut positions = Vec::with_capacity(entries.len());
    let mut paths = Vec::with_capacity(entries.len());
    let mut shards: BTreeMap<u32, ShardBuild> = BTreeMap::new();
    for (index, entry) in entries.iter().enumerate() {
        let batch = super::super::tests::batch(&running.config, 1, index as u64);
        let path = dir
            .path()
            .join(format!("wal-{}-{}", entry.generation, entry.file));
        let mut data = std::fs::File::create(&path).unwrap();
        data.set_len(8192).unwrap();
        data.seek(SeekFrom::Start(8)).unwrap();
        data.write_all(batch.encoded()).unwrap();
        drop(data);
        let namespace = Arc::new(
            LiveNamespace::open_local_file(&path, 8192, 4096, LiveNamespaceAccess::ReadOnly)
                .unwrap(),
        );
        let ring_slot = ring.attach(namespace).unwrap();
        let batch_address = PhysicalValueAddress {
            partition: 2,
            segment_generation: entry.generation,
            offset: entry.file * 8192,
            len: (batch.encoded().len() + 8) as u32,
        };
        let member = position(batch_address, &batch);
        let shard = shards.entry(entry.shard).or_insert_with(|| ShardBuild {
            archive_slots: BTreeMap::new(),
            slots: vec![None; FILES_PER_SUBSYSTEM as usize],
        });
        shard
            .archive_slots
            .insert((entry.generation, entry.file), entry.slot_index);
        shard.slots[entry.slot_index as usize] = Some(ring_slot);
        cache.archive_lookup.insert(
            (entry.generation, entry.file),
            ArchiveSlot {
                shard: entry.shard,
                slot_index: entry.slot_index,
            },
        );
        batches.push(batch);
        positions.push(member);
        paths.push(path);
    }
    let mut next_id = 1;
    for (shard, build) in shards {
        let grant = archive_grant(next_id, shard, build.archive_slots, build.slots);
        next_id += 1;
        cache.push_grant(grant);
    }
    cache.next_grant = next_id;
    cache.ring = Some(ring);
    cache.ring_polled = Some(false);
    cache.wal_file_bytes = 8192;
    ArchiveLane {
        cache,
        client,
        _metrics: metrics,
        _running: running,
        _dir: dir,
        batches,
        positions,
        paths,
    }
}

#[test]
fn archive_batch_across_files_and_grants_submits_each_member_once_to_its_slot() {
    let entries = [
        ArchiveEntry {
            generation: 2,
            file: 0,
            shard: 0,
            slot_index: 0,
        },
        ArchiveEntry {
            generation: 3,
            file: 0,
            shard: 0,
            slot_index: 1,
        },
        ArchiveEntry {
            generation: 2,
            file: 1,
            shard: 1,
            slot_index: 0,
        },
        ArchiveEntry {
            generation: 3,
            file: 1,
            shard: 1,
            slot_index: 1,
        },
    ];
    let mut lane = archive_lane(&entries, 8);
    let positions = lane.positions.clone();
    let token = lane.submit(positions.clone());
    let state = &lane.cache.requests[&token];
    assert_eq!(
        state.pending, 0,
        "every member is submitted in one admission"
    );
    for (index, member) in state.members.iter().enumerate() {
        let resolved = member.resolved.expect("the member resolved to a grant");
        assert_eq!(
            resolved.slot_index, entries[index].slot_index as usize,
            "member {index} resolved to its archive slot"
        );
        assert_eq!(
            lane.cache.grants[resolved.grant_index].scope.subsystem,
            u64::from(entries[index].shard),
            "member {index} resolved to its shard grant"
        );
        assert_eq!(
            resolved.grant_id, lane.cache.grants[resolved.grant_index].id,
            "member {index} cached the grant id"
        );
    }
    let mut submitted: Vec<usize> = lane
        .cache
        .flights
        .values()
        .flat_map(|flight| flight.positions.iter().copied())
        .collect();
    submitted.sort_unstable();
    assert_eq!(
        submitted,
        (0..positions.len()).collect::<Vec<_>>(),
        "every member is submitted exactly once"
    );
    let done = lane.collect(1);
    assert_eq!(done.len(), 1);
    let values = done[0]
        .result
        .as_ref()
        .expect("the archive batch completes");
    assert_eq!(values.len(), positions.len());
    for (index, value) in values.iter().enumerate() {
        let expected = member_frame(&lane.batches[index], &positions[index]);
        assert_eq!(
            value, &expected,
            "member {index} reads its own archive file"
        );
    }
}

#[test]
fn archive_grant_reopened_mid_batch_re_resolves_pending_members() {
    let entries = [
        ArchiveEntry {
            generation: 2,
            file: 0,
            shard: 0,
            slot_index: 0,
        },
        ArchiveEntry {
            generation: 2,
            file: 1,
            shard: 1,
            slot_index: 0,
        },
    ];
    let mut lane = archive_lane(&entries, 1);
    let positions = lane.positions.clone();
    // The first request holds the only ring slot on shard 1's grant.
    let first = lane.submit(vec![positions[1]]);
    // The second request resolves shard 0's idle grant but cannot submit
    // because the ring has no free slot.
    let pending = lane.submit(vec![positions[0]]);
    let state = &lane.cache.requests[&pending];
    assert_eq!(state.pending, 1, "the second member is parked for credit");
    let resolved = state.members[0]
        .resolved
        .expect("the parked member resolved to the idle grant");
    assert_eq!(resolved.grant_id, lane.cache.grants[0].id);
    assert_eq!(resolved.grant_index, 0);
    assert_eq!(resolved.slot_index, 0);
    // Retire the idle grant and reopen it with a new id and a fresh slot.
    lane.cache.retire(&mut lane.client, 0).unwrap();
    let entry = entries[0];
    let namespace = Arc::new(
        LiveNamespace::open_local_file(&lane.paths[0], 8192, 4096, LiveNamespaceAccess::ReadOnly)
            .unwrap(),
    );
    let ring_slot = lane.cache.ring.as_mut().unwrap().attach(namespace).unwrap();
    let mut archive_slots = BTreeMap::new();
    archive_slots.insert((entry.generation, entry.file), entry.slot_index);
    let mut slots = vec![None; FILES_PER_SUBSYSTEM as usize];
    slots[entry.slot_index as usize] = Some(ring_slot);
    let new_id = lane.cache.next_grant;
    lane.cache.next_grant += 1;
    let reopened = archive_grant(new_id, entry.shard, archive_slots, slots);
    lane.cache.push_grant(reopened);
    // The first request completes; the parked member must re-resolve to the
    // reopened grant instead of using the retired grant's cached slot.
    let mut done = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while done.is_empty() {
        lane.cache.poll(&mut lane.client, 1, &mut done).unwrap();
        if !done.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the first request did not complete within the test bound"
        );
        lane.cache.wait(Duration::from_millis(10)).unwrap();
    }
    assert_eq!(done.len(), 1, "the first request completes");
    assert_eq!(done[0].token, first);
    let state = &lane.cache.requests[&pending];
    let resolved = state.members[0]
        .resolved
        .expect("the parked member re-resolved");
    assert_eq!(
        resolved.grant_id, new_id,
        "the parked member re-resolved to the reopened grant"
    );
    assert_eq!(
        resolved.grant_index, 1,
        "the reopened grant has a new index"
    );
    assert_eq!(resolved.slot_index, 0);
    assert_eq!(state.pending, 0, "the parked member submitted");
    assert_eq!(
        lane.cache.grants[1].active, 1,
        "the reopened grant owns the parked member's flight"
    );
    assert_eq!(
        lane.cache.grants[0].active, 0,
        "the first grant's flight completed"
    );
    let done = lane.collect(1);
    assert_eq!(done[0].token, pending);
    assert_eq!(
        done[0]
            .result
            .as_ref()
            .expect("the reopened grant serves the member"),
        &vec![member_frame(&lane.batches[0], &positions[0])]
    );
}

#[test]
fn archive_slot_detach_invalidates_cached_member_and_re_resolves() {
    let entries = [ArchiveEntry {
        generation: 2,
        file: 0,
        shard: 0,
        slot_index: 0,
    }];
    let mut lane = archive_lane(&entries, 1);
    let grant_id = lane.cache.grants[0].id;
    let mut state = pending_member_state(
        lane.positions[0],
        Some(ResolvedMember {
            grant_id,
            grant_index: 0,
            slot_index: 0,
        }),
    );
    assert_eq!(
        lane.cache.cached_resolution(&state, 0),
        Some((0, 0)),
        "the cached resolution is valid while the slot is attached"
    );
    let slot = lane.cache.grants[0].scope.slots[0].take().unwrap();
    lane.cache.ring.as_mut().unwrap().detach(slot);
    assert!(
        lane.cache.cached_resolution(&state, 0).is_none(),
        "a detached slot invalidates the cached resolution"
    );
    assert!(
        lane.cache.resolve_member(&mut state, 0).is_none(),
        "the member cannot resolve while its slot is detached"
    );
    assert!(
        state.members[0].resolved.is_none(),
        "the stale cached resolution is cleared"
    );
    let namespace = Arc::new(
        LiveNamespace::open_local_file(&lane.paths[0], 8192, 4096, LiveNamespaceAccess::ReadOnly)
            .unwrap(),
    );
    let ring_slot = lane.cache.ring.as_mut().unwrap().attach(namespace).unwrap();
    lane.cache.grants[0].scope.slots[0] = Some(ring_slot);
    assert_eq!(
        lane.cache.resolve_member(&mut state, 0),
        Some((0, 0)),
        "the member re-resolves to the same grant once its slot is attached"
    );
    let resolved = state.members[0].resolved.expect("the member re-resolved");
    assert_eq!(resolved.grant_id, grant_id);
    assert_eq!(resolved.grant_index, 0);
    assert_eq!(resolved.slot_index, 0);
}

#[test]
fn archive_broken_or_session_changed_grant_invalidates_cached_member() {
    let entries = [ArchiveEntry {
        generation: 2,
        file: 0,
        shard: 0,
        slot_index: 0,
    }];
    let mut lane = archive_lane(&entries, 1);
    let grant_id = lane.cache.grants[0].id;
    let state = pending_member_state(
        lane.positions[0],
        Some(ResolvedMember {
            grant_id,
            grant_index: 0,
            slot_index: 0,
        }),
    );
    assert_eq!(lane.cache.cached_resolution(&state, 0), Some((0, 0)));
    lane.cache.grants[0].broken = true;
    assert!(
        lane.cache.cached_resolution(&state, 0).is_none(),
        "a broken grant invalidates the cached resolution"
    );
    lane.cache.grants[0].broken = false;
    assert_eq!(lane.cache.cached_resolution(&state, 0), Some((0, 0)));
    lane.cache.client_session = lane.cache.grants[0].session + 1;
    assert!(
        lane.cache.cached_resolution(&state, 0).is_none(),
        "a changed client session invalidates the cached resolution"
    );
    lane.cache.client_session = lane.cache.grants[0].session;
    assert_eq!(lane.cache.cached_resolution(&state, 0), Some((0, 0)));
}

fn direct_file_slot(lane: &Lane, key: PinKey) -> Arc<FileSlot> {
    let namespace = Arc::new(
        LiveNamespace::open_local_file(
            &lane._dir.path().join("wal-0"),
            8192,
            4096,
            LiveNamespaceAccess::ReadShared,
        )
        .expect("local namespace"),
    );
    Arc::new(FileSlot::new(namespace, key, None))
}

fn direct_control_cache_with_grant(lane: &mut Lane, slot: &Arc<FileSlot>) -> LiveReadCache {
    lane.client.expected.wal_file_bytes = 8192;
    let mut cache = LiveReadCache::for_control();
    cache.set_wal_file_bytes(8192);
    cache.set_grant_capacity(4);
    cache.grants.push(Grant {
        id: 1,
        scope: GrantScope {
            generation: 1,
            partition: 2,
            subsystem: 0,
            files_per_subsystem: 1,
            file_bytes: 8192,
            slots: vec![None],
            archive_slots: None,
        },
        authority: 1,
        session: 1,
        active: 0,
        inline_ops: 0,
        ring_epoch: 0,
        last_used: 0,
        broken: false,
        retirement: None,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    });
    cache.files.insert((1, 0), Arc::clone(slot));
    cache.rebuild_grant_lookup();
    cache
}

#[test]
fn resolve_direct_reopens_a_live_file_while_a_prior_slot_retires() {
    use crate::distributed::nvmeof::live_connect::LiveConnectionRegistry;
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    let mut lane = lane(4);
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(
                &lane._dir.path().join("direct-resolve-registry"),
                crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
            )
            .expect("registry"),
            8,
            4,
        )
        .expect("pool"),
    );
    lane.client.set_live_pool(Arc::clone(&pool));
    lane.client.synthetic_permanent_pin = true;
    lane.client.expected.wal_file_bytes = 8192;
    let config = lane.client.live_config.clone().expect("live config");
    let partition = lane.client.expected.partition;
    let database = lane.client.expected.inventory.database;
    let name = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 1, 0);
    let target = crate::distributed::nvmeof::live_connect::LiveConnectTarget {
        nqn: name.nqn,
        uuid: name.uuid,
        nsid: name.nsid,
        bytes: 8192,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
        geometry: config.queue_geometry,
    };
    pool.register_local_target(
        &target,
        LiveNamespaceAccess::ReadShared,
        lane._dir.path().join("wal-0"),
    )
    .expect("local target");
    lane.client.live_exports = Some((
        1,
        crate::distributed::tcp::LiveExportInfo {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
            wal_file_bytes: 8192,
            block_size: 4096,
            exported_files: 1,
        },
        1,
    ));
    let key = (1, partition, 1, 0);
    let mut cache = LiveReadCache::for_control();
    cache.set_wal_file_bytes(8192);
    cache.set_grant_capacity(4);
    cache.pending_retire.push(direct_file_slot(&lane, key));
    let position = PhysicalValueAddress {
        partition,
        segment_generation: 1,
        offset: 0,
        len: 64,
    };
    let resolved = cache
        .resolve_direct(
            &mut lane.client,
            1,
            position,
            Instant::now() + Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .expect("a pending retirement is not a retired live file");
    assert!(
        resolved.is_some(),
        "the still-live file reopens while its older slot drains"
    );
}

#[test]
fn evict_retirement_releases_a_cached_unreferenced_pin() {
    let mut lane = lane(4);
    lane.client.expected.wal_file_bytes = 8192;
    let pins = Arc::new(OwnerPins::new_without_waker(4));
    let key: PinKey = (1, 2, 1, 0);
    let lease = pins.acquire_synthetic(
        key,
        PinLocation {
            bytes: 8192,
            block_size: 4096,
            address: String::new(),
            service: 0,
            transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
            path: None,
        },
    );
    drop(lease);
    assert_eq!(
        pins.count(),
        1,
        "the synthetic pin is cached with zero refs"
    );
    let mut cache = LiveReadCache::for_control();
    cache.set_wal_file_bytes(8192);
    cache.set_owner_pins(Arc::clone(&pins));
    let files = WalFileOffsets::from_file_indices(&[0], 8192);
    let released = cache
        .evict_direct_retirement(&mut lane.client, 1, &files)
        .expect("eviction runs");
    assert!(released, "the unreferenced victim pin is released");
    assert_eq!(
        pins.count(),
        0,
        "no cached victim pin survives retirement eviction"
    );
}

#[test]
fn capacity_eviction_skips_a_grant_with_an_active_direct_reader() {
    let mut lane = lane(4);
    let slot = direct_file_slot(&lane, (1, 2, 1, 0));
    slot.try_acquire().expect("active direct reference");
    let mut cache = direct_control_cache_with_grant(&mut lane, &slot);
    assert!(
        !cache.grant_evictable(0),
        "a grant with an active direct reader is not an eviction victim"
    );
    let error = cache
        .retire(&mut lane.client, 0)
        .expect_err("a busy direct grant is not retired");
    assert!(
        error.to_string().contains("I/O in flight"),
        "retirement names the active reader: {error}"
    );
    slot.release().expect("reference releases");
    assert!(
        cache.grant_evictable(0),
        "the same grant is evictable after its reader releases"
    );
}

#[test]
fn shutdown_control_keeps_a_deferred_slot_until_its_reader_releases() {
    let mut lane = lane(4);
    let slot = direct_file_slot(&lane, (1, 2, 1, 0));
    slot.try_acquire().expect("active direct reference");
    let mut cache = direct_control_cache_with_grant(&mut lane, &slot);
    let file_slot = cache.files.remove(&(1, 0)).expect("file slot");
    assert!(
        !file_slot.begin_retire(),
        "the active reader defers retirement"
    );
    cache.pending_retire.push(file_slot);
    let error = cache
        .shutdown_control(&mut lane.client)
        .expect_err("an active deferred slot blocks quiesce");
    assert!(
        error.to_string().contains("pending retire"),
        "quiesce reports the deferred slot: {error}"
    );
    assert_eq!(
        cache.pending_retire.len(),
        1,
        "the deferred slot is retained until its reader releases"
    );
    assert_eq!(
        slot.release(),
        Ok(true),
        "the last reader notifies retirement"
    );
    cache
        .shutdown_control(&mut lane.client)
        .expect("the released service quiesces");
    assert!(
        cache.pending_retire.is_empty() && cache.grants.is_empty(),
        "pins and grants finish draining"
    );
}
