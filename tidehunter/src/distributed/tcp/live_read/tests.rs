use super::*;
use crate::distributed::nvmeof::NvmeofTransport;
use crate::distributed::nvmeof::live_connect::{
    LiveConnectTarget, LiveConnectionRegistry, RegistryMode,
};
use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM;
use crate::distributed::tcp::Transport;
use crate::distributed::tcp::live_client::LiveClientConfig;
use crate::distributed::tcp::tests::multiplexed::Running;

mod access;

struct DirectFixture {
    client: Client,
    _running: Running,
    dir: tempdir::TempDir,
}

fn fixture() -> DirectFixture {
    let running = Running::new(Transport::Tcp);
    let dir = tempdir::TempDir::new("live-read-direct").unwrap();
    for name in ["wal-0", "wal-1"] {
        let file = std::fs::File::create(dir.path().join(name)).unwrap();
        file.set_len(8192).unwrap();
    }
    let mut client = running.client();
    let metrics = LiveNvmeMetrics::new();
    client.live_counters = Some(metrics.register().unwrap());
    client.live_config = Some(LiveClientConfig {
        host_nqn: "nqn.2026-01.test:host".into(),
        host_id: [1; 16],
        owner_identities: Default::default(),
        leased_write_window: Some(4),
        max_inflight_requests: 4,
        max_inflight_bytes: 16 * (4096 + 4095),
        connect_timeout_ms: 1000,
        io_timeout_ms: 10_000,
        queue_geometry: Default::default(),
        archive_io_queues: None,
        archive_queue_size: None,
        archive_read_io_cap: None,
    });
    DirectFixture {
        client,
        _running: running,
        dir,
    }
}

fn direct_file_slot(fixture: &DirectFixture, key: PinKey) -> Arc<FileSlot> {
    let namespace = Arc::new(
        LiveNamespace::open_local_file(
            &fixture.dir.path().join("wal-0"),
            8192,
            4096,
            LiveNamespaceAccess::ReadOnly,
        )
        .expect("local namespace"),
    );
    Arc::new(FileSlot::new(namespace, key, None))
}

fn direct_control_cache_with_grant(
    fixture: &mut DirectFixture,
    slot: &Arc<FileSlot>,
) -> LiveReadCache {
    fixture.client.expected.wal_file_bytes = 8192;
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
            archive_slots: None,
        },
        authority: 1,
        session: 1,
        last_used: 0,
        broken: false,
        hooks: Default::default(),
        lease: None,
    });
    cache.files.insert((1, 0), Arc::clone(slot));
    cache.rebuild_grant_lookup();
    cache
}

/// A controller pool for `fixture` whose only member is `target`, backed by
/// the fixture's first file.
fn fixture_pool(
    fixture: &mut DirectFixture,
    target: &LiveConnectTarget,
) -> Arc<LiveControllerPool> {
    let registry = LiveConnectionRegistry::open(
        &fixture.dir.path().join("refused-connect-registry"),
        RegistryMode::Retire,
    )
    .expect("registry");
    let pool = Arc::new(LiveControllerPool::new(registry, 8, 4).expect("pool"));
    pool.register_local_target(
        target,
        LiveNamespaceAccess::ReadShared,
        fixture.dir.path().join("wal-0"),
    )
    .expect("local target");
    fixture.client.set_live_pool(Arc::clone(&pool));
    pool
}

fn read_target(
    fixture: &DirectFixture,
    nqn: String,
    uuid: [u8; 16],
    nsid: u32,
) -> LiveConnectTarget {
    LiveConnectTarget {
        nqn,
        uuid,
        nsid,
        bytes: 8192,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: fixture
            .client
            .live_config
            .as_ref()
            .expect("live config")
            .queue_geometry,
    }
}

/// The archive connects of an open retry a refused connect: no read waits yet.
#[test]
fn the_archive_prefetch_of_an_open_retries_refused_connects() {
    use crate::distributed::tcp::live_control::ClientLiveArchive;
    use crate::distributed::tcp::live_wire::{
        ArchiveShardState, LiveArchiveEntry, LiveArchiveShard,
    };
    let mut fixture = fixture();
    fixture.client.expected.wal_file_bytes = 8192;
    let target = read_target(
        &fixture,
        "nqn.2026-01.test:archive-shard".into(),
        [3; 16],
        1,
    );
    let pool = fixture_pool(&mut fixture, &target);
    let shard = LiveArchiveShard {
        shard: 0,
        nqn: target.nqn.clone(),
        address: target.address.clone(),
        service: target.service,
        transport: target.transport,
        geometry: target.geometry,
        allocated_namespaces: 1,
        live_namespaces: 1,
        state: ArchiveShardState::Active,
    };
    let entry = LiveArchiveEntry {
        generation: 0,
        file_index: 0,
        shard: 0,
        archive_nqn: target.nqn.clone(),
        nsid: target.nsid,
        uuid: target.uuid,
        bytes: target.bytes,
        readonly: true,
    };
    fixture
        .client
        .share_live_archive(Arc::new(ClientLiveArchive::for_test(
            1,
            vec![shard],
            vec![entry],
        )));
    let mut cache = LiveReadCache::for_control();
    cache.set_wal_file_bytes(8192);
    cache.set_grant_capacity(4);
    pool.fail_connects_rejected_for_test(2);
    cache
        .prefetch_archive_grants(&fixture.client, 1, Duration::from_secs(30))
        .expect("the open retries the refused connects");
    assert_eq!(pool.connect_attempts(), 3, "two refusals, then the connect");
}

/// A read during operation does not retry: a wait would stall the other reads
/// of the owner.
#[test]
fn a_read_fails_on_the_first_refused_connect() {
    let mut fixture = fixture();
    fixture.client.synthetic_permanent_pin = true;
    fixture.client.expected.wal_file_bytes = 8192;
    let partition = fixture.client.expected.partition;
    let database = fixture.client.expected.inventory.database;
    let name = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 1, 0);
    let target = read_target(&fixture, name.nqn, name.uuid, name.nsid);
    let pool = fixture_pool(&mut fixture, &target);
    fixture.client.live_exports = Some((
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
    let mut cache = LiveReadCache::for_control();
    cache.set_wal_file_bytes(8192);
    cache.set_grant_capacity(4);
    pool.fail_next_connect_rejected_for_test();
    let position = PhysicalValueAddress {
        partition,
        segment_generation: 1,
        offset: 0,
        len: 64,
    };
    let error = cache
        .resolve_direct(
            &mut fixture.client,
            1,
            position,
            Instant::now() + Duration::from_secs(30),
            Duration::from_secs(30),
        )
        .map(|slot| slot.is_some())
        .expect_err("a refused read connect is the read's error");
    assert!(error.is_connect_rejected(), "{error}");
    assert_eq!(pool.connect_attempts(), 1, "the read did not retry");
}

#[test]
fn a_file_read_since_the_last_release_is_passed_over() {
    let mut fixture = fixture();
    let slots: Vec<_> = (0..3)
        .map(|file| direct_file_slot(&fixture, (1, 2, 1, file)))
        .collect();
    let mut cache = direct_control_cache_with_grant(&mut fixture, &slots[0]);
    cache.grants[0].scope.files_per_subsystem = 3;
    cache.files.insert((1, 1), Arc::clone(&slots[1]));
    cache.files.insert((1, 2), Arc::clone(&slots[2]));
    let attached = |cache: &LiveReadCache| {
        (0..3)
            .filter(|index| cache.files.contains_key(&(1, *index)))
            .collect::<Vec<_>>()
    };

    // All three are new: one pass clears the flags, the next takes the first.
    cache.release_one_idle_slot(None);
    assert_eq!(attached(&cache), [1, 2]);

    slots[1].try_acquire().expect("live slot");
    slots[1].release().expect("held reference");
    cache.release_one_idle_slot(None);
    assert_eq!(attached(&cache), [1]);
}

#[test]
fn a_reattached_file_outlives_later_files_that_were_not_read() {
    let mut fixture = fixture();
    let slots: Vec<_> = (0..3)
        .map(|file| direct_file_slot(&fixture, (1, 2, 1, file)))
        .collect();
    let mut cache = direct_control_cache_with_grant(&mut fixture, &slots[0]);
    cache.grants[0].scope.files_per_subsystem = 3;
    cache.files.insert((1, 1), Arc::clone(&slots[1]));
    cache.files.insert((1, 2), Arc::clone(&slots[2]));
    cache.release_one_idle_slot(None);

    let again = direct_file_slot(&fixture, (1, 2, 1, 0));
    again.try_acquire().expect("live slot");
    again.release().expect("held reference");
    cache.files.insert((1, 0), again);

    cache.release_one_idle_slot(None);
    cache.release_one_idle_slot(None);
    assert!(cache.files.contains_key(&(1, 0)));
    assert_eq!(cache.files.len(), 1);
}

#[test]
fn resolve_direct_reopens_a_live_file_while_a_prior_slot_retires() {
    let mut fixture = fixture();
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(
                &fixture.dir.path().join("direct-resolve-registry"),
                RegistryMode::Retire,
            )
            .expect("registry"),
            8,
            4,
        )
        .expect("pool"),
    );
    fixture.client.set_live_pool(Arc::clone(&pool));
    fixture.client.synthetic_permanent_pin = true;
    fixture.client.expected.wal_file_bytes = 8192;
    let config = fixture.client.live_config.clone().expect("live config");
    let partition = fixture.client.expected.partition;
    let database = fixture.client.expected.inventory.database;
    let name = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 1, 0);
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
    pool.register_local_target(
        &target,
        LiveNamespaceAccess::ReadShared,
        fixture.dir.path().join("wal-0"),
    )
    .expect("local target");
    fixture.client.live_exports = Some((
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
    let key = (1, partition, 1, 0);
    let mut cache = LiveReadCache::for_control();
    cache.set_wal_file_bytes(8192);
    cache.set_grant_capacity(4);
    cache.pending_retire.push(direct_file_slot(&fixture, key));
    let position = PhysicalValueAddress {
        partition,
        segment_generation: 1,
        offset: 0,
        len: 64,
    };
    let resolved = cache
        .resolve_direct(
            &mut fixture.client,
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
    let mut fixture = fixture();
    fixture.client.expected.wal_file_bytes = 8192;
    let pins = Arc::new(OwnerPins::new(4, None));
    let key: PinKey = (1, 2, 1, 0);
    let lease = pins.acquire_synthetic(
        key,
        PinLocation {
            block_size: 4096,
            path: Default::default(),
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
        .evict_direct_retirement(&mut fixture.client, 1, &files)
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
    let mut fixture = fixture();
    let slot = direct_file_slot(&fixture, (1, 2, 1, 0));
    slot.try_acquire().expect("active direct reference");
    let mut cache = direct_control_cache_with_grant(&mut fixture, &slot);
    assert!(
        !cache.grant_evictable(0),
        "a grant with an active direct reader is not an eviction victim"
    );
    let error = cache
        .retire(&mut fixture.client, 0)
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
fn a_full_grant_cache_goes_over_its_capacity_rather_than_refuse() {
    let mut fixture = fixture();
    let slot = direct_file_slot(&fixture, (1, 2, 1, 0));
    slot.try_acquire().expect("active direct reference");
    let mut cache = direct_control_cache_with_grant(&mut fixture, &slot);
    cache.set_grant_capacity(1);
    cache
        .make_grant_room(&mut fixture.client)
        .expect("a busy grant is no refusal");
    assert_eq!(cache.grants.len(), 1, "the busy grant is kept");
    slot.release().expect("reference releases");
    // The grants an overshoot left behind, now idle.
    for subsystem in [1, 2] {
        let grant = Grant {
            id: subsystem + 1,
            scope: GrantScope {
                generation: 1,
                partition: 2,
                subsystem,
                files_per_subsystem: 1,
                file_bytes: 8192,
                archive_slots: None,
            },
            authority: 1,
            session: 1,
            last_used: 0,
            broken: false,
            hooks: Default::default(),
            lease: None,
        };
        cache.grants.push(grant);
    }
    cache.rebuild_grant_lookup();
    cache
        .make_grant_room(&mut fixture.client)
        .expect("eviction");
    assert!(
        cache.grants.is_empty(),
        "every idle grant over capacity goes"
    );
}

#[test]
fn shutdown_control_keeps_a_deferred_slot_until_its_reader_releases() {
    let mut fixture = fixture();
    let slot = direct_file_slot(&fixture, (1, 2, 1, 0));
    slot.try_acquire().expect("active direct reference");
    let mut cache = direct_control_cache_with_grant(&mut fixture, &slot);
    let file_slot = cache.files.remove(&(1, 0)).expect("file slot");
    assert!(
        !file_slot.begin_retire(),
        "the active reader defers retirement"
    );
    cache.pending_retire.push(file_slot);
    let error = cache
        .shutdown_control(&mut fixture.client)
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
        .shutdown_control(&mut fixture.client)
        .expect("the released service quiesces");
    assert!(
        cache.pending_retire.is_empty() && cache.grants.is_empty(),
        "pins and grants finish draining"
    );
}

#[test]
fn retiring_the_last_attached_file_of_a_grant_drops_it() {
    let mut fixture = fixture();
    let slot = direct_file_slot(&fixture, (1, 2, 1, 0));
    let mut cache = direct_control_cache_with_grant(&mut fixture, &slot);
    // The subsystem of the grant holds files 0 and 1; file 0 is attached.
    cache.grants[0].scope.files_per_subsystem = 2;
    let mut retire = |cache: &mut LiveReadCache, file: u64| {
        let files = WalFileOffsets::from_file_indices(&[file], 8192);
        cache
            .evict_direct_retirement(&mut fixture.client, 1, &files)
            .expect("eviction runs");
    };
    retire(&mut cache, 1);
    assert_eq!(cache.grants.len(), 1, "file 0 is attached");
    // Also when a later file of the subsystem was retired before.
    retire(&mut cache, 0);
    assert!(cache.grants.is_empty(), "nothing of the grant is in use");
}

/// A dedicated pin session that breaks while a pin is referenced is replaced,
/// and the loss is counted once so that its slots retire.
#[test]
fn a_broken_pin_session_with_a_referenced_pin_is_replaced() {
    let fixture = fixture();
    let mut pin_client = fixture._running.client();
    pin_client.break_session_for_test();
    let pins = Arc::new(OwnerPins::new(4, Some(pin_client)));
    let referenced = (1, 2, 1, 0);
    let _lease = pins.acquire_synthetic(
        referenced,
        PinLocation {
            block_size: 4096,
            path: Default::default(),
        },
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    pins.ensure_session(deadline)
        .expect("the closed session is replaced");
    assert_eq!(pins.lost_sessions(), 1, "the referenced pin is lost");
    pins.ensure_session(deadline)
        .expect("a healthy session is reused");
    assert_eq!(pins.lost_sessions(), 1, "one loss is counted once");
}
