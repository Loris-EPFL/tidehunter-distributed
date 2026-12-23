use super::*;
use crate::distributed::nvmeof::NvmeofTransport;
use crate::distributed::nvmeof::live_connect::{
    LiveConnectTarget, LiveConnectionRegistry, RegistryMode,
};
use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;
use crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM;
use crate::distributed::storage::WalMemberReadPolicy;
use crate::distributed::tcp::Transport;
use crate::distributed::tcp::live_client::LiveClientConfig;
use crate::distributed::tcp::tests::multiplexed::Running;

struct DirectFixture {
    client: Client,
    _running: Running,
    dir: tempdir::TempDir,
}

fn fixture() -> DirectFixture {
    let running = Running::new(Transport::Tcp, WalMemberReadPolicy::Async);
    let dir = tempdir::TempDir::new("live-read-direct").unwrap();
    for name in ["wal-0", "wal-1"] {
        let file = std::fs::File::create(dir.path().join(name)).unwrap();
        file.set_len(8192).unwrap();
    }
    let mut client = running.client();
    let metrics = LiveNvmeMetrics::new();
    client.live_counters = Some(metrics.register().unwrap());
    client.live_config = Some(LiveClientConfig {
        lease_ahead: true,
        polled_writes: false,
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
            slots: vec![None],
            archive_slots: None,
        },
        authority: 1,
        session: 1,
        active: 0,
        last_used: 0,
        broken: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    });
    cache.files.insert((1, 0), Arc::clone(slot));
    cache.rebuild_grant_lookup();
    cache
}

#[test]
fn a_file_read_since_the_last_release_is_passed_over() {
    let mut fixture = fixture();
    let slots: Vec<_> = (0..3)
        .map(|file| direct_file_slot(&fixture, (1, 2, 1, file)))
        .collect();
    let mut cache = direct_control_cache_with_grant(&mut fixture, &slots[0]);
    cache.grants[0].scope.files_per_subsystem = 3;
    cache.grants[0].scope.slots = vec![None; 3];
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
    cache.grants[0].scope.slots = vec![None; 3];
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
    let pins = Arc::new(OwnerPins::new_without_client(4));
    let key: PinKey = (1, 2, 1, 0);
    let lease = pins.acquire_synthetic(
        key,
        PinLocation {
            bytes: 8192,
            block_size: 4096,
            address: String::new(),
            service: 0,
            transport: NvmeofTransport::Tcp,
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
                slots: vec![None],
                archive_slots: None,
            },
            authority: 1,
            session: 1,
            active: 0,
            last_used: 0,
            broken: false,
            controller_lost: None,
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

/// A dedicated pin session that breaks while a pin is referenced is replaced,
/// and the loss is counted once so that its slots retire.
#[test]
fn a_broken_pin_session_with_a_referenced_pin_is_replaced() {
    let fixture = fixture();
    let mut pin_client = fixture._running.client();
    pin_client.break_session_for_test();
    let pins = Arc::new(OwnerPins::new(4, Some(pin_client)).expect("pin table"));
    let referenced = (1, 2, 1, 0);
    let _lease = pins.acquire_synthetic(
        referenced,
        PinLocation {
            bytes: 8192,
            block_size: 4096,
            address: String::new(),
            service: 0,
            transport: NvmeofTransport::Tcp,
            path: None,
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
