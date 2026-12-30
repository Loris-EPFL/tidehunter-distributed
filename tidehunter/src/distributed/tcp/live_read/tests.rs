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
