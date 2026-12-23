//! Bounded five-node mTLS tests for the publication boundary, not timing tests.
//! Tidehunter requires whole batches and a stable ordered checkpoint prefix;
//! independent durable batches may publish beyond an unresolved gap.
//! Existing connection guards and storage persistence hooks deterministically
//! pause append progress; tests make no assumptions about SSD speed or scheduling.
//!
//! Every owner serves the leased live route (the only write route) through
//! the ordinary-file LiveIo fixture: a commissioned fixture target per owner,
//! the production leased worker, real frame I/O and CRC checks, and no kernel
//! controller or NVMe device.

use super::write_core::write::owner_pin::{on_owner, on_owners};
use super::*;
use crate::distributed::codec::BatchLimits;

use crate::distributed::group::GroupLimits;
use crate::distributed::nvmeof::NvmeofTransport;
use crate::distributed::tcp::{
    CompletionHold, HeldWrite, LiveClientConfig, LiveTargetPool, NodeConfig, OwnerHost,
    OwnerHostConfig, ServeShutdown, StorageNode, TcpError, TcpLimits,
};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::index::index_format::IndexIterCaches;
use crate::key_shape::KeyType;
use std::net::TcpListener;
use std::sync::atomic::Ordering;

#[path = "native_parity_gates_tests.rs"]
mod native_parity_gates;
#[path = "schedule_sweep_tests.rs"]
mod schedule_sweep;
#[path = "shared_tls_tests.rs"]
mod shared_tls;
#[path = "../../../examples/support/tls_material.rs"]
mod tls_material;

/// Host NQN of the default fixture client and of every fixture target's allowed
/// host. A test that configures another `live_nvme.host_nqn` gets targets that
/// admit that host instead.
pub(super) const LIVE_HOST_NQN: &str = "nqn.2026-01.test:pipeline";

/// Default live client of the fixture, with caller-inline reads on as in
/// production. A test that needs reads
/// only through the lane worker sets `inline_reads = false` with a reason.
/// The queue byte bound admits the default write frame and the recovery
/// buffers of the fixture's batch limits (validated at open).
pub(super) fn live_config() -> LiveClientConfig {
    LiveClientConfig {
        host_nqn: LIVE_HOST_NQN.into(),
        host_id: [1; 16],
        owner_identities: Default::default(),
        max_inflight_requests: 8,
        leased_write_window: None,
        max_inflight_bytes: 4 * 1024 * 1024,
        connect_timeout_ms: PROGRESS_CAP.as_millis() as u64,
        io_timeout_ms: PROGRESS_CAP.as_millis() as u64,
        polled_writes: false,
        queue_geometry: Default::default(),
        archive_io_queues: None,
        archive_queue_size: None,
        archive_read_io_cap: None,
    }
}

/// Fixture coordinator configuration at the native tier, with no endpoints.
pub(super) fn coordinator_config(
    owner_count: usize,
    max_batches: usize,
    group_max_batches: u32,
    tls: TlsFiles,
) -> RemoteDatabaseConfig {
    RemoteDatabaseConfig {
        storage: LocalInventoryConfig {
            database: [0; 16],
            partitions: (0..owner_count as u32).collect(),
            batch_limits: BatchLimits {
                max_operations: 4,
                max_encoded_bytes: 2048,
            },
            group_limits: GroupLimits {
                max_batches: group_max_batches,
                max_encoded_bytes: 4088,
            },
            fragment_bytes: 4096,
            wal_file_bytes: 8192,
            max_batches_per_partition: max_batches,
            max_reference_metadata_bytes: 1024 * 1024,
        },
        endpoints: Vec::new(),
        tls,
        timeout: PROGRESS_CAP,
        admission_timeout: None,
        max_admitted_batches: max_batches,
        max_pending_batches: 64,
        fixed_window: false,
        max_pending_bytes: 1024 * 1024,
        inbox_spin_us: 0,
        ack_spin_us: 0,
        owner_append_occupancy: DEFAULT_OWNER_APPEND_OCCUPANCY,
        leased_submit_redrain: true,
        target_inflight: None,
        max_wait_us: 0,
        leased_min_batches_per_frame: 2.0,
        leased_seal_mode: LeasedSealMode::Adaptive,
        tracker_linger_us: 200,
        read_cache_bytes: 64 * 1024,
        read_memory_allowance_bytes: 512 * 1024 * 1024,
        read_grants_per_owner: RemoteDatabaseConfig::DEFAULT_MAX_READ_GRANTS_PER_OWNER,
        cpu_dma_latency: false,
        max_pending_reads: 256,
        max_pending_read_bytes: 64 * 1024 * 1024,
        write_profile_limit: 0,
        // No scheduler-starvation lapses in fixtures; lapse tests set their own.
        coordinator_lease_ms: 30_000,
        resume_transient_writes: true,
        live_nvme: live_config(),
        index: Default::default(),
    }
}

/// Owner host whose databases use the ordinary-file live target fixture; the
/// host derives each database's target (registry under the database root,
/// effective initiator NQN, per-owner exports) from its slot pool.
pub(super) fn open_live_fixture_host(config: OwnerHostConfig) -> Result<Arc<OwnerHost>, TcpError> {
    let configfs = config.root.with_extension("configfs");
    for name in ["hosts", "ports", "subsystems"] {
        std::fs::create_dir_all(configfs.join(name))?;
    }
    OwnerHost::open_with_live_fixture(config, metrics(), configfs)
}

/// Owner host configuration of the coordinator fixtures: the per-database
/// settings the fixtures used before owners became multi-database hosts.
pub(super) fn owner_host_config(root: PathBuf) -> OwnerHostConfig {
    OwnerHostConfig {
        root,
        max_databases: 16,
        live_target_pool: LiveTargetPool {
            address: "127.0.0.1".into(),
            transport: NvmeofTransport::Tcp,
            public_port_base: 42,
            public_service_base: 4420,
            commissioning_port_base: 142,
            commissioning_service_base: 5420,
        },
        trusted_coordinator_id: None,
        wal_member_read_policy: Default::default(),
        wal_prewrite: false,
        durability: Default::default(),
    }
}

pub(super) fn trusted_owner_host_config(root: PathBuf) -> OwnerHostConfig {
    let mut config = owner_host_config(root);
    config.max_databases = 1;
    config.trusted_coordinator_id = Some([1; 32]);
    config
}

pub(super) fn owner_limits() -> TcpLimits {
    TcpLimits {
        io_timeout: PROGRESS_CAP,
        ..TcpLimits::default()
    }
}

/// Coordinator fixture over `OwnerHost`s (one per partition). The database
/// is provisioned at construction through the real coordinator open path,
/// so `config.storage.database` and `nodes` name it before the first open.
pub(super) struct Fixture {
    pub(super) config: RemoteDatabaseConfig,
    pub(super) shape: KeyShape,
    /// The provisioned database on each owner host, in partition order.
    pub(super) nodes: Vec<Arc<StorageNode>>,
    pub(super) hosts: Vec<Arc<OwnerHost>>,
    shutdown: Arc<ServeShutdown>,
    servers: Vec<JoinHandle<Result<(), TcpError>>>,
    /// Per owner: the database's owner config as derived by its host (its
    /// `root` is `<host root>/db-<hex>`), the host TLS identity and listener.
    pub(super) startups: Vec<(NodeConfig, TlsFiles, TcpListener)>,
    pub(super) host_configs: Vec<OwnerHostConfig>,
    pub(super) temp: tempdir::TempDir,
    pub(super) limits: TcpLimits,
    pub(super) pool_budget: Option<crate::distributed::nvmeof::live_pool::ControllerResourceBudget>,
}

impl Fixture {
    pub(super) fn new() -> Self {
        Self::new_with_capacity(128)
    }

    pub(super) fn new_with_capacity(max_batches: usize) -> Self {
        Self::new_with_shape(max_batches, KeyShape::new_single(4, 1, KeyType::uniform(1)))
    }

    pub(super) fn new_with_shape(max_batches: usize, shape: KeyShape) -> Self {
        Self::new_with_shape_and_group(max_batches, shape, 2)
    }

    fn new_with_shape_and_group(
        max_batches: usize,
        shape: KeyShape,
        group_max_batches: u32,
    ) -> Self {
        Self::new_with_config(max_batches, shape, group_max_batches, |_| {})
    }

    /// Opt out of the parallel tracker's timed linger park: zero the linger
    /// window so the tracker commits to an indefinite park right after a pass.
    /// A gating-wake test pins the tracker sleeping to isolate the wake source
    /// under test; the linger timeout would otherwise wake the tracker every
    /// window and mask it. Call before `open`.
    pub(super) fn no_linger(mut self) -> Self {
        self.config.tracker_linger_us = 0;
        self
    }

    pub(super) fn new_with_config(
        max_batches: usize,
        shape: KeyShape,
        group_max_batches: u32,
        configure: impl FnOnce(&mut RemoteDatabaseConfig),
    ) -> Self {
        Self::new_with_root(
            tempdir::TempDir::new("remote-pipeline-mtls").unwrap(),
            5,
            max_batches,
            shape,
            group_max_batches,
            configure,
            |_| {},
        )
    }

    pub(super) fn new_with_root(
        temp: tempdir::TempDir,
        owner_count: usize,
        max_batches: usize,
        shape: KeyShape,
        group_max_batches: u32,
        configure: impl FnOnce(&mut RemoteDatabaseConfig),
        configure_node: impl Fn(&mut NodeConfig),
    ) -> Self {
        Self::new_with_root_and_limits(
            temp,
            owner_count,
            max_batches,
            shape,
            group_max_batches,
            configure,
            configure_node,
            owner_limits(),
        )
    }

    /// A fixture whose owner servers negotiate `limits` (for example a small
    /// `max_frame_bytes` to force archive map paging).
    pub(super) fn new_with_limits(
        owner_count: usize,
        max_batches: usize,
        shape: KeyShape,
        group_max_batches: u32,
        configure: impl FnOnce(&mut RemoteDatabaseConfig),
        configure_node: impl Fn(&mut NodeConfig),
        limits: TcpLimits,
    ) -> Self {
        Self::new_with_root_and_limits(
            tempdir::TempDir::new("remote-pipeline-mtls").unwrap(),
            owner_count,
            max_batches,
            shape,
            group_max_batches,
            configure,
            configure_node,
            limits,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_with_root_and_limits(
        temp: tempdir::TempDir,
        owner_count: usize,
        max_batches: usize,
        shape: KeyShape,
        group_max_batches: u32,
        configure: impl FnOnce(&mut RemoteDatabaseConfig),
        configure_node: impl Fn(&mut NodeConfig),
        limits: TcpLimits,
    ) -> Self {
        assert!((1..=16).contains(&owner_count));
        let certs = shared_tls::certificates(&temp.path().join("tls"), owner_count).unwrap();
        let mut config = coordinator_config(
            owner_count,
            max_batches,
            group_max_batches,
            TlsFiles {
                transport: Default::default(),
                ca: certs.ca.clone(),
                cert: certs.authority.certificate.clone(),
                key: certs.authority.private_key.clone(),
                server_name: String::new(),
            },
        );
        configure(&mut config);
        let shutdown = Arc::new(ServeShutdown::new().unwrap());
        let mut hosts = Vec::new();
        let mut host_configs = Vec::new();
        let mut servers = Vec::new();
        let mut listeners = Vec::new();
        for (index, identity) in certs.nodes.into_iter().enumerate() {
            let mut node_config = NodeConfig {
                root: temp.path().join(format!("node-{index}")),
                partition: config.partition_config(1, index as u32),
                shape_yaml: shape.to_yaml().unwrap(),
                wal_member_read_policy: Default::default(),
                wal_prewrite: false,
                live_target: None,
            };
            configure_node(&mut node_config);
            let mut host_config = owner_host_config(node_config.root);
            host_config.wal_member_read_policy = node_config.wal_member_read_policy;
            host_config.wal_prewrite = node_config.wal_prewrite;
            let host = open_live_fixture_host(host_config.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            config.endpoints.push(RemoteEndpoint {
                partition: index as u32,
                address: listener.local_addr().unwrap().to_string(),
                server_name: identity.server_name.clone(),
            });
            let tls = TlsFiles {
                transport: Default::default(),
                ca: certs.ca.clone(),
                cert: identity.certificate,
                key: identity.private_key,
                server_name: identity.server_name,
            };
            listeners.push((tls.clone(), listener.try_clone().unwrap()));
            let serving = Arc::clone(&host);
            let stop = Arc::clone(&shutdown);
            servers.push(thread::spawn(move || {
                serving.serve(listener, tls, limits, stop)
            }));
            hosts.push(host);
            host_configs.push(host_config);
        }
        authority_lifecycle::provision_for_test(
            &temp.path().join("authority"),
            &shape,
            &mut config,
        )
        .unwrap();
        let database = config.storage.database;
        let mut nodes = Vec::new();
        let mut startups = Vec::new();
        for (host, (tls, listener)) in hosts.iter().zip(listeners) {
            let node = host.database(&database).unwrap();
            startups.push((node.config_for_test(), tls, listener));
            nodes.push(node);
        }
        Self {
            config,
            shape,
            nodes,
            hosts,
            shutdown,
            servers,
            startups,
            host_configs,
            temp,
            limits,
            pool_budget: None,
        }
    }

    /// A fixture whose coordinator pool uses an injected initiator device
    /// budget, so a test can exercise the archive budget gate before connect.
    pub(super) fn new_with_budget(
        owner_count: usize,
        max_batches: usize,
        shape: KeyShape,
        group_max_batches: u32,
        configure: impl FnOnce(&mut RemoteDatabaseConfig),
        configure_node: impl Fn(&mut NodeConfig),
        budget: crate::distributed::nvmeof::live_pool::ControllerResourceBudget,
    ) -> Self {
        let mut fixture = Self::new_with_root(
            tempdir::TempDir::new("remote-pipeline-mtls").unwrap(),
            owner_count,
            max_batches,
            shape,
            group_max_batches,
            configure,
            configure_node,
        );
        fixture.pool_budget = Some(budget);
        fixture
    }

    pub(super) fn authority(&self) -> PathBuf {
        self.temp.path().join("authority")
    }

    /// The provisioned database directory, also available after owner stop.
    pub(super) fn owner_database_root(&self, owner: usize) -> &Path {
        &self.startups[owner].0.root
    }

    /// Stop serving and release every owner host: the next restart sees only the durable image.
    pub(super) fn stop_owners(&mut self) {
        self.shutdown.stop();
        for server in self.servers.drain(..) {
            server.join().unwrap().unwrap();
        }
        self.nodes.clear();
        self.hosts.clear();
    }

    /// Reopen every stopped owner with its commissioned fixture target.
    pub(super) fn restart_owners(&mut self) -> Result<(), TcpError> {
        self.shutdown = Arc::new(ServeShutdown::new()?);
        let database = self.config.storage.database;
        let limits = self.limits;
        for (host_config, (_, tls, listener)) in self.host_configs.iter().zip(&self.startups) {
            let host = open_live_fixture_host(host_config.clone())?;
            let node = host.database(&database).ok_or_else(|| {
                TcpError::with_kind(
                    std::io::ErrorKind::NotFound,
                    "restarted owner host lost the database",
                )
            })?;
            let serving = host.clone();
            let tls = tls.clone();
            let listener = listener.try_clone()?;
            let stop = self.shutdown.clone();
            self.servers.push(thread::spawn(move || {
                serving.serve(listener, tls, limits, stop)
            }));
            self.hosts.push(host);
            self.nodes.push(node);
        }
        Ok(())
    }

    pub(super) fn open(&self) -> RemoteDatabase {
        self.try_open_with(self.config.clone()).unwrap()
    }

    /// Open the fixture authority with `config` through the ordinary-file
    /// live fixture: recovery and every later live read and write use it.
    pub(super) fn try_open_with(
        &self,
        config: RemoteDatabaseConfig,
    ) -> Result<RemoteDatabase, LocalDbError> {
        let path = self.temp.path().join("authority");
        match self.pool_budget {
            Some(budget) => RemoteDatabase::open_local_live_fixture_with_budget(
                &path,
                &self.shape,
                config,
                budget,
            ),
            None => RemoteDatabase::open_local_live_fixture(&path, &self.shape, config),
        }
    }

    /// Fence owner `node` to `epoch` over a fresh authenticated control
    /// session, as a competing authority would. An authority worker's leased
    /// session may own its single control exchange, so tests do not fence
    /// through it.
    pub(super) fn fence_owner(&self, node: usize, epoch: u64) {
        let endpoint = &self.config.endpoints[node];
        let mut tls = self.config.tls.clone();
        tls.server_name = endpoint.server_name.clone();
        let mut client = Client::connect(
            &endpoint.address,
            &tls,
            PROGRESS_CAP,
            self.config.partition_config(1, endpoint.partition),
            &self.shape,
        )
        .unwrap();
        client.fence_to(epoch, Vec::new()).unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.shutdown.stop();
        for server in self.servers.drain(..) {
            let result = server.join();
            if !thread::panicking() {
                assert!(result.unwrap().is_ok(), "storage listener failed");
            }
        }
    }
}

fn metrics() -> Arc<Metrics> {
    Metrics::new_in_enabled(&prometheus::Registry::new(), false)
}

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn value(db: &mut RemoteDatabase, key: u32) -> Option<Vec<u8>> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .unwrap()
        .map(|v| v.to_vec())
}

/// A cut above every version of every epoch: the index holds only published
/// batches, so a lookup at it answers "what is indexed now", including a batch
/// the publication cut has not yet covered.
pub(super) fn newest_cut() -> BatchVersion {
    BatchVersion {
        epoch: u64::MAX,
        sequence: u64::MAX,
    }
}

/// Every row of `ks` visible at the publication cut, as `(full key, value)`:
/// a native-style index walk whose entries are resolved through the value
/// path, with tombstones (and entries the owner no longer holds) skipped, as
/// the Sui iterator's `next_entry` does.
pub(super) fn live_rows(db: &RemoteDatabase, ks: KeySpace) -> Vec<(Bytes, Bytes)> {
    let table = &db.core.table;
    let cut = table.current();
    let mut caches = IndexIterCaches::new();
    let mut cell = table.ks_desc(ks).first_cell();
    let mut previous = None;
    let mut rows = Vec::new();
    while let Some(entry) = table
        .next_entry(ks, cell, previous, &None, false, &mut caches, Some(cut))
        .unwrap()
    {
        let key = entry.key.clone();
        let row = match entry.value {
            // The walk is latched, and a latched walk never consults the value
            // LRU; a resident answer would be a regression of that native rule.
            ResolvedValue::Resident { .. } => {
                panic!("a latched walk answered from the value cache")
            }
            ResolvedValue::Position(position) => db
                .reader
                .read_entry_with_resolve(
                    ks,
                    &key,
                    position,
                    || Ok(table.get(ks, &key, cut)?.map(ResolvedValue::Position)),
                    true,
                )
                .unwrap(),
        };
        rows.extend(row);
        cell = entry
            .cell
            .expect("an index entry names the cell it was found in");
        previous = Some(entry.key);
    }
    rows
}

/// Every index entry of `ks` at `cut` in walk order: `(reduced key, position)`,
/// the index level of the Sui iterator without any value fetch.
pub(super) fn index_entries(
    table: &HybridTable,
    ks: KeySpace,
    cut: BatchVersion,
) -> Vec<(Bytes, VersionPosition)> {
    let mut caches = IndexIterCaches::new();
    let mut cell = table.ks_desc(ks).first_cell();
    let mut previous = None;
    let mut entries = Vec::new();
    while let Some(entry) = table
        .next_entry(ks, cell, previous, &None, false, &mut caches, Some(cut))
        .unwrap()
    {
        cell = entry
            .cell
            .expect("an index entry names the cell it was found in");
        previous = Some(entry.key.clone());
        let ResolvedValue::Position(position) = entry.value else {
            panic!("a latched walk answered from the value cache");
        };
        entries.push((entry.key, position));
    }
    entries
}

/// The value of `key` visible at `cut`, resolved through the production value
/// path: the index names a position at the cut, the reader fetches the member
/// (tombstones and absent keys read as `None`).
pub(super) fn read_at_cut(
    db: &ConcurrentRemoteDatabase,
    ks: KeySpace,
    key: &[u8],
    cut: BatchVersion,
) -> Result<Option<Bytes>, LocalDbError> {
    let table = db.hybrid_table();
    let Some(position) = table.get(ks, key, cut)? else {
        return Ok(None);
    };
    let reader = db.value_reader();
    let resolve = || Ok(table.get(ks, key, cut)?.map(ResolvedValue::Position));
    let row = reader.read_entry_with_resolve(ks, key, position, resolve, true)?;
    Ok(row.map(|(_, value)| value))
}

/// Wait until the owner worker has processed every expected receipt under
/// writer→publisher: published, handed to its caller, or held behind a range. Workers publish on their own thread; there is no authority
/// completion route left to consume.
fn settle_publication(db: &RemoteDatabase, expected: &[u64]) {
    // Progress wait on the owner receipts, not a timing measurement (TST-9).
    let deadline = Instant::now() + PROGRESS_CAP;
    for &sequence in expected {
        while !db.core.publication_settled(sequence) {
            db.core.ensure_healthy().expect("owner append failed");
            assert!(
                Instant::now() < deadline,
                "owner receipts were not processed"
            );
            thread::yield_now();
        }
    }
}

/// Wait until the actor finished the insert of `sequence` (progress wait, not
/// a timing measurement): a live read of its members is then valid.
fn settle_publication_sequence(db: &RemoteDatabase, epoch: u64, sequence: u64) {
    let version = BatchVersion { epoch, sequence };
    let deadline = Instant::now() + PROGRESS_CAP;
    while !db.core.is_published(version) {
        db.core
            .ensure_healthy()
            .expect("the publication actor failed");
        assert!(
            Instant::now() < deadline,
            "batch {sequence} was not published"
        );
        thread::yield_now();
    }
}

/// Validate each real owner receipt (exact version and owner, strictly
/// increasing physical owner stream) and return the worker's exact formed
/// groups, which must cover `expected` exactly. Leased workers can merge
/// WorkerItems; this RPC fixture forms one group per WorkerItem.
pub(super) fn complete_owner(db: &RemoteDatabase, owner: usize, expected: &[u64]) -> Vec<Vec<u64>> {
    settle_publication(db, expected);
    let partition = db.core.config.endpoints[owner].partition;
    let receipts: Vec<_> = expected
        .iter()
        .map(|&sequence| {
            let receipt = db
                .core
                .durable_receipt(sequence)
                .expect("processed generation retains its receipt");
            assert_eq!(
                receipt.appended().version(),
                BatchVersion {
                    epoch: db.epoch(),
                    sequence
                }
            );
            assert_eq!(receipt.appended().address().partition, partition);
            receipt
        })
        .collect();
    for pair in receipts.windows(2) {
        let earlier = pair[0].appended().address();
        let later = pair[1].appended().address();
        assert!(
            (earlier.segment_generation, earlier.offset) < (later.segment_generation, later.offset),
            "correlated callback order must not reorder the physical owner stream"
        );
    }
    let mut groups: Vec<Vec<u64>> = db.core.clients[owner]
        .accounting
        .formed_groups
        .lock()
        .iter()
        .filter(|group| group.iter().any(|sequence| expected.contains(sequence)))
        .cloned()
        .collect();
    groups.sort_unstable_by_key(|group| group[0]);
    assert_eq!(
        groups.iter().flatten().copied().collect::<Vec<_>>(),
        expected
    );
    groups
}

/// Publication finalization (slot return, Admission release) follows the
/// published-floor notification, so tests settle before asserting zero.
fn settle(db: &RemoteDatabase) {
    db.core.wait_settled().unwrap();
}

/// Waits until the publication tail of `batches` batches is complete, counted
/// from the open of `core`. The publisher wakes the caller and releases the
/// batch's charge before it records the retry
/// receipt, retires the operation id and warms the read cache, so `drain`,
/// `wait_settled` and `wait_unpublished` do not cover those steps. The warm is
/// the last step and counts itself.
pub(super) fn wait_publication_tails(core: &write_core::core::WriteCore, batches: u64) {
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        let finished = core.test_hooks.lock().warmed_batches;
        if finished >= batches {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "publication tail finished for {finished} of {batches} batches"
        );
        thread::yield_now();
    }
}

/// Wait until exactly `batches` admitted generations still hold their
/// partition charge. The other generations have their outcome, but their
/// publication tail can still run (see `wait_publication_tails`).
fn wait_unpublished(db: &RemoteDatabase, batches: usize) {
    assert!(
        db.core
            .admission
            .wait_charges(Instant::now() + PROGRESS_CAP, |charges| charges
                .partition_batches
                == batches),
        "publication finalization did not complete"
    );
}

/// `OwnerQueue::snapshot` is stable only while the worker cannot drain the
/// queue, so this holds the owner's client lock.
fn queue_snapshot(db: &RemoteDatabase, owner: usize) -> (u64, u64, Vec<(u64, u64, usize)>) {
    let worker = &db.core.clients[owner];
    let _client = worker.client.lock();
    worker.queue.snapshot()
}

fn worker_groups(db: &RemoteDatabase, owner: usize) -> usize {
    db.core.clients[owner]
        .accounting
        .groups
        .load(Ordering::Relaxed)
}

fn worker_bytes(db: &RemoteDatabase, owner: usize) -> usize {
    db.core.clients[owner]
        .accounting
        .bytes
        .load(Ordering::Relaxed)
}

/// Exact worker transport charge for groups whose members have not yet
/// published (their canonical payload is still retained by the slot).
fn assert_worker_bytes(db: &RemoteDatabase, owner: usize, groups: usize, sequences: &[u64]) {
    let batch_bytes: usize = sequences
        .iter()
        .map(|&sequence| {
            db.core
                .pending_encoded_len(sequence)
                .expect("unpublished generation retains its payload")
                + 64
        })
        .sum();
    assert_eq!(worker_bytes(db, owner), groups * 64 + batch_bytes);
    assert!(worker_bytes(db, owner) <= super::super::tcp::APPEND_SESSION_BYTES - 64 * 1024);
}

/// Observe submitted frames, not worker-local queued groups. Persistence
/// is explicitly paused by the caller, so the expected count cannot retire.
fn wait_for_flights(db: &RemoteDatabase, owner: usize, expected: usize) {
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        // Frames, not the page writes that carry them.
        let flights = db.core.clients[owner].client.lock().leased_test_slots_len();
        assert!(
            flights <= expected,
            "worker exceeded its exact flight window"
        );
        if flights == expected {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "worker did not submit its ready groups"
        );
        thread::yield_now();
    }
}

#[test]
fn full_groups_dispatch_before_drain_on_five_nodes_and_recover_exact_state() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    // Hold every connection before any append is enqueued. This proves a
    // bounded per-node window dispatches groups without waiting for a reply.
    let connections: Vec<_> = db
        .core
        .clients
        .iter()
        .map(|worker| Arc::clone(&worker.client))
        .collect();
    let held: Vec<_> = connections
        .iter()
        .map(|connection| connection.lock())
        .collect();
    for key in 0..32u32 {
        on_owner(key % 5, || db.submit(vec![put(key, key as u8)])).unwrap();
    }
    let queued: Vec<_> = db
        .core
        .clients
        .iter()
        .map(|worker| worker.queue.snapshot())
        .collect();
    let before = (
        db.core
            .clients
            .iter()
            .map(|worker| worker.accounting.formed.load(Ordering::Relaxed))
            .sum::<u64>(),
        (0..5).map(|owner| worker_groups(&db, owner)).sum::<usize>(),
        (0..5).map(|owner| worker_bytes(&db, owner)).sum::<usize>(),
        db.core.published_next(),
        db.core.admission.charges(),
    );
    drop(held);
    // Group formation now runs under each worker's client lock: all 32
    // batches are READY, but no WorkerItem or transport flight exists yet.
    assert_eq!((before.0, before.1, before.2), (0, 0, 0));
    for (owner, (head, next, entries)) in queued.iter().enumerate() {
        let expected: Vec<_> = (0..32u64).filter(|seq| *seq % 5 == owner as u64).collect();
        assert_eq!((*head, *next), (1, expected.len() as u64 + 1));
        assert_eq!(
            *entries,
            expected
                .iter()
                .enumerate()
                .map(|(offset, &seq)| (offset as u64 + 1, seq, 1))
                .collect::<Vec<_>>()
        );
    }
    assert_eq!(before.3, 0);
    // Each allocated generation keeps its request, bytes, slot and partition
    // charges until published.
    assert_eq!(before.4.requests, 32);
    assert!(before.4.bytes > 0);
    assert_eq!(before.4.slots, 32);
    assert_eq!(before.4.partition_batches, 32);
    // Owner populations are 7,7,6,6,6; max_batches=2 yields exactly
    // 4+4+3+3+3=17 WorkerItems, including the two one-member tails.
    for owner in 0..5 {
        let sequences: Vec<_> = (0..32u64).filter(|seq| *seq % 5 == owner as u64).collect();
        let expected: Vec<_> = sequences.chunks(2).map(<[u64]>::to_vec).collect();
        assert_eq!(complete_owner(&db, owner, &sequences), expected);
        assert_eq!(
            db.core.clients[owner]
                .accounting
                .formed
                .load(Ordering::Relaxed),
            expected.len() as u64
        );
    }
    db.drain().unwrap();
    settle(&db);
    assert_eq!(db.core.published_next(), 32);
    let charges = db.core.admission.charges();
    assert_eq!((charges.slots, charges.bytes), (0, 0));
    for key in 0..32u32 {
        assert_eq!(value(&mut db, key), Some(vec![key as u8; 32]));
    }
    // Repeated immutable references become cache hits after complete verification.
    // Prime immediately before the assertion: set-associative cache collisions
    // during the preceding 32-key scan are legal and must not make this flaky.
    assert_eq!(value(&mut db, 0), Some(vec![0; 32]));
    let hits = db.read_cache_stats().hits;
    assert_eq!(value(&mut db, 0), Some(vec![0; 32]));
    assert!(db.read_cache_stats().hits > hits);
    let checkpoint = db.checkpoint().unwrap();
    on_owner(3, || {
        db.write_batch(vec![
            put(0, 99),
            Mutation::Delete {
                keyspace: KeySpace(0),
                key: 1u32.to_be_bytes().to_vec().into(),
            },
        ])
    })
    .unwrap();
    assert_eq!(value(&mut db, 0), Some(vec![99; 32]));
    assert_eq!(value(&mut db, 1), None);
    for key in [0u32, 1] {
        assert_eq!(
            db.get_at(KeySpace(0), &key.to_be_bytes(), &checkpoint)
                .unwrap()
                .unwrap()
                .as_ref(),
            vec![key as u8; 32].as_slice()
        );
    }
    // The walk is cut at the publication watermark, which may lag an
    // acknowledged write.
    db.drain().unwrap();
    assert_eq!(live_rows(&db, KeySpace(0)).len(), 31);
    db.shutdown().unwrap();
    drop(db);
    // Client clones keep the live connection registry (and its lock) alive.
    drop(connections);
    let mut reopened = fixture.open();
    assert_eq!(reopened.epoch(), 2);
    assert_eq!(value(&mut reopened, 0), Some(vec![99; 32]));
    assert_eq!(value(&mut reopened, 1), None);
    for key in 2..32u32 {
        assert_eq!(value(&mut reopened, key), Some(vec![key as u8; 32]));
    }
    reopened.shutdown().unwrap();
}

#[test]
fn sparse_publication_retains_bounded_window_until_earlier_prefix_publishes() {
    let mut fixture = Fixture::new();
    fixture.config.max_pending_batches = 4;
    fixture.config.fixed_window = true;
    let mut db = fixture.open();
    let blocked = Arc::clone(&db.core.clients[0].client);
    let guard = blocked.lock();
    let later_connection = Arc::clone(&db.core.clients[1].client);
    let later_guard = later_connection.lock();
    on_owner(0, || db.submit(vec![put(0, 1)])).unwrap();
    on_owner(0, || db.submit(vec![put(1, 2)])).unwrap();
    on_owner(1, || db.submit(vec![put(2, 3)])).unwrap();
    on_owner(1, || db.submit(vec![put(3, 4)])).unwrap();
    let credits = db.core.admission.charges();
    // The two later READY batches form one WorkerItem only after their
    // owner's lock is released; they are not authority-dispatched groups.
    assert_eq!(
        db.core.clients[1].queue.snapshot(),
        (1, 3, vec![(1, 2, 1), (2, 3, 1)])
    );
    assert_eq!(worker_groups(&db, 1), 0);
    assert_eq!(worker_bytes(&db, 1), 0);
    drop(later_guard);
    assert_eq!(complete_owner(&db, 1, &[2, 3]), vec![vec![2, 3]]);
    wait_unpublished(&db, 2);
    let prefix = db.core.published_next();
    let pending = db.core.admission.charges();
    let retained = db.core.retained_slots();
    let unpublished = db.core.unresolved_slots();
    let later_value = db.get(KeySpace(0), &2u32.to_be_bytes());
    let excess = on_owner(2, || db.submit(vec![put(4, 5)]));
    let next = db.core.next_sequence();
    let healthy = db.core.ensure_healthy().is_ok();
    drop(guard);
    // Published batches return their slot charge once the unresolved prefix
    // advances, so the bounded window stays fully charged until then.
    assert_eq!(credits.slots, 4);
    assert_eq!(prefix, 0);
    assert_eq!(pending.slots, 4);
    assert_eq!(retained, 4);
    assert_eq!(unpublished, 2);
    // Native visibility: the completed later batch is inserted, so a live read
    // sees it while the blocked first owner keeps the prefix below it (the
    // prefix view is covered in `scenario_tests/visibility.rs`).
    assert_eq!(
        later_value.unwrap().unwrap().as_ref(),
        &[3; 32],
        "native: the independent batch is readable beyond the blocked prefix"
    );
    assert!(excess.is_err());
    assert_eq!(next, 4);
    assert!(healthy);
    db.drain().unwrap();
    settle(&db);
    assert_eq!(db.core.published_next(), 4);
    let charges = db.core.admission.charges();
    assert_eq!((charges.bytes, charges.slots), (0, 0));
    assert_eq!(db.core.retained_slots(), 0);
    assert_eq!(db.core.unresolved_slots(), 0);
    wait_publication_tails(&db.core, 4);
    assert_eq!(value(&mut db, 2), Some(vec![3; 32]));
    on_owner(2, || db.submit(vec![put(4, 5)])).unwrap();
    db.drain().unwrap();
    assert_eq!(value(&mut db, 4), Some(vec![5; 32]));
    db.shutdown().unwrap();
}

/// Batches that share keys publish as soon as they are durable, while an earlier
/// one of those keys is still held on its owner; after the release every key
/// keeps its newest write.
#[test]
fn conflicting_and_transitive_batches_publish_at_once_and_keep_the_newest() {
    for transitive in [false, true] {
        let fixture = Fixture::new();
        let mut db = fixture.open();
        let connection = Arc::clone(&db.core.clients[0].client);
        let held = connection.lock();
        let first = on_owner(0, || db.submit(vec![put(0, 1)])).unwrap();
        let middle = if transitive {
            vec![put(0, 2), put(1, 2), put(1, 3)]
        } else {
            vec![Mutation::Delete {
                keyspace: KeySpace(0),
                key: 0u32.to_be_bytes().to_vec().into(),
            }]
        };
        let second = on_owner(1, || db.submit(middle)).unwrap();
        let last_key = if transitive { 1 } else { 0 };
        let third = on_owner(2, || db.submit(vec![put(last_key, 4)])).unwrap();
        for sequence in [second.sequence, third.sequence] {
            settle_publication_sequence(&db, db.epoch(), sequence);
        }
        let newest = |db: &mut RemoteDatabase| {
            if transitive {
                assert_eq!(value(db, 0), Some(vec![2; 32]), "second");
                assert_eq!(value(db, 1), Some(vec![4; 32]), "third");
            } else {
                assert_eq!(value(db, 0), Some(vec![4; 32]), "third");
            }
        };
        assert!(!db.core.is_published(first), "the first batch is held");
        newest(&mut db);
        drop(held);
        db.drain().unwrap();
        settle(&db);
        newest(&mut db);
        assert_eq!(db.core.retained_slots(), 0);
        assert_eq!(db.core.unresolved_slots(), 0);
        db.shutdown().unwrap();
    }
}

/// Two full keys with one reduction are one index key: the newer write applies
/// while the older is held and stays after it, as single-node.
#[test]
fn distinct_keys_with_same_native_reduction_keep_the_newer_write() {
    use crate::key_shape::{KeyIndexing, KeySpaceConfig};
    let shape = KeyShape::new_single_config_indexing(
        KeyIndexing::Reduction(8, 0..4),
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new(),
    );
    let fixture = Fixture::new_with_shape(128, shape);
    let mut db = fixture.open();
    let connection = Arc::clone(&db.core.clients[0].client);
    let held = connection.lock();
    let mutation = |key: [u8; 8], value: u8| Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_vec().into(),
        value: vec![value; 32].into(),
    };
    let first_key = [0, 0, 0, 1, 0, 0, 0, 1];
    let second_key = [0, 0, 0, 1, 0, 0, 0, 2];
    on_owner(0, || db.submit(vec![mutation(first_key, 1)])).unwrap();
    let second = on_owner(1, || db.submit(vec![mutation(second_key, 2)])).unwrap();
    settle_publication_sequence(&db, db.epoch(), second.sequence);
    let read = |db: &mut RemoteDatabase, key: [u8; 8]| db.get(KeySpace(0), &key).unwrap();
    assert_eq!(
        read(&mut db, second_key).unwrap().as_ref(),
        &[2; 32],
        "the newer write is readable while the older is held"
    );
    drop(held);
    db.drain().unwrap();
    assert_eq!(read(&mut db, second_key).unwrap().as_ref(), &[2; 32]);
    assert!(
        read(&mut db, first_key).is_none(),
        "the older write of the reduction never wins"
    );
    db.shutdown().unwrap();
}

#[test]
fn lost_append_response_blocks_cached_reads_and_reopen_recovers_uncertain_group() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    on_owner(0, || db.submit(vec![put(0, 1)])).unwrap();
    on_owner(0, || db.submit(vec![put(1, 2)])).unwrap();
    db.drain().unwrap();
    assert_eq!(value(&mut db, 0), Some(vec![1; 32]));
    assert_eq!(value(&mut db, 0), Some(vec![1; 32]));
    assert!(db.read_cache_stats().hits > 0);
    assert_eq!(db.core.published_next(), 2);
    // The owner-2 frame reaches its WAL file but its completion reports EIO:
    // the outcome is unknown to the authority, as for a lost reply.
    let connection = Arc::clone(&db.core.clients[2].client);
    let mut held = connection.lock();
    held.leased_test_fail_write(-libc::EIO);
    let version = on_owner(2, || db.submit(vec![put(2, 3)])).unwrap();
    on_owner(2, || db.submit(vec![put(3, 4)])).unwrap();
    drop(held);
    assert!(db.drain().is_err());
    assert!(db.core.ensure_healthy().is_err());
    assert_eq!(db.core.published_next(), 2);
    // UNKNOWN generations never return their slot charge.
    let charges = db.core.admission.charges();
    assert!(charges.slots > 0);
    // A verified hot-cache record cannot let an unhealthy authority keep serving.
    let hits = db.read_cache_stats().hits;
    assert!(db.get(KeySpace(0), &0u32.to_be_bytes()).is_err());
    assert_eq!(db.read_cache_stats().hits, hits);
    assert!(on_owner(2, || db.submit(vec![put(2, 3)])).is_err());
    assert!(db.shutdown().is_err());
    drop(db);
    // A client clone keeps the live connection registry (and its lock) alive.
    drop(connection);
    let mut reopened = fixture.open();
    for key in 0..4u32 {
        assert_eq!(value(&mut reopened, key), Some(vec![key as u8 + 1; 32]));
    }
    // The lost reply's version belongs to the old epoch: a write after the
    // reopen takes a version of the new one and appends its frame once.
    let written = on_owner(2, || reopened.submit(vec![put(2, 33)])).unwrap();
    assert!(
        written.epoch > version.epoch,
        "a write after reopen must take a new epoch: {written:?} vs {version:?}"
    );
    reopened.drain().unwrap();
    assert_eq!(reopened.stats().admitted_batches, 1);
    assert_eq!(reopened.pipeline_stats().append_requests, 1);
    assert_eq!(value(&mut reopened, 2), Some(vec![33; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn observed_stale_epoch_read_stops_authority_before_any_later_cache_hit() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    on_owner(0, || db.submit(vec![put(0, 1)])).unwrap();
    // Key 1 lives on another owner: on the leased route a read is uncached
    // (needs an owner exchange) only while its file grant is not cached, and
    // reading key 0 below caches owner 0's grant.
    on_owner(1, || db.submit(vec![put(1, 2)])).unwrap();
    db.drain().unwrap();
    // A late warm from publication would cache key 1 again after the clear.
    wait_publication_tails(&db.core, 2);
    db.clear_read_cache();
    assert_eq!(value(&mut db, 0), Some(vec![1; 32]));
    assert_eq!(value(&mut db, 0), Some(vec![1; 32]));
    assert!(db.read_cache_stats().hits > 0);

    // Simulate a competing authority becoming known to this storage node. The
    // authority has no background lease protocol: this test begins its safety
    // assertion when an uncached read actually observes that its epoch is stale.
    let next_epoch = db.epoch() + 1;
    fixture.fence_owner(1, next_epoch);
    assert!(db.get(KeySpace(0), &1u32.to_be_bytes()).is_err());
    assert!(db.core.ensure_healthy().is_err());
    let hits = db.read_cache_stats().hits;
    assert!(db.get(KeySpace(0), &0u32.to_be_bytes()).is_err());
    assert_eq!(db.read_cache_stats().hits, hits);
    assert!(db.shutdown().is_err());
}

#[test]
fn drain_refills_a_ready_node_while_the_first_logical_group_is_stalled() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let first_connection = Arc::clone(&db.core.clients[0].client);
    let later_connection = Arc::clone(&db.core.clients[1].client);
    let first_guard = first_connection.lock();
    let later_guard = later_connection.lock();
    for key in 0..6u32 {
        let node = if key < 2 { 0 } else { 1 };
        on_owner(node, || db.submit(vec![put(key, key as u8)])).unwrap();
    }
    assert_eq!(
        db.core.clients[0].queue.snapshot(),
        (1, 3, vec![(1, 0, 1), (2, 1, 1)])
    );
    assert_eq!(
        db.core.clients[1].queue.snapshot(),
        (1, 5, vec![(1, 2, 1), (2, 3, 1), (3, 4, 1), (4, 5, 1)])
    );
    assert_eq!((worker_groups(&db, 0), worker_groups(&db, 1)), (0, 0));
    assert_eq!(db.core.published_next(), 0);
    drop(later_guard);
    // The worker drains both ready pairs without an authority refill pass.
    // Owner 0 is still locked throughout both real completion callbacks.
    assert_eq!(
        complete_owner(&db, 1, &[2, 3, 4, 5]),
        vec![vec![2, 3], vec![4, 5]]
    );
    assert_eq!(
        db.core.clients[1].accounting.formed.load(Ordering::Relaxed),
        2
    );
    assert_eq!(db.core.published_next(), 0);
    // Native visibility: a batch is readable once its own insert completes, as
    // native applies each write at insert time, so these durable batches behind
    // the unresolved prefix are visible while the first logical group is still
    // held (see `write_core/scenario_tests/visibility.rs`).
    let epoch = db.epoch();
    for sequence in 2..6u64 {
        settle_publication_sequence(&db, epoch, sequence);
    }
    for key in 2..6u32 {
        assert_eq!(value(&mut db, key), Some(vec![key as u8; 32]));
    }
    let (entered, entering) = mpsc::sync_channel(1);
    db.core.test_hooks.lock().drain_wait_entered = Some(entered);
    let (finished, completion) = mpsc::sync_channel(1);
    let drainer = thread::spawn(move || {
        let result = db.drain();
        assert!(finished.send((db, result)).is_ok());
    });
    // The signal comes from drain's unresolved-work completion wait, not
    // thread startup. Owner 0 remains locked throughout this observation.
    entering.recv_timeout(PROGRESS_CAP).unwrap();
    assert!(
        matches!(completion.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "drain must not acknowledge beyond the unresolved prefix"
    );
    drop(first_guard);
    let (mut db, result) = completion.recv_timeout(PROGRESS_CAP).unwrap();
    drainer.join().unwrap();
    result.unwrap();
    assert_eq!(db.core.published_next(), 6);
    settle(&db);
    let charges = db.core.admission.charges();
    assert_eq!((charges.bytes, charges.slots), (0, 0));
    for key in 0..6u32 {
        assert_eq!(value(&mut db, key), Some(vec![key as u8; 32]));
    }
    db.shutdown().unwrap();
}

#[test]
fn lone_worker_append_keeps_durability_and_unknown_response_recovery_rules() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    let first_version = on_owner(0, || db.write_batch(vec![put(0, 17)])).unwrap();
    // Acquire the worker lock after the callback before sampling released
    // transport credits; receipt delivery can precede GroupCompletion::drop.
    let connection = Arc::clone(&db.core.clients[0].client);
    let settled = connection.lock();
    // A lone batch uses the same worker queue and one-member WorkerItem as
    // every other write; the removed direct authority path has no counter.
    assert_eq!(
        db.core.clients[0].accounting.formed.load(Ordering::Relaxed),
        1
    );
    assert_eq!(db.core.clients[0].queue.snapshot(), (2, 2, vec![]));
    assert_eq!(worker_groups(&db, 0), 0);
    assert_eq!(worker_bytes(&db, 0), 0);
    settle(&db);
    let charges = db.core.admission.charges();
    assert_eq!((charges.bytes, charges.slots), (0, 0));
    assert_eq!(db.core.published_next(), 1);
    assert!(db.core.ensure_healthy().is_ok());
    drop(settled);
    assert_eq!(value(&mut db, 0), Some(vec![17; 32]));
    assert_eq!(value(&mut db, 0), Some(vec![17; 32]));
    assert!(db.read_cache_stats().hits > 0);

    // An unknown worker write outcome (frame written, completion EIO) cannot
    // refund the batch or keep cached reads serving, exactly as for a
    // multi-member frame.
    db.core.clients[1]
        .client
        .lock()
        .leased_test_fail_write(-libc::EIO);
    let uncertain_version = on_owner(1, || db.submit(vec![put(1, 231)])).unwrap();
    assert_eq!(
        db.core.clients[0].accounting.formed.load(Ordering::Relaxed),
        1
    );
    let error = db.drain().unwrap_err();
    assert_eq!(error.uncertain_version, Some(uncertain_version));
    assert_eq!(
        db.core.clients[1].accounting.formed.load(Ordering::Relaxed),
        1
    );
    assert!(db.core.ensure_healthy().is_err());
    assert_eq!(db.core.published_next(), 1);
    // UNKNOWN retains publication/admission charges; the worker has consumed
    // owner generation 1 into its failed frame.
    assert_eq!(queue_snapshot(&db, 1), (2, 2, vec![]));
    let charges = db.core.admission.charges();
    assert!(charges.slots > 0);
    let hits = db.read_cache_stats().hits;
    assert!(db.get(KeySpace(0), &0u32.to_be_bytes()).is_err());
    assert_eq!(db.read_cache_stats().hits, hits);
    assert!(on_owner(1, || db.submit(vec![put(1, 231)])).is_err());
    assert!(db.shutdown().is_err());
    drop(db);
    // A client clone keeps the live connection registry (and its lock) alive.
    drop(connection);

    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 0), Some(vec![17; 32]));
    assert_eq!(value(&mut reopened, 1), Some(vec![231; 32]));
    // Writes after the reopen take versions of the new epoch and append their
    // own frames; draining between them keeps the two frames in separate
    // groups, so the append count shows one frame per write.
    let written = on_owner(0, || reopened.submit(vec![put(0, 18)])).unwrap();
    assert!(written.epoch > first_version.epoch, "{written:?}");
    reopened.drain().unwrap();
    assert_eq!(reopened.pipeline_stats().append_requests, 1);
    let written = on_owner(1, || reopened.submit(vec![put(1, 232)])).unwrap();
    assert!(written.epoch > uncertain_version.epoch, "{written:?}");
    reopened.drain().unwrap();
    assert_eq!(reopened.stats().admitted_batches, 2);
    assert_eq!(reopened.pipeline_stats().append_requests, 2);
    assert_eq!(value(&mut reopened, 0), Some(vec![18; 32]));
    assert_eq!(value(&mut reopened, 1), Some(vec![232; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn submit_many_preserves_order_and_complete_recovery() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    on_owner(0, || db.write_batch(vec![put(0, 7)])).unwrap();
    on_owner(2, || db.submit(vec![put(1, 8)])).unwrap();
    let window = vec![vec![put(2, 9)], vec![put(3, 10)]];
    let versions = on_owners(&[1, 3], || db.submit_many(&window)).unwrap();
    assert_eq!(
        versions.iter().map(|v| v.sequence).collect::<Vec<_>>(),
        [2, 3]
    );
    assert_eq!(db.stats().admitted_batches, 4);
    db.drain().unwrap();
    settle(&db);
    assert_eq!(db.core.admission.charges().bytes, 0);
    assert_eq!(db.core.published_next(), 4);
    for key in 0..4 {
        assert_eq!(value(&mut db, key), Some(vec![key as u8 + 7; 32]));
    }
    db.shutdown().unwrap();
    drop(db);
    let mut reopened = fixture.open();
    for key in 0..4 {
        assert_eq!(value(&mut reopened, key), Some(vec![key as u8 + 7; 32]));
    }
    reopened.shutdown().unwrap();
}

#[test]
fn submit_many_rejects_a_late_malformed_member_without_admitting_a_prefix() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    on_owner(0, || db.write_batch(vec![put(0, 21)])).unwrap();
    let appends = db.pipeline_stats().append_requests;
    // A later malformed key fails before encoding/admission can allocate.
    assert!(
        on_owners(&[1, 3], || db.submit_many(&[
            vec![put(1, 22)],
            vec![Mutation::Put {
                keyspace: KeySpace(0),
                key: Bytes::from(vec![1]),
                value: Bytes::from(vec![2]),
            }],
        ]))
        .is_err()
    );
    assert!(db.core.ensure_healthy().is_ok());
    assert_eq!(db.core.next_sequence(), 1);
    assert_eq!(db.pipeline_stats().append_requests, appends);
    assert_eq!(db.core.admission.charges().bytes, 0);
    assert_eq!(value(&mut db, 0), Some(vec![21; 32]));
    assert_eq!(value(&mut db, 1), None);
    assert_eq!(
        on_owner(1, || db.write_batch(vec![put(1, 22)]))
            .unwrap()
            .sequence,
        1
    );
    db.shutdown().unwrap();
}

#[test]
fn preparation_budget_and_lost_reply_keep_the_existing_failure_contract() {
    let fixture = Fixture::new();
    let window = vec![vec![put(0, 41)], vec![put(1, 42)]];
    // The core's configuration is immutable: open once with the smallest byte
    // budget open accepts (one replay group per owner) and submit a window
    // whose whole-window credit exceeds it, proving rejection precedes
    // encoding and allocation.
    let mut tight = fixture.config.clone();
    tight.max_pending_bytes = tight.storage.group_limits.max_encoded_bytes * tight.endpoints.len();
    let oversized: Vec<_> = (0..64u32).map(|key| vec![put(key, 41)]).collect();
    let db = fixture.try_open_with(tight).unwrap();
    let error = on_owner(0, || db.submit_many(&oversized)).unwrap_err();
    assert!(
        error.to_string().contains("admission byte budget"),
        "{error}"
    );
    assert_eq!(db.pipeline_stats().prepare_calls, 0);
    assert_eq!(db.core.next_sequence(), 0);
    assert_eq!(db.core.retained_slots(), 0);
    db.shutdown().unwrap();
    drop(db);
    let mut db = fixture.open();
    let connection = Arc::clone(&db.core.clients[0].client);
    let mut held = connection.lock();
    held.leased_test_fail_write(-libc::EIO);
    let versions = on_owner(0, || db.submit_many(&window)).unwrap();
    drop(held);
    assert!(db.drain().is_err());
    assert!(db.core.ensure_healthy().is_err());
    assert!(db.core.admission.charges().slots > 0);
    assert!(db.get(KeySpace(0), &0u32.to_be_bytes()).is_err());
    assert!(db.shutdown().is_err());
    drop(db);
    // A client clone keeps the live connection registry (and its lock) alive.
    drop(connection);
    let mut reopened = fixture.open();
    // The same window is two new writes of a later epoch.
    let repeated = on_owner(0, || reopened.submit_many(&window)).unwrap();
    for (repeated, recorded) in repeated.iter().zip(&versions) {
        assert!(repeated.epoch > recorded.epoch);
    }
    assert_eq!(reopened.stats().admitted_batches, 2);
    assert_eq!(value(&mut reopened, 0), Some(vec![41; 32]));
    assert_eq!(value(&mut reopened, 1), Some(vec![42; 32]));
    reopened.shutdown().unwrap();
}

#[test]
fn paused_caller_does_not_stall_owner_progress_or_admit_invalid_chunk() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let connection = Arc::clone(&db.core.clients[0].client);
    let guard = connection.lock();
    for key in 0..6u32 {
        on_owner(0, || db.submit(vec![put(key, key as u8)])).unwrap();
    }
    let before = db.core.clients[0].queue.snapshot();
    assert_eq!((worker_groups(&db, 0), worker_bytes(&db, 0)), (0, 0));
    // A caller holding its grant is paused before its allocation. Owner
    // workers form and submit groups without any caller.
    let (entered, entering) = mpsc::sync_channel(1);
    let (resume, resuming) = mpsc::sync_channel(1);
    db.core.test_hooks.lock().after_grant = Some((entered, resuming));
    let paused = vec![vec![put(6, 6)]];
    // The malformed member is refused before any allocation: no member of this
    // chunk may be admitted.
    let next = vec![
        vec![put(7, 7)],
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: Bytes::from(vec![1]),
            value: Bytes::from(vec![2]),
        }],
    ];
    let endpoint = &fixture.config.endpoints[0];
    let mut tls = fixture.config.tls.clone();
    tls.server_name = endpoint.server_name.clone();
    let mut observer = Client::connect(
        &endpoint.address,
        &tls,
        PROGRESS_CAP,
        fixture.config.partition_config(1, endpoint.partition),
        &fixture.shape,
    )
    .unwrap();
    let (finished, completion) = mpsc::sync_channel(1);
    let preparer = thread::spawn(move || {
        let paused = on_owner(0, || db.submit_many(&paused));
        let invalid = on_owners(&[1, 0], || db.submit_many(&next));
        assert!(finished.send((db, paused, invalid)).is_ok());
    });
    let entered_in_time = entering.recv_timeout(PROGRESS_CAP).is_ok();
    drop(guard);
    let deadline = Instant::now() + PROGRESS_CAP;
    let refilled = loop {
        // The owner counts a leased frame when it adopts it: ask it to sync.
        observer
            .durable_progress(1, 1, 0, Duration::from_millis(100), true)
            .unwrap();
        if observer.stats().unwrap().appended_groups == 3 {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        thread::yield_now();
    };
    // Always release the explicit gate before checking assertions.
    resume.send(()).unwrap();
    let (mut db, paused, result) = completion.recv_timeout(PROGRESS_CAP).unwrap();
    preparer.join().unwrap();
    // Six READY batches wait in the owner ring; the worker forms three pairs.
    assert_eq!(
        before,
        (1, 7, (0..6).map(|seq| (seq + 1, seq, 1)).collect())
    );
    assert!(entered_in_time);
    assert!(
        refilled,
        "owner workers must make progress while a caller is paused"
    );
    assert_eq!(paused.unwrap()[0].sequence, 6);
    assert!(result.is_err());
    assert_eq!(
        db.core.next_sequence(),
        7,
        "invalid chunk cannot allocate logical slots"
    );
    assert!(db.core.ensure_healthy().is_ok());
    db.drain().unwrap();
    assert_eq!(value(&mut db, 7), None);
    for key in 0..7u32 {
        assert_eq!(value(&mut db, key), Some(vec![key as u8; 32]));
    }
    db.shutdown().unwrap();
    drop(db);
    // A client clone keeps the live connection registry (and its lock) alive.
    drop(connection);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 7), None);
    for key in 0..6u32 {
        let version = on_owner(0, || reopened.submit(vec![put(key, key as u8)])).unwrap();
        assert_eq!(version.sequence, u64::from(key));
        assert_eq!(value(&mut reopened, key), Some(vec![key as u8; 32]));
    }
    assert_eq!(reopened.stats().admitted_batches, 6);
    reopened.shutdown().unwrap();
}

/// Room for several frames in one leased extent: frames in flight together
/// must share an extent, and the default 4 KiB fragment holds a single frame.
/// The held-frame tests write frames of exactly one page, so every frame has a
/// page write of its own and a held one holds no other back.
fn frame_room(config: &mut RemoteDatabaseConfig) {
    config.storage.batch_limits.max_encoded_bytes = PAGE_BATCH_BYTES;
    config.storage.fragment_bytes = 64 * 1024;
    config.storage.wal_file_bytes = 256 * 1024;
    // Page writes of distinct frames run side by side, past the held one.
    config.target_inflight = Some(4);
}

/// The batch that fills a one-page frame behind its 8-byte header.
const PAGE_BATCH_BYTES: usize = 4096 - 8;

/// Value length of a one-record batch of `batch_bytes`: a 12-byte batch header,
/// an 8-byte record header and 8 entry bytes precede the value.
const fn value_len(batch_bytes: usize) -> usize {
    batch_bytes - 12 - 8 - 8
}

fn sized_put(key: u32, value: u8, batch_bytes: usize) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; value_len(batch_bytes)].into(),
    }
}

/// A put that is a one-page frame by itself, and the value it stores.
fn page_put(key: u32, value: u8) -> Mutation {
    sized_put(key, value, PAGE_BATCH_BYTES)
}

fn page_value(value: u8) -> Vec<u8> {
    vec![value; value_len(PAGE_BATCH_BYTES)]
}

/// Two consecutive keys whose batches fill one page frame together.
const fn pair_batch_bytes(key: u32) -> usize {
    if key.is_multiple_of(2) { 2048 } else { 2040 }
}

fn pair_value(key: u32) -> Vec<u8> {
    vec![key as u8; value_len(pair_batch_bytes(key))]
}

/// Hold owner `owner`'s first leased frame completion, so its prefix (and,
/// in frame order, every later receipt) stays unacknowledged; returns the
/// write CQEs reaped before any test frame.
fn hold_first_frame(db: &RemoteDatabase, owner: usize) -> (CompletionHold, u64) {
    let mut client = db.core.clients[owner].client.lock();
    let hold = client.leased_test_hold(HeldWrite::Frame(0));
    (hold, client.leased_test_reaped_writes())
}

/// Wait until `frames` more write CQEs were reaped on `owner`: those frames
/// are in its WAL file, held completions included.
fn wait_frames_written(db: &RemoteDatabase, owner: usize, before: u64, frames: u64) -> bool {
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        if db.core.clients[owner]
            .client
            .lock()
            .leased_test_reaped_writes()
            >= before + frames
        {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::yield_now();
    }
}

fn release_frames(db: &RemoteDatabase, owner: usize) {
    db.core.clients[owner]
        .client
        .lock()
        .leased_test_release_held();
}

#[test]
fn same_shard_window_appends_successor_before_prefix_is_durable() {
    let shape = KeyShape::new_single(4, 1, KeyType::uniform(1));
    let fixture = Fixture::new_with_config(128, shape, 2, frame_room);
    let mut db = fixture.open();
    // The first frame's completion is held: its prefix is not durable.
    let (_hold, reaped) = hold_first_frame(&db, 0);
    let connection = Arc::clone(&db.core.clients[0].client);
    let first_guard = connection.lock();
    for key in 0..2u32 {
        let put = sized_put(key, key as u8, pair_batch_bytes(key));
        on_owner(0, || db.submit(vec![put])).unwrap();
    }
    drop(first_guard);
    assert!(wait_frames_written(&db, 0, reaped, 1));
    let later_guard = connection.lock();
    for key in 2..4u32 {
        let put = sized_put(key, key as u8, pair_batch_bytes(key));
        on_owner(0, || db.submit(vec![put])).unwrap();
    }
    drop(later_guard);
    drop(connection);

    assert!(
        wait_frames_written(&db, 0, reaped, 2),
        "successor must reach the owner WAL during the stall"
    );
    let epoch = db.epoch();
    for sequence in [2u64, 3] {
        settle_publication_sequence(&db, epoch, sequence);
    }
    // Takes the client lock, so the worker turn that published those batches
    // has ended and dropped their group charge.
    wait_for_flights(&db, 0, 2);
    assert_eq!(
        worker_groups(&db, 0),
        1,
        "the later group released; only the held front group remains charged"
    );
    assert_eq!(queue_snapshot(&db, 0), (5, 5, vec![]));
    assert_worker_bytes(&db, 0, 1, &[0, 1]);
    assert_eq!(db.core.published_next(), 0);
    assert!(
        (0..2).all(|sequence| db.core.durable_receipt(sequence).is_none()),
        "the held prefix stays unconfirmed"
    );
    for sequence in [2u64, 3] {
        assert!(
            db.core.durable_receipt(sequence).is_some(),
            "later frame {sequence} confirms independently"
        );
    }
    for key in 0..2u32 {
        assert!(
            db.core
                .table
                .get(KeySpace(0), &key.to_be_bytes(), newest_cut())
                .unwrap()
                .is_none()
        );
    }
    for key in 2..4u32 {
        assert_eq!(value(&mut db, key), Some(pair_value(key)));
    }

    release_frames(&db, 0);
    assert_eq!(
        complete_owner(&db, 0, &[0, 1, 2, 3]),
        vec![vec![0, 1], vec![2, 3]]
    );
    db.drain().unwrap();
    settle(&db);
    assert_eq!(db.core.published_next(), 4);
    assert_eq!(db.core.admission.charges().slots, 0);
    for key in 0..4u32 {
        assert_eq!(value(&mut db, key), Some(pair_value(key)));
    }
    db.shutdown().unwrap();
}

/// A held frame on owner 0 must not stop a later frame on owner 0 or a frame
/// on owner 1 from being confirmed and read through the native index.
#[test]
fn held_owner_frame_does_not_block_later_or_cross_owner_confirmation() {
    let shape = KeyShape::new_single(4, 1, KeyType::uniform(1));
    let fixture = Fixture::new_with_config(128, shape, 2, frame_room);
    let mut db = fixture.open();
    let (_hold, reaped) = hold_first_frame(&db, 0);
    let held = on_owner(0, || db.submit(vec![page_put(10, 1)])).unwrap();
    assert!(wait_frames_written(&db, 0, reaped, 1));
    let later_owner = on_owner(0, || db.submit(vec![page_put(11, 2)])).unwrap();
    let other_owner = on_owner(1, || db.submit(vec![put(20, 3)])).unwrap();
    let deadline = Instant::now() + PROGRESS_CAP;
    while value(&mut db, 11).is_none() || value(&mut db, 20).is_none() {
        assert!(
            Instant::now() < deadline,
            "holder blocked confirmation: held={held:?} later={later_owner:?} other={other_owner:?} published={}",
            db.core.published_next()
        );
        thread::yield_now();
    }
    assert_eq!(value(&mut db, 11), Some(page_value(2)));
    assert_eq!(value(&mut db, 20), Some(vec![3; 32]));
    assert_eq!(value(&mut db, 10), None, "the held frame is not confirmed");
    release_frames(&db, 0);
    db.drain().unwrap();
    assert_eq!(value(&mut db, 10), Some(page_value(1)));
    db.shutdown().unwrap();
}

#[test]
fn tail_flush_dispatches_third_group_before_prior_durability() {
    let shape = KeyShape::new_single(4, 1, KeyType::uniform(1));
    let fixture = Fixture::new_with_config(128, shape, 1, frame_room);
    let mut db = fixture.open();
    let (_hold, reaped) = hold_first_frame(&db, 0);
    on_owner(0, || db.submit(vec![page_put(800, 0)])).unwrap();
    assert!(wait_frames_written(&db, 0, reaped, 1));
    on_owner(0, || db.submit(vec![page_put(801, 1)])).unwrap();
    on_owner(0, || db.submit(vec![page_put(802, 2)])).unwrap();
    let reached_owner = wait_frames_written(&db, 0, reaped, 3);
    let epoch = db.epoch();
    for sequence in [1u64, 2] {
        settle_publication_sequence(&db, epoch, sequence);
    }
    // Takes the client lock, so the worker turn that published those batches
    // has ended and dropped their group charge.
    wait_for_flights(&db, 0, 3);
    let active_groups = worker_groups(&db, 0);
    let formed_groups = db.core.clients[0].accounting.formed_groups.lock().len();
    assert_worker_bytes(&db, 0, 1, &[0]);
    let held_unconfirmed = db.core.durable_receipt(0).is_none();
    let later_confirmed =
        db.core.durable_receipt(1).is_some() && db.core.durable_receipt(2).is_some();
    let published = db.core.published_next();
    release_frames(&db, 0);
    assert!(
        reached_owner,
        "third group must reach the owner WAL while the prefix is not durable"
    );
    assert_eq!(formed_groups, 3, "three groups reached the owner");
    assert_eq!(
        active_groups, 1,
        "the later groups released; only the held front remains charged"
    );
    assert!(held_unconfirmed, "the held frame stays unconfirmed");
    assert!(later_confirmed, "later frames confirm independently");
    assert_eq!(published, 0);
    assert_eq!(
        complete_owner(&db, 0, &[0, 1, 2]),
        vec![vec![0], vec![1], vec![2]]
    );
    db.drain().unwrap();
    for key in 800..803u32 {
        assert_eq!(value(&mut db, key), Some(page_value((key - 800) as u8)));
    }
    db.shutdown().unwrap();
    drop(db);
    let mut reopened = fixture.open();
    for key in 800..803u32 {
        assert_eq!(
            value(&mut reopened, key),
            Some(page_value((key - 800) as u8))
        );
    }
    reopened.shutdown().unwrap();
}

/// The leased frame window (`live_nvme.leased_write_window`) bounds frames in
/// flight; groups beyond it stay staged in the owner queue.
#[test]
fn tail_flush_respects_bounded_leased_frame_window() {
    /// Frames behind the held page write, which counts against the window too.
    const WINDOW: usize = 4;
    let shape = KeyShape::new_single(4, 1, KeyType::uniform(1));
    let mut fixture = Fixture::new_with_config(128, shape, 1, frame_room);
    fixture.config.owner_append_occupancy = WINDOW + 1;
    fixture.config.live_nvme.leased_write_window = Some(WINDOW + 1);
    let db = fixture.open();
    let (_hold, reaped) = hold_first_frame(&db, 0);
    let count = WINDOW + 4;
    on_owner(0, || db.submit(vec![page_put(900, 0)])).unwrap();
    assert!(wait_frames_written(&db, 0, reaped, 1));
    for key in 1..count {
        on_owner(0, || db.submit(vec![page_put(900 + key as u32, key as u8)])).unwrap();
    }
    wait_for_flights(&db, 0, WINDOW);
    let submitted = db.core.clients[0]
        .client
        .lock()
        .leased_test_write_submissions()
        .len();
    let (_, next, _) = queue_snapshot(&db, 0);
    assert_eq!(submitted, WINDOW, "only the leased frame window submits");
    assert_eq!(next, count as u64 + 1);
    let epoch = db.epoch();
    for sequence in 1..WINDOW as u64 {
        settle_publication_sequence(&db, epoch, sequence);
    }
    assert_eq!(
        db.core.clients[0]
            .client
            .lock()
            .leased_test_write_submissions()
            .len(),
        WINDOW,
        "later completion releases do not widen the submitted window"
    );
    assert_eq!(
        db.core.clients[0].client.lock().leased_test_slots_len(),
        WINDOW
    );
    assert!(db.core.durable_receipt(0).is_none());
    for sequence in 1..WINDOW as u64 {
        assert!(db.core.durable_receipt(sequence).is_some());
    }
    release_frames(&db, 0);
    let sequences: Vec<_> = (0..count as u64).collect();
    assert_eq!(
        complete_owner(&db, 0, &sequences),
        sequences.iter().map(|&seq| vec![seq]).collect::<Vec<_>>()
    );
    db.drain().unwrap();
    db.shutdown().unwrap();
}

#[test]
fn large_groups_bypass_small_tail_window_but_respect_admission_cap() {
    let fixture = Fixture::new_with_config(
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        1,
        |config| {
            config.storage.batch_limits.max_encoded_bytes = 40 * 1024;
            config.storage.group_limits.max_encoded_bytes = 64 * 1024 - 8;
            config.storage.fragment_bytes = 64 * 1024;
            config.storage.wal_file_bytes = 256 * 1024;
            config.max_pending_batches = 4;
            config.fixed_window = true;
        },
    );
    let mut db = fixture.open();
    let connection = Arc::clone(&db.core.clients[0].client);
    let held = connection.lock();
    let mutations = |key: u32| {
        vec![
            Mutation::Put {
                keyspace: KeySpace(0),
                key: key.to_be_bytes().to_vec().into(),
                value: vec![key as u8; 33 * 1024].into(),
            },
            put(100 + key, key as u8),
        ]
    };
    let mut versions = Vec::new();
    for key in 0..4u32 {
        versions.push(on_owner(0, || db.submit(mutations(key))).unwrap());
    }
    // The held client prevents worker grouping. Admission still bounds four
    // whole two-key batches before any transport-side effect.
    let queued = db.core.clients[0].queue.snapshot();
    assert_eq!(
        queued,
        (1, 5, (0..4).map(|seq| (seq + 1, seq, 2)).collect())
    );
    assert_eq!((worker_groups(&db, 0), worker_bytes(&db, 0)), (0, 0));
    assert_eq!(db.core.published_next(), 0);
    let charges = db.core.admission.charges();
    let next = db.core.next_sequence();
    let error = on_owner(0, || db.submit(mutations(4))).unwrap_err();
    assert!(error.uncertain_version.is_none());
    assert!(db.core.ensure_healthy().is_ok());
    assert_eq!(db.core.next_sequence(), next);
    assert_eq!(db.core.admission.charges(), charges);
    assert_eq!(db.core.clients[0].queue.snapshot(), queued);
    for key in 0..4u32 {
        assert_eq!(value(&mut db, key), None);
        assert_eq!(value(&mut db, 100 + key), None);
    }
    drop(held);
    db.drain().unwrap();
    assert_eq!(
        db.core.clients[0].accounting.formed.load(Ordering::Relaxed),
        4
    );
    assert!(
        db.core.clients[0]
            .accounting
            .peak_groups
            .load(Ordering::Relaxed)
            <= db.core.config.owner_append_occupancy
    );
    settle(&db);
    assert_eq!(db.core.admission.charges().bytes, 0);
    assert_eq!(db.core.published_next(), 4);
    for key in 0..4u32 {
        assert_eq!(value(&mut db, key), Some(vec![key as u8; 33 * 1024]));
        assert_eq!(value(&mut db, 100 + key), Some(vec![key as u8; 32]));
    }
    db.shutdown().unwrap();
    drop(db);
    // A client clone keeps the live connection registry (and its lock) alive.
    drop(connection);
    let mut reopened = fixture.open();
    for key in 0..4u32 {
        assert_eq!(value(&mut reopened, key), Some(vec![key as u8; 33 * 1024]));
        assert_eq!(value(&mut reopened, 100 + key), Some(vec![key as u8; 32]));
        // OWNER decision (BOARD 2026-11-20, decision 2): the retry window is
        // empty after a restart, so the retry is a new write in a later epoch.
        let retried = on_owner(0, || reopened.submit(mutations(key))).unwrap();
        assert!(retried.epoch > versions[key as usize].epoch);
    }
    assert_eq!(value(&mut reopened, 4), None);
    assert_eq!(value(&mut reopened, 104), None);
    reopened.shutdown().unwrap();
}

#[test]
fn busy_owner_coalesces_staged_whole_batches_and_other_owner_progresses() {
    let fixture =
        Fixture::new_with_shape_and_group(128, KeyShape::new_single(4, 1, KeyType::uniform(1)), 4);
    let mut db = fixture.open();
    let connection = Arc::clone(&db.core.clients[0].client);
    let held = connection.lock();
    let other_connection = Arc::clone(&db.core.clients[1].client);
    let other_guard = other_connection.lock();
    let mut versions = Vec::new();
    for key in 0..11u32 {
        versions.push(
            on_owner(0, || {
                db.submit(vec![
                    put(key, key as u8),
                    put(100 + key, key as u8),
                    put(300, key as u8),
                ])
            })
            .unwrap(),
        );
    }
    for key in 0..4u32 {
        on_owner(1, || db.submit(vec![put(200 + key, key as u8)])).unwrap();
    }
    // All eleven whole batches remain READY until the worker owns its client.
    // With max_batches=4 it forms [0..4), [4..8), [8..11), not authority groups.
    assert_eq!(
        db.core.clients[0].queue.snapshot(),
        (1, 12, (0..11).map(|seq| (seq + 1, seq, 3)).collect())
    );
    assert_eq!(
        db.core.clients[1].queue.snapshot(),
        (1, 5, (11..15).map(|seq| (seq - 10, seq, 1)).collect())
    );
    assert_eq!((worker_groups(&db, 0), worker_groups(&db, 1)), (0, 0));
    assert_eq!((worker_bytes(&db, 0), worker_bytes(&db, 1)), (0, 0));
    drop(other_guard);
    assert_eq!(
        complete_owner(&db, 1, &[11, 12, 13, 14]),
        vec![vec![11, 12, 13, 14]]
    );
    assert_eq!(db.core.published_next(), 0);
    // Native visibility: the completed batch on the independent owner is
    // inserted, so it is readable while the held owner keeps the prefix below
    // it (see `drain_refills_a_ready_node_while_the_first_logical_group_is_stalled`).
    let epoch = db.epoch();
    for sequence in 11..15u64 {
        settle_publication_sequence(&db, epoch, sequence);
    }
    for key in 0..4u32 {
        assert_eq!(value(&mut db, 200 + key), Some(vec![key as u8; 32]));
    }
    for key in 0..11u32 {
        assert_eq!(value(&mut db, key), None);
        assert_eq!(value(&mut db, 100 + key), None);
    }
    assert_eq!(value(&mut db, 300), None);
    // Pause owner 0's worker before its first publication pass, then observe
    // pinned cuts while its groups publish: a batch is visible whole or not
    // at all.
    let (entered, entering) = mpsc::sync_channel(1);
    let (resume, resuming) = mpsc::sync_channel(1);
    db.core.test_hooks.lock().before_publish = Some((entered, resuming));
    drop(held);
    entering.recv_timeout(PROGRESS_CAP).unwrap();
    let visible_prefix = |db: &RemoteDatabase| {
        let (cut, pin) = db.core.table.pin_checkpoint();
        let visible: Vec<bool> = (0..11u32)
            .map(|key| {
                let indexed = |key: u32| {
                    db.core
                        .table
                        .get(KeySpace(0), &key.to_be_bytes(), cut)
                        .unwrap()
                        .is_some()
                };
                let first = indexed(key);
                assert_eq!(first, indexed(100 + key), "batch visible only whole");
                first
            })
            .collect();
        drop(pin);
        assert!(
            visible.windows(2).all(|pair| pair[0] || !pair[1]),
            "a pinned cut is a prefix of the version order"
        );
        visible.iter().filter(|visible| **visible).count()
    };
    let paused = visible_prefix(&db);
    let paused_published = db.core.published_next();
    resume.send(()).unwrap();
    assert_eq!(paused, 0);
    assert_eq!(paused_published, 0);
    visible_prefix(&db);
    assert_eq!(
        complete_owner(&db, 0, &(0..11).collect::<Vec<_>>()),
        vec![vec![0, 1, 2, 3], vec![4, 5, 6, 7], vec![8, 9, 10]]
    );
    // `visible_prefix` samples the published floor (the checkpoint cut), which
    // a parallel tracker advances in batches. Settle so the floor has crossed
    // the batches `complete_owner` just published before asserting full
    // coverage; in single-writer mode the actor has already crossed them.
    db.core.wait_settled().unwrap();
    assert_eq!(visible_prefix(&db), 11);
    assert_eq!(value(&mut db, 300), Some(vec![10; 32]), "the newest write");
    assert_eq!(queue_snapshot(&db, 0), (12, 12, vec![]));
    assert_eq!(
        db.core.clients[0].accounting.formed.load(Ordering::Relaxed),
        3
    );
    assert_eq!(
        db.core.clients[1].accounting.formed.load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        db.core.clients[0]
            .accounting
            .peak_groups
            .load(Ordering::Relaxed),
        3
    );
    assert!(
        db.core.clients[0]
            .accounting
            .peak_groups
            .load(Ordering::Relaxed)
            <= db.core.config.owner_append_occupancy
    );
    assert!(worker_bytes(&db, 0) <= super::super::tcp::APPEND_SESSION_BYTES - 64 * 1024);
    db.drain().unwrap();
    assert_eq!(db.core.published_next(), 15);
    for key in 0..11u32 {
        assert_eq!(value(&mut db, key), Some(vec![key as u8; 32]));
        assert_eq!(value(&mut db, 100 + key), Some(vec![key as u8; 32]));
    }
    assert_eq!(value(&mut db, 300), Some(vec![10; 32]));
    db.shutdown().unwrap();
    drop(db);
    // Client clones keep the live connection registry (and its lock) alive.
    drop((connection, other_connection));
    let mut reopened = fixture.open();
    for key in 0..11u32 {
        assert_eq!(value(&mut reopened, key), Some(vec![key as u8; 32]));
        assert_eq!(value(&mut reopened, 100 + key), Some(vec![key as u8; 32]));
        let version = on_owner(0, || {
            reopened.submit(vec![
                put(key, key as u8),
                put(100 + key, key as u8),
                put(300, key as u8),
            ])
        })
        .unwrap();
        // OWNER decision (BOARD 2026-11-20, decision 2): the retry window is
        // empty after a restart, so the retry is a new write in a later epoch.
        assert!(version.epoch > versions[key as usize].epoch);
    }
    reopened.drain().unwrap();
    assert_eq!(value(&mut reopened, 300), Some(vec![10; 32]));
    for key in 0..4u32 {
        assert_eq!(value(&mut reopened, 200 + key), Some(vec![key as u8; 32]));
    }
    reopened.shutdown().unwrap();
}

/// Read-your-writes on the acknowledged path. `submit` is enqueue-only
/// (`remote_db.rs:1673-1680`), but `write_batch` returns only after the tier's
/// acknowledgement and `drain` acknowledges the whole window, so an
/// acknowledged row must be readable on the same handle with no further
/// publication step.
#[test]
fn acknowledged_writes_are_visible_to_reads() {
    let fixture = Fixture::new();
    let mut db = fixture.open();
    on_owner(0, || db.write_batch(vec![put(0, 1)])).unwrap();
    assert_eq!(
        value(&mut db, 0),
        Some(vec![1; 32]),
        "an acknowledged write is visible"
    );
    // A second acknowledged write joins the first: the publication prefix
    // has advanced over both, and both stay readable.
    on_owner(1, || db.write_batch(vec![put(1, 2)])).unwrap();
    for (key, byte) in [(0u32, 1u8), (1, 2)] {
        assert_eq!(
            value(&mut db, key),
            Some(vec![byte; 32]),
            "acknowledged row {key} is visible"
        );
    }
    // `drain` acknowledges an enqueued window.
    on_owner(2, || db.submit(vec![put(2, 3)])).unwrap();
    db.drain().unwrap();
    assert_eq!(
        value(&mut db, 2),
        Some(vec![3; 32]),
        "a drained write is visible"
    );
    db.shutdown().unwrap();
}

#[test]
fn write_profile_limit_stops_dispatch_after_one_selected_append() {
    let mut fixture = Fixture::new();
    fixture.config.write_profile_limit = 1;
    let db = fixture.open();
    for key in 0..4u64 {
        on_owner(0, || db.submit(vec![put(key as u32, key as u8)])).unwrap();
    }
    db.drain().unwrap();
    db.finish_write_profile().unwrap();
    let profile = *db.core.write_profile.lock();
    assert_eq!(profile.sampled_requests, 1);
    assert_eq!(profile.captured_connections, 1);
    db.shutdown().unwrap();
}
