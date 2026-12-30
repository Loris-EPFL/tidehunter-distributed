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

use super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::distributed::codec::BatchLimits;

use crate::distributed::group::GroupLimits;
use crate::distributed::hybrid::HybridIndexConfig;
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
        max_pending_batches: 64,
        fixed_window: false,
        max_pending_bytes: 1024 * 1024,
        owner_append_occupancy: DEFAULT_OWNER_APPEND_OCCUPANCY,
        page_write_window: None,
        tracker_linger_us: 200,
        read_cache_bytes: 64 * 1024,
        read_cache_protected_percent: Default::default(),
        read_cache_no_warm_key_spaces: Default::default(),
        read_memory_allowance_bytes: 512 * 1024 * 1024,
        read_grants_per_owner: RemoteDatabaseConfig::DEFAULT_MAX_READ_GRANTS_PER_OWNER,
        cpu_dma_latency: false,
        max_pending_reads: 256,
        max_pending_read_bytes: 64 * 1024 * 1024,
        resume_transient_writes: true,
        accept_lost_writes: None,
        live_nvme: live_config(),
        index: HybridIndexConfig::for_tests(),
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
        wal_prewrite: false,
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
                wal_prewrite: false,
                live_target: None,
            };
            configure_node(&mut node_config);
            let mut host_config = owner_host_config(node_config.root);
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
        client
            .fence_to(epoch, Default::default(), Vec::new())
            .unwrap();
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
/// the adapter iterator's `next_entry` does.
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
                .read_entry_with_resolve(ks, &key, position, || {
                    Ok(table.get(ks, &key, cut)?.map(ResolvedValue::Position))
                })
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
/// the index level of the adapter iterator without any value fetch.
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
    let row = reader.read_entry_with_resolve(ks, key, position, resolve)?;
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

/// Frames the owner workers formed since the open.
fn frames_formed(db: &RemoteDatabase) -> usize {
    db.core
        .clients
        .iter()
        .map(|worker| worker.accounting.formed_groups.lock().len())
        .sum()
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

/// Room for several frames in one leased extent: frames in flight together
/// must share an extent, and the default 4 KiB fragment holds a single frame.
/// The held-frame tests write frames of exactly one page, so every frame has a
/// page write of its own and a held one holds no other back.
fn frame_room(config: &mut RemoteDatabaseConfig) {
    config.storage.batch_limits.max_encoded_bytes = PAGE_BATCH_BYTES;
    config.storage.fragment_bytes = 64 * 1024;
    config.storage.wal_file_bytes = 256 * 1024;
    // Page writes of distinct frames run side by side, past the held one.
    config.page_write_window = Some(4);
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
