//! Logical pruning through the adapter on the leased ordinary-file
//! fixture.
//!
//! The filter decides from the value's `(sequence, member)`. The tests move
//! the Stop after writing, once the WAL placement of each batch is known, so
//! the Stop lands at an exact file or owner position. The pass runs on the
//! database's relocation worker; `start_relocation_for_test` waits for it.
//!
//! Ordinary files never qualify the Linux target; namespace drain is the CI
//! kernel job's to prove.
#![cfg(feature = "test_methods")]

use super::pipeline_tests::{open_live_fixture_host, trusted_owner_host_config};
use super::*;
use crate::distributed::codec::BatchLimits;

use crate::distributed::db::Db;
use crate::distributed::group::GroupLimits;
use crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM;
use crate::distributed::tcp::{LiveClientConfig, ServeShutdown, TcpLimits, Transport};
use crate::key_shape::{KeyShapeBuilder, KeySpaceConfig, KeyType};
use crate::metrics::Metrics;
use crate::{
    Decision, RelocationCallback, RelocationObservation, RelocationStreamId, RelocationTestError,
    RelocationWorkerWitness, StreamObservation,
};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

mod reclaimed;

const KIB: u64 = 1024;
const FILE: u64 = 1024 * KIB;
const FRAGMENT: u64 = 512 * KIB;
const VALUE: usize = 8 * KIB as usize;
const NO_STOP: u64 = u64::MAX;

/// Key, value and decision of one filter call.
type FilterCall = (Vec<u8>, Vec<u8>, Decision);

/// Filter decisions, read by every filtered keyspace of one database.
struct Policy {
    /// `sequence << 8 | member` of the Stop member, or `NO_STOP`. The filter
    /// removes earlier members of the Stop batch, and a pass drops them with
    /// the rest below the Stop record.
    stop: AtomicU64,
    /// Puts of sequences below it are removed; all others are kept.
    remove_below: AtomicU64,
    /// Parks the next filter call: sends on the first, waits on the second.
    pause: Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    /// Key, value and decision of every filter call, in order.
    calls: Mutex<Vec<FilterCall>>,
}

impl Policy {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            stop: AtomicU64::new(NO_STOP),
            remove_below: AtomicU64::new(0),
            pause: Mutex::new(None),
            calls: Mutex::new(Vec::new()),
        })
    }

    fn set(&self, stop: Option<(u64, u8)>, remove_below: u64) {
        let stop = stop.map_or(NO_STOP, |(sequence, member)| {
            sequence << 8 | u64::from(member)
        });
        // Relaxed: the next pass starts after this call returns on the same
        // thread that requests it; the worker hand-off orders the stores.
        self.stop.store(stop, Ordering::Relaxed);
        self.remove_below.store(remove_below, Ordering::Relaxed);
    }

    fn decide(&self, value: &[u8]) -> Decision {
        if let Some((entered, resume)) = self.pause.lock().take() {
            entered.send(()).unwrap();
            resume.recv().unwrap();
        }
        let (sequence, member) = decode(value);
        let stop = self.stop.load(Ordering::Relaxed);
        if stop != NO_STOP && sequence == stop >> 8 {
            match u64::from(member).cmp(&(stop & 0xff)) {
                std::cmp::Ordering::Equal => return Decision::StopRelocation,
                std::cmp::Ordering::Less => return Decision::Remove,
                std::cmp::Ordering::Greater => {}
            }
        }
        if sequence < self.remove_below.load(Ordering::Relaxed) {
            Decision::Remove
        } else {
            Decision::Keep
        }
    }
}

fn shape(policy: &Arc<Policy>, keyspaces: &[&str]) -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    for &name in keyspaces {
        let policy = Arc::clone(policy);
        builder.add_key_space_config(
            name,
            8,
            1,
            KeyType::uniform(1),
            KeySpaceConfig::new().with_relocation_filter(move |key: &[u8], value: &[u8]| {
                let decision = policy.decide(value);
                policy
                    .calls
                    .lock()
                    .push((key.to_vec(), value.to_vec(), decision));
                decision
            }),
        );
    }
    builder.build()
}

fn key(sequence: u64, member: u8) -> Vec<u8> {
    let mut key = (sequence as u32).to_be_bytes().to_vec();
    key.extend_from_slice(&u32::from(member).to_be_bytes());
    key
}

fn value(sequence: u64, member: u8) -> Vec<u8> {
    let mut value = vec![(sequence % 251) as u8; VALUE];
    value[..8].copy_from_slice(&sequence.to_be_bytes());
    value[8] = member;
    value
}

fn decode(value: &[u8]) -> (u64, u8) {
    let mut sequence = [0; 8];
    sequence.copy_from_slice(&value[..8]);
    (u64::from_be_bytes(sequence), value[8])
}

/// The serving thread holds the owner host until shutdown.
struct Owner {
    stop: Arc<ServeShutdown>,
    server: Option<JoinHandle<()>>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.stop.stop();
        if let Some(server) = self.server.take() {
            let _ = server.join();
        }
    }
}

struct Fixture {
    config: RemoteDatabaseConfig,
    shape: KeyShape,
    node_roots: Vec<PathBuf>,
    _owners: Vec<Owner>,
    // Dropped last: owner WAL files and the authority directory live here.
    root: tempdir::TempDir,
}

impl Fixture {
    fn new(owners: u32, shape: KeyShape) -> Self {
        Self::with(owners, shape, TcpLimits::default(), |_| {})
    }

    /// Owners that negotiate `limits`, and a coordinator configuration that
    /// `configure` changes before it is provisioned.
    fn with(
        owners: u32,
        shape: KeyShape,
        limits: TcpLimits,
        configure: impl FnOnce(&mut RemoteDatabaseConfig),
    ) -> Self {
        let root = tempdir::TempDir::new("r1-relocation").unwrap();
        let tls = TlsFiles {
            transport: Transport::TcpTrusted,
            ca: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            server_name: "trusted-test-cluster".into(),
        };
        let listeners: Vec<TcpListener> = (0..owners)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let mut config = RemoteDatabaseConfig {
            storage: LocalInventoryConfig {
                database: [0; 16],
                partitions: (0..owners).collect(),
                batch_limits: BatchLimits {
                    max_operations: 32,
                    max_encoded_bytes: 64 * KIB as usize,
                },
                group_limits: GroupLimits {
                    max_batches: 32,
                    max_encoded_bytes: 256 * KIB as usize,
                },
                fragment_bytes: FRAGMENT,
                wal_file_bytes: FILE,
                max_batches_per_partition: 8192,
                max_reference_metadata_bytes: 64 * 1024 * KIB as usize,
            },
            endpoints: listeners
                .iter()
                .zip(0..owners)
                .map(|(listener, partition)| RemoteEndpoint {
                    partition,
                    address: listener.local_addr().unwrap().to_string(),
                    server_name: tls.server_name.clone(),
                })
                .collect(),
            tls,
            timeout: Duration::from_secs(60),
            admission_timeout: None,
            max_pending_batches: 64,
            fixed_window: false,
            max_pending_bytes: 32 * 1024 * KIB as usize,
            owner_append_occupancy: 16,
            page_write_window: None,
            tracker_linger_us: 200,
            read_cache_bytes: 0,
            read_cache_protected_percent: Default::default(),
            read_cache_no_warm_key_spaces: Default::default(),
            read_memory_allowance_bytes: 128 * 1024 * KIB as usize,
            read_grants_per_owner: RemoteDatabaseConfig::DEFAULT_MAX_READ_GRANTS_PER_OWNER,
            cpu_dma_latency: false,
            max_pending_reads: 64,
            max_pending_read_bytes: 16 * 1024 * KIB as usize,
            resume_transient_writes: true,
            accept_lost_writes: None,
            live_nvme: LiveClientConfig {
                host_nqn: "nqn.2026-01.test:r1-relocation".into(),
                host_id: [5; 16],
                owner_identities: Default::default(),
                leased_write_window: Some(4),
                max_inflight_requests: 32,
                max_inflight_bytes: 4 * 1024 * KIB as usize,
                connect_timeout_ms: 10000,
                io_timeout_ms: 30000,
                queue_geometry: Default::default(),
                archive_io_queues: None,
                archive_queue_size: None,
                archive_read_io_cap: None,
            },
            // These fixtures exercise full-budget relocation against
            // native_config's 100%; the production default of 5% is pinned
            // by HybridIndexConfig's own tests.
            index: HybridIndexConfig {
                relocation_max_reclaim_pct: 100,
                ..HybridIndexConfig::for_tests()
            },
        };
        let mut node_roots = Vec::new();
        let mut started = Vec::new();
        for (partition, listener) in (0..owners).zip(listeners) {
            let host_config =
                trusted_owner_host_config(root.path().join(format!("owner-{partition}")));
            node_roots.push(host_config.root.clone());
            let host = open_live_fixture_host(host_config).unwrap();
            let stop = Arc::new(ServeShutdown::new().unwrap());
            let serving = host;
            let stopping = Arc::clone(&stop);
            let tls = config.tls.clone();
            let server =
                thread::spawn(move || serving.serve(listener, tls, limits, stopping).unwrap());
            started.push(Owner {
                stop,
                server: Some(server),
            });
        }
        configure(&mut config);
        authority_lifecycle::provision_for_test(
            &root.path().join("authority"),
            &shape,
            &mut config,
        )
        .unwrap();
        let database =
            crate::distributed::tcp::host::identity::database_hex(&config.storage.database);
        let directory = format!("db-{database}");
        for path in &mut node_roots {
            path.push(&directory);
        }
        Self {
            config,
            shape,
            node_roots,
            _owners: started,
            root,
        }
    }

    /// Every open, first or reopen, selects the ordinary-file live fixture
    /// before open-time live recovery replays the WAL suffix.
    fn open(&self) -> Arc<Db> {
        Db::open_remote_local_fixture(
            &self.root.path().join("authority"),
            self.shape.clone(),
            self.config.clone(),
        )
        .unwrap()
    }

    /// Does WAL file `index` of `(partition, generation)` exist on its owner?
    fn wal_file_exists(&self, partition: u32, generation: u64, index: u64) -> bool {
        self.node_roots[partition as usize]
            .join(format!("epoch_{generation:016x}"))
            .join(format!("wal_{index:016x}"))
            .exists()
    }
}

/// Forwards each connection to `owner`; while `refuse` is set, a new one is
/// closed at once, as by a network that drops it.
fn refusing_proxy(owner: std::net::SocketAddr, refuse: Arc<AtomicBool>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        for client in listener.incoming() {
            let Ok(client) = client else { break };
            if refuse.load(Ordering::SeqCst) {
                continue;
            }
            let server = std::net::TcpStream::connect(owner).unwrap();
            let pairs = [
                (client.try_clone().unwrap(), server.try_clone().unwrap()),
                (server, client),
            ];
            for (mut from, mut to) in pairs {
                thread::spawn(move || {
                    let _ = std::io::copy(&mut from, &mut to);
                    let _ = to.shutdown(std::net::Shutdown::Both);
                });
            }
        }
    });
    address
}

/// One new owner connection that fails during a relocation pass must only
/// defer the pass: every open session, so writes and reads, is unaffected.
#[test]
fn a_dropped_maintenance_connection_defers_the_pass() {
    let policy = Policy::new();
    let refuse = Arc::new(AtomicBool::new(false));
    let fixture = Fixture::with(1, shape(&policy, &["a"]), TcpLimits::default(), |config| {
        let owner = config.endpoints[0].address.parse().unwrap();
        config.endpoints[0].address = refusing_proxy(owner, Arc::clone(&refuse)).to_string();
    });
    let db = fixture.open();
    let a = db.ks("a");
    for sequence in 0..8 {
        write(&db, sequence, &[a]);
    }
    db.flush().unwrap();
    let remote = db.remote_for_test();
    refuse.store(true, Ordering::SeqCst);
    remote.background_relocation_pass(&AtomicBool::new(false));
    refuse.store(false, Ordering::SeqCst);
    remote
        .ensure_healthy()
        .unwrap_or_else(|error| panic!("the database stopped: {error}"));
}

/// Commit one batch whose member `m` is `key(sequence, m)` in `keyspaces[m]`.
fn write(db: &Arc<Db>, sequence: u64, keyspaces: &[KeySpace]) {
    let mut batch = db.write_batch();
    for (member, keyspace) in (0u8..).zip(keyspaces) {
        batch.write(*keyspace, key(sequence, member), value(sequence, member));
    }
    batch.commit().unwrap();
}

/// Owner, generation and frame start of the batch that holds member 0 of
/// `sequence`.
///
/// The relocation scan reports `batch.address.offset`, the frame start. A
/// hybrid position names the member frame: `VersionPosition::member` adds the
/// CRC header and the member's descriptor offset. The encoded batch starts with
/// its fixed header (`codec::HEADER_LEN`) and the first member follows it, so
/// member 0 has descriptor offset `HEADER_LEN`, not 0 (`encode_validated`
/// takes each offset from `encoded.len()`). The frame start is the member
/// offset minus the CRC header minus `HEADER_LEN`.
#[derive(Clone, Copy)]
struct BatchAddress {
    partition: u32,
    segment_generation: u64,
    offset: u64,
}

/// The owner address of the batch that holds member 0 of `sequence`.
fn address(db: &Db, keyspace: KeySpace, sequence: u64) -> BatchAddress {
    let table = db.remote_for_test().hybrid_table();
    // Live cut, not the published floor: a parallel tracker advances the floor
    // in batches, so the floor can lag an acknowledged write whose member is
    // already inserted; `live_cut` sees every inserted member in both modes.
    let member = table
        .get(keyspace, &key(sequence, 0), table.live_cut())
        .unwrap()
        .expect("the written batch is indexed");
    assert_eq!(member.operation_index(), 0, "member 0 was requested");
    let location = table
        .locations()
        .resolve(member.location_id())
        .expect("the member names a location");
    BatchAddress {
        partition: location.partition,
        segment_generation: location.generation,
        offset: member.offset()
            - crate::crc::CrcFrame::CRC_HEADER_LENGTH as u64
            - crate::distributed::codec::HEADER_LEN as u64,
    }
}

/// The owner address of the member frame that holds `member` of `sequence`:
/// the position the relocation terminal names for a Stop.
fn member_address(db: &Db, keyspace: KeySpace, sequence: u64, member: u8) -> u64 {
    let table = db.remote_for_test().hybrid_table();
    let position = table
        .get(keyspace, &key(sequence, member), table.current())
        .unwrap()
        .expect("the written member is indexed");
    position.offset()
}

fn observe(db: &Db) -> RelocationObservation {
    db.start_relocation_for_test(Instant::now() + Duration::from_secs(120))
        .unwrap()
        .0
}

/// Waits until the index applied everything published: the scan cut a pass
/// freezes then has no record above it.
fn wait_until_caught_up(db: &Db) {
    db.flush().unwrap();
    let core = db.remote_for_test().write_core();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let q = core.table.last_processed();
        if q.epoch == core.epoch && q.sequence == core.published_next() {
            return;
        }
        assert!(Instant::now() < deadline, "the index never caught up");
        std::thread::yield_now();
    }
}

/// A writer held to two subsystems of RDMA controllers writes far past them:
/// the window moves up as relocation retires the files behind it.
#[test]
fn a_stream_held_to_a_controller_window_goes_on_as_relocation_retires_files() {
    const FILE_BYTES: u64 = 16 * KIB;
    const WINDOW: u64 = 2 * FILES_PER_SUBSYSTEM * FILE_BYTES;
    const LIVE: u64 = 8;
    // The head of a fixture value: what the filter decodes, and filling.
    let short = |sequence: u64| {
        let mut bytes = value(sequence, 0);
        bytes.truncate(4 * KIB as usize);
        bytes
    };
    let policy = Policy::new();
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("a", 8, 1, KeyType::uniform(1));
    // The pass stops at the newest record of this keyspace.
    let filter = Arc::clone(&policy);
    builder.add_key_space_config(
        "f",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new()
            .with_relocation_filter(move |_: &[u8], value: &[u8]| filter.decide(value)),
    );
    let fixture = Fixture::with(1, builder.build(), TcpLimits::default(), |config| {
        config.storage.batch_limits.max_encoded_bytes = 8 * KIB as usize;
        config.storage.group_limits.max_encoded_bytes = 8 * KIB as usize;
        config.storage.fragment_bytes = FILE_BYTES;
        config.storage.wal_file_bytes = FILE_BYTES;
        config.storage.max_batches_per_partition = 1 << 16;
        // What admitted writes may still add counts against the window.
        config.max_pending_bytes = 1024 * KIB as usize;
    });
    let db = fixture.open();
    let (a, f) = (db.ks("a"), db.ks("f"));
    let put = |ks: KeySpace, key: Vec<u8>, sequence: u64| {
        let mut batch = db.write_batch();
        batch.write(ks, key, short(sequence));
        batch
            .commit()
            .expect("a write past the first controller window");
    };
    let core = db.remote_for_test().write_core();
    core.room.set_controller_window_for_test(WINDOW);
    let mut sequence = 0;
    let mut latest = [0; LIVE as usize];
    while core.clients[0].granted_end.load(Ordering::Relaxed) < 2 * WINDOW {
        for _ in 0..128 {
            latest[(sequence % LIVE) as usize] = sequence;
            put(a, key(sequence % LIVE, 0), sequence);
            sequence += 1;
        }
        policy.set(Some((sequence, 0)), 0);
        put(f, key(sequence, 0), sequence);
        sequence += 1;
        wait_until_caught_up(&db);
        observe(&db);
    }
    for (slot, &written) in latest.iter().enumerate() {
        let stored = db.get(a, &key(slot as u64, 0)).unwrap().expect("present");
        assert!(stored[..] == short(written)[..], "key {slot}");
    }
}

/// A pass whose publisher was caught up at its freeze still reclaims the whole
/// files below its budget end when something is written while it scans, as
/// native does on its live WAL. An idle store reclaims nothing and copies
/// nothing again.
#[test]
fn a_write_during_the_scan_of_a_caught_up_publisher_lets_the_pass_reclaim() {
    const KEYS: u64 = 32;
    const WRITES: u64 = 448;
    let policy = Policy::new();
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("a", 8, 1, KeyType::uniform(1));
    // Its filter call parks the pass inside the scan.
    let filter = Arc::clone(&policy);
    builder.add_key_space_config(
        "f",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new()
            .with_relocation_filter(move |_: &[u8], value: &[u8]| filter.decide(value)),
    );
    let fixture = Fixture::new(2, builder.build());
    let db = fixture.open();
    let (a, f) = (db.ks("a"), db.ks("f"));
    write(&db, WRITES, &[f]);
    // Each owner gets several files of mostly dead values.
    for sequence in 0..WRITES {
        write(&db, sequence % KEYS, &[a, a]);
    }
    wait_until_caught_up(&db);
    let generation = address(&db, a, 0).segment_generation;
    let (entered, waiting) = mpsc::sync_channel(1);
    let (resume, gate) = mpsc::sync_channel(1);
    *policy.pause.lock() = Some((entered, gate));
    let parked = {
        let db = Arc::clone(&db);
        thread::spawn(move || observe(&db))
    };
    waiting.recv_timeout(Duration::from_secs(60)).unwrap();
    write(&db, KEYS, &[a]);
    resume.send(()).unwrap();
    let observation = parked.join().unwrap();
    assert_eq!(
        observation.gate,
        crate::RelocationGate::DidWork,
        "{observation:?}"
    );
    for partition in 0..2 {
        assert!(
            !fixture.wal_file_exists(partition, generation, 0),
            "partition {partition}: the first file is retired: {observation:?}"
        );
    }
    for _ in 0..3 {
        wait_until_caught_up(&db);
        let idle = observe(&db);
        assert_eq!(idle.gate, crate::RelocationGate::NoWork, "{idle:?}");
        assert_eq!(idle.copied_survivors, 0);
    }
    for sequence in 0..KEYS {
        assert!(exists(&db, a, sequence, 0) && exists(&db, a, sequence, 1));
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A checkpoint taken before later writes overwrite or delete keys keeps
/// answering their old values after a pass reclaimed the files that held
/// them, as native relocation re-points the version the checkpoint sees.
/// `reopen` puts the old values into an earlier fencing generation.
fn held_checkpoint_across_a_reclaiming_pass(reopen: bool) {
    const KEYS: u64 = 32;
    const OLD: u64 = 1000;
    const WRITES: u64 = 448;
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("a", 8, 1, KeyType::uniform(1));
    let fixture = Fixture::new(2, builder.build());
    let mut db = fixture.open();
    let mut a = db.ks("a");
    let put = |db: &Arc<Db>, a: KeySpace, sequence: u64, version: u64| {
        let mut batch = db.write_batch();
        batch.write(a, key(sequence, 0), value(version, 0));
        batch.commit().unwrap();
    };
    for sequence in OLD..OLD + KEYS {
        put(&db, a, sequence, sequence);
    }
    // Dead values behind them, so their file is mostly reclaimable.
    for sequence in 0..WRITES {
        write(&db, sequence % KEYS, &[a, a]);
    }
    let generation = address(&db, a, OLD).segment_generation;
    let partitions: Vec<u32> = (OLD..OLD + KEYS)
        .map(|sequence| address(&db, a, sequence).partition)
        .collect();
    assert!(partitions.contains(&0) && partitions.contains(&1));
    if reopen {
        db.wait_for_background_threads_to_finish().unwrap();
        db = fixture.open();
        a = db.ks("a");
    }
    db.flush().unwrap();
    let (cut, pin) = db.remote_for_test().hybrid_table().pin_checkpoint();
    let snapshot = db.checkpoint();
    for sequence in OLD..OLD + KEYS - 1 {
        put(&db, a, sequence, sequence + 100_000);
    }
    let mut batch = db.write_batch();
    batch.delete(a, key(OLD + KEYS - 1, 0));
    batch.commit().unwrap();
    db.flush().unwrap();
    let observation = observe(&db);
    assert_eq!(
        observation.gate,
        crate::RelocationGate::DidWork,
        "premise: {observation:?}"
    );
    for partition in 0..2 {
        assert!(
            !fixture.wal_file_exists(partition, generation, 0),
            "premise: file 0 is retired: {observation:?}"
        );
    }

    let lost: Vec<u64> = (OLD..OLD + KEYS)
        .filter(|&sequence| {
            let read =
                super::pipeline_tests::read_at_cut(db.remote_for_test(), a, &key(sequence, 0), cut)
                    .unwrap();
            read.map(|bytes| bytes.to_vec()) != Some(value(sequence, 0))
        })
        .collect();
    let rows: Vec<(u64, Vec<u8>)> = snapshot
        .iterator(a)
        .map(|row| {
            let (key, value) = row.unwrap();
            let sequence = u32::from_be_bytes(key[..4].try_into().unwrap());
            (u64::from(sequence), value.to_vec())
        })
        .filter(|(sequence, _)| *sequence >= OLD)
        .collect();
    let expected: Vec<(u64, Vec<u8>)> = (OLD..OLD + KEYS)
        .map(|sequence| (sequence, value(sequence, 0)))
        .collect();
    assert!(
        lost.is_empty() && rows == expected,
        "point reads at the checkpoint lost {lost:?}; its iterator yields {} of {} rows",
        rows.len(),
        expected.len()
    );
    drop(pin);
    db.wait_for_background_threads_to_finish().unwrap();
}

#[test]
fn a_held_checkpoint_keeps_its_values_across_a_reclaiming_pass() {
    held_checkpoint_across_a_reclaiming_pass(false);
}

#[test]
fn a_held_checkpoint_keeps_an_earlier_generation_values_across_a_reclaiming_pass() {
    held_checkpoint_across_a_reclaiming_pass(true);
}

/// A relocation page reply holds at most one TCP frame: a batch of many tiny
/// puts splits over several replies, and the pass still filters its members in
/// order, stops at the Stop member inside it, reclaims the files before it and
/// leaves the database serving.
#[test]
fn a_batch_split_across_relocation_replies_keeps_its_order_and_stop() {
    const FILLERS: u64 = 200;
    const TINY: u64 = 600;
    const STOP: u64 = 400;
    const FIRST_TINY: u64 = 10_000;
    let policy = Policy::new();
    let fixture = Fixture::with(
        1,
        shape(&policy, &["a"]),
        TcpLimits {
            max_frame_bytes: 8192,
            ..TcpLimits::default()
        },
        |config| config.storage.batch_limits.max_operations = 1024,
    );
    let db = fixture.open();
    let a = db.ks("a");
    for sequence in 0..FILLERS {
        write(&db, sequence, &[a]);
    }
    let mut batch = db.write_batch();
    for sequence in FIRST_TINY..FIRST_TINY + TINY {
        let mut tiny = sequence.to_be_bytes().to_vec();
        tiny.push(0);
        batch.write(a, key(sequence, 0), tiny);
    }
    batch.commit().unwrap();
    // A commit returns before the cut a pass scans up to covers its batch: the
    // tracker advances that cut afterwards, as native's does. A pass started
    // now could stop at this batch.
    db.flush().unwrap();
    let generation = address(&db, a, 0).segment_generation;
    assert!(fixture.wal_file_exists(0, generation, 0));

    policy.set(Some((FIRST_TINY + STOP, 0)), FIRST_TINY + STOP);
    let observation = observe(&db);
    let mut expected: Vec<_> = (0..FILLERS)
        .chain(FIRST_TINY..FIRST_TINY + STOP)
        .map(|sequence| (a, sequence, 0, Decision::Remove))
        .collect();
    expected.push((a, FIRST_TINY + STOP, 0, Decision::StopRelocation));
    assert_eq!(callbacks(&observation), expected);
    for sequence in FIRST_TINY..FIRST_TINY + TINY {
        assert_eq!(
            exists(&db, a, sequence, 0),
            sequence >= FIRST_TINY + STOP,
            "put {sequence} of the split batch"
        );
    }
    assert!(!exists(&db, a, 0, 0));
    assert!(!fixture.wal_file_exists(0, generation, 0));
    write(&db, FILLERS, &[a]);
    assert!(exists(&db, a, FILLERS, 0));
}

/// `(keyspace, sequence, member, decision)` of each callback, in order.
fn callbacks(observation: &RelocationObservation) -> Vec<(KeySpace, u64, u8, Decision)> {
    observation
        .callbacks
        .iter()
        .map(|callback| {
            let (sequence, member) = decode(&callback.value);
            assert_eq!(callback.key.as_ref(), key(sequence, member));
            (callback.keyspace, sequence, member, callback.decision)
        })
        .collect()
}

/// Expected callbacks of single-keyspace two-member batches `0..stop`, then
/// the Stop batch up to its Stop member.
fn expected_callbacks(
    keyspace: KeySpace,
    stop: (u64, u8),
    remove_below: u64,
) -> Vec<(KeySpace, u64, u8, Decision)> {
    let mut expected = Vec::new();
    for sequence in 0..stop.0 {
        for member in 0..2 {
            let decision = if sequence < remove_below {
                Decision::Remove
            } else {
                Decision::Keep
            };
            expected.push((keyspace, sequence, member, decision));
        }
    }
    for member in 0..stop.1 {
        expected.push((keyspace, stop.0, member, Decision::Remove));
    }
    expected.push((keyspace, stop.0, stop.1, Decision::StopRelocation));
    expected
}

fn exists(db: &Db, keyspace: KeySpace, sequence: u64, member: u8) -> bool {
    db.exists(keyspace, &key(sequence, member)).unwrap()
}

/// Every `(sequence, member)` of `0..writes` two-member batches still visible.
fn visible(db: &Db, keyspace: KeySpace, writes: u64) -> Vec<(u64, u8)> {
    (0..writes)
        .flat_map(|sequence| (0..2).map(move |member| (sequence, member)))
        .filter(|&(sequence, member)| exists(db, keyspace, sequence, member))
        .collect()
}

/// A filter read that fails on a deadline or a refused request defers the
/// pass. A short read stops the database, as in single-node.
#[test]
fn a_filter_read_error_defers_or_stops_the_pass_by_kind() {
    let policy = Policy::new();
    let fixture = Fixture::new(1, shape(&policy, &["a"]));
    let db = fixture.open();
    let a = db.ks("a");
    for sequence in 0..8 {
        write(&db, sequence, &[a]);
    }
    db.flush().unwrap();
    let remote = db.remote_for_test();
    let cancel = AtomicBool::new(false);
    // The filter values come from a page read; when it fails, the pass reads
    // each record alone and classifies that read's error.
    remote
        .value_reader()
        .set_read_many_fault_for_test(Some(std::io::ErrorKind::TimedOut));
    for kind in [
        std::io::ErrorKind::TimedOut,
        std::io::ErrorKind::NotConnected,
        std::io::ErrorKind::Other,
    ] {
        remote.value_reader().set_read_fault_for_test(Some(kind));
        remote.background_relocation_pass(&cancel);
        remote
            .ensure_healthy()
            .unwrap_or_else(|error| panic!("{kind:?} only defers the pass: {error}"));
    }
    assert_eq!(
        remote
            .value_reader()
            .service_for_test()
            .relocation_deferrals_for_test(),
        3,
        "each deferred pass is counted once"
    );
    remote
        .value_reader()
        .set_read_fault_for_test(Some(std::io::ErrorKind::UnexpectedEof));
    remote.background_relocation_pass(&cancel);
    assert!(
        remote.ensure_healthy().is_err(),
        "a short filter read stops the database"
    );
}

/// Callbacks follow the global logical order across owners, and the first
/// Stop ends them all: later members of its batch (in an earlier-visited
/// keyspace) and later batches of the lower owner are never called.
#[test]
fn callbacks_follow_global_version_order_across_owners_and_end_at_first_stop() {
    let policy = Policy::new();
    let fixture = Fixture::new(2, shape(&policy, &["a", "b"]));
    let db = fixture.open();
    let (a, b) = (db.ks("a"), db.ks("b"));
    const WRITES: u64 = 48;
    for sequence in 0..WRITES {
        // Member 0 in the later-visited keyspace, member 1 in the earlier.
        write(&db, sequence, &[b, a]);
    }
    // Paper 3.1/4.4: the pass scans the durable processed prefix; make the
    // writes durable before it runs.
    db.flush().unwrap();
    let partitions: Vec<u32> = (0..WRITES)
        .map(|sequence| address(&db, b, sequence).partition)
        .collect();
    let stop = (WRITES / 2..WRITES)
        .find(|&sequence| partitions[sequence as usize] == 1)
        .expect("a batch of the second owner in the second half");
    assert!(
        partitions[..stop as usize].contains(&0) && partitions[..stop as usize].contains(&1),
        "both owners must hold batches before the Stop"
    );
    assert!(
        partitions[stop as usize + 1..].contains(&0),
        "the lower owner must hold a batch after the Stop"
    );
    policy.set(Some((stop, 0)), 0);
    let observation = observe(&db);
    let mut expected = Vec::new();
    for sequence in 0..stop {
        expected.push((b, sequence, 0, Decision::Keep));
        expected.push((a, sequence, 1, Decision::Keep));
    }
    expected.push((b, stop, 0, Decision::StopRelocation));
    assert_eq!(callbacks(&observation), expected);
    let generation = address(&db, b, 0).segment_generation;
    assert_eq!(
        observation
            .streams
            .iter()
            .map(|stream| (
                stream.stream_id.partition,
                stream.stream_id.fencing_generation
            ))
            .collect::<Vec<_>>(),
        [(0, generation), (1, generation)]
    );
    assert_eq!(observation.copied_survivors, 0);
    for sequence in 0..WRITES {
        assert!(exists(&db, b, sequence, 0) && exists(&db, a, sequence, 1));
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// One single-owner database after its first observed pass. The policy
/// stays alive inside the shape's filters.
struct StopCase {
    fixture: Fixture,
    db: Arc<Db>,
    offsets: Vec<u64>,
    stop: Option<u64>,
    observation: RelocationObservation,
}

/// Writes `writes` two-member batches to a fresh single-owner database, then
/// runs one observed pass with the Stop at member 1 of the batch `choose`
/// selects from the batch offsets (none: no Stop). Sequence 0 is removed.
fn stop_case(writes: u64, choose: impl FnOnce(&[u64]) -> Option<u64>) -> StopCase {
    let policy = Policy::new();
    let fixture = Fixture::new(1, shape(&policy, &["a"]));
    let db = fixture.open();
    let a = db.ks("a");
    for sequence in 0..writes {
        write(&db, sequence, &[a, a]);
    }
    let offsets: Vec<u64> = (0..writes)
        .map(|sequence| address(&db, a, sequence).offset)
        .collect();
    let stop = choose(&offsets);
    policy.set(stop.map(|sequence| (sequence, 1)), 1);
    // Paper 3.1: the owner fsync runs in the background, so a committed batch
    // is readable before it is durable. A relocation pass scans the processed
    // prefix `Q` = `min(durable cut, index-applied cut)` (paper 4.4: relocation
    // reclaims processed bytes only), so the fixture makes every write durable
    // before the observed pass.
    db.flush().unwrap();
    let observation = observe(&db);
    StopCase {
        fixture,
        db,
        offsets,
        stop,
        observation,
    }
}

/// The batch whose group opens WAL file 1: its Stop is at the file boundary.
fn first_in_second_file(offsets: &[u64]) -> u64 {
    offsets.iter().position(|&offset| offset >= FILE).unwrap() as u64
}

/// Fixtures (a)–(d) against native's whole-file gate: below one
/// complete file the pass is `NoWork` (filters called, nothing removed);
/// from a Stop at or after the first file boundary it removes every `Remove`
/// row below the Stop record, earlier members of the Stop batch included, and
/// keeps the rest.
#[test]
fn stop_semantics_follow_the_native_whole_file_gate() {
    const WRITES: u64 = 130;
    // (a) Stop in the last batch of the first file.
    let StopCase {
        fixture: _a,
        db,
        offsets,
        stop,
        observation,
    } = stop_case(WRITES, |offsets| Some(first_in_second_file(offsets) - 1));
    let stop = stop.unwrap();
    assert!(offsets[stop as usize] < FILE);
    assert_eq!(observation.gate, crate::RelocationGate::NoWork);
    assert_eq!(observation.streams.len(), 1);
    assert_eq!(
        observation.streams[0].terminal_position,
        member_address(&db, db.ks("a"), stop, 1),
        "the terminal is the Stop record's own position, as native's scan"
    );
    assert_eq!(observation.streams[0].rounded_target, 0);
    assert_eq!(
        callbacks(&observation),
        expected_callbacks(db.ks("a"), (stop, 1), 1)
    );
    assert_eq!(visible(&db, db.ks("a"), WRITES).len(), 2 * WRITES as usize);
    db.wait_for_background_threads_to_finish().unwrap();

    // (b) No Stop; the processed bound is inside the first file.
    let StopCase {
        fixture: _b,
        db,
        offsets,
        observation,
        ..
    } = stop_case(10, |_| None);
    assert!(offsets.iter().all(|&offset| offset < FILE));
    assert_eq!(observation.gate, crate::RelocationGate::NoWork);
    assert!(observation.streams[0].rounded_target < FILE);
    assert_eq!(observation.callbacks.len(), 20);
    assert_eq!(visible(&db, db.ks("a"), 10).len(), 20);
    db.wait_for_background_threads_to_finish().unwrap();

    // (c) Stop exactly at the next-file boundary; (d) just after it.
    for after in [0, 1] {
        let StopCase {
            fixture: _c,
            db,
            stop,
            observation,
            ..
        } = stop_case(WRITES, |offsets| {
            Some(first_in_second_file(offsets) + after)
        });
        let stop = stop.unwrap();
        let a = db.ks("a");
        assert_eq!(
            observation.gate,
            crate::RelocationGate::DidWork,
            "after {after}"
        );
        assert_eq!(
            observation.streams[0].terminal_position,
            member_address(&db, a, stop, 1),
            "after {after}: the terminal is the Stop record's own position"
        );
        assert_eq!(observation.streams[0].rounded_target, FILE);
        assert_eq!(callbacks(&observation), expected_callbacks(a, (stop, 1), 1));
        // Everything the filter removed below the terminal is dropped, the
        // earlier member of the Stop batch included: native's cutoff is the
        // Stop record's position.
        assert!(!exists(&db, a, 0, 0) && !exists(&db, a, 0, 1));
        assert!(
            !exists(&db, a, stop, 0),
            "after {after}: member 0 of the Stop batch lies below the Stop record"
        );
        assert!(
            exists(&db, a, stop, 1),
            "after {after}: the Stop record itself stays"
        );
        assert_eq!(
            visible(&db, a, WRITES).len(),
            2 * (WRITES - stop - 1) as usize + 1,
            "after {after}"
        );
        assert_eq!(
            observation.copied_survivors, 0,
            "after {after}: a filtered keyspace copies nothing"
        );
        db.wait_for_background_threads_to_finish().unwrap();
    }
}

/// A crash after the relocation capture is durable (the hybrid region store
/// wrote the dropped entries and the manifest raised the callback start) but
/// before physical pruning: reopen keeps the removals and the new start, and
/// the next pass starts at the file the Stop is in, without calling the
/// filters for older files.
///
/// The crash is injected at the prune boundary of the pass
/// (`relocation_prune_interruption`), the hybrid analogue of the removed Exact
/// checkpoint interruption: the observed pass returns the error instead of
/// retiring files. A production pass fail-stops the authority through
/// `background_relocation_pass`; the observed slot only reports the error.
#[test]
fn crash_after_start_persist_before_prune_keeps_removals_and_start() {
    const WRITES: u64 = 130;
    let policy = Policy::new();
    let fixture = Fixture::new(1, shape(&policy, &["a"]));
    let db = fixture.open();
    let a = db.ks("a");
    for sequence in 0..WRITES {
        write(&db, sequence, &[a, a]);
    }
    let offsets: Vec<u64> = (0..WRITES)
        .map(|sequence| address(&db, a, sequence).offset)
        .collect();
    let generation = address(&db, a, 0).segment_generation;
    let stop = first_in_second_file(&offsets);
    policy.set(Some((stop, 1)), 1);
    db.flush().unwrap();
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .relocation_prune_interruption = true;
    assert!(matches!(
        db.start_relocation_for_test(Instant::now() + Duration::from_secs(120)),
        Err(RelocationTestError::Native(_))
    ));
    // No physical pruning ran.
    assert!(fixture.wal_file_exists(0, generation, 0));
    drop(db);

    let db = fixture.open();
    assert!(!exists(&db, a, 0, 0) && !exists(&db, a, 0, 1));
    assert_eq!(
        visible(&db, a, WRITES).len(),
        2 * (WRITES - stop - 1) as usize + 1,
        "everything below the Stop record stays dropped"
    );
    let observation = observe(&db);
    assert_eq!(observation.gate, crate::RelocationGate::NoWork);
    assert_eq!(
        callbacks(&observation),
        vec![
            (a, stop, 0, Decision::Remove),
            (a, stop, 1, Decision::StopRelocation)
        ]
    );
    assert_eq!(
        visible(&db, a, WRITES).len(),
        2 * (WRITES - stop - 1) as usize + 1
    );
    db.wait_for_background_threads_to_finish().unwrap();
}

/// After a completed pass, reopening (a new fencing generation) and passing
/// again is idempotent: the persisted callback start skips the pruned file,
/// nothing reappears, and repeated passes observe the same callbacks.
#[test]
fn restart_after_completed_pass_is_idempotent() {
    const WRITES: u64 = 130;
    let StopCase {
        fixture,
        db,
        stop,
        observation,
        ..
    } = stop_case(WRITES, |offsets| Some(first_in_second_file(offsets)));
    let stop = stop.unwrap();
    let a = db.ks("a");
    assert_eq!(observation.gate, crate::RelocationGate::DidWork);
    // A sequence the pass kept, so its entry still names the old generation.
    let generation = address(&db, a, WRITES - 1).segment_generation;
    let before = visible(&db, a, WRITES);
    db.wait_for_background_threads_to_finish().unwrap();

    let db = fixture.open();
    assert_eq!(visible(&db, a, WRITES), before);
    let expected = vec![
        (a, stop, 0, Decision::Remove),
        (a, stop, 1, Decision::StopRelocation),
    ];
    for _ in 0..2 {
        let observation = observe(&db);
        assert_eq!(observation.gate, crate::RelocationGate::NoWork);
        assert_eq!(callbacks(&observation), expected);
        // The older fencing generation is scanned from its adopted start.
        let old = observation
            .streams
            .iter()
            .find(|stream| stream.stream_id.fencing_generation == generation)
            .unwrap();
        assert_eq!(old.rounded_target, FILE);
        assert_eq!(visible(&db, a, WRITES), before);
    }
    db.wait_for_background_threads_to_finish().unwrap();
    drop(fixture);
}

/// Native's configuration for the one-owner parity oracle.
///
/// Every entry of the oracle's cell sits in L0: the forced rebuild's flush
/// alone decides the level state (the write path queues no flush because
/// `max_dirty_keys` exceeds the row count), and `l0_max_entries` exceeds the
/// row count so that flush writes an L0 instead of promoting.
fn native_config(writes: u64) -> Arc<crate::config::Config> {
    let mut config = crate::config::Config::small();
    config.frag_size = FRAGMENT;
    config.wal_file_size = FILE;
    config.relocation_max_reclaim_pct = 100;
    config.snapshot_written_bytes = u64::MAX;
    // The write path queues a background flush when a cell holds more dirty
    // rows than `max_dirty_keys` (`LargeTable::too_many_dirty`). Keep the
    // threshold above every row this test writes (two members per sequence)
    // so that only `force_rebuild_control_region` flushes, and therefore only
    // it decides the level state.
    let rows = writes.saturating_mul(2);
    config.max_dirty_keys = usize::try_from(rows.saturating_mul(4)).unwrap_or(usize::MAX / 16);
    config.l0_max_entries = Some(4096);
    Arc::new(config)
}

/// Filter decisions below the Stop of the one-owner parity oracle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Decisions {
    /// Sui's shape: every put before the Stop is `Remove` (Sui filters
    /// return only `Remove` or `StopRelocation`).
    RemoveOnly,
    /// The first half before the Stop is `Remove`, the rest `Keep`. Both arms
    /// at the parity tip copy nothing for a filtered keyspace, so the `Keep`
    /// rows below the terminal are dropped too.
    KeepAfterRemoves,
}

fn open_native(
    root: &Path,
    policy: &Arc<Policy>,
    config: &Arc<crate::config::Config>,
    metrics: &Arc<Metrics>,
) -> Arc<Db> {
    Db::open_native(
        root,
        shape(policy, &["a"]),
        Arc::clone(config),
        Arc::clone(metrics),
    )
    .unwrap()
}

/// The single-node arm's pass as an observation. A single-node database has no
/// observed pass: the gate, the boundaries and the callbacks come from its
/// enabled `metrics` and from the calls of its filter. Its callbacks carry no
/// WAL position.
fn observe_native(
    db: &Db,
    metrics: &Metrics,
    policy: &Policy,
    keyspace: KeySpace,
) -> RelocationObservation {
    let native = db.native().unwrap();
    let processed_upper = native.wal_writer.last_processed().as_u64();
    policy.calls.lock().clear();
    let gate = super::tests::native_relocation_pass(native, metrics);
    let calls = std::mem::take(&mut *policy.calls.lock());
    RelocationObservation {
        gate,
        streams: vec![StreamObservation {
            stream_id: RelocationStreamId {
                partition: 0,
                fencing_generation: 0,
            },
            processed_upper,
            terminal_position: metrics.relocation_terminal_position.get() as u64,
            rounded_target: metrics.relocation_target_position.get() as u64,
        }],
        callbacks: calls
            .into_iter()
            .map(|(key, value, decision)| RelocationCallback {
                keyspace,
                key: key.into(),
                value: value.into(),
                wal_position: 0,
                decision,
            })
            .collect(),
        copied_survivors: metrics.relocation_kept.with_label_values(&["a"]).get(),
        witness: RelocationWorkerWitness::Completed,
    }
}

/// Native WAL offset of the record `(sequence, member)` from native's index.
fn native_position(db: &Db, keyspace: KeySpace, sequence: u64, member: u8) -> u64 {
    let native = db.native().unwrap();
    match native
        .large_table
        .get(
            native.ks_context(keyspace),
            &key(sequence, member),
            native.as_ref(),
        )
        .unwrap()
    {
        crate::large_table::GetResult::WalPosition(position) => position.offset(),
        _ => panic!("native index holds no WAL position for ({sequence}, {member})"),
    }
}

/// `(has L0, has L1)` of the native cell holding every row of `keyspace`.
fn native_levels(db: &Db, keyspace: KeySpace) -> (bool, bool) {
    let native = db.native().unwrap();
    let context = native.ks_context(keyspace);
    let cell = context.ks_config.cell_id(&key(0, 0));
    native
        .large_table
        .with_entry_for_test(context, &cell, |entry| {
            (entry.levels().l0().is_some(), entry.levels().l1().is_some())
        })
}

/// Every `(sequence, member)` of `0..writes` two-member batches whose value a
/// read returns.
fn readable(db: &Db, keyspace: KeySpace, writes: u64) -> Vec<(u64, u8)> {
    (0..writes)
        .flat_map(|sequence| (0..2).map(move |member| (sequence, member)))
        .filter(|&(sequence, member)| {
            db.get(keyspace, &key(sequence, member))
                .unwrap()
                .is_some_and(|read| read.as_ref() == value(sequence, member))
        })
        .collect()
}

/// Both visibility views (`exists` and value reads) on both arms equal the
/// expected surviving rows.
fn assert_state(
    case: &str,
    (leased, native): (&Db, &Db),
    keyspace: KeySpace,
    writes: u64,
    expected: &[(u64, u8)],
) {
    for (arm, db) in [("leased", leased), ("native", native)] {
        assert_eq!(
            visible(db, keyspace, writes),
            expected,
            "{case}: {arm} exists"
        );
        assert_eq!(
            readable(db, keyspace, writes),
            expected,
            "{case}: {arm} get"
        );
    }
}

/// One owner with native's geometry against native Tidehunter at the parity
/// tip, for both decision shapes: equal
/// gates, equal ordered callbacks (keyspace, key, value, decision), equal
/// whole-file targets, each arm's terminal at its own Stop record below its own
/// processed upper, zero copied survivors on both arms, and equal visible state
/// (`exists` and value reads) right after the pass and after a reopen of both
/// arms. Byte positions differ by WAL format, so terminals and uppers are
/// checked per arm, not across.
///
/// D24: for a filtered keyspace the WAL-based pass copies nothing and drops
/// every entry below its terminal (`relocation/mod.rs` `relocate_stripe`,
/// `RelocationFlush::Cutoff`). The Stop is placed at member 0 of its batch, or
/// at member 1, where the member before it lies below the Stop record and goes.
/// Both arms then keep exactly the Stop record and every later record, and the
/// same keys survive.
///
/// The oracle runs with every entry in L0. Native's cutoff prunes only the L0
/// it rebuilds, so a key that lives only in a promoted, unloaded L1 blob is not
/// pruned by the pass; the hybrid mirrors that by applying `Drop` to the
/// in-memory level alone (`hybrid::RelocationApply::Drop`, covered by
/// `hybrid::table::tests::a_promoted_cell_is_not_pruned_by_the_drop`). The
/// hybrid fixture promotes no cell (`l0_max_entries` is Sui's default), so this
/// oracle compares the one state both arms can reach.
#[test]
fn one_owner_matches_native_gate_callbacks_frontiers_and_state() {
    const WRITES: u64 = 130;
    for member in [0u8, 1] {
        for decisions in [Decisions::RemoveOnly, Decisions::KeepAfterRemoves] {
            let case = format!("{decisions:?} stop member {member}");
            let leased_policy = Policy::new();
            let fixture = Fixture::new(1, shape(&leased_policy, &["a"]));
            let leased = fixture.open();
            let native_policy = Policy::new();
            let native_root = tempdir::TempDir::new("r1-native-parity").unwrap();
            let config = native_config(WRITES);
            let metrics = Metrics::new_in_enabled(&prometheus::Registry::new(), true);
            let native = open_native(native_root.path(), &native_policy, &config, &metrics);
            let a = leased.ks("a");
            for db in [&leased, &native] {
                for sequence in 0..WRITES {
                    write(db, sequence, &[a, a]);
                }
            }
            // Paper 3.1/4.4: the leased pass scans the durable processed
            // prefix; native applies the index synchronously, the leased owner
            // fsync runs in the background.
            leased.flush().unwrap();
            native
                .native()
                .unwrap()
                .force_rebuild_control_region()
                .unwrap();
            assert_eq!(
                native_levels(&native, a),
                (true, false),
                "{case}: premise, the forced native flush leaves every entry in L0"
            );
            // Positions come from each arm's index; no probe pass runs.
            let leased_offset = |sequence: u64| address(&leased, a, sequence).offset;
            let stop = (0..WRITES)
                .find(|&sequence| {
                    leased_offset(sequence) >= FILE
                        && native_position(&native, a, sequence, 0) >= FILE
                })
                .unwrap();
            let remove_below = match decisions {
                Decisions::RemoveOnly => stop,
                Decisions::KeepAfterRemoves => stop / 2,
            };
            // With Keep rows the case proves that a `Keep` decision copies
            // nothing on either arm: every Remove lies in WAL file 0, below
            // both targets.
            if decisions == Decisions::KeepAfterRemoves {
                let last_remove = remove_below - 1;
                assert!(
                    leased_offset(last_remove) < FILE
                        && native_position(&native, a, last_remove, 0) < FILE,
                    "{case}"
                );
            }
            // The Stop at member 0 keeps the whole batch on both arms; at member 1
            // the earlier member lies below the Stop record and is dropped on both.
            for policy in [&leased_policy, &native_policy] {
                policy.set(Some((stop, member)), remove_below);
            }
            let leased_pass = observe(&leased);
            let native_pass = observe_native(&native, &metrics, &native_policy, a);
            assert_eq!(leased_pass.gate, crate::RelocationGate::DidWork, "{case}");
            assert_eq!(native_pass.gate, leased_pass.gate, "{case}");
            let rows = |observation: &RelocationObservation| -> Vec<_> {
                observation
                    .callbacks
                    .iter()
                    .map(|callback| {
                        (
                            callback.keyspace,
                            callback.key.to_vec(),
                            callback.value.to_vec(),
                            callback.decision,
                        )
                    })
                    .collect()
            };
            assert_eq!(rows(&leased_pass), rows(&native_pass), "{case}");
            assert_eq!(
                callbacks(&leased_pass),
                expected_callbacks(a, (stop, member), remove_below),
                "{case}"
            );
            for (arm, pass, terminal) in [
                (
                    "leased",
                    &leased_pass,
                    member_address(&leased, a, stop, member),
                ),
                (
                    "native",
                    &native_pass,
                    native_position(&native, a, stop, member),
                ),
            ] {
                assert_eq!(pass.streams.len(), 1, "{case} {arm}");
                let stream = &pass.streams[0];
                assert_eq!(stream.terminal_position, terminal, "{case} {arm}");
                assert!(
                    stream.terminal_position < stream.processed_upper,
                    "{case} {arm}"
                );
                assert_eq!(stream.rounded_target, FILE, "{case} {arm}");
            }
            assert_eq!(
                leased_pass.copied_survivors, 0,
                "{case}: a filtered keyspace copies nothing"
            );
            assert_eq!(
                native_pass.copied_survivors, 0,
                "{case}: native copies nothing for a filtered keyspace"
            );
            // Both arms keep the Stop record and every later record; the Stop
            // batch's earlier members are dropped with the rest of the prefix.
            let expected: Vec<(u64, u8)> = (u64::from(member)..2)
                .map(|member| (stop, member as u8))
                .chain(
                    (stop + 1..WRITES)
                        .flat_map(|sequence| (0..2).map(move |member| (sequence, member))),
                )
                .collect();
            let arms = (leased.as_ref(), native.as_ref());
            assert_state(
                &format!("{case}, after the pass"),
                arms,
                a,
                WRITES,
                &expected,
            );
            leased.wait_for_background_threads_to_finish().unwrap();
            native.wait_for_background_threads_to_finish().unwrap();
            let leased = fixture.open();
            let native = open_native(native_root.path(), &native_policy, &config, &metrics);
            let arms = (leased.as_ref(), native.as_ref());
            assert_state(&format!("{case}, after reopen"), arms, a, WRITES, &expected);
            leased.wait_for_background_threads_to_finish().unwrap();
            native.wait_for_background_threads_to_finish().unwrap();
        }
    }
}

/// No `StopRelocation` in the window: native's scan reaches `EndOfWal` and
/// leaves its terminal at 0, so the pass performs no stripe (no copy, no
/// cutoff, no retirement, no callback past the scan). The hybrid must do the
/// same; the clean tail at the durable end is the fork's D27 rule, extras-only.
///
/// Both arms call the same filters, copy nothing, drop nothing and keep every
/// key after the pass and after a reopen.
#[test]
fn no_stop_matches_native_and_leaves_every_key() {
    const WRITES: u64 = 130;
    let leased_policy = Policy::new();
    let fixture = Fixture::new(1, shape(&leased_policy, &["a"]));
    let leased = fixture.open();
    let native_policy = Policy::new();
    for policy in [&leased_policy, &native_policy] {
        // No Stop, and every put is kept.
        policy.set(None, 0);
    }
    let native_root = tempdir::TempDir::new("r1-native-no-stop").unwrap();
    let config = native_config(WRITES);
    let metrics = Metrics::new_in_enabled(&prometheus::Registry::new(), true);
    let native = open_native(native_root.path(), &native_policy, &config, &metrics);
    let a = leased.ks("a");
    for db in [&leased, &native] {
        for sequence in 0..WRITES {
            write(db, sequence, &[a, a]);
        }
    }
    leased.flush().unwrap();
    native
        .native()
        .unwrap()
        .force_rebuild_control_region()
        .unwrap();
    // Premise: the hybrid's whole durable prefix is processed, so no batch
    // lies at or above the scan cut and the scan ends at the durable end. This
    // is the state native reaches at `EndOfWal` with nothing above its upper
    // limit.
    let core = leased.remote_for_test().write_core();
    let mut tries = 0u32;
    loop {
        let q = core.table.last_processed();
        let published = core.published_next();
        if q.epoch == core.epoch && q.sequence == published {
            break;
        }
        assert!(
            tries < 1_000_000,
            "premise: the index never applied the whole prefix: {q:?} vs {published}"
        );
        tries += 1;
        std::thread::yield_now();
    }
    let leased_pass = observe(&leased);
    let native_pass = observe_native(&native, &metrics, &native_policy, a);
    assert_eq!(
        leased_pass.gate,
        crate::RelocationGate::NoWork,
        "no Stop leaves the hybrid pass with nothing to do: {leased_pass:?}"
    );
    assert_eq!(native_pass.gate, leased_pass.gate);
    let rows = |observation: &RelocationObservation| -> Vec<_> {
        observation
            .callbacks
            .iter()
            .map(|callback| {
                (
                    callback.keyspace,
                    callback.key.to_vec(),
                    callback.value.to_vec(),
                    callback.decision,
                )
            })
            .collect()
    };
    assert_eq!(rows(&leased_pass), rows(&native_pass));
    let expected_callbacks: Vec<(KeySpace, u64, u8, Decision)> = (0..WRITES)
        .flat_map(|sequence| (0..2).map(move |member| (a, sequence, member, Decision::Keep)))
        .collect();
    assert_eq!(callbacks(&leased_pass), expected_callbacks);
    assert_eq!(leased_pass.copied_survivors, 0);
    assert_eq!(native_pass.copied_survivors, 0);
    for (arm, pass) in [("leased", &leased_pass), ("native", &native_pass)] {
        assert_eq!(pass.streams.len(), 1, "{arm}");
        assert_eq!(pass.streams[0].terminal_position, 0, "{arm}");
        assert_eq!(pass.streams[0].rounded_target, 0, "{arm}");
    }
    // The hybrid reached the durable end (a clean tail past one file), so the
    // fork's clean-tail rule would have relocated here.
    assert!(
        leased_pass.streams[0].processed_upper > FILE,
        "premise: the hybrid's clean tail lies past one whole file: {leased_pass:?}"
    );
    let all: Vec<(u64, u8)> = (0..WRITES)
        .flat_map(|sequence| (0..2).map(move |member| (sequence, member)))
        .collect();
    let arms = (leased.as_ref(), native.as_ref());
    assert_state("no Stop, after the pass", arms, a, WRITES, &all);
    leased.wait_for_background_threads_to_finish().unwrap();
    native.wait_for_background_threads_to_finish().unwrap();
    let leased = fixture.open();
    let native = open_native(native_root.path(), &native_policy, &config, &metrics);
    let arms = (leased.as_ref(), native.as_ref());
    assert_state("no Stop, after reopen", arms, a, WRITES, &all);
    leased.wait_for_background_threads_to_finish().unwrap();
    native.wait_for_background_threads_to_finish().unwrap();
}

/// The test slot does not coalesce: a second named pass while one runs is
/// `Busy`, an ordinary start is admitted and coalesced, and the parked pass
/// completes after release.
#[test]
fn observed_pass_slot_is_busy_while_occupied() {
    let policy = Policy::new();
    let fixture = Fixture::new(1, shape(&policy, &["a"]));
    let db = fixture.open();
    let a = db.ks("a");
    for sequence in 0..4 {
        write(&db, sequence, &[a, a]);
    }
    // Paper 3.1/4.4: the pass scans the durable processed prefix.
    db.flush().unwrap();
    let (entered, waiting) = mpsc::sync_channel(1);
    let (resume, gate) = mpsc::sync_channel(1);
    *policy.pause.lock() = Some((entered, gate));
    let parked = {
        let db = Arc::clone(&db);
        thread::spawn(move || observe(&db))
    };
    waiting.recv_timeout(Duration::from_secs(60)).unwrap();
    assert!(matches!(
        db.start_relocation_for_test(Instant::now() + Duration::from_secs(1)),
        Err(RelocationTestError::Busy)
    ));
    db.start_relocation().unwrap();
    db.start_relocation().unwrap();
    resume.send(()).unwrap();
    let observation = parked.join().unwrap();
    assert_eq!(observation.gate, crate::RelocationGate::NoWork);
    assert_eq!(observation.callbacks.len(), 8);
    // The coalesced start ran or is queued; a new named pass is admitted.
    assert_eq!(observe(&db).callbacks.len(), 8);
    db.wait_for_background_threads_to_finish().unwrap();
    drop(fixture);
}

/// Rewrites both members of `sequence` with a value that still decodes as
/// `(sequence, member)` but carries `marker` in its filler bytes.
fn rewrite(db: &Arc<Db>, keyspace: KeySpace, sequence: u64, marker: u8) {
    let mut batch = db.write_batch();
    for member in 0..2u8 {
        let mut value = value(sequence, member);
        value[9] = marker;
        batch.write(keyspace, key(sequence, member), value);
    }
    batch.commit().unwrap();
}

/// A write admitted after the scan cut and before the unread drop survives
/// it: the drop is bounded by each stream's terminal, which the scan froze at
/// or below the durable end, so the newer position lies above it (paper 4.4:
/// relocation reclaims processed bytes). The scanned `Remove` rows below the
/// terminal are gone; the rewrite keeps its value.
#[test]
fn a_rewrite_after_the_scan_cut_survives_the_unread_drop() {
    const WRITES: u64 = 130;
    const MARKER: u8 = 0xA5;
    let policy = Policy::new();
    let fixture = Fixture::new(1, shape(&policy, &["a"]));
    let db = fixture.open();
    let a = db.ks("a");
    for sequence in 0..WRITES {
        write(&db, sequence, &[a, a]);
    }
    let offsets: Vec<u64> = (0..WRITES)
        .map(|sequence| address(&db, a, sequence).offset)
        .collect();
    let stop = first_in_second_file(&offsets);
    // RemoveOnly up to the Stop: every scanned record before it is Remove and
    // the Stop member ends the scan before any Keep is seen, so the pass takes
    // the unread-drop path.
    policy.set(Some((stop, 1)), stop);
    db.flush().unwrap();
    let (entered, waiting) = mpsc::sync_channel(1);
    let (resume, gate) = mpsc::sync_channel(1);
    *policy.pause.lock() = Some((entered, gate));
    let pass = {
        let db = Arc::clone(&db);
        thread::spawn(move || observe(&db))
    };
    waiting.recv_timeout(Duration::from_secs(60)).unwrap();
    // Sequence 0 was already scanned as Remove; the rewrite lands above the
    // frozen scan cut while the pass is parked at its first filter call.
    rewrite(&db, a, 0, MARKER);
    resume.send(()).unwrap();
    let observation = pass.join().unwrap();
    assert_eq!(observation.gate, crate::RelocationGate::DidWork);
    // The scanned Remove rows below the terminal are dropped...
    assert!(!exists(&db, a, 1, 0), "a scanned Remove row survives");
    assert!(!exists(&db, a, 1, 1), "a scanned Remove row survives");
    // ...and the rewrite above the scan cut keeps its value.
    let read = db
        .get(a, &key(0, 0))
        .unwrap()
        .expect("the rewrite is readable");
    let mut expected = value(0, 0);
    expected[9] = MARKER;
    assert_eq!(
        read.as_ref(),
        expected.as_slice(),
        "the rewrite was dropped"
    );
    db.wait_for_background_threads_to_finish().unwrap();
    drop(fixture);
}
