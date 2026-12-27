//! R1 coordinator pass on the leased ordinary-file fixture.
//!
//! * A dead, durably sealed file of the serving fencing generation is
//!   unlinked by `retire_history_before` while a writer keeps appending into
//!   later files, with no authority restart.
//! * Crash equivalence: the GC run and a no-GC control (R0 shadow mode keeps
//!   the same logical pruning, checkpoints and floor and suppresses every
//!   physical retirement) are crashed after the same writes, including at
//!   each owner-side retirement boundary, and must reopen to the same
//!   logical state, read directly from the owner WAL. A crash freezes the
//!   on-disk image both processes leave at that instant (a process kill
//!   keeps the page cache, so file contents are the image) before any
//!   teardown I/O, then restarts both processes on that image.
//!
//! Ordinary files never qualify the Linux target; kernel namespace drain is
//! the CI kernel job's to prove.
use super::pipeline_tests::{open_live_fixture_host, trusted_owner_host_config};
use super::*;
use crate::Decision;
use crate::distributed::codec::BatchLimits;

use crate::distributed::group::GroupLimits;
use crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics;
use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
use crate::distributed::storage::CrashCut;
use crate::distributed::tcp::{
    LiveClientConfig, OwnerHostConfig, ServeShutdown, StorageNode, TcpLimits, Transport,
};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::{KeyShapeBuilder, KeySpaceConfig, KeyType};
use std::fs;
use std::net::TcpListener;
use std::sync::atomic::AtomicBool;

const KIB: u64 = 1024;
const KEYS: usize = 64;
const VALUE: usize = 16 * KIB as usize;
const FILE_BYTES: u64 = 1024 * KIB;
/// About four 1 MiB files before the first prune.
const INITIAL_WRITES: usize = 240;
const ROUND_WRITES: usize = 48;
const ROUNDS: usize = 6;
/// Directories that make up both processes' durable state.
const CRASH_STATE: [&str; 3] = ["owner", "owner.configfs", "authority"];

/// One owner process: the node and its serving thread.
struct Owner {
    node: Arc<StorageNode>,
    stop: Arc<ServeShutdown>,
    server: Option<JoinHandle<()>>,
}

impl Owner {
    /// Close the listener and every session: the owner receives nothing
    /// more, as after a kill. The node itself stays alive until dropped.
    fn stop_serving(&mut self) {
        self.stop.stop();
        if let Some(server) = self.server.take() {
            server.join().unwrap();
        }
    }
}

/// Copy `src` to `dst` as a crash image. WAL files are hard links so their
/// inode stays the one that seals and pending retirements bind; metadata is
/// copied, so later teardown renames cannot change the image. A file renamed
/// away during the copy (a root install in flight) is skipped: either root
/// generation is a valid crash state.
fn freeze(src: &Path, dst: &Path) {
    fs::create_dir(dst).unwrap();
    for entry in fs::read_dir(src).unwrap().flatten() {
        let from = entry.path();
        let to = dst.join(entry.file_name());
        let kind = entry.file_type().unwrap();
        let result = if kind.is_dir() {
            freeze(&from, &to);
            Ok(())
        } else if kind.is_symlink() {
            fs::read_link(&from).and_then(|target| std::os::unix::fs::symlink(target, &to))
        } else if entry.file_name().to_string_lossy().starts_with("wal_") {
            fs::hard_link(&from, &to)
        } else {
            super::crash_image::copy_file(&from, &to);
            Ok(())
        };
        match result {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("crash image of {from:?} failed: {error}"),
        }
    }
}

/// `path`'s own metadata (a symlink is not followed), if it exists.
fn entry_metadata(path: &Path) -> Option<fs::Metadata> {
    fs::symlink_metadata(path).ok()
}

/// `live` already is the frozen `image` entry: the same directory slot, the
/// same symlink target, or the same inode (WAL files are frozen as hard
/// links). Such an entry is kept, so its identity survives.
fn unchanged(image: &Path, live: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let (Some(frozen), Some(current)) = (entry_metadata(image), entry_metadata(live)) else {
        return false;
    };
    let (frozen_kind, current_kind) = (frozen.file_type(), current.file_type());
    if frozen_kind.is_dir() || current_kind.is_dir() {
        frozen_kind.is_dir() && current_kind.is_dir()
    } else if frozen_kind.is_symlink() || current_kind.is_symlink() {
        frozen_kind.is_symlink()
            && current_kind.is_symlink()
            && fs::read_link(image).ok() == fs::read_link(live).ok()
    } else {
        (frozen.dev(), frozen.ino()) == (current.dev(), current.ino())
    }
}

/// Put the crash image `image` back into `live` in place, as a killed
/// process leaves it. Entries the image still matches (see `unchanged`)
/// keep their identity: the target journal binds its state and sealed
/// directories and every configfs directory and link by device and inode.
/// Everything else in `live` is replaced by the image, by rename.
fn restore(image: &Path, live: &Path) {
    for entry in fs::read_dir(live).unwrap().flatten() {
        let path = entry.path();
        if unchanged(&image.join(entry.file_name()), &path) {
            continue;
        }
        if entry.file_type().unwrap().is_dir() {
            fs::remove_dir_all(&path).unwrap();
        } else {
            fs::remove_file(&path).unwrap();
        }
    }
    for entry in fs::read_dir(image).unwrap().flatten() {
        let to = live.join(entry.file_name());
        if !unchanged(&entry.path(), &to) {
            fs::rename(entry.path(), &to).unwrap();
        } else if entry.file_type().unwrap().is_dir() {
            restore(&entry.path(), &to);
        }
    }
}

/// The data keyspace of the fixture, plus a filtered keyspace that carries
/// the scan's Stop.
///
/// A pass with no Stop and no record at or above the scan cut does nothing, as
/// native's scan at `EndOfWal` does: no copy, no cutoff and no retirement.
/// Native's WAL-relocation tests always supply a Stop filter for that reason.
fn shape() -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config("root", 32, 1, KeyType::uniform(1), KeySpaceConfig::new());
    builder.add_key_space_config(
        "stop",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_relocation_filter(|_: &[u8], _: &[u8]| Decision::StopRelocation),
    );
    builder.build()
}

/// Appends the scan's Stop in the serving generation above the data set.
/// One marker suffices: it stays above every later write, and the pass never
/// needs to reclaim past it.
fn stop_marker(db: &ConcurrentRemoteDatabase) {
    db.write_batch(vec![Mutation::Put {
        keyspace: KeySpace(1),
        key: b"stop-mkr".to_vec().into(),
        value: vec![1; 64].into(),
    }])
    .unwrap();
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
    host_config: OwnerHostConfig,
    shape: KeyShape,
    address: String,
    live: Arc<LiveNvmeMetrics>,
    owner: Option<Owner>,
    // Dropped last: owner WAL files and the authority directory live here.
    root: tempdir::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let root = tempdir::TempDir::new("r1-dead-wal-files").unwrap();
        let shape = shape();
        let tls = TlsFiles {
            transport: Transport::TcpTrusted,
            ca: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            server_name: "trusted-test-cluster".into(),
        };
        let address = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string();
        let config = RemoteDatabaseConfig {
            storage: LocalInventoryConfig {
                database: [0; 16],
                partitions: vec![0],
                batch_limits: BatchLimits {
                    max_operations: 32,
                    max_encoded_bytes: 64 * KIB as usize,
                },
                group_limits: GroupLimits {
                    max_batches: 32,
                    max_encoded_bytes: 256 * KIB as usize,
                },
                // Two fragments per file: every second extent rolls a file.
                fragment_bytes: 512 * KIB,
                wal_file_bytes: 1024 * KIB,
                max_batches_per_partition: 8192,
                max_reference_metadata_bytes: 64 * 1024 * KIB as usize,
            },
            endpoints: vec![RemoteEndpoint {
                partition: 0,
                address: address.clone(),
                server_name: tls.server_name.clone(),
            }],
            tls,
            timeout: Duration::from_secs(60),
            admission_timeout: None,
            max_pending_batches: 64,
            fixed_window: false,
            max_pending_bytes: 32 * 1024 * KIB as usize,
            inbox_spin_us: 0,
            ack_spin_us: 0,
            owner_append_occupancy: 16,
            leased_submit_redrain: true,
            target_inflight: None,
            max_wait_us: 0,
            leased_min_batches_per_frame: 2.0,
            leased_seal_mode: LeasedSealMode::Adaptive,
            tracker_linger_us: 200,
            read_cache_bytes: 0,
            read_memory_allowance_bytes: 128 * 1024 * KIB as usize,
            read_grants_per_owner: RemoteDatabaseConfig::DEFAULT_MAX_READ_GRANTS_PER_OWNER,
            cpu_dma_latency: false,
            max_pending_reads: 64,
            max_pending_read_bytes: 16 * 1024 * KIB as usize,
            write_profile_limit: 0,
            // No scheduler-starvation lapse in a fixture: a test binary runs
            // several fixtures at once, and a lapse test sets its own lease.
            coordinator_lease_ms: 30_000,
            resume_transient_writes: true,
            live_nvme: LiveClientConfig {
                host_nqn: "nqn.2026-01.test:r1-dead-files".into(),
                host_id: [3; 16],
                owner_identities: Default::default(),
                leased_write_window: Some(4),
                max_inflight_requests: 32,
                max_inflight_bytes: 4 * 1024 * KIB as usize,
                // Handshakes and requests wait for owner progress, never for
                // elapsed time; the suite cap bounds only a dead peer.
                connect_timeout_ms: PROGRESS_CAP.as_millis() as u64,
                io_timeout_ms: PROGRESS_CAP.as_millis() as u64,
                queue_geometry: Default::default(),
                archive_io_queues: None,
                archive_queue_size: None,
                archive_read_io_cap: None,
            },
            index: HybridIndexConfig {
                relocation_max_reclaim_pct: 100,
                ..HybridIndexConfig::default()
            },
        };
        let host_config = trusted_owner_host_config(root.path().join("owner"));
        let mut fixture = Self {
            config,
            host_config,
            shape,
            address,
            live: LiveNvmeMetrics::new(),
            owner: None,
            root,
        };
        fixture.start_owner();
        fixture
    }

    /// Start (or restart after a crash) the owner process on the same root,
    /// target journal and address. Recovery repeats any pending retirement.
    fn start_owner(&mut self) {
        let host = open_live_fixture_host(self.host_config.clone()).unwrap();
        // std sets SO_REUSEADDR on Unix listeners: the restarted owner binds
        // the address its predecessor released.
        let listener = TcpListener::bind(&self.address).unwrap();
        let stop = Arc::new(ServeShutdown::new().unwrap());
        let serving = Arc::clone(&host);
        let stopping = stop.clone();
        let tls = self.config.tls.clone();
        // A frame waits for the served work, not for elapsed time: the
        // fixture outlives a loaded test binary, and only a dead peer reaches
        // the suite cap.
        let limits = TcpLimits {
            io_timeout: PROGRESS_CAP,
            ..TcpLimits::default()
        };
        let server = thread::spawn(move || serving.serve(listener, tls, limits, stopping).unwrap());
        if self.config.storage.database == [0; 16] {
            authority_lifecycle::provision_for_test(
                &self.root.path().join("authority"),
                &self.shape,
                &mut self.config,
            )
            .unwrap();
        }
        let node = host.database(&self.config.storage.database).unwrap();
        self.owner = Some(Owner {
            node,
            stop,
            server: Some(server),
        });
    }

    fn node(&self) -> &StorageNode {
        &self.owner.as_ref().unwrap().node
    }

    fn database_root(&self) -> PathBuf {
        self.host_config.root.join(format!(
            "db-{}",
            crate::distributed::tcp::host::identity::database_hex(&self.config.storage.database)
        ))
    }

    /// Open the authority with every client on the ordinary-file live fixture
    /// from the start, so a reopen's recovery reads use it too.
    fn open(&self) -> ConcurrentRemoteDatabase {
        let db = RemoteDatabase::open_with_local_live_fixture(
            &self.root.path().join("authority"),
            &self.shape,
            self.config.clone(),
            true,
        )
        .unwrap();
        for worker in &db.core.clients {
            worker
                .client
                .lock()
                .set_live_metrics(self.live.clone())
                .unwrap();
        }
        ConcurrentRemoteDatabase::new(db).unwrap()
    }

    /// Process kill of both sides. The owner stops serving first, so no
    /// coordinator teardown request reaches it. Then the on-disk image is
    /// frozen before any teardown I/O: in-process teardown (live writer
    /// close, owner syncer catch-up root) is not what a killed process does,
    /// and after an injected cut it could install a root from pre-publication
    /// RAM. Both processes are torn down, the frozen image is put back in
    /// place (see `restore`), and both restart on it.
    fn crash(&mut self, db: ConcurrentRemoteDatabase) -> ConcurrentRemoteDatabase {
        let mut owner = self.owner.take().unwrap();
        owner.stop_serving();
        // No grant can follow; finish the preparers' current step so the
        // image is taken at a step boundary of the target journal.
        owner.node.stop_file_preparers_for_test();
        let image = self.root.path().join("crash-image");
        if image.exists() {
            fs::remove_dir_all(&image).unwrap();
        }
        fs::create_dir(&image).unwrap();
        for name in CRASH_STATE {
            freeze(&self.root.path().join(name), &image.join(name));
        }
        db.write_core().test_hooks.lock().skip_shutdown_checkpoint = true;
        drop(db);
        drop(owner);
        for name in CRASH_STATE {
            restore(&image.join(name), &self.root.path().join(name));
        }
        // Kept WAL files still have their frozen hard link in the image; the
        // target refuses a backing file with more than one link.
        fs::remove_dir_all(&image).unwrap();
        self.start_owner();
        self.open()
    }

    /// Sorted WAL file indexes of `generation` on the owner.
    /// The owner's live, registered serving files of `generation`: in the WAL
    /// file table with a read-pin counter, final geometry and an open counter.
    /// This is the set a retirement can target. `wal_files` is a directory
    /// view instead and also names a preallocated file the mapper has not
    /// extended or registered yet, which cannot be pinned.
    fn live_serving_files(&self, generation: u64) -> Vec<u64> {
        self.node()
            .log_for_test(generation)
            .live_serving_files_for_test()
    }

    /// The owner's directory of `generation`, gone once an open has trimmed it.
    fn generation_directory(&self, generation: u64) -> PathBuf {
        self.database_root()
            .join(format!("epoch_{generation:016x}"))
    }

    fn wal_files(&self, generation: u64) -> Vec<u64> {
        let mut files: Vec<u64> = fs::read_dir(self.generation_directory(generation))
            .unwrap()
            .flatten()
            .filter_map(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                u64::from_str_radix(name.strip_prefix("wal_")?, 16).ok()
            })
            .collect();
        files.sort_unstable();
        files
    }
}

fn key(sequence: usize) -> Vec<u8> {
    let mut key = vec![0; 32];
    key[..8].copy_from_slice(&((sequence % KEYS) as u64).to_be_bytes());
    key
}

/// Distinct per write: the sequence in the first bytes, then a fill byte.
fn value(sequence: usize) -> Vec<u8> {
    let mut value = vec![(sequence % 251) as u8; VALUE];
    value[..8].copy_from_slice(&(sequence as u64).to_be_bytes());
    value
}

fn churn(db: &ConcurrentRemoteDatabase, first: usize, count: usize) {
    for sequence in first..first + count {
        db.write_batch(vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: key(sequence).into(),
            value: value(sequence).into(),
        }])
        .unwrap();
    }
}

/// Final value of each hot key after `writes` acknowledged writes.
fn model(writes: usize) -> BTreeMap<Vec<u8>, Vec<u8>> {
    (writes.saturating_sub(KEYS)..writes)
        .map(|sequence| (key(sequence), value(sequence)))
        .collect()
}

/// Every indexed key with its value read through the production value path,
/// from the owner WAL, so the check covers exactly the bytes retirement could
/// have removed.
fn logical_state(db: &ConcurrentRemoteDatabase) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let cut = db.hybrid_table().current();
    pipeline_tests::index_entries(db.hybrid_table(), KeySpace(0), cut)
        .into_iter()
        .filter(|(_, position)| position.is_valid())
        .map(|(key, _)| {
            let value = pipeline_tests::read_at_cut(db, KeySpace(0), &key, cut)
                .unwrap()
                .expect("an indexed put reads back");
            (key.to_vec(), value.to_vec())
        })
        .collect()
}

/// One production relocation pass: copy and re-point the survivors of the
/// oldest files, store the index, adopt the callback start, and retire every
/// dead sealed file under the retirement gate.
/// One relocation pass. As native, a pass reclaims only when a record lies above
/// its scan cut `Q` (or a filter stops), so `Q` is held below one later delete
/// of an absent key.
fn retire(db: &ConcurrentRemoteDatabase) -> Result<(), LocalDbError> {
    let (_, latch) = db.hybrid_table().pin_checkpoint();
    db.write_batch(vec![Mutation::Delete {
        keyspace: KeySpace(0),
        key: vec![0xff; 32].into(),
    }])?;
    let result = db
        .relocation_pass(false, &AtomicBool::new(false))
        .map(|_| ());
    drop(latch);
    result
}

/// No-GC control: identical writes with no relocation pass at all, so no
/// physical retirement happens, crashed after `writes` and reopened.
fn control_after_crash(writes: usize) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut fixture = Fixture::new();
    let db = fixture.open();
    churn(&db, 0, INITIAL_WRITES.min(writes));
    let mut written = INITIAL_WRITES.min(writes);
    while written < writes {
        let count = ROUND_WRITES.min(writes - written);
        churn(&db, written, count);
        written += count;
    }
    let files = fixture.wal_files(db.epoch);
    let expected: Vec<u64> = (0..files.len() as u64).collect();
    assert_eq!(files, expected, "the no-GC control lost a file");
    assert_eq!(fixture.node().file_maintenance_stats().retired_files, 0);
    let db = fixture.crash(db);
    let state = logical_state(&db);
    db.shutdown().unwrap();
    state
}

/// Control for `logical_state`: this suite's equality checks read every value
/// from the owner WAL, so a file unlinked behind the owner's back cannot be
/// invisible to them. The owner process keeps its files open, so the unlink
/// becomes visible when the owner restarts (`Fixture::crash`); after it, the
/// restart or the read of a value that lived in an unlinked file must fail. If
/// it did not, every `logical_state(..) == model(..)` assertion above could
/// pass without reading the files retirement removes.
///
/// The same crash and reopen succeed with every file present
/// (`control_after_crash`), so a failure here is attributable to the unlink.
#[test]
fn a_force_unlinked_live_file_cannot_pass_the_logical_state_check() {
    let mut fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    churn(&db, 0, INITIAL_WRITES);
    let files = fixture.wal_files(generation);
    assert!(
        files.len() >= 3,
        "the fixture must seal several files: {files:?}"
    );
    // Native visibility returns before the watermark advances.
    db.write_core().wait_settled().unwrap();
    assert_eq!(
        logical_state(&db),
        model(INITIAL_WRITES),
        "the control's baseline"
    );
    // The newest `KEYS` writes are the live versions (1 MiB): they span the
    // newest file and the one before it. Unlink every file but the newest.
    for file in &files[..files.len() - 1] {
        let path = fixture
            .database_root()
            .join(format!("epoch_{generation:016x}"))
            .join(format!("wal_{file:016x}"));
        fs::remove_file(path).unwrap();
    }
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let db = fixture.crash(db);
        logical_state(&db)
    }));
    match outcome {
        Err(_) => {}
        Ok(state) => assert_ne!(
            state,
            model(INITIAL_WRITES),
            "values whose files were unlinked still read: the check is vacuous"
        ),
    }
}

#[test]
fn dead_sealed_serving_file_is_unlinked_while_writes_continue() {
    {
        let mut fixture = Fixture::new();
        let db = fixture.open();
        let generation = db.epoch;
        churn(&db, 0, INITIAL_WRITES);
        // The Stop above the initial data gives the passes a terminal: the
        // writer's later appends stay above it and are never scanned.
        stop_marker(&db);
        let mut written = INITIAL_WRITES;
        let mut retired_while_writing = None;
        let deadline = Instant::now() + Duration::from_secs(120);
        while retired_while_writing.is_none() {
            // The writer appends into the open (later) file while the pass
            // pages, proves and unlinks dead sealed files.
            let retired_before = fixture.node().file_maintenance_stats().retired_files;
            thread::scope(|scope| {
                let writer = scope.spawn(|| churn(&db, written, ROUND_WRITES));
                retire(&db).unwrap();
                writer.join().unwrap();
            });
            written += ROUND_WRITES;
            let retired = fixture.node().file_maintenance_stats().retired_files;
            if retired > retired_before {
                retired_while_writing = fixture.wal_files(generation).last().copied();
            }
            assert!(
                Instant::now() < deadline,
                "no dead sealed file was retired while writes continued (wrote {written})"
            );
        }
        let highest_at_retirement =
            retired_while_writing.expect("the progress loop ended on a retirement");
        // Keep writing until a file after the newest one at the first
        // retirement exists; that one may have been prepared ahead.
        let files = loop {
            churn(&db, written, ROUND_WRITES);
            written += ROUND_WRITES;
            let files = fixture.wal_files(generation);
            if files.last().copied() > Some(highest_at_retirement) {
                break files;
            }
            assert!(
                Instant::now() < deadline,
                "no writes reached a later file (wrote {written})"
            );
        };
        assert!(!files.contains(&0), "file 0 still present: {files:?}");
        let stats = fixture.node().file_maintenance_stats();
        assert!(stats.sealed_files >= stats.retired_files && stats.retired_files >= 1);
        assert_eq!(stats.prepared_gate_waits, 0, "{stats:?}");
        assert!(db.ensure_healthy().is_ok());
        assert_eq!(db.epoch, generation, "no authority restart");
        // A checkpoint adopts the newest writes before reading them back.
        retire(&db).unwrap();
        // Native visibility returns before the watermark advances.
        db.write_core().wait_settled().unwrap();
        let state = logical_state(&db);
        assert_eq!(state, model(written));
        // Crash equivalence with the no-GC control after the same writes.
        let db = fixture.crash(db);
        assert_eq!(logical_state(&db), control_after_crash(written));
        // The reopened authority keeps serving after the retirement.
        churn(&db, written, ROUND_WRITES);
        retire(&db).unwrap();
        // Native visibility returns before the watermark advances.
        db.write_core().wait_settled().unwrap();
        assert_eq!(logical_state(&db), model(written + ROUND_WRITES));
        db.shutdown().unwrap();
    }
}

/// A retired serving file leaves no handle in the controller pool: its
/// controller serves the other files of the subsystem and stays, so nothing
/// else would close the handle.
#[test]
fn a_retired_serving_file_leaves_no_pool_handle() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    churn(&db, 0, INITIAL_WRITES);
    stop_marker(&db);
    let mut written = INITIAL_WRITES;
    let deadline = Instant::now() + PROGRESS_CAP;
    while fixture.wal_files(generation).contains(&0) {
        retire(&db).unwrap();
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        assert!(Instant::now() < deadline, "file 0 was never retired");
    }
    let core = db.write_core();
    let pool = core.live_pool.clone().unwrap();
    let held = |file| {
        let name = wal_export_name(
            FILES_PER_SUBSYSTEM,
            core.config.storage.database,
            0,
            generation,
            file,
        );
        pool.holds_member(&name.nqn, name.nsid)
    };
    let files = fixture.wal_files(generation);
    assert!(
        files.iter().any(|&file| held(file)),
        "the pool keeps the handles of files in use: {files:?}"
    );
    let left: Vec<u64> = (0..*files.last().unwrap())
        .filter(|file| !files.contains(file) && held(*file))
        .collect();
    assert!(
        left.is_empty(),
        "retired files {left:?} still have a handle"
    );
    db.shutdown().unwrap();
}

/// A live read pin on a serving-generation file defers that file's
/// retirement: the pass asks `victims_pinned`, gets `Busy`, and unlinks
/// nothing. When the owning session closes, its pins drop and the next passes
/// retire the file. This is the zombie bound: a pin lives only while its
/// control session does.
#[test]
fn a_pinned_serving_file_is_retired_only_after_its_session_closes() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    churn(&db, 0, INITIAL_WRITES);
    stop_marker(&db);
    // A synthetic session no real control connection can reuse: a real
    // session id releases its pins when it closes, including this test's.
    let session = u64::MAX - 1;
    // File allocation follows the writes asynchronously, and the WAL mapper
    // preallocates a file before it extends and registers it. `wal_files()` is
    // a directory view, so it can name a file that is not yet pinnable; the
    // live serving set is the one a retirement can target. Churn until that
    // set exists (observed progress, bounded), never a timing premise.
    let mut written = INITIAL_WRITES;
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut files = fixture.live_serving_files(generation);
    while files.is_empty() {
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        stop_marker(&db);
        files = fixture.live_serving_files(generation);
        assert!(
            Instant::now() < deadline,
            "the writes never created a live serving file"
        );
    }
    // Pin on the owner, not on the directory listing: a file can be retired
    // or not yet registered between `wal_files` and this loop, so pin every
    // file that is still live and require at least one. The claim is that a
    // pinned file stays; a file that was already gone was never pinned. If a
    // whole listing loses that race, create newer serving files and retry.
    let mut pinned = Vec::new();
    for _ in 0..ROUNDS {
        files = fixture.wal_files(generation);
        pinned.clear();
        for (index, &file) in files.iter().enumerate() {
            if fixture
                .node()
                .pin_file_for_test([0x30 + index as u8; 16], generation, session, file)
            {
                pinned.push(file);
            }
        }
        if !pinned.is_empty() {
            break;
        }
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        stop_marker(&db);
    }
    assert!(
        !pinned.is_empty(),
        "no listed serving file was still pinnable: {files:?}"
    );
    let before = fixture.node().file_maintenance_stats().retired_files;
    let busy_before = fixture.node().file_maintenance_stats().busy_retirements;
    // The first pass may find no dead target. Churn until one exists: every
    // proposal then names a pinned file and answers Busy.
    for _ in 0..ROUNDS {
        retire(&db).unwrap();
        if fixture.node().file_maintenance_stats().busy_retirements > busy_before {
            break;
        }
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
    }
    assert_eq!(
        fixture.node().file_maintenance_stats().retired_files,
        before,
        "a pinned serving file is not retired"
    );
    assert!(
        fixture.node().file_maintenance_stats().busy_retirements > busy_before,
        "the pass proposed a pinned file and answered Busy"
    );
    let current = fixture.wal_files(generation);
    for file in &pinned {
        assert!(
            current.contains(file),
            "pinned file {file} is unlinked: {current:?}"
        );
    }
    // The session closes: the owner drops every pin it owned.
    fixture.node().release_session_pins(session);
    for _ in 0..ROUNDS {
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        retire(&db).unwrap();
        if fixture.node().file_maintenance_stats().retired_files > before {
            break;
        }
    }
    assert!(
        fixture.node().file_maintenance_stats().retired_files > before,
        "the retirement proceeds once the pins are released"
    );
    assert!(
        !fixture.wal_files(generation).contains(&files[0]),
        "the first serving file is unlinked after the release"
    );
    db.shutdown().unwrap();
}

/// The resolve-vs-retire race, resolve first: the owner has resolved the
/// member's leases (its file counter is incremented) but has not published the
/// pin. A serving retirement must close the counter, see the unpublished
/// holder, and answer Busy instead of revoking the file under the read.
/// Without the reservation's close, `victims_pinned` cannot see the read and
/// the pass revokes and unlinks the victim.
#[test]
fn a_serving_retirement_is_busy_while_a_resolve_holds_an_unpublished_pin() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    churn(&db, 0, KEYS);
    // The publication watermark may lag the acknowledged writes, and no pass
    // re-points above a held cut: pin until the cut reaches past WAL file 0, or
    // no pass ever proposes that file.
    let deadline = Instant::now() + PROGRESS_CAP;
    let (cut, pin) = loop {
        let (cut, pin) = db.hybrid_table().pin_checkpoint();
        if db
            .hybrid_table()
            .get(KeySpace(0), &key(KEYS - 1), cut)
            .unwrap()
            .is_some_and(|last| last.offset() >= FILE_BYTES)
        {
            break (cut, pin);
        }
        assert!(
            Instant::now() < deadline,
            "premise: the pinned cut reaches past WAL file 0"
        );
        thread::yield_now();
    };
    let stale = db
        .hybrid_table()
        .get(KeySpace(0), &key(0), cut)
        .unwrap()
        .unwrap();
    assert_eq!(
        stale.offset() / FILE_BYTES,
        0,
        "premise: the pinned cut names WAL file 0"
    );
    // Rewrite every key so file 0 is dead and the pass proposes it.
    churn(&db, KEYS, 7 * KEYS);
    let busy_before = fixture.node().file_maintenance_stats().busy_retirements;
    let mut written = 8 * KEYS;
    let mut checked = false;
    for _ in 0..ROUNDS {
        let (pass_entered, pass_resume) = fixture.node().pause_retirement_before_reserve();
        let parked = thread::scope(|scope| -> bool {
            let retirement = scope.spawn(|| retire(&db));
            let deadline = Instant::now() + Duration::from_secs(60);
            let mut pass_parked = false;
            while !retirement.is_finished() {
                if pass_entered.recv_timeout(Duration::from_millis(10)).is_ok() {
                    pass_parked = true;
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the retirement pass did not finish"
                );
            }
            if !pass_parked {
                // No serving victim this pass: the hook stays armed for the
                // next one.
                retirement.join().unwrap().unwrap();
                return false;
            }
            // The retirement is parked before it closes the counters. Now
            // resolve a victim and park before its pin is published.
            let (read_entered, read_resume) = fixture.node().pause_before_publish_live_leases();
            // A read that resolved the position before the pass re-pointed it:
            // the checkpoint's index entry names the copy by now.
            let read = scope.spawn(|| {
                let table = db.hybrid_table();
                db.value_reader()
                    .read_with_resolve(KeySpace(0), &key(0), stale, || {
                        Ok(table
                            .get(KeySpace(0), &key(0), cut)?
                            .map(crate::distributed::hybrid::table::ResolvedValue::Position))
                    })
            });
            read_entered
                .recv_timeout(Duration::from_secs(30))
                .expect("the resolve never reached its publish pause");
            // The close must see the read's counter and answer Busy.
            pass_resume.send(()).unwrap();
            retirement.join().unwrap().unwrap();
            assert!(
                fixture.node().file_maintenance_stats().busy_retirements > busy_before,
                "the retirement did not answer Busy for the unpublished pin"
            );
            assert!(
                fixture.wal_files(generation).contains(&0),
                "the victim was retired under an unpublished pin"
            );
            read_resume.send(()).unwrap();
            let fetched = read
                .join()
                .unwrap()
                .unwrap()
                .expect("the resumed read still holds its lease");
            assert_eq!(
                fetched.to_vec(),
                value(0),
                "the resumed read returns the write its cut names"
            );
            true
        });
        if parked {
            checked = true;
            break;
        }
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
    }
    assert!(
        checked,
        "no serving retirement reached its pre-reserve pause (wrote {written})"
    );
    drop(pin);
    db.shutdown().unwrap();
}

/// The resolve-vs-retire race, retirement first: the pass has closed the
/// victim's counter and has not revoked its binding. A read of the old
/// position fails with NotFound and the value path re-resolves the live index
/// to the relocated copy.
#[test]
fn a_closed_counter_makes_the_value_path_retry_to_the_relocated_value() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    churn(&db, 0, KEYS);
    let stale = db
        .hybrid_table()
        .get(KeySpace(0), &key(0), db.hybrid_table().live_cut())
        .unwrap()
        .unwrap();
    assert_eq!(
        stale.offset() / FILE_BYTES,
        0,
        "premise: key 0's first write is in WAL file 0"
    );
    // Rewrite every key; key 0's live position moves to the last write.
    churn(&db, KEYS, 7 * KEYS);
    let mut written = 8 * KEYS;
    let mut checked = false;
    for _ in 0..ROUNDS {
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        // Key 0's newest write is the last multiple of KEYS below `written`.
        let expected = ((written - 1) / KEYS) * KEYS;
        // Warm the live export and grant: an export request waits for an
        // active retirement, so the retried live read must not need one while
        // the pass is parked.
        assert_eq!(
            db.get(KeySpace(0), &key(0)).unwrap().map(|b| b.to_vec()),
            Some(value(expected)),
            "the live route is warm before the retirement is parked"
        );
        let covered = thread::scope(|scope| -> bool {
            let (entered, resume) = fixture.node().pause_retirement_after_reserve();
            let retirement = scope.spawn(|| retire(&db));
            // The pass syncs every owner, which a slow disk stretches.
            let deadline = Instant::now() + Duration::from_secs(60);
            let mut parked = false;
            while !retirement.is_finished() {
                if entered.recv_timeout(Duration::from_millis(10)).is_ok() {
                    parked = true;
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the retirement pass did not finish"
                );
            }
            if !parked {
                retirement.join().unwrap().unwrap();
                return false;
            }
            // The pass closed the counters of its victims. Only a pass that
            // covers the stale position's file makes the read retry.
            if !fixture.node().file_pin_closed_for_test(generation, 0) {
                resume.send(()).unwrap();
                retirement.join().unwrap().unwrap();
                return false;
            }
            // The counter is closed and the file is still fully mapped: the
            // stale position resolves as NotFound, so the value path must
            // re-resolve the live index to the relocated copy.
            let table = db.hybrid_table();
            let resolved = db
                .value_reader()
                .read_with_resolve(KeySpace(0), &key(0), stale, || {
                    Ok(table
                        .get(KeySpace(0), &key(0), table.live_cut())?
                        .map(crate::distributed::hybrid::table::ResolvedValue::Position))
                })
                .unwrap()
                .expect("the re-resolve names the relocated value");
            assert_eq!(
                resolved.to_vec(),
                value(expected),
                "the closed counter must not serve the stale position; the retry returns the live value"
            );
            resume.send(()).unwrap();
            retirement.join().unwrap().unwrap();
            true
        });
        if covered {
            checked = true;
            break;
        }
    }
    assert!(
        checked,
        "no serving retirement closed the stale file's counter (wrote {written})"
    );
    db.shutdown().unwrap();
}

/// A crash at every owner-side retirement boundary of a coordinator pass
/// (durable root not yet published, before detach, before unlink, after the
/// first unlink, after the directory sync) reopens to the no-GC state.
#[test]
fn coordinator_pass_crash_cuts_match_the_no_gc_control() {
    let cuts = [
        CrashCut::RetireAfterRoot,
        CrashCut::BeforeDetach,
        CrashCut::BeforeUnlink,
        CrashCut::AfterFirstUnlink,
        CrashCut::AfterDirectorySync,
    ];
    for cut in cuts {
        eprintln!("crash cut {cut:?}");
        let mut fixture = Fixture::new();
        let db = fixture.open();
        let generation = db.epoch;
        churn(&db, 0, INITIAL_WRITES);
        let mut written = INITIAL_WRITES;
        fixture
            .node()
            .source_log_for_test(generation, generation)
            .arm_crash_cut(cut);
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut round = 0usize;
        loop {
            round += 1;
            churn(&db, written, ROUND_WRITES);
            written += ROUND_WRITES;
            match retire(&db) {
                Ok(()) => {}
                // The owner stopped at the armed boundary. The pass error did
                // not poison the coordinator; the processes crash here.
                Err(error) => {
                    assert!(
                        error
                            .message()
                            .contains("injected seal or retirement crash"),
                        "{cut:?}: {error:?}"
                    );
                    assert!(db.ensure_healthy().is_ok(), "{cut:?}");
                    break;
                }
            }
            assert!(
                round < 200 && Instant::now() < deadline,
                "{cut:?}: no retirement reached the boundary after {round} rounds \
                 ({written} writes)"
            );
        }
        let db = fixture.crash(db);
        let files = fixture.wal_files(generation);
        let state = logical_state(&db);
        assert_eq!(state, model(written), "{cut:?}: {files:?}");
        assert_eq!(state, control_after_crash(written), "{cut:?}");
        // The first victim set holds file 0 (seals ascend; its versions are
        // all overwritten). At every boundary after the durable root the
        // restarted owner repeated the unlink from `cleanup_pending`.
        assert!(!files.contains(&0), "{cut:?}: {files:?}");
        db.shutdown().unwrap();
    }
}

/// Where the owner stops in the retirement of an older, sealed generation. The
/// victims' namespaces are already revoked at every one of them.
#[derive(Clone, Copy, Debug)]
enum SealedCut {
    /// The root install fails at this phase of `fail_next_wal_root`.
    Root(u8),
    /// The owner stops at this boundary after the durable root.
    After(CrashCut),
}

/// The older generation's twin of the test above: the coordinator reopens
/// first, so cleanup retires files of a sealed stream while the active one
/// takes writes, and the owner answers both at once.
#[test]
fn older_generation_crash_cuts_under_writes_keep_every_acknowledged_write() {
    let cuts = [
        SealedCut::Root(1),
        SealedCut::Root(2),
        SealedCut::Root(3),
        SealedCut::After(CrashCut::RetireAfterRoot),
        SealedCut::After(CrashCut::BeforeUnlink),
        SealedCut::After(CrashCut::AfterDirectorySync),
    ];
    for cut in cuts {
        eprintln!("sealed crash cut {cut:?}");
        let mut fixture = Fixture::new();
        let db = fixture.open();
        let older = db.epoch;
        churn(&db, 0, INITIAL_WRITES);
        // The reopen seals the generation written above.
        let db = fixture.crash(db);
        let log = fixture.node().source_log_for_test(db.epoch, older);
        match cut {
            SealedCut::Root(phase) => log.fail_next_wal_root(phase),
            SealedCut::After(boundary) => log.arm_crash_cut(boundary),
        }
        drop(log);
        let stop = AtomicBool::new(false);
        let written = std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let mut written = INITIAL_WRITES;
                while !stop.load(std::sync::atomic::Ordering::Relaxed)
                    && db
                        .write_batch(vec![Mutation::Put {
                            keyspace: KeySpace(0),
                            key: key(written).into(),
                            value: value(written).into(),
                        }])
                        .is_ok()
                {
                    written += 1;
                }
                written
            });
            let deadline = Instant::now() + Duration::from_secs(120);
            let error = loop {
                if let Err(error) = retire(&db) {
                    break Some(error);
                }
                if Instant::now() >= deadline {
                    break None;
                }
            };
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            let written = writer.join().unwrap();
            let error = error.unwrap_or_else(|| panic!("{cut:?}: no retirement reached the cut"));
            assert!(error.message().contains("injected"), "{cut:?}: {error:?}");
            written
        });
        let db = fixture.crash(db);
        let state = logical_state(&db);
        // The writer stopped at its first error: at most one write is unknown.
        assert!(
            state == model(written) || state == model(written + 1),
            "{cut:?}: an acknowledged write is missing or wrong after {written} writes"
        );
        // The interrupted retirement is repeatable to its end. The reopen trims
        // the whole generation when all its files were retired by then, and
        // its directory is gone with them.
        let directory = fixture.generation_directory(older);
        let deadline = Instant::now() + Duration::from_secs(120);
        while directory.try_exists().unwrap() && fixture.wal_files(older).contains(&0) {
            retire(&db).unwrap();
            assert!(
                Instant::now() < deadline,
                "{cut:?}: file 0 was never retired"
            );
        }
        assert_eq!(logical_state(&db), state, "{cut:?}");
        // Nothing may still need the retired files or a trimmed generation.
        let db = fixture.crash(db);
        assert_eq!(logical_state(&db), state, "{cut:?}: after one more reopen");
        db.shutdown().unwrap();
    }
}

/// A held checkpoint does not keep owner WAL files, as native `Db::checkpoint`
/// does not, but keeps its values: the entry the pinned cut names is an older
/// version of an overwritten key, which the pass copies and re-points before
/// the file that held it retires.
#[test]
fn a_held_checkpoint_does_not_keep_a_retired_file_and_keeps_its_values() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    churn(&db, 0, KEYS);
    // The publication watermark may lag the acknowledged writes: pin until the
    // cut covers the last of them.
    let deadline = Instant::now() + Duration::from_secs(30);
    let (cut, pin) = loop {
        let (cut, pin) = db.hybrid_table().pin_checkpoint();
        let last = db
            .hybrid_table()
            .get(KeySpace(0), &key(KEYS - 1), cut)
            .unwrap();
        if last.is_some() {
            break (cut, pin);
        }
        assert!(
            Instant::now() < deadline,
            "premise: the last write is published"
        );
        thread::yield_now();
    };
    let pinned = db
        .hybrid_table()
        .get(KeySpace(0), &key(0), cut)
        .unwrap()
        .unwrap();
    assert_eq!(
        pinned.offset() / FILE_BYTES,
        0,
        "premise: the pinned cut names a position in WAL file 0"
    );
    churn(&db, KEYS, INITIAL_WRITES);
    let mut written = KEYS + INITIAL_WRITES;
    for _ in 0..ROUNDS {
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        retire(&db).unwrap();
        if !fixture.wal_files(generation).contains(&0) {
            break;
        }
    }
    assert!(
        !fixture.wal_files(generation).contains(&0),
        "a held checkpoint kept WAL file 0 from being retired"
    );
    // Every key of the pinned cut resolved its first write, and those first
    // writes were all in the retired file.
    for sequence in 0..KEYS {
        let read = pipeline_tests::read_at_cut(&db, KeySpace(0), &key(sequence), cut)
            .unwrap_or_else(|error| {
                panic!("key {sequence}: a held read failed on a retired file: {error:?}")
            });
        assert_eq!(
            read.map(|bytes| bytes.to_vec()),
            Some(value(sequence)),
            "key {sequence}: the pinned read answers its own write"
        );
    }
    // The live view is unaffected: every hot key reads its latest value.
    for sequence in written - KEYS..written {
        assert_eq!(
            pipeline_tests::read_at_cut(
                &db,
                KeySpace(0),
                &key(sequence),
                pipeline_tests::newest_cut()
            )
            .unwrap()
            .unwrap()
            .to_vec(),
            value(sequence),
            "live read after the retirement"
        );
    }
    drop(pin);
    db.shutdown().unwrap();
}

/// A held read cut that can name no byte of the victims does not block
/// retirement, and no latch term widens the watermark either way. Every key is
/// rewritten after the file it first named, so the position the pinned cut
/// resolves is in a later file; file 0 retires while the checkpoint is held and
/// every pinned read still resolves its own value from its surviving file.
#[test]
fn a_held_read_cut_naming_later_files_does_not_block_retirement() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    // Four rounds of the key set, then four more: every key's newest position
    // before the pin is in the second block.
    churn(&db, 0, 4 * KEYS);
    let mut written = 4 * KEYS;
    churn(&db, written, 4 * KEYS);
    written += 4 * KEYS;
    // The publication watermark may lag the acknowledged writes. Take the pin
    // and keep writing until every key resolves above file 0 at it: the
    // condition is the test's premise, read from the index, never a timing
    // premise.
    let (cut, pin) = loop {
        let (cut, pin) = db.hybrid_table().pin_checkpoint();
        let all_above = (0..KEYS).all(|sequence| {
            db.hybrid_table()
                .get(KeySpace(0), &key(sequence), cut)
                .unwrap()
                .is_some_and(|position| position.offset() >= FILE_BYTES)
        });
        if all_above {
            break (cut, pin);
        }
        drop(pin);
        churn(&db, written, 2 * KEYS);
        written += 2 * KEYS;
        assert!(
            written < 64 * KEYS,
            "the pinned cut never reached the second block"
        );
    };
    // A newer write per key after the pin, so the pass's compare-and-set is
    // shadowed: the pinned positions keep their addresses. A checkpoint cut is
    // not a read pin, so files it names but no reader holds may retire; a
    // retired file answers absent (the latched contract), a surviving one its
    // own value. At least one cut file must survive, or the test is vacuous.
    churn(&db, written, 4 * KEYS);
    written += 4 * KEYS;
    // The owner seals files and the durable-cut record advances in the
    // background, and a pass cannot retire a file above either bound: wait on
    // the observable retirement (file 0 leaving the sealed set), churning to
    // drive the background progress, rather than assuming the first pass
    // already covers file 0.
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        retire(&db).unwrap();
        if !fixture.wal_files(generation).contains(&0) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "file 0 holds no position the pinned cut can resolve: it must retire: {:?}",
            fixture.wal_files(generation)
        );
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
    }
    let mut surviving = 0;
    for sequence in 0..KEYS {
        let position = db
            .hybrid_table()
            .get(KeySpace(0), &key(sequence), cut)
            .unwrap()
            .expect("the pinned cut names a position");
        let file = position.offset() / FILE_BYTES;
        let pinned = pipeline_tests::read_at_cut(&db, KeySpace(0), &key(sequence), cut).unwrap();
        if !fixture.wal_files(generation).contains(&file) {
            assert!(
                pinned.is_none(),
                "key {sequence}: a retired file answers absent"
            );
            continue;
        }
        surviving += 1;
        let pinned_value = pinned.expect("a surviving file answers its pinned position");
        let bytes = pinned_value.to_vec();
        let written_at = u64::from_be_bytes(
            bytes[..8]
                .try_into()
                .expect("every value starts with its write sequence"),
        ) as usize;
        assert_eq!(
            bytes,
            value(written_at),
            "key {sequence}: the pinned value is exactly the write it names"
        );
        assert!(
            written_at < written,
            "key {sequence}: the pinned cut resolves a write below the pin"
        );
    }
    assert!(
        surviving > 0,
        "at least one cut file survives the pass; otherwise the test is vacuous"
    );
    drop(pin);
    db.shutdown().unwrap();
}

/// A Fence of the owner that arrives while a serving retirement is parked
/// before its unlink waits for the retirement instead of racing it: the
/// retirement holds the active log across its syncs, and a racing fence
/// would find that handle and fail with "outstanding handles; reopen
/// required", leaving the owner unhealthy. The control scheduler orders
/// them: maintenance work counts as an active stream operation, and Fence
/// is an exclusive control that waits for those. The fence completes after
/// the release, the victim is gone, and the same owner is healthy at
/// the new generation.
#[test]
fn fence_waits_for_a_parked_serving_retirement() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    churn(&db, 0, INITIAL_WRITES);
    let mut written = INITIAL_WRITES;
    let mut victim_path = None;
    for _ in 0..ROUNDS {
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        // Connected before the park: a connection's own Status control would
        // also wait behind the parked retirement.
        let config = &fixture.config;
        let endpoint = &config.endpoints[0];
        let mut fencer = Client::connect_shared(
            &endpoint.address,
            &config.tls,
            config.tls.client_config_with_identity().unwrap(),
            config.timeout,
            config.partition_config(1, endpoint.partition),
            &fixture.shape,
        )
        .unwrap();
        thread::scope(|scope| {
            // The test's own handle on the active log is dropped before the
            // fence: a fence requires the active log's only handle.
            let log = fixture.node().source_log_for_test(generation, generation);
            let (entered, resume) = log.pause_before_unlink();
            let retirement = scope.spawn(|| retire(&db));
            let deadline = Instant::now() + Duration::from_secs(60);
            while !retirement.is_finished() {
                if entered.recv_timeout(Duration::from_millis(10)).is_ok() {
                    break;
                }
                assert!(Instant::now() < deadline, "pass never finished");
            }
            if retirement.is_finished() {
                retirement.join().unwrap().unwrap();
                return;
            }
            let (_, pending) = log.file_retirement_state();
            let victim = *pending.first().expect("parked retirement has victims");
            let path = fixture
                .database_root()
                .join(format!("epoch_{generation:016x}"))
                .join(format!("wal_{:016x}", victim.start / FILE_BYTES));
            drop(log);
            // The second client fences the owner to the next generation
            // while the retirement is parked with the active log in hand.
            let fence = scope.spawn(move || {
                let fenced = fencer.fence_to(generation + 1, Vec::new());
                (fencer, fenced)
            });
            // The owner accepted the fence and queues it behind the parked
            // retirement; it must still be waiting when the retirement is
            // released.
            let deadline = Instant::now() + Duration::from_secs(120);
            while !fixture.node().queued_fence_for_test() {
                assert!(
                    !fence.is_finished(),
                    "fence completed while the retirement was parked"
                );
                assert!(
                    Instant::now() < deadline,
                    "the owner did not accept the fence while the retirement was parked"
                );
                thread::yield_now();
            }
            assert!(
                !fence.is_finished(),
                "fence completed before the parked retirement was released"
            );
            resume.send(()).unwrap();
            retirement.join().unwrap().unwrap();
            let (mut fencer, fenced) = fence.join().unwrap();
            let status =
                fenced.unwrap_or_else(|error| panic!("fence raced the retirement: {error:?}"));
            assert!(status.healthy && status.active_epoch == Some(generation + 1));
            // The owner keeps serving controls in the new generation without
            // a reopen.
            let status = fencer.status().unwrap();
            assert!(status.healthy && status.active_epoch == Some(generation + 1));
            victim_path = Some(path);
        });
        if victim_path.is_some() {
            break;
        }
    }
    let victim_path = victim_path.expect("no retirement reached the pause");
    assert!(fs::metadata(&victim_path).is_err(), "victim survived");
    // The fenced coordinator is stale: it is dropped without its shutdown
    // checkpoint (that coordinator's authority no longer exists).
    db.write_core().test_hooks.lock().skip_shutdown_checkpoint = true;
    drop(db);
}

/// A serving retirement revokes a victim's binding under the lifecycle and
/// inventory guard, then commits its root with neither held. An export in
/// that window would still find the present-but-tombstoned file and
/// republish it, so exports and serving retirements exclude each other: the
/// export waits, and no binding comes back.
#[test]
fn live_exports_wait_for_a_retirement_parked_after_its_revoke() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    churn(&db, 0, INITIAL_WRITES);
    let mut written = INITIAL_WRITES;
    let mut checked = false;
    for _ in 0..ROUNDS {
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        // Connected before the park: a connection's own Status control would
        // also wait behind the parked retirement.
        let config = &fixture.config;
        let endpoint = &config.endpoints[0];
        let mut client = Client::connect_shared(
            &endpoint.address,
            &config.tls,
            config.tls.client_config_with_identity().unwrap(),
            config.timeout,
            config.partition_config(1, endpoint.partition),
            &fixture.shape,
        )
        .unwrap();
        client
            .configure_live_nvme(&config.live_nvme, config.effective_owner_append_occupancy())
            .unwrap();
        let (entered, resume) = fixture.node().pause_retirement_after_revoke();
        thread::scope(|scope| {
            let retirement = scope.spawn(|| retire(&db));
            let deadline = Instant::now() + Duration::from_secs(60);
            while !retirement.is_finished() {
                if entered.recv_timeout(Duration::from_millis(10)).is_ok() {
                    break;
                }
                assert!(Instant::now() < deadline, "pass never finished");
            }
            if retirement.is_finished() {
                retirement.join().unwrap().unwrap();
                return;
            }
            // Parked between the revoke and the root: the export must wait,
            // because a victim's binding is gone while its file is present.
            let (exported, exports) = std::sync::mpsc::sync_channel(1);
            scope.spawn(move || {
                exported
                    .send(client.open_live_exports(generation))
                    .expect("test receiver dropped");
            });
            let deadline = Instant::now() + Duration::from_secs(120);
            while !fixture.node().queued_live_exports_for_test() {
                match exports.try_recv() {
                    Ok(result) => panic!(
                        "the export completed between a retirement's revoke and its root: \
                         {result:?}"
                    ),
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        panic!("the export worker ended without a reply")
                    }
                    Err(std::sync::mpsc::TryRecvError::Empty) => {}
                }
                assert!(
                    Instant::now() < deadline,
                    "the owner did not accept the export request while the retirement was parked"
                );
                thread::yield_now();
            }
            assert!(
                matches!(
                    exports.try_recv(),
                    Err(std::sync::mpsc::TryRecvError::Empty)
                ),
                "the export completed before the retirement root"
            );
            resume.send(()).unwrap();
            retirement.join().unwrap().unwrap();
            exports
                .recv_timeout(Duration::from_secs(120))
                .unwrap()
                .expect("the export failed after the retirement");
            checked = true;
        });
        if checked {
            break;
        }
    }
    assert!(checked, "no retirement reached the pause");
    db.shutdown().unwrap();
}

/// After a retirement root is durable but before its unlinks, the owner holds
/// a `cleanup_pending` entry for a file that still exists. `OpenLiveExports`
/// must not export such a file again (it would hand out a binding for an inode
/// the owner is about to unlink), while it still exports the live files. The
/// scheduler keeps a running retirement and an export apart, so this is the
/// state that survives the retirement request itself: a crash cut after the
/// root, here with the owner kept running.
#[test]
fn live_exports_skip_a_file_with_a_pending_retirement() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let generation = db.epoch;
    churn(&db, 0, INITIAL_WRITES);
    let mut written = INITIAL_WRITES;
    let log = fixture.node().source_log_for_test(generation, generation);
    log.arm_crash_cut(CrashCut::BeforeUnlink);
    let mut fired = false;
    for _ in 0..ROUNDS {
        churn(&db, written, ROUND_WRITES);
        written += ROUND_WRITES;
        match retire(&db) {
            Ok(()) => {}
            Err(error) => {
                assert!(
                    error
                        .message()
                        .contains("injected seal or retirement crash"),
                    "{error:?}"
                );
                fired = true;
                break;
            }
        }
    }
    assert!(fired, "no retirement reached the boundary");
    let pending = log.pending_file_retirements();
    assert!(!pending.is_empty(), "the cut left no pending retirement");
    for entry in &pending {
        assert!(
            log.wal_file_path(entry.start).exists(),
            "the pending file was already unlinked"
        );
    }
    let config = &fixture.config;
    let endpoint = &config.endpoints[0];
    let mut client = Client::connect_shared(
        &endpoint.address,
        &config.tls,
        config.tls.client_config_with_identity().unwrap(),
        config.timeout,
        config.partition_config(1, endpoint.partition),
        &fixture.shape,
    )
    .unwrap();
    client
        .configure_live_nvme(&config.live_nvme, config.effective_owner_append_occupancy())
        .unwrap();
    client.open_live_exports(generation).unwrap();
    let exported = fixture.node().live_binding_files(generation);
    for entry in &pending {
        assert!(
            !exported.contains(&(entry.start / FILE_BYTES)),
            "exported file {} while its retirement is pending",
            entry.start
        );
    }
    // The lookup finds exports: the newest live file, which is not pending,
    // is exported.
    let newest = *fixture.wal_files(generation).last().unwrap();
    assert!(
        pending
            .iter()
            .all(|entry| entry.start != newest * FILE_BYTES)
    );
    assert!(
        exported.contains(&newest),
        "the newest live file is not exported: {exported:?}"
    );
    drop(log);
    drop(db);
}

/// The overlap itself: a real serving-stream retirement is parked after its
/// durable root and detach, before its unlink, with no lock held. Writes
/// must still be acknowledged and roll into a later file within a bounded
/// time. A retirement that stalled foreground writes fails here, where a
/// test that only interleaves writes and passes could still pass. After the
/// release, the victim inode is gone.
#[test]
fn writes_roll_into_a_later_file_while_a_retirement_is_parked_before_unlink() {
    use std::os::unix::fs::MetadataExt;
    {
        let fixture = Fixture::new();
        let db = fixture.open();
        let generation = db.epoch;
        let log = fixture.node().source_log_for_test(generation, generation);
        let (entered, resume) = log.pause_before_unlink();
        churn(&db, 0, INITIAL_WRITES);
        // The Stop above the initial data gives the passes a terminal.
        stop_marker(&db);
        let mut written = INITIAL_WRITES;
        let mut parked = false;
        for _ in 0..ROUNDS {
            churn(&db, written, ROUND_WRITES);
            written += ROUND_WRITES;
            thread::scope(|scope| {
                let retirement = scope.spawn(|| retire(&db));
                let deadline = Instant::now() + Duration::from_secs(60);
                while !retirement.is_finished() {
                    if entered.recv_timeout(Duration::from_millis(10)).is_ok() {
                        parked = true;
                        break;
                    }
                    assert!(Instant::now() < deadline, "pass never finished");
                }
                if !parked {
                    retirement.join().unwrap().unwrap();
                    return;
                }
                // Parked: the durable root names the victims; files remain.
                let (_, pending) = log.file_retirement_state();
                let victim = *pending.first().expect("parked retirement has victims");
                let victim_path = fixture
                    .database_root()
                    .join(format!("epoch_{generation:016x}"))
                    .join(format!("wal_{:016x}", victim.start / FILE_BYTES));
                assert_eq!(fs::metadata(&victim_path).unwrap().ino(), victim.inode);
                // The write position, not the directory: the preparer creates
                // the successor file ahead of the writes, and the file after
                // it only some time after the roll, so a listing races.
                let open = log.live_allocator_file().unwrap();
                // Foreground writes, acknowledged under a bounded wait, cross
                // into a later file while the retirement stays parked. Three
                // rounds are over 2 MiB of values: more than two 1 MiB files
                // even after an extent already leased ahead.
                let (done, acknowledged) = mpsc::sync_channel(1);
                let (first, writer_db) = (written, &db);
                scope.spawn(move || {
                    churn(writer_db, first, 3 * ROUND_WRITES);
                    let _ = done.send(());
                });
                acknowledged
                    .recv_timeout(Duration::from_secs(60))
                    .unwrap_or_else(|_| panic!("writes stalled behind a parked retirement"));
                written += 3 * ROUND_WRITES;
                let after = log.live_allocator_file().unwrap();
                assert!(after > open, "writes stayed in file {open}");
                assert_eq!(fs::metadata(&victim_path).unwrap().ino(), victim.inode);
                resume.send(()).unwrap();
                retirement.join().unwrap().unwrap();
                assert!(
                    fs::metadata(&victim_path).is_err(),
                    "victim inode survived its retirement"
                );
            });
            if parked {
                break;
            }
        }
        assert!(parked, "no retirement reached the pause");
        retire(&db).unwrap();
        // Native visibility returns before the watermark advances.
        db.write_core().wait_settled().unwrap();
        assert_eq!(logical_state(&db), model(written));
        db.shutdown().unwrap();
    }
}

mod coordinator_crash;
mod r1_events;
mod teardown_crash;
