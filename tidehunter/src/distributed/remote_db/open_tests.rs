//! Engine-level open tests: a real owner fixture, a real write path and real
//! reopens. They cover what the table-level tests cannot: that an open replays
//! only the retained **older** generations (the serving generation is new, its
//! owner stream is empty and the owner refuses recovery pages for an Active
//! generation), that the address generation a write is indexed under is the
//! manifest's fencing generation, and that Sui's native index configuration
//! reaches the table.

use super::pipeline_tests::Fixture;
use super::tests::{checkpoint_put, fail_stop_without_checkpoint};
use super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::distributed::nvmeof::live_connect::{
    LiveConnectTarget, definitive_rejection_of_errno_for_test,
};
use crate::distributed::nvmeof::live_target::CommissioningDouble;
use crate::distributed::tcp::StorageNode;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::KeyType;
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

/// A cut above every version of every epoch: the lookup answers "what is
/// indexed now", including a batch the publication cut has not covered yet.
fn newest_cut() -> BatchVersion {
    BatchVersion {
        epoch: u64::MAX,
        sequence: u64::MAX,
    }
}

const KEYS: u32 = 8;

fn value_of(key: u32) -> [u8; 32] {
    [key as u8 + 1; 32]
}

fn write_keys(db: &RemoteDatabase) {
    for key in 0..KEYS {
        on_owner(key % 2, || {
            db.write_batch(vec![checkpoint_put(key, key as u8 + 1)])
        })
        .expect("write");
    }
}

fn assert_reads_back(db: &mut RemoteDatabase) {
    for key in 0..KEYS {
        assert_eq!(
            db.get(KeySpace(0), &key.to_be_bytes())
                .expect("read")
                .expect("the written key survived the reopen")
                .as_ref(),
            &value_of(key),
            "key {key}"
        );
    }
}

fn manifest_of(fixture: &Fixture) -> AuthorityManifest {
    read_metadata(&fixture.temp.path().join("authority").join(MANIFEST)).expect("manifest")
}

/// Fresh open, write, clean shutdown, reopen, read: the reopen replays the
/// older generation from the stored region and never asks for the pages of its
/// own (empty, Active) generation. The address of every indexed value carries
/// the fencing generation that wrote it, which is the manifest's generation:
/// publication, relocation and retirement key streams by that equality.
fn open_write_reopen_read(fixture: Fixture) {
    let db = fixture.open();
    let writing = db.epoch();
    write_keys(&db);
    for key in 0..KEYS {
        let position = db
            .core
            .table
            .get(KeySpace(0), &key.to_be_bytes(), newest_cut())
            .expect("lookup")
            .expect("indexed");
        let generation = db
            .core
            .table
            .locations()
            .resolve(position.location_id())
            .expect("the position names a location")
            .generation;
        assert_eq!(
            generation, writing,
            "an address carries the fencing generation that wrote it"
        );
    }
    let served: Vec<u64> = manifest_of(&fixture)
        .generations
        .iter()
        .filter(|entry| entry.state == GenerationState::Served)
        .map(|entry| entry.generation)
        .collect();
    assert_eq!(
        served,
        vec![writing],
        "the written generation is in the manifest"
    );
    db.shutdown().expect("shutdown");
    drop(db);

    let mut db = fixture.open();
    assert!(db.epoch() > writing, "a reopen is a new fencing generation");
    assert_reads_back(&mut db);
    assert!(
        db.recovery_stats().checkpoint_loaded,
        "the clean shutdown stored a control region"
    );
    // New writes land in the new generation and read next to the old ones.
    on_owner(0, || db.write_batch(vec![checkpoint_put(KEYS, 9)])).expect("write after reopen");
    let position = db
        .core
        .table
        .get(KeySpace(0), &KEYS.to_be_bytes(), newest_cut())
        .expect("lookup")
        .expect("indexed");
    let generation = db
        .core
        .table
        .locations()
        .resolve(position.location_id())
        .expect("the position names a location")
        .generation;
    assert_eq!(generation, db.epoch());
    assert_reads_back(&mut db);
}

#[test]
fn open_write_reopen_read_on_the_native_tier() {
    open_write_reopen_read(Fixture::new());
}

/// The open starts flat promotion once recovery is done, as native `Db::open`:
/// without it the overlay of a written cell is never compacted.
#[test]
fn an_open_database_runs_flat_promotion() {
    let fixture = Fixture::new();
    let db = fixture.open();
    write_keys(&db);
    let deadline = std::time::Instant::now() + PROGRESS_CAP;
    while db.core.table.metrics().flat_promotion_job_time_mcs.get() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "no flat promotion pass ran"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The previous serving generation is still Active at the crash: no shutdown
/// snapshot, so the reopen has no stored front for it and replays it from its
/// start. The owner seals it at the new fence; asking for its pages before
/// that, or asking for the new generation's, fails with "recovery requires
/// sealed immutable epoch".
fn crash_then_reopen(fixture: Fixture) {
    let db = fixture.open();
    write_keys(&db);
    fail_stop_without_checkpoint(db);
    let mut db = fixture.open();
    assert_reads_back(&mut db);
    assert!(
        !db.recovery_stats().checkpoint_loaded,
        "no region was stored before the crash"
    );
    assert!(
        db.recovery_stats().tail_batches >= u64::from(KEYS),
        "every acknowledged batch of the Active generation replays: {}",
        db.recovery_stats().tail_batches
    );
}

#[test]
fn a_crash_with_an_active_generation_replays_it_on_the_native_tier() {
    crash_then_reopen(Fixture::new());
}

/// An older Sealed generation (a clean close) and an Aborted reservation whose
/// owner stream is Abandoned (a coordinator that died after fencing one owner)
/// are both retained: the next open replays the first, proves the second empty
/// from its complete fenced ledger, and serves a third generation.
#[test]
fn sealed_and_abandoned_older_generations_both_reopen() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let sealed = db.epoch();
    write_keys(&db);
    db.shutdown().expect("shutdown");
    drop(db);

    assert!(
        RemoteDatabase::open_inner_local_fixture(
            &fixture.temp.path().join("authority"),
            &fixture.shape,
            fixture.config.clone(),
            Some(OpenInterruption::AfterFences(1)),
        )
        .is_err(),
        "the injected partial fence fails the open"
    );
    let aborted: Vec<u64> = manifest_of(&fixture)
        .generations
        .iter()
        .filter(|entry| entry.state == GenerationState::Reserved)
        .map(|entry| entry.generation)
        .collect();
    assert_eq!(aborted, vec![sealed + 1], "one reservation is left behind");

    let mut db = fixture.open();
    assert_eq!(db.epoch(), sealed + 2);
    assert_reads_back(&mut db);
    let states: Vec<(u64, GenerationState)> = manifest_of(&fixture)
        .generations
        .iter()
        .map(|entry| (entry.generation, entry.state))
        .collect();
    // This open dropped the reservation, and trimmed its empty stream from the
    // owner that had fenced it.
    assert!(
        states
            .iter()
            .all(|&(generation, _)| generation != sealed + 1),
        "the abandoned reservation is gone: {states:?}"
    );
    assert!(
        states.contains(&(sealed, GenerationState::Served))
            && states.contains(&(sealed + 2, GenerationState::Served)),
        "the sealed and the serving generation are both recorded: {states:?}"
    );
    on_owner(0, || db.write_batch(vec![checkpoint_put(KEYS, 7)]))
        .expect("the third generation serves writes");
}

/// Sui's native values reach the table only through
/// `RemoteDatabaseConfig::index`, built by `with_native_index`; a default carrier
/// would silently run Sui with the defaults.
#[test]
fn non_default_native_values_reach_the_table() {
    let fixture = Fixture::new();
    let native = crate::config::Config {
        max_dirty_keys: 77,
        snapshot_written_bytes: 123 * 1024 * 1024,
        snapshot_unload_threshold: 100 * 1024 * 1024,
        relocation_max_reclaim_pct: 25,
        num_flusher_threads: 2,
        ..crate::config::Config::default()
    };
    let config = fixture.config.clone().with_native_index(&native);
    let db = fixture
        .try_open_with(config)
        .expect("open with native values");
    let table = db.core.table.config();
    assert_eq!(table.max_dirty_keys, 77);
    assert_eq!(table.snapshot_written_bytes, 123 * 1024 * 1024);
    assert_eq!(table.snapshot_unload_threshold, 100 * 1024 * 1024);
    assert_eq!(table.relocation_max_reclaim_pct, 25);
    assert_eq!(table.num_flusher_threads, 2);
    assert_eq!(
        db.core.config.index.relocation_max_reclaim_pct, 25,
        "the relocation passes read the same single value"
    );
}

#[test]
fn cpu_dma_latency_is_opt_in_and_serializes_only_when_enabled() {
    let fixture = Fixture::new();
    let mut value = serde_json::to_value(&fixture.config).expect("config to json");
    assert!(
        value.get("cpu_dma_latency").is_none(),
        "an inactive request stays out of the document"
    );
    let parsed: RemoteDatabaseConfig = serde_json::from_value(value.clone()).expect("parse");
    assert!(!parsed.cpu_dma_latency, "an absent key means off");
    value["cpu_dma_latency"] = serde_json::json!(true);
    let parsed: RemoteDatabaseConfig = serde_json::from_value(value).expect("parse");
    assert!(
        parsed.cpu_dma_latency,
        "an explicit true enables the request"
    );
    let serialized = serde_json::to_value(&parsed).expect("config to json");
    assert_eq!(
        serialized["cpu_dma_latency"],
        serde_json::json!(true),
        "an enabled request round-trips"
    );
}

#[test]
fn the_carrier_parses_from_config_and_rejects_unknown_keys() {
    let fixture = Fixture::new();
    let mut value = serde_json::to_value(&fixture.config).expect("config to json");
    value["index"] = serde_json::json!({ "max_dirty_keys": 55, "relocation_max_reclaim_pct": 40 });
    let parsed: RemoteDatabaseConfig = serde_json::from_value(value.clone()).expect("parse");
    assert_eq!(parsed.index.max_dirty_keys, 55);
    assert_eq!(parsed.index.relocation_max_reclaim_pct, 40);
    parsed.validate().expect("valid");

    value["index"] = serde_json::json!({ "max_dirty_keyz": 55 });
    assert!(
        serde_json::from_value::<RemoteDatabaseConfig>(value.clone()).is_err(),
        "an unknown index key fails at parse"
    );
    value["index"] = serde_json::json!({ "relocation_max_reclaim_pct": 101 });
    let over: RemoteDatabaseConfig = serde_json::from_value(value).expect("parse");
    assert!(
        over.validate().is_err(),
        "a percentage over 100 is refused before any filesystem or network access"
    );
}

/// Recovery diagnostics: a database with a stored region reports it and the
/// time it took to load; a database without one reports neither.
#[test]
fn recovery_stats_report_the_control_region_load() {
    let fixture = Fixture::new();
    let db = fixture.open();
    assert!(!db.recovery_stats().checkpoint_loaded);
    assert_eq!(
        db.recovery_stats().checkpoint_load_ns,
        db.core.table.region_load_ns(),
        "the stat is the table's measured load time"
    );
    write_keys(&db);
    db.shutdown().expect("shutdown");
    drop(db);
    let db = fixture.open();
    assert!(db.recovery_stats().checkpoint_loaded);
    assert!(db.recovery_stats().checkpoint_load_ns > 0);
}

/// Recovery diagnostics: the table open timer covers the control region load.
#[test]
fn recovery_stats_report_the_table_open_timer() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let stats = db.recovery_stats();
    assert!(
        stats.table_open_ns > 0,
        "table open timer must be set, got {}",
        stats.table_open_ns
    );
    assert!(
        stats.table_open_ns >= stats.checkpoint_load_ns,
        "table open {} ns must include the control region load {} ns",
        stats.table_open_ns,
        stats.checkpoint_load_ns
    );
}

/// A commissioning controller whose first `refusals` connects the owner's
/// target rejects. It counts the namespaces it write-protected.
struct RefusingCommissioning {
    refusals: usize,
    protected: Arc<AtomicUsize>,
}

impl CommissioningDouble for RefusingCommissioning {
    fn connect(&mut self, _: &LiveConnectTarget, _: &str, _: Instant) -> std::io::Result<()> {
        if self.refusals == 0 {
            return Ok(());
        }
        self.refusals -= 1;
        Err(definitive_rejection_of_errno_for_test(libc::EIO))
    }

    fn set_read_only_member(&mut self, _: u32, _: [u8; 16], _: Instant) -> std::io::Result<()> {
        self.protected.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn disconnect(&mut self, _: Instant) -> std::io::Result<()> {
        Ok(())
    }
}

/// Two owners with written data, whose next write-protect connects are
/// rejected `refusals` times each. Returns the open database and each owner's
/// count of protected namespaces.
fn refusing_owners(refusals: usize) -> (Fixture, RemoteDatabase, Vec<Arc<AtomicUsize>>) {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("refused-protect").unwrap(),
        2,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        // Above the owners' 20 s connect deadline.
        |config| config.timeout = Duration::from_secs(60),
        |_| {},
    );
    let db = fixture.open();
    write_keys(&db);
    let protected = fixture
        .nodes
        .iter()
        .map(|node| {
            let protected = Arc::new(AtomicUsize::new(0));
            let double = RefusingCommissioning {
                refusals,
                protected: protected.clone(),
            };
            node.with_live_target(|target| target.set_commissioning_double(Box::new(double)));
            protected
        })
        .collect();
    (fixture, db, protected)
}

#[test]
fn close_succeeds_when_the_write_protect_connect_works_after_rejections() {
    let (fixture, db, protected) = refusing_owners(3);
    db.shutdown().expect("the close retries the connect");
    drop(db);
    for (owner, protected) in protected.iter().enumerate() {
        assert!(
            protected.load(Ordering::Relaxed) > 0,
            "owner {owner} must have protected its export"
        );
    }
    fixture.open().shutdown().expect("reopen without a restart");
}

#[test]
fn open_names_every_owner_that_could_not_write_protect() {
    let (mut fixture, db, protected) = refusing_owners(usize::MAX);
    db.shutdown().expect_err("no connect works by the deadline");
    drop(db);
    let error = fixture
        .try_open_with(fixture.config.clone())
        .err()
        .expect("the owners refuse")
        .to_string();
    for (endpoint, protected) in fixture.config.endpoints.iter().zip(&protected) {
        assert_eq!(
            protected.load(Ordering::Relaxed),
            0,
            "nothing was protected"
        );
        assert!(
            error.contains(&format!("connect {}: ", endpoint.address)),
            "{error}"
        );
    }
    for part in [
        "node requires restart and sealed recovery",
        "write-protect of epoch",
        "Input/output error",
        "s ago); restart this owner process, then reopen",
    ] {
        assert_eq!(error.matches(part).count(), 2, "{part} per owner: {error}");
    }
    fixture.stop_owners();
    fixture.restart_owners().expect("restart");
    fixture.open().shutdown().expect("reopen after the restart");
}

/// Per owner: the namespaces its permanent exports exposed, then the inline
/// exports it created while a resolve request waited.
fn owner_exports(fixture: &Fixture) -> Vec<(u64, u64)> {
    fixture
        .nodes
        .iter()
        .map(|node| {
            let exposed = node
                .with_live_target(|target| target.stats())
                .expect("target statistics")
                .namespaces_exposed;
            let inline = node.live_inline_export_stats();
            (exposed, inline.resolve)
        })
        .collect()
}

/// D26: after a clean close the reopen extends the persisted durable cut over
/// no batch and its reads create no owner export; it only re-merges the tail
/// above the stored cell frontier. The stored region names that frontier, which
/// lies below the last batch, so the tail re-merges idempotently by version
/// (paper 3.3-3.4). The reopen fence prepares and exports the new epoch's first
/// current file, and the archive open re-exports the retained sealed files of
/// the previous generation read-only (one archive namespace per archived file);
/// reads of the sealed generation then reuse those permanent exports and create
/// no new export. The flush certifies every batch at the owners before close.
fn clean_restart(fixture: Fixture, label: &str) {
    let db = fixture.open();
    let epoch = db.epoch();
    write_keys(&db);
    db.core.flush_durable().expect("flush");
    db.shutdown().expect("clean shutdown");
    drop(db);
    for node in &fixture.nodes {
        node.join_archive_stager_for_test();
    }

    let sealed = owner_exports(&fixture);
    assert!(
        sealed.iter().any(|(exposed, _)| *exposed > 0),
        "{label}: the write path exposed permanent exports: {sealed:?}"
    );

    let mut db = fixture.open();
    let reopen_epoch = db.epoch();
    let recovery = db.recovery_stats();
    assert!(
        recovery.checkpoint_loaded,
        "{label}: the clean close stored a control region"
    );
    assert_eq!(
        recovery.recovered_epochs,
        [RecoveredCut {
            epoch,
            recovered_end: u64::from(KEYS),
            last_persisted_cut: None,
            recovered_below_last: false,
            reason: RecoveryReason::None,
        }],
        "{label}: the recovered epoch ends after the replayed prefix: {recovery:?}"
    );
    assert_eq!(
        recovery.cut_discarded_batches, 0,
        "{label}: the reopen discarded no batch: {recovery:?}"
    );
    assert_eq!(
        recovery.tail_batches,
        u64::from(KEYS),
        "{label}: the region names the cell frontier, so the tail re-merges idempotently: {recovery:?}"
    );
    assert_eq!(
        recovery.below_cut_skipped, 0,
        "{label}: every re-merged batch lies above the stored frontier: {recovery:?}"
    );
    // The fence starts each owner's first-file preparation in the background,
    // and the reopen returns before its export is published. Wait for the
    // observed publication so the counts below cannot race it; the shared cap
    // is a hang guard, not a deadline the pass depends on.
    for node in &fixture.nodes {
        let log = node.log_for_test(reopen_epoch);
        let deadline = Instant::now() + crate::distributed::test_bounds::PROGRESS_CAP;
        while log.live_file_preparation_stats().live_files_published == 0 {
            assert!(
                Instant::now() < deadline,
                "{label}: the reopen fence did not publish its first live file"
            );
            thread::yield_now();
        }
    }
    let reopened = owner_exports(&fixture);
    // The reopen fences each owner to a new epoch, and the fence prepares and
    // exports that epoch's first file (native pre-allocation at open). The
    // retained sealed files of the previous generation were already exported
    // read-only into the staged archive shard at seal time, so they are
    // counted in `before`; the reopen adds only the first current file. No
    // resolve or replay request created an export.
    for (index, ((after, (before, _)), node)) in reopened
        .iter()
        .zip(sealed.iter())
        .zip(&fixture.nodes)
        .enumerate()
    {
        let (exposed, resolve) = *after;
        let bindings = node.live_binding_snapshot_for_test();
        let archived = bindings
            .iter()
            .filter(|((generation, _), _, writable)| *generation < reopen_epoch && !*writable)
            .count() as u64;
        let current = bindings
            .iter()
            .filter(|((generation, _), _, writable)| *generation == reopen_epoch && *writable)
            .count() as u64;
        assert_eq!(
            current, 1,
            "{label}: the reopen fence exposed only owner {index}'s first writable file: {bindings:?}"
        );
        assert!(
            archived > 0,
            "{label}: the previous generation's sealed files were archived read-only for owner {index}: {bindings:?}"
        );
        assert_eq!(
            exposed,
            before + 1,
            "{label}: the reopen fence exported only owner {index}'s first file; the {archived} read-only archive namespace(s) were staged at seal time and already counted in before: {reopened:?} from {sealed:?}"
        );
        assert_eq!(resolve, 0, "{label}: {reopened:?}");
    }

    for key in 0..KEYS {
        assert_eq!(
            db.get(KeySpace(0), &key.to_be_bytes())
                .expect("read")
                .expect("the written key survived the clean restart")
                .as_ref(),
            &value_of(key),
            "{label}: key {key}"
        );
    }
    assert_eq!(
        owner_exports(&fixture),
        reopened,
        "{label}: reads of the sealed generation reused the permanent exports"
    );
}

/// A store whose cut covers every batch names each stream's end: the reopen
/// after a clean close requests no replay, and after a crash it replays only
/// the batch written after the store.
#[test]
fn a_reopen_replays_only_what_the_stored_fronts_do_not_cover() {
    for crash_tail in [false, true] {
        let fixture = Fixture::new();
        let db = fixture.open();
        write_keys(&db);
        db.core.flush_durable().expect("flush");
        let cut = BatchVersion {
            epoch: db.epoch(),
            sequence: db.core.durable_cut_stats().persisted_next,
        };
        let store = db
            .core
            .snapshot_table_for_relocation(cut, &AtomicBool::new(false))
            .expect("store");
        assert!(store.stored, "{store:?}");
        if crash_tail {
            on_owner(0, || db.write_batch(vec![checkpoint_put(0, 1)])).expect("tail write");
            fail_stop_without_checkpoint(db);
        } else {
            db.shutdown().expect("clean shutdown");
            drop(db);
        }

        let mut db = fixture.open();
        let recovery = db.recovery_stats();
        assert_eq!(
            (recovery.tail_batches, recovery.below_cut_skipped),
            (u64::from(crash_tail), 0),
            "crash_tail {crash_tail}: {recovery:?}"
        );
        assert_reads_back(&mut db);
    }
}

#[test]
fn clean_restart_replays_only_the_tail_and_creates_no_export() {
    clean_restart(Fixture::new(), "flushed before the close");
}

#[test]
fn open_records_resolved_settings_and_owner_served_settings() {
    let fixture = Fixture::new();
    let authority = fixture.temp.path().join("authority");
    let path = authority.join(EFFECTIVE_SETTINGS_FILE);
    let db = fixture.open();
    let document: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).expect("effective settings written at open"))
            .expect("effective settings are JSON");
    assert_eq!(document["schema_version"], 1);
    assert_eq!(
        document["remote_database_config"]["storage"]["fragment_bytes"],
        fixture.config.storage.fragment_bytes
    );
    assert_eq!(
        document["remote_database_config"]["storage"]["wal_file_bytes"],
        fixture.config.storage.wal_file_bytes
    );
    assert_eq!(
        document["remote_database_config"]["index"],
        document["hybrid_index_config"]
    );
    assert!(
        document["key_shape_yaml"]
            .as_str()
            .is_some_and(|yaml| yaml.contains("key_spaces")),
        "the resolved key shape is recorded"
    );
    let owners = document["owners"].as_array().expect("owner rows");
    assert_eq!(owners.len(), fixture.config.endpoints.len());
    for (partition, owner) in owners.iter().enumerate() {
        assert_eq!(owner["partition"].as_u64(), Some(partition as u64));
        assert_eq!(
            owner["shape_yaml"], document["key_shape_yaml"],
            "owner {partition} served a different shape YAML"
        );
        assert_eq!(
            owner["fragment_bytes"],
            fixture.config.storage.fragment_bytes
        );
        assert_eq!(
            owner["wal_file_bytes"],
            fixture.config.storage.wal_file_bytes
        );
        assert_eq!(
            owner["batch_limits"],
            serde_json::to_value(fixture.config.storage.batch_limits).unwrap()
        );
        assert_eq!(
            owner["group_limits"],
            serde_json::to_value(fixture.config.storage.group_limits).unwrap()
        );
        assert_eq!(
            owner["max_frame_bytes"].as_u64(),
            Some(fixture.limits.max_frame_bytes as u64)
        );
        assert_eq!(
            owner["max_reads"].as_u64(),
            Some(fixture.limits.max_reads as u64)
        );
        assert!(
            owner.get("durability_tier").is_none(),
            "removed durability_tier must not be written in owner evidence"
        );
    }
    let leftovers: Vec<_> = fs::read_dir(&authority)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "temporary files left: {leftovers:?}");
    db.shutdown().expect("clean shutdown");
    drop(db);

    let db = fixture.open();
    let reopened: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).expect("settings replaced on reopen"))
            .expect("reopened settings are JSON");
    assert_eq!(reopened["schema_version"], 1);
    db.shutdown().expect("clean reopen shutdown");
}

#[test]
fn open_asks_every_owner_for_live_exports_at_once() {
    let fixture = Fixture::new();
    let (entered, parked) = std::sync::mpsc::sync_channel(1);
    let (release, resumed) = std::sync::mpsc::sync_channel::<()>(1);
    // The hooks run on owner control threads, which must not panic.
    fixture.nodes[0].set_before_open_live_exports_hook(Box::new(move || {
        let _ = entered.send(());
        let _ = resumed.recv_timeout(PROGRESS_CAP);
    }));
    let (second, asked) = std::sync::mpsc::sync_channel(1);
    fixture.nodes[1].set_before_open_live_exports_hook(Box::new(move || {
        let _ = second.send(());
    }));
    std::thread::scope(|scope| {
        let open = scope.spawn(|| fixture.open());
        parked.recv_timeout(PROGRESS_CAP).unwrap();
        asked
            .recv_timeout(PROGRESS_CAP)
            .expect("owner 1 is asked while owner 0 has not answered");
        release.send(()).unwrap();
        open.join().unwrap().shutdown().unwrap();
    });
}

/// Owner 0 fails after owner 1 was asked too. The open returns owner 0's
/// error, and the next open succeeds over what the failed one left on owner 1.
#[test]
fn a_failed_first_owner_fails_the_open_and_the_next_open_recovers() {
    for (arm, expected) in [
        (
            StorageNode::fail_next_live_exports_for_test as fn(&StorageNode),
            "injected live export failure",
        ),
        (
            StorageNode::refuse_next_renewal_for_test,
            "coordinator lease renewal to partition 0 at open: injected lease refusal",
        ),
    ] {
        let fixture = Fixture::new();
        let db = fixture.open();
        write_keys(&db);
        db.shutdown().expect("shutdown");
        drop(db);

        arm(&fixture.nodes[0]);
        let error = fixture
            .try_open_with(fixture.config.clone())
            .err()
            .expect("owner 0 fails the open");
        assert!(error.to_string().contains(expected), "{error}");

        let mut db = fixture.open();
        assert_reads_back(&mut db);
        on_owner(0, || db.write_batch(vec![checkpoint_put(KEYS, 9)]))
            .expect("write after the failed open");
        db.shutdown().expect("shutdown");
    }
}
