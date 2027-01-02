//! Deletes and overwrites in a cell that is promoted after parts of the log
//! streams were retired: by a relocation pass, by hand, or with a whole
//! generation, and when replay spills.

#![cfg(feature = "test_methods")]

use super::pipeline_tests::Fixture;
use crate::Decision;
use crate::distributed::db::Db;
use crate::distributed::hybrid::replay::hooks;
use crate::distributed::remote_db::RemoteDatabaseConfig;
use crate::distributed::types::BatchVersion;
use crate::key_shape::{KeyShapeBuilder, KeySpace, KeySpaceConfig, KeyType};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const KEYS: KeySpace = KeySpace(0);
/// One record before each pass: the pass ends at the newest of them.
const MARKERS: KeySpace = KeySpace(1);
/// A blob above it is split into shards.
const SHARDED: usize = 2048;

/// What the keys must read.
#[derive(Default)]
struct Model {
    values: BTreeMap<u32, Vec<u8>>,
    /// Keys a pass over a filtered key space may have removed since their last
    /// write. As in single-node Tidehunter, such a filter only decides where
    /// the pass stops, and what is below goes.
    may_be_gone: BTreeSet<u32>,
}

impl Model {
    fn pass_ran(&mut self, layout_filtered: bool) {
        if layout_filtered {
            self.may_be_gone.extend(self.values.keys());
        }
    }
}

struct Layout {
    owners: usize,
    /// Whether the keys have a relocation filter, which keeps everything.
    filtered: bool,
    /// [`SHARDED`], or `usize::MAX` for one blob per cell.
    shard_threshold: usize,
    /// A flush with more entries than this promotes.
    l0_max_entries: usize,
}

const ONE_OWNER: Layout = Layout {
    owners: 1,
    filtered: false,
    shard_threshold: SHARDED,
    l0_max_entries: 0,
};

struct Cell {
    fixture: Fixture,
    newest_marker: Arc<AtomicU64>,
}

impl Cell {
    fn new(layout: &Layout) -> Self {
        let newest_marker = Arc::new(AtomicU64::new(0));
        let newest = Arc::clone(&newest_marker);
        let mut builder = KeyShapeBuilder::new();
        let keys = if layout.filtered {
            KeySpaceConfig::new().with_relocation_filter(|_: &[u8], _: &[u8]| Decision::Keep)
        } else {
            KeySpaceConfig::new()
        };
        builder.add_key_space_config("keys", 4, 1, KeyType::uniform(1), keys);
        builder.add_key_space_config(
            "markers",
            8,
            1,
            KeyType::uniform(1),
            KeySpaceConfig::new().with_relocation_filter(move |_: &[u8], value: &[u8]| {
                let marker = u64::from_be_bytes(value.try_into().unwrap());
                if marker < newest.load(Ordering::Relaxed) {
                    Decision::Remove
                } else {
                    Decision::StopRelocation
                }
            }),
        );
        let configure = |config: &mut RemoteDatabaseConfig| {
            let native = crate::config::Config {
                frag_size: 65536,
                wal_file_size: 65536,
                l0_max_entries: Some(layout.l0_max_entries),
                index_auto_shard_threshold: Some(layout.shard_threshold),
                snapshot_unload_threshold: 0,
                relocation_max_reclaim_pct: 100,
                ..Default::default()
            };
            *config = config.clone().with_native_index(&native);
        };
        let temp = tempdir::TempDir::new("promote-after-relocation").unwrap();
        let shape = builder.build();
        let fixture =
            Fixture::new_with_root(temp, layout.owners, 4096, shape, 2, configure, |_| {});
        Self {
            fixture,
            newest_marker,
        }
    }

    fn open(&self) -> Arc<Db> {
        self.open_with(self.fixture.config.clone())
    }

    /// An open whose replay spills after every record.
    fn open_spilling(&self) -> Arc<Db> {
        let mut config = self.fixture.config.clone();
        config.index.max_dirty_keys = 1;
        self.open_with(config)
    }

    fn open_with(&self, config: RemoteDatabaseConfig) -> Arc<Db> {
        let path = self.fixture.authority();
        Db::open_remote_local_fixture(&path, self.fixture.shape.clone(), config).unwrap()
    }

    /// One pass over what is published now: a pass scans only what the index
    /// applied. Returns what it did.
    fn relocate(&self, db: &Arc<Db>) -> String {
        let marker = self.newest_marker.fetch_add(1, Ordering::Relaxed) + 1;
        let bytes = marker.to_be_bytes().to_vec();
        db.insert(MARKERS, bytes.clone(), bytes).unwrap();
        let core = db.remote_for_test().write_core();
        core.flush_durable().unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        while core.table.last_processed()
            != (BatchVersion {
                epoch: core.epoch,
                sequence: core.published_next(),
            })
        {
            assert!(Instant::now() < deadline, "the index never caught up");
            std::thread::yield_now();
        }
        let (observation, _) = db
            .start_relocation_for_test(Instant::now() + Duration::from_secs(120))
            .unwrap();
        format!(
            "{:?}, {} copied, {:?}",
            observation.gate, observation.copied_survivors, observation.streams
        )
    }

    /// Passes until the first file of the first stream is gone, so that the
    /// start of that stream is above its first offset.
    fn retire_first_file(&self, db: &Arc<Db>) {
        let stream = self
            .fixture
            .owner_database_root(0)
            .join("epoch_0000000000000001");
        let first_file = stream.join("wal_0000000000000000");
        assert!(first_file.exists(), "the first stream has its first file");
        let mut passes = Vec::new();
        while first_file.exists() {
            assert!(passes.len() < 4, "no pass retired the file: {passes:?}");
            passes.push(self.relocate(db));
            flush_index(db);
        }
    }
}

fn value(key: u32, version: u32) -> Vec<u8> {
    let mut value = vec![0; 200];
    value[..4].copy_from_slice(&key.to_be_bytes());
    value[4..8].copy_from_slice(&version.to_be_bytes());
    value
}

fn put(db: &Arc<Db>, model: &mut Model, key: u32, version: u32) {
    db.insert(KEYS, key.to_be_bytes().to_vec(), value(key, version))
        .unwrap();
    model.values.insert(key, value(key, version));
    model.may_be_gone.remove(&key);
}

fn fill(db: &Arc<Db>, model: &mut Model, domain: u32, version: u32) {
    for key in 0..domain {
        put(db, model, key, version);
    }
}

fn remove(db: &Arc<Db>, model: &mut Model, key: u32) {
    db.remove(KEYS, key.to_be_bytes().to_vec()).unwrap();
    model.values.remove(&key);
    model.may_be_gone.remove(&key);
}

/// Deletes every third key and overwrites every third.
fn change_thirds(db: &Arc<Db>, model: &mut Model, domain: u32) {
    for key in (0..domain).step_by(3) {
        remove(db, model, key);
    }
    for key in (1..domain).step_by(3) {
        put(db, model, key, 7);
    }
}

/// Flushes the index: every dirty cell goes to its blobs.
fn flush_index(db: &Db) {
    let core = db.remote_for_test().write_core();
    core.flush_durable().unwrap();
    core.flush_index().unwrap();
}

/// Ends the database as a process that dies after a flush: no last checkpoint,
/// so the next open replays what came after the stored region.
fn crash(db: Arc<Db>) {
    let core = db.remote_for_test().write_core();
    core.flush_durable().unwrap();
    core.test_hooks.lock().skip_shutdown_checkpoint = true;
}

/// As after the retirement of a stream of owner 0 up to `start`.
fn retire(db: &Db, generation: u64, start: u64) {
    let core = db.remote_for_test().write_core();
    core.table
        .locations()
        .raise_retired_start(0, generation, start);
}

fn shards(db: &Db) -> usize {
    let count = AtomicUsize::new(0);
    db.remote_for_test()
        .write_core()
        .table
        .large_table()
        .each_entry(|entry| {
            let levels = entry.levels();
            if levels.is_sharded() {
                count.fetch_add(levels.shards().len(), Ordering::Relaxed);
            }
        });
    count.load(Ordering::Relaxed)
}

/// Point reads of the whole domain and the iterator answer as `model`: no
/// deleted key, no older value, and no key missing that no pass may remove.
fn check(db: &Arc<Db>, model: &Model, domain: u32, when: &str) {
    let right = |key: u32, read: Option<&[u8]>| match read {
        Some(read) => model.values.get(&key).is_some_and(|value| value == read),
        None => !model.values.contains_key(&key) || model.may_be_gone.contains(&key),
    };
    let wrong: Vec<u32> = (0..domain)
        .filter(|&key| {
            let read = db.get(KEYS, &key.to_be_bytes()).unwrap();
            !right(key, read.as_deref())
        })
        .collect();
    assert!(wrong.is_empty(), "{when}: reads differ for keys {wrong:?}");
    let listed: BTreeMap<u32, Vec<u8>> = db
        .iterator(KEYS)
        .map(|entry| {
            let (key, value) = entry.unwrap();
            let key = u32::from_be_bytes(key.as_ref().try_into().unwrap());
            (key, value.to_vec())
        })
        .collect();
    let wrong: Vec<u32> = (0..domain)
        .filter(|&key| !right(key, listed.get(&key).map(Vec::as_slice)))
        .collect();
    assert!(
        wrong.is_empty(),
        "{when}: the iterator differs for keys {wrong:?}"
    );
}

/// A sharded promote after a relocation pass retired a file of the first
/// stream, with and without a relocation filter on the keys.
#[test]
fn a_deleted_key_of_a_sharded_cell_stays_deleted_after_relocation() {
    const DOMAIN: u32 = 256;
    for filtered in [false, true] {
        let cell = Cell::new(&Layout {
            filtered,
            ..ONE_OWNER
        });
        let db = cell.open();
        let mut model = Model::default();
        fill(&db, &mut model, DOMAIN, 0);
        fill(&db, &mut model, DOMAIN, 1);
        flush_index(&db);
        cell.retire_first_file(&db);
        model.pass_ran(filtered);
        // Written after the passes: every key must be there again.
        fill(&db, &mut model, DOMAIN, 2);
        flush_index(&db);
        assert!(shards(&db) > 1, "the cell must be sharded");
        change_thirds(&db, &mut model, DOMAIN);
        flush_index(&db);
        check(
            &db,
            &model,
            DOMAIN,
            &format!("filtered {filtered}, flushed"),
        );
        drop(db);
        let db = cell.open();
        check(
            &db,
            &model,
            DOMAIN,
            &format!("filtered {filtered}, reopened"),
        );
    }
}

/// The same when replay promotes the deletes: it spills while it applies the
/// records after the stored region. The open publishes the retired starts only
/// after replay, so its promotes reclaim nothing; this holds either way.
#[test]
fn a_deleted_key_stays_deleted_when_replay_spills() {
    const DOMAIN: u32 = 256;
    let cell = Cell::new(&ONE_OWNER);
    let db = cell.open();
    let mut model = Model::default();
    fill(&db, &mut model, DOMAIN, 0);
    fill(&db, &mut model, DOMAIN, 1);
    flush_index(&db);
    cell.retire_first_file(&db);
    assert!(shards(&db) > 1, "the cell must be sharded");
    change_thirds(&db, &mut model, DOMAIN);
    crash(db);
    let spills = std::rc::Rc::new(std::cell::Cell::new(0));
    let seen = std::rc::Rc::clone(&spills);
    let hook = hooks::install(move |_| seen.set(seen.get() + 1));
    let db = cell.open_spilling();
    drop(hook);
    assert!(spills.get() > 0, "the replay must spill");
    check(&db, &model, DOMAIN, "after a replay that spilled");
}

/// A delete whose own stream has retired it still shadows the value, which
/// lies in a stream that has not.
#[test]
fn a_delete_below_the_start_of_its_stream_still_shadows_another_stream() {
    const DOMAIN: u32 = 64;
    for shard_threshold in [usize::MAX, SHARDED] {
        let cell = Cell::new(&Layout {
            shard_threshold,
            ..ONE_OWNER
        });
        let db = cell.open();
        let mut model = Model::default();
        fill(&db, &mut model, DOMAIN * 4, 0);
        flush_index(&db);
        drop(db);
        // A new generation: the deletes go to another stream than the values.
        let db = cell.open();
        for key in (0..DOMAIN * 4).step_by(3) {
            remove(&db, &mut model, key);
        }
        retire(&db, db.remote_for_test().write_core().epoch, u64::MAX);
        flush_index(&db);
        let when = format!("shard threshold {shard_threshold}");
        check(&db, &model, DOMAIN * 4, &when);
    }
}

/// A trimmed generation counts as retired to its end. A sharded promote places
/// its tombstones in the first stream.
#[test]
fn a_deleted_key_stays_deleted_after_the_first_generation_was_trimmed() {
    const DOMAIN: u32 = 256;
    let cell = Cell::new(&ONE_OWNER);
    let db = cell.open();
    let mut model = Model::default();
    fill(&db, &mut model, DOMAIN, 0);
    flush_index(&db);
    drop(db);
    let db = cell.open();
    fill(&db, &mut model, DOMAIN, 1);
    flush_index(&db);
    assert!(shards(&db) > 1, "the cell must be sharded");
    // Nothing points into generation 1 any more.
    retire(&db, 1, u64::MAX);
    change_thirds(&db, &mut model, DOMAIN);
    flush_index(&db);
    check(&db, &model, DOMAIN, "after the trim");
}

/// Puts, deletes, index flushes, relocation passes, reopens and crashes with a
/// spilling replay, in an order from `seed`, compared with a map.
fn model_run(seed: u64) {
    const DOMAIN: u32 = 200;
    let mut state = seed;
    let mut random = move |bound: u64| {
        // Xorshift: the same sequence for a seed on every machine.
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    let filtered = seed / 2 % 2 == 0;
    let cell = Cell::new(&Layout {
        owners: 1 + seed as usize % 2,
        filtered,
        shard_threshold: if seed / 4 % 4 == 0 {
            usize::MAX
        } else {
            SHARDED
        },
        l0_max_entries: if seed / 16 % 2 == 0 { 0 } else { 8 },
    });
    let mut db = cell.open();
    let mut model = Model::default();
    fill(&db, &mut model, DOMAIN, 0);
    flush_index(&db);
    for step in 1..=200 {
        let key = random(u64::from(DOMAIN)) as u32;
        let when = || format!("seed {seed} step {step}");
        match random(100) {
            0..=39 => put(&db, &mut model, key, step),
            40..=71 => remove(&db, &mut model, key),
            72..=85 => {
                flush_index(&db);
                check(&db, &model, DOMAIN, &format!("{}, flush", when()));
            }
            86..=93 => {
                flush_index(&db);
                cell.relocate(&db);
                model.pass_ran(filtered);
                check(&db, &model, DOMAIN, &format!("{}, relocation", when()));
            }
            94..=96 => {
                drop(db);
                db = cell.open();
                check(&db, &model, DOMAIN, &format!("{}, reopen", when()));
            }
            _ => {
                crash(db);
                db = cell.open_spilling();
                check(&db, &model, DOMAIN, &format!("{}, replay", when()));
            }
        }
    }
    flush_index(&db);
    check(&db, &model, DOMAIN, &format!("seed {seed}, end"));
}

#[test]
fn random_writes_relocations_and_reopens_match_a_map() {
    // Between them: one and two owners, sharded or not, filtered or not.
    for seed in [1, 2, 7, 20] {
        model_run(seed);
    }
}

#[test]
#[ignore = "seeds TH_PROMOTE_SEEDS=from..to of the model test, 1..401 by default"]
fn random_writes_relocations_and_reopens_soak() {
    let seeds = std::env::var("TH_PROMOTE_SEEDS").unwrap_or_else(|_| "1..401".to_owned());
    let (from, to) = seeds.split_once("..").expect("from..to");
    for seed in from.parse().unwrap()..to.parse().unwrap() {
        eprintln!("seed {seed}");
        model_run(seed);
    }
}
