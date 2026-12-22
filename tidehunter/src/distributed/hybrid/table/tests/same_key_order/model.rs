//! Random interleavings of out-of-order publication with promote, flush,
//! unload, load and held checkpoints, against an oracle: a live read answers
//! with the greatest applied version of its key, a checkpoint with the greatest
//! version below its cut.
//!
//! The seed and layout of a run are in every failure message.

use super::{Layout, Order, seen, small_config};
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutLatch;
use crate::distributed::types::BatchVersion;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;

const STEPS: usize = 500;
const SEEDS: std::ops::Range<u64> = 0..8;
/// Batches issued and not yet applied.
const WINDOW: usize = 6;
const BATCH_WRITES: usize = 3;
const CHECKPOINTS: usize = 2;

struct Batch {
    sequence: u64,
    /// `(key, delete)` in operation order.
    writes: Vec<(usize, bool)>,
}

struct Model {
    fixture: Order,
    rng: StdRng,
    case: String,
    pending: Vec<Batch>,
    next_sequence: u64,
    durable: u64,
    /// Per key, the applied writes: `(sequence, operation_index) -> delete`.
    applied: Vec<BTreeMap<(u64, u32), bool>>,
    checkpoints: Vec<(BatchVersion, CutLatch)>,
    /// Writes that arrived below a newer applied write of their key.
    late_writes: usize,
    saw_unloaded: bool,
}

impl Model {
    fn new(fixture: Order, seed: u64, case: String) -> Self {
        let keys = fixture.keys.len();
        Self {
            fixture,
            rng: StdRng::seed_from_u64(seed),
            case,
            pending: Vec::new(),
            next_sequence: 1,
            durable: 0,
            applied: vec![BTreeMap::new(); keys],
            checkpoints: Vec::new(),
            late_writes: 0,
            saw_unloaded: false,
        }
    }

    /// The oracle: the latest put below `cut` (every applied write when `None`).
    fn expected(&self, key: usize, cut: Option<BatchVersion>) -> Option<(u64, u32)> {
        self.applied[key]
            .iter()
            .rev()
            .find(|((sequence, _), _)| cut.is_none_or(|cut| *sequence < cut.sequence))
            .filter(|(_, delete)| !**delete)
            .map(|(&version, _)| version)
    }

    fn check(&self, key: usize, step: usize) {
        assert_eq!(
            self.fixture.live(key),
            self.expected(key, None),
            "{}, step {step}: live read of key {key}",
            self.case,
        );
        for (cut, _) in &self.checkpoints {
            let found = seen(&self.fixture.keys[key], self.fixture.get(key, *cut));
            assert_eq!(
                found,
                self.expected(key, Some(*cut)),
                "{}, step {step}: key {key} at held checkpoint {cut:?}",
                self.case,
            );
        }
    }

    fn check_scan(&self, cut: Option<BatchVersion>, step: usize) {
        let expected: BTreeMap<_, _> = (0..self.fixture.keys.len())
            .filter_map(|key| Some((self.fixture.reduced(key), self.expected(key, cut)?)))
            .collect();
        assert_eq!(
            self.fixture.scan(cut),
            expected,
            "{}, step {step}: walk at {cut:?}",
            self.case,
        );
    }

    fn check_all(&self, step: usize) {
        for key in 0..self.fixture.keys.len() {
            self.check(key, step);
        }
        self.check_scan(None, step);
        for (cut, _) in &self.checkpoints {
            self.check_scan(Some(*cut), step);
        }
    }

    fn issue(&mut self) {
        let writes = (0..self.rng.gen_range(1..=BATCH_WRITES))
            .map(|_| {
                (
                    self.rng.gen_range(0..self.fixture.keys.len()),
                    self.rng.gen_bool(0.25),
                )
            })
            .collect();
        self.pending.push(Batch {
            sequence: self.next_sequence,
            writes,
        });
        self.next_sequence += 1;
    }

    /// Applies any pending batch, then advances the applied prefix.
    fn apply(&mut self, step: usize) {
        let batch = self
            .pending
            .swap_remove(self.rng.gen_range(0..self.pending.len()));
        self.fixture.publish(batch.sequence, &batch.writes);
        for (index, &(key, delete)) in batch.writes.iter().enumerate() {
            let version = (batch.sequence, index as u32);
            if self.applied[key]
                .last_key_value()
                .is_some_and(|(latest, _)| *latest > version)
            {
                self.late_writes += 1;
            }
            self.applied[key].insert(version, delete);
        }
        let prefix = self
            .pending
            .iter()
            .map(|batch| batch.sequence)
            .min()
            .unwrap_or(self.next_sequence);
        self.fixture.applied(prefix);
        for &(key, _) in &batch.writes {
            self.check(key, step);
        }
    }

    fn step(&mut self, step: usize) {
        match self.rng.gen_range(0..100) {
            0..28 if self.pending.len() < WINDOW => self.issue(),
            0..58 => {
                if self.pending.is_empty() {
                    self.issue();
                } else {
                    self.apply(step);
                }
            }
            // The owners may be ahead of publication: the applied prefix, not
            // the durable cut, is what bounds a flush then.
            58..66 => {
                self.durable = self.rng.gen_range(self.durable..=self.next_sequence + 2);
                self.fixture.durable(self.durable);
            }
            66..68 => self
                .fixture
                .table
                .large_table()
                .test_promote_flat_force(&*self.fixture.table),
            68..70 => self
                .fixture
                .table
                .large_table()
                .promote_flat_job(&*self.fixture.table)
                .expect("promotion job"),
            70..78 => {
                self.fixture.flush();
                self.saw_unloaded |= (0..self.fixture.keys.len())
                    .any(|key| self.fixture.state(key).contains("Unloaded"));
            }
            78..80 => {
                self.fixture.table.snapshot().expect("cadence snapshot");
            }
            80..84 => self.check_scan(None, step),
            84..86 => {
                if let Some((cut, _)) = self.checkpoints.first() {
                    self.check_scan(Some(*cut), step);
                }
            }
            86..94 => {
                let key = self.rng.gen_range(0..self.fixture.keys.len());
                self.check(key, step);
            }
            94..97 => {
                if self.checkpoints.len() < CHECKPOINTS {
                    self.checkpoints.push(self.fixture.table.pin_checkpoint());
                }
            }
            _ => {
                if !self.checkpoints.is_empty() {
                    let index = self.rng.gen_range(0..self.checkpoints.len());
                    self.checkpoints.swap_remove(index);
                }
            }
        }
    }

    /// Applies what is pending, flushes everything and reopens: the blobs alone
    /// must answer with the latest write of every key.
    fn finish(&mut self) {
        while !self.pending.is_empty() {
            self.apply(STEPS);
        }
        self.check_all(STEPS);
        self.checkpoints.clear();
        self.fixture.durable(self.next_sequence.max(self.durable));
        // A flush queued before the last writes may still be in flight during
        // the first pass, which then leaves its cell dirty.
        self.fixture.flush();
        self.fixture.flush();
        self.check_all(STEPS + 1);
        assert_eq!(
            self.fixture.table.stored_cut().sequence,
            self.next_sequence,
            "{}: the last pass covers every write",
            self.case,
        );
        self.fixture.reopen();
        self.check_all(STEPS + 2);
        assert!(
            self.late_writes > 0,
            "{}: no write arrived out of order",
            self.case
        );
        assert!(self.saw_unloaded, "{}: no cell was unloaded", self.case);
    }
}

fn run(name: &str, layout: fn() -> Layout, config: fn() -> HybridIndexConfig) {
    for seed in SEEDS {
        let case = format!("{name}, seed {seed}");
        println!("same-key model: {case}");
        let fixture = Order::new(name, layout(), config());
        let sharded_expected = fixture.config.index_auto_shard_threshold.is_some();
        let mut model = Model::new(fixture, seed, case);
        for step in 0..STEPS {
            model.step(step);
        }
        model.finish();
        if sharded_expected {
            let fixture = &model.fixture;
            let context = fixture.table.contexts().ks_context(fixture.ks);
            assert!(
                fixture.table.large_table().with_entry_for_test(
                    context,
                    &fixture.cell(0),
                    |entry| entry.levels().is_sharded()
                ),
                "{}: the cell never sharded",
                model.case
            );
        }
    }
}

#[test]
fn random_order_matches_the_oracle_on_few_hot_keys() {
    run(
        "hybrid-same-key-model-hot",
        || Layout {
            keys: 4,
            mutexes: 4,
            value_cache: 0,
            reduced: false,
            unloaded_iterator: false,
            disable_unload: false,
        },
        small_config,
    );
}

#[test]
fn random_order_matches_the_oracle_with_a_value_cache_and_commit_pool() {
    run(
        "hybrid-same-key-model-cache",
        || Layout {
            keys: 8,
            mutexes: 4,
            value_cache: 2,
            reduced: false,
            unloaded_iterator: false,
            disable_unload: false,
        },
        || HybridIndexConfig {
            commit_pool_size: 4,
            // A single write over this many dirty keys queues its own flush.
            max_dirty_keys: 1,
            ..small_config()
        },
    );
}

#[test]
fn random_order_matches_the_oracle_on_sharded_cells() {
    run(
        "hybrid-same-key-model-shards",
        || Layout {
            keys: 64,
            mutexes: 2,
            value_cache: 4,
            reduced: false,
            unloaded_iterator: false,
            disable_unload: false,
        },
        || HybridIndexConfig {
            l0_max_entries: Some(0),
            index_auto_shard_threshold: Some(1600),
            ..small_config()
        },
    );
}

#[test]
fn random_order_matches_the_oracle_with_reduced_keys() {
    run(
        "hybrid-same-key-model-reduced",
        || Layout {
            keys: 8,
            mutexes: 2,
            value_cache: 2,
            reduced: true,
            unloaded_iterator: false,
            disable_unload: false,
        },
        small_config,
    );
}
