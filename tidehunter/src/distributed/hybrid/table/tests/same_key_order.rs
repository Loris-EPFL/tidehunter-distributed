//! Writes to one key may apply in any order: the index keeps the greatest
//! `(version, operation_index)` live and stores a lower one behind it.
//!
//! These tests drive the table below the publisher, to pin each order. What they
//! rest on is one invariant of live publication:
//! every flush and promotion cut is `<=` the applied prefix, and the applied
//! prefix is `<=` every version still unapplied. Hence a newer version never
//! leaves the in-memory overlay while an older one is still to come.
//!
//! [`model`] runs random interleavings against an oracle; the tests here pin the
//! orders that matter one by one.

use super::{CRC_HEADER, DESCRIPTOR_OFFSET, version};
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::table::{
    HybridTable, PublishedMutation, RelocationApply, ResolvedValue,
};
use crate::distributed::types::{
    BatchVersion, MemberChecksum, PhysicalValueAddress, RecordDescriptor,
};
use crate::failpoints::FailPoint;
use crate::index::index_format::IndexIterCaches;
use crate::index::levels::IndexLevels;
use crate::key_shape::{KeyIndexing, KeyShape, KeySpace, KeySpaceConfig, KeyType};
use crate::latch::Latch;
use crate::metrics::Metrics;
use minibytes::Bytes;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

mod model;
mod promotion;

/// Offset of the batch a fixture member belongs to; unique per member.
fn batch_offset(sequence: u64, operation_index: u32) -> u64 {
    sequence * 10_000 + u64::from(operation_index) * 100
}

/// The member address the index holds for that batch offset.
fn member_address(batch_offset: u64) -> u64 {
    batch_offset + CRC_HEADER + u64::from(DESCRIPTOR_OFFSET)
}

fn at(sequence: u64, operation_index: u32) -> VersionPosition {
    VersionPosition::member(
        version(sequence),
        0,
        PhysicalValueAddress {
            partition: 0,
            segment_generation: 1,
            offset: batch_offset(sequence, operation_index),
            len: 64,
        },
        operation_index,
        RecordDescriptor {
            operation_index,
            offset: DESCRIPTOR_OFFSET,
            len: 24,
            keyspace: 0,
            kind: RecordKind::Put,
            key_len: 4,
            value_offset: 14,
            value_len: 2,
            checksum: MemberChecksum(0),
        },
        crc32fast::hash(b"value"),
    )
    .expect("valid test position")
}

/// The value of one put: it names its version, so a resident answer identifies
/// which write it came from.
fn value_of(sequence: u64, operation_index: u32) -> Bytes {
    Bytes::from(format!("s{sequence}o{operation_index}"))
}

/// `(sequence, operation_index)` of the put a lookup answered with.
type Seen = Option<(u64, u32)>;

fn seen(full_key: &[u8], answer: Option<ResolvedValue>) -> Seen {
    match answer? {
        ResolvedValue::Position(found) => Some((found.batch().sequence, found.operation_index())),
        ResolvedValue::Resident {
            full_key: resident_key,
            value,
        } => {
            assert_eq!(
                resident_key.as_ref(),
                full_key,
                "resident value of another key"
            );
            Some(parse_value(&value))
        }
    }
}

fn parse_value(value: &[u8]) -> (u64, u32) {
    let text = std::str::from_utf8(value).expect("fixture value is text");
    let (sequence, operation_index) = text
        .strip_prefix('s')
        .and_then(|rest| rest.split_once('o'))
        .unwrap_or_else(|| panic!("unknown fixture value {text:?}"));
    (
        sequence.parse().expect("sequence"),
        operation_index.parse().expect("operation index"),
    )
}

/// Small index WAL maps: a fixture writes kilobytes, and opens are many.
fn small_config() -> HybridIndexConfig {
    HybridIndexConfig {
        frag_size: 1 << 20,
        wal_file_size: 16 << 20,
        ..HybridIndexConfig::default()
    }
}

/// One keyspace of fixture keys, with its own directory so a reopen keeps the
/// shape and the configuration.
struct Order {
    table: HybridTable,
    cuts: CutSources,
    shape: Arc<KeyShape>,
    config: HybridIndexConfig,
    ks: KeySpace,
    /// Full keys; key `i` is `keys[i]`.
    keys: Vec<Vec<u8>>,
    epoch: u64,
    /// Removed last: the table's files live under it.
    dir: tempdir::TempDir,
}

struct Layout {
    keys: usize,
    mutexes: usize,
    value_cache: usize,
    /// Eight-byte keys indexed by their first four bytes (Sui's reduction).
    reduced: bool,
    /// Walk unloaded cells from their blobs instead of loading them.
    unloaded_iterator: bool,
    /// Flushes keep the cell's entries in memory and clean them there.
    disable_unload: bool,
}

impl Order {
    fn new(name: &str, layout: Layout, config: HybridIndexConfig) -> Self {
        let mut ks_config = KeySpaceConfig::new().with_unloaded_iterator(layout.unloaded_iterator);
        if layout.disable_unload {
            ks_config = ks_config.disable_unload();
        }
        if layout.value_cache > 0 {
            ks_config = ks_config.with_value_cache_size(layout.value_cache);
        }
        let shape = if layout.reduced {
            KeyShape::new_single_config_indexing(
                KeyIndexing::key_reduction(8, 0..4),
                layout.mutexes,
                KeyType::uniform(1),
                ks_config,
            )
        } else {
            KeyShape::new_single_config(4, layout.mutexes, KeyType::uniform(1), ks_config)
        };
        let shape = Arc::new(shape);
        let stride = 256 / layout.keys;
        let keys = (0..layout.keys)
            .map(|index| {
                let first = u8::try_from(index * stride).expect("key byte");
                if layout.reduced {
                    vec![first, 0, 0, 0, 0xAA, first, 0, 0]
                } else {
                    vec![first, 0, 0, 0]
                }
            })
            .collect();
        let dir = tempdir::TempDir::new(name).expect("scratch directory");
        let cuts = CutSources::new(1);
        let table = HybridTable::open(
            dir.path(),
            shape.clone(),
            &config,
            cuts.clone(),
            Metrics::new(),
            &[0],
        )
        .expect("open table");
        let ks = table.shape().iter_ks().next().expect("one keyspace").id();
        Self {
            table,
            cuts,
            shape,
            config,
            ks,
            keys,
            epoch: 1,
            dir,
        }
    }

    /// A new generation over the same directory; nothing in memory survives.
    fn reopen(&mut self) {
        self.epoch += 1;
        self.cuts = CutSources::new(self.epoch);
        self.table = HybridTable::open(
            self.dir.path(),
            self.shape.clone(),
            &self.config,
            self.cuts.clone(),
            Metrics::new(),
            &[0],
        )
        .expect("reopen table");
    }

    fn reduced(&self, key: usize) -> Vec<u8> {
        self.shape.ks(self.ks).reduce_key(&self.keys[key]).to_vec()
    }

    fn cell(&self, key: usize) -> crate::cell::CellId {
        self.shape.ks(self.ks).cell_id(&self.reduced(key))
    }

    fn state(&self, key: usize) -> String {
        self.table
            .large_table()
            .entry_state_for_test(self.table.contexts().ks_context(self.ks), &self.cell(key))
    }

    /// Applies one batch: `(key, delete)` in operation order.
    fn publish(&self, sequence: u64, writes: &[(usize, bool)]) {
        publish(&self.table, self.ks, &self.keys, sequence, writes);
    }

    fn put(&self, sequence: u64, key: usize) {
        self.publish(sequence, &[(key, false)]);
    }

    fn delete(&self, sequence: u64, key: usize) {
        self.publish(sequence, &[(key, true)]);
    }

    fn applied(&self, next: u64) {
        self.table.advance_applied(version(next));
    }

    fn durable(&self, next: u64) {
        self.cuts.set_durable(version(next));
    }

    /// Flushes every dirty cell at the current flush frontier and unloads it.
    fn flush(&self) {
        let frontier = self.table.last_processed();
        self.table
            .snapshot_for_relocation(frontier)
            .expect("forced flush");
    }

    fn get(&self, key: usize, cut: BatchVersion) -> Option<ResolvedValue> {
        self.table
            .get_value(self.ks, &self.keys[key], cut)
            .expect("lookup")
    }

    fn live(&self, key: usize) -> Seen {
        seen(&self.keys[key], self.get(key, self.table.live_cut()))
    }

    /// The key's member position; it must not be answered from the value cache.
    fn position(&self, key: usize, cut: BatchVersion) -> VersionPosition {
        match self.get(key, cut) {
            Some(ResolvedValue::Position(found)) => found,
            other => panic!("key {key} at {cut:?} is not a position: {other:?}"),
        }
    }

    /// Every entry an iterator yields, by reduced key, walking every cell
    /// forwards and backwards; `cut: None` is the live walk.
    fn scan(&self, cut: Option<BatchVersion>) -> BTreeMap<Vec<u8>, (u64, u32)> {
        let forward = self.walk(cut, false);
        assert_eq!(forward, self.walk(cut, true), "the two directions differ");
        forward
    }

    fn walk(&self, cut: Option<BatchVersion>, reverse: bool) -> BTreeMap<Vec<u8>, (u64, u32)> {
        let mut cells: Vec<_> = (0..self.keys.len()).map(|key| self.cell(key)).collect();
        cells.sort();
        cells.dedup();
        let mut found = BTreeMap::new();
        for cell in cells {
            let mut cache = IndexIterCaches::new();
            let mut previous = None;
            while let Some(entry) = self
                .table
                .next_entry(
                    self.ks,
                    cell.clone(),
                    previous,
                    &None,
                    reverse,
                    &mut cache,
                    cut,
                )
                .expect("iterator step")
            {
                if entry.cell.as_ref() != Some(&cell) {
                    break;
                }
                let version = match entry.value {
                    ResolvedValue::Position(found) => {
                        (found.batch().sequence, found.operation_index())
                    }
                    ResolvedValue::Resident { value, .. } => parse_value(&value),
                };
                previous = Some(entry.key.clone());
                assert!(
                    found.insert(entry.key.to_vec(), version).is_none(),
                    "the walk yielded key {:?} twice",
                    entry.key
                );
            }
        }
        found
    }

    /// The on-disk levels of `key`'s cell.
    fn levels(&self, key: usize) -> IndexLevels {
        self.table.large_table().with_entry_for_test(
            self.table.contexts().ks_context(self.ks),
            &self.cell(key),
            |entry| entry.levels().clone(),
        )
    }
}

/// Waits until a failpoint has parked `count` callers.
fn wait_for_arrivals(arrivals: &AtomicUsize, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while arrivals.load(Ordering::SeqCst) < count {
        assert!(Instant::now() < deadline, "the failpoint was never reached");
        std::thread::yield_now();
    }
}

fn publish(
    table: &HybridTable,
    ks: KeySpace,
    keys: &[Vec<u8>],
    sequence: u64,
    writes: &[(usize, bool)],
) {
    let values: Vec<Bytes> = (0..writes.len())
        .map(|index| value_of(sequence, index as u32))
        .collect();
    let mutations: Vec<PublishedMutation<'_>> = writes
        .iter()
        .zip(&values)
        .enumerate()
        .map(|(index, (&(key, delete), value))| PublishedMutation {
            keyspace: ks,
            key: &keys[key],
            kind: if delete {
                RecordKind::Delete
            } else {
                RecordKind::Put
            },
            position: at(sequence, index as u32),
            value: (!delete).then_some(value),
        })
        .collect();
    table.insert_published(&mutations, 64).expect("publish");
}

/// The answers of `older` and `newer` over the four keys they share.
const OLDER_WRITES: [(usize, bool); 4] = [(0, false), (1, false), (2, true), (3, false)];
const NEWER_WRITES: [(usize, bool); 4] = [(0, false), (1, true), (2, false), (3, true)];
const OLDER_STATE: [Seen; 4] = [Some((2, 0)), Some((2, 1)), None, Some((2, 3))];
const NEWER_STATE: [Seen; 4] = [Some((3, 0)), None, Some((3, 2)), None];

/// Two batches share every key, in different shard groups. One is parked after
/// staging a group and before its commit; the other stages and commits, so the
/// commits run in the reverse of the start order. The newer version wins on
/// every key, whichever committed last, and whether or not a read applied the
/// first commit before the second.
#[test]
fn batches_committed_in_reverse_order_keep_the_newer_version() {
    for commit_pool_size in [0, 4] {
        for pause_after_group in [0, 3] {
            for parked_is_older in [true, false] {
                for read_between in [false, true] {
                    let case = format!(
                        "pool {commit_pool_size}, pause after group {pause_after_group}, \
                         parked is older {parked_is_older}, read between {read_between}"
                    );
                    let fixture = Order::new(
                        "hybrid-same-key-reverse-commit",
                        Layout {
                            keys: 4,
                            mutexes: 4,
                            value_cache: 4,
                            reduced: false,
                            unloaded_iterator: false,
                            disable_unload: false,
                        },
                        HybridIndexConfig {
                            commit_pool_size,
                            ..small_config()
                        },
                    );
                    let ((parked, parked_writes), (other, other_writes), committed_first) =
                        if parked_is_older {
                            ((2, OLDER_WRITES), (3, NEWER_WRITES), NEWER_STATE)
                        } else {
                            ((3, NEWER_WRITES), (2, OLDER_WRITES), OLDER_STATE)
                        };
                    let (entered, resume) = fixture.table.pause_after_member(pause_after_group);
                    std::thread::scope(|scope| {
                        // Owned here so a failed assertion releases the writer.
                        let resume = resume;
                        let table = &fixture.table;
                        let (ks, keys) = (fixture.ks, &fixture.keys);
                        let writer =
                            scope.spawn(move || publish(table, ks, keys, parked, &parked_writes));
                        entered
                            .recv_timeout(Duration::from_secs(30))
                            .unwrap_or_else(|_| panic!("{case}: the first batch never parked"));
                        fixture.publish(other, &other_writes);
                        if read_between {
                            for (key, expected) in committed_first.iter().enumerate() {
                                assert_eq!(
                                    fixture.live(key),
                                    *expected,
                                    "{case}: key {key} while one batch is uncommitted"
                                );
                            }
                        }
                        resume.send(()).expect("resume the parked batch");
                        writer.join().expect("the parked batch publishes");
                    });
                    for (key, expected) in NEWER_STATE.iter().enumerate() {
                        assert_eq!(fixture.live(key), *expected, "{case}: key {key}");
                    }
                    fixture.durable(4);
                    fixture.applied(4);
                    fixture.flush();
                    for (key, expected) in NEWER_STATE.iter().enumerate() {
                        assert_eq!(fixture.live(key), *expected, "{case}: key {key}, flushed");
                    }
                }
            }
        }
    }
}

/// An older put arrives after a newer delete of its key. The delete hides it
/// while the older put is held and after it applies; then when the flush cut
/// lies between the two (the put goes to disk, the tombstone stays in memory),
/// when the cut passes both, and across reopens. While the put is held the cut
/// cannot lie between them, so the durable front holds it there afterwards.
#[test]
fn a_late_older_put_never_revives_a_deleted_key() {
    for on_disk_before in [false, true] {
        for reopen_between in [false, true] {
            let case = format!("on disk {on_disk_before}, reopen between {reopen_between}");
            let mut fixture = Order::new(
                "hybrid-same-key-late-put",
                Layout {
                    keys: 4,
                    mutexes: 1,
                    value_cache: 0,
                    reduced: false,
                    unloaded_iterator: false,
                    disable_unload: false,
                },
                HybridIndexConfig {
                    // Every flush promotes into the level below L0.
                    l0_max_entries: Some(0),
                    ..small_config()
                },
            );
            fixture.durable(2);
            if on_disk_before {
                fixture.put(1, 0);
            }
            fixture.applied(2);
            fixture.flush();
            // Version 2 is held; version 4 deletes the key.
            fixture.delete(4, 0);
            fixture.flush();
            assert_eq!(fixture.live(0), None, "{case}: the older put is held");
            fixture.put(2, 0);
            fixture.applied(5);
            assert_eq!(fixture.live(0), None, "{case}: the older put applied late");
            // The cut lies between the put (2) and the delete (4).
            fixture.durable(3);
            fixture.flush();
            assert_eq!(fixture.live(0), None, "{case}: cut between the two");
            assert_eq!(fixture.table.stored_cut(), version(3), "{case}");
            if reopen_between {
                fixture.reopen();
                fixture.delete(4, 0);
                assert_eq!(fixture.live(0), None, "{case}: after replaying the delete");
                continue;
            }
            fixture.durable(10);
            fixture.flush();
            assert_eq!(fixture.live(0), None, "{case}: cut above both");
            assert_eq!(fixture.table.stored_cut(), version(5), "{case}");
            fixture.reopen();
            assert_eq!(fixture.live(0), None, "{case}: reopened");
        }
    }
}

/// An older write is held while a newer one of its key is applied to an unloaded
/// cell and flushed around, then arrives. The value cache keeps the newer value;
/// once evicted, it refuses a refill of the older position and takes the newer.
#[test]
fn a_late_older_write_never_enters_the_value_cache() {
    for reduced in [false, true] {
        for older_is_delete in [false, true] {
            let case = format!("reduced {reduced}, older is delete {older_is_delete}");
            let fixture = Order::new(
                "hybrid-same-key-cache",
                Layout {
                    keys: 4,
                    mutexes: 1,
                    value_cache: 1,
                    reduced,
                    unloaded_iterator: false,
                    disable_unload: false,
                },
                small_config(),
            );
            fixture.durable(100);
            fixture.put(1, 0);
            fixture.applied(2);
            fixture.flush();
            assert!(
                fixture.state(0).contains("Unloaded"),
                "{case}: {}",
                fixture.state(0)
            );
            // Version 2 is held; version 3 applies and is flushed around it.
            fixture.put(3, 0);
            fixture.flush();
            assert_eq!(fixture.live(0), Some((3, 0)), "{case}: held");
            fixture.publish(2, &[(0, older_is_delete)]);
            assert!(
                matches!(
                    fixture.get(0, fixture.table.live_cut()),
                    Some(ResolvedValue::Resident { .. })
                ),
                "{case}: the older write dropped the resident value"
            );
            assert_eq!(fixture.live(0), Some((3, 0)), "{case}: applied late");

            // Evict the key, then try both refills a slow read could make.
            fixture.put(4, 1);
            let newer = fixture.position(0, fixture.table.live_cut());
            assert_eq!(newer.batch(), version(3), "{case}");
            let reduced_key = Bytes::from(fixture.reduced(0));
            let full_key = Bytes::from(fixture.keys[0].clone());
            fixture.table.refill_value(
                fixture.ks,
                reduced_key.clone(),
                at(2, 0),
                full_key.clone(),
                value_of(2, 0),
            );
            assert_eq!(
                fixture.position(0, fixture.table.live_cut()).batch(),
                version(3),
                "{case}: the older value was installed"
            );
            fixture
                .table
                .refill_value(fixture.ks, reduced_key, newer, full_key, value_of(3, 0));
            assert!(
                matches!(
                    fixture.get(0, fixture.table.live_cut()),
                    Some(ResolvedValue::Resident { .. })
                ),
                "{case}: the newer value was not installed"
            );
            assert_eq!(fixture.live(0), Some((3, 0)), "{case}: refilled");
            fixture.applied(5);
            fixture.flush();
            assert_eq!(fixture.live(0), Some((3, 0)), "{case}: flushed");
        }
    }
}

/// A checkpoint pinned while an older write is held and a newer one of the same
/// key has applied reads neither of them, before and after the older applies and
/// across flushes; the value cache, which holds the newer value, is not used.
#[test]
fn a_checkpoint_excludes_a_held_write_and_the_newer_one_above_it() {
    let fixture = Order::new(
        "hybrid-same-key-checkpoint",
        Layout {
            keys: 4,
            mutexes: 1,
            value_cache: 4,
            reduced: false,
            unloaded_iterator: false,
            disable_unload: false,
        },
        small_config(),
    );
    fixture.durable(100);
    fixture.put(1, 0);
    fixture.applied(2);
    // Version 2 is held.
    fixture.put(3, 0);
    let (cut, latch) = fixture.table.pin_checkpoint();
    assert_eq!(cut, version(2), "the pin samples the applied prefix");
    let at_cut = |stage: &str| {
        assert_eq!(
            fixture.position(0, cut).batch(),
            version(1),
            "checkpoint, {stage}"
        );
        assert_eq!(
            fixture.scan(Some(cut)).get(&fixture.reduced(0)),
            Some(&(1, 0)),
            "checkpoint walk, {stage}"
        );
    };
    at_cut("older held");
    fixture.put(2, 0);
    at_cut("older applied");
    fixture.applied(4);
    fixture.flush();
    at_cut("flushed under the latch");
    assert_eq!(fixture.live(0), Some((3, 0)));
    drop(latch);
    fixture.flush();
    assert_eq!(fixture.live(0), Some((3, 0)), "after the release");
    let (after, _latch) = fixture.table.pin_checkpoint();
    assert_eq!(seen(&fixture.keys[0], fixture.get(0, after)), Some((3, 0)));
}

/// A flush that captured its cut before the older and newer writes arrived
/// completes over them: nothing that arrived is unmerged with what it wrote.
#[test]
fn writes_arriving_while_a_flush_runs_survive_it() {
    let mut fixture = Order::new(
        "hybrid-same-key-during-flush",
        Layout {
            keys: 4,
            mutexes: 1,
            value_cache: 0,
            reduced: false,
            unloaded_iterator: false,
            disable_unload: false,
        },
        small_config(),
    );
    fixture.durable(100);
    fixture.put(1, 0);
    // Version 2 is held; the flush below captures the cut 2.
    fixture.put(3, 0);
    fixture.applied(2);
    let (latch, release) = Latch::new();
    let arrivals = Arc::new(AtomicUsize::new(0));
    fixture
        .table
        .large_table()
        .fp
        .0
        .write()
        .fp_flush_before_completion = FailPoint::latch_counting(latch, Arc::clone(&arrivals));
    std::thread::scope(|scope| {
        // Owned here so a failed assertion releases the flush.
        let release = release;
        let flush = scope.spawn(|| fixture.flush());
        wait_for_arrivals(&arrivals, 1);
        fixture.put(2, 0);
        fixture.delete(4, 1);
        fixture.put(5, 2);
        drop(release);
        flush.join().expect("flush");
    });
    assert_eq!(fixture.live(0), Some((3, 0)));
    assert_eq!(fixture.live(1), None);
    assert_eq!(fixture.live(2), Some((5, 0)));
    // The late write is still the value between itself and the newer one.
    fixture.applied(3);
    let (cut, latch) = fixture.table.pin_checkpoint();
    assert_eq!(cut, version(3));
    assert_eq!(fixture.position(0, cut).batch(), version(2));
    drop(latch);
    fixture.applied(6);
    fixture.flush();
    for reopened in [false, true] {
        if reopened {
            fixture.reopen();
        }
        assert_eq!(fixture.live(0), Some((3, 0)), "reopened {reopened}");
        assert_eq!(fixture.live(1), None, "reopened {reopened}");
        assert_eq!(fixture.live(2), Some((5, 0)), "reopened {reopened}");
    }
}

/// Flat promotion compacts a snapshot outside the row lock. A late older write
/// that lands meanwhile makes it discard the result, so the write is not lost.
#[test]
fn a_flat_promotion_racing_a_late_write_keeps_it() {
    for older_is_delete in [false, true] {
        let case = format!("older is delete {older_is_delete}");
        let mut fixture = Order::new(
            "hybrid-same-key-flat-race",
            Layout {
                keys: 4,
                mutexes: 1,
                value_cache: 0,
                reduced: false,
                unloaded_iterator: false,
                disable_unload: false,
            },
            small_config(),
        );
        fixture.durable(100);
        fixture.put(1, 0);
        // Version 2 is held.
        fixture.put(3, 0);
        fixture.applied(2);
        let (latch, release) = Latch::new();
        let arrivals = Arc::new(AtomicUsize::new(0));
        fixture
            .table
            .large_table()
            .fp
            .0
            .write()
            .fp_promote_flat_before_write_back =
            FailPoint::latch_counting(latch, Arc::clone(&arrivals));
        std::thread::scope(|scope| {
            let release = release;
            let promote = scope.spawn(|| {
                fixture
                    .table
                    .large_table()
                    .promote_flat_job(&*fixture.table)
                    .expect("promotion job")
            });
            wait_for_arrivals(&arrivals, 1);
            fixture.publish(2, &[(0, older_is_delete)]);
            drop(release);
            promote.join().expect("promotion");
        });
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}");
        fixture.applied(3);
        let (cut, latch) = fixture.table.pin_checkpoint();
        assert_eq!(
            seen(&fixture.keys[0], fixture.get(0, cut)),
            (!older_is_delete).then_some((2, 0)),
            "{case}: between the two"
        );
        drop(latch);
        assert_eq!(
            fixture.table.metrics().promote_flat_arc_miss.get(),
            1,
            "{case}: the job did not race the write"
        );
        fixture.applied(4);
        fixture
            .table
            .large_table()
            .promote_flat_job(&*fixture.table)
            .expect("promotion job");
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}: promoted");
        fixture.flush();
        fixture.reopen();
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}: reopened");
    }
}

/// L0 promotes into L1, or into shards, around late writes: the older versions
/// sink first, the newer ones over them.
#[test]
fn level_promotion_keeps_the_newer_version_of_late_writes() {
    for shard_threshold in [None, Some(1600)] {
        let case = format!("shard threshold {shard_threshold:?}");
        let mut fixture = Order::new(
            "hybrid-same-key-levels",
            Layout {
                keys: 64,
                mutexes: 1,
                value_cache: 0,
                reduced: false,
                unloaded_iterator: false,
                disable_unload: false,
            },
            HybridIndexConfig {
                l0_max_entries: Some(8),
                index_auto_shard_threshold: shard_threshold,
                ..small_config()
            },
        );
        let baseline: Vec<_> = (0..64).map(|key| (key, false)).collect();
        fixture.publish(1, &baseline);
        fixture.applied(2);
        fixture.durable(2);
        fixture.flush();
        // Version 2 (the lower half) is held; version 4 (every second key)
        // applies first.
        let older: Vec<_> = (0..32).map(|key| (key, key % 4 == 0)).collect();
        let newer: Vec<_> = (0..64).step_by(2).map(|key| (key, key % 8 == 2)).collect();
        fixture.publish(4, &newer);
        fixture.flush();
        fixture.publish(2, &older);
        let expected = |key: usize| {
            if key.is_multiple_of(2) {
                (key % 8 != 2).then_some((4, key as u32 / 2))
            } else if key < 32 {
                Some((2, key as u32))
            } else {
                Some((1, key as u32))
            }
        };
        let check = |fixture: &Order, stage: &str| {
            for key in 0..64 {
                assert_eq!(
                    fixture.live(key),
                    expected(key),
                    "{case}, {stage}: key {key}"
                );
            }
        };
        check(&fixture, "applied late");
        fixture.applied(5);
        // The older versions go down first, the newer stay in memory.
        fixture.durable(3);
        fixture.flush();
        check(&fixture, "cut between");
        fixture.durable(100);
        fixture.flush();
        check(&fixture, "cut above");
        let levels = fixture.levels(0);
        if shard_threshold.is_some() {
            assert!(levels.is_sharded(), "{case}: {levels:?}");
        } else {
            assert!(levels.l1().is_some(), "{case}: {levels:?}");
        }
        fixture.reopen();
        check(&fixture, "reopened");
    }
}

/// An older batch that is committed but still in the pending table when a flush
/// captures its cut is applied before the cell is written, so it neither misses
/// the blob nor returns over a newer write afterwards.
#[test]
fn a_flush_applies_a_committed_older_batch_that_is_still_pending() {
    for first_cut in [3, 4] {
        let case = format!("first cut {first_cut}");
        let mut fixture = Order::new(
            "hybrid-same-key-pending-flush",
            Layout {
                keys: 4,
                mutexes: 1,
                value_cache: 0,
                reduced: false,
                unloaded_iterator: false,
                disable_unload: false,
            },
            small_config(),
        );
        let (latch, release) = Latch::new();
        fixture
            .table
            .large_table()
            .fp
            .0
            .write()
            .fp_promote_dirty_pending = FailPoint::latch(latch);
        fixture.durable(100);
        fixture.put(3, 0);
        // Two members, so staged in the pending table; the promotion thread is
        // parked before it can apply them.
        fixture.publish(2, &[(0, false), (1, false)]);
        let pending = fixture
            .table
            .metrics()
            .pending_table_len
            .with_label_values(&["root"])
            .get();
        assert_eq!(pending, 2, "{case}: the batch is not pending");
        fixture.applied(first_cut);
        fixture.flush();
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}");
        assert_eq!(fixture.live(1), Some((2, 1)), "{case}");
        fixture.applied(4);
        fixture.flush();
        fixture.reopen();
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}: reopened");
        assert_eq!(fixture.live(1), Some((2, 1)), "{case}: reopened");
        drop(release);
    }
}

/// Live and held-cut walks, over loaded and unloaded cells, never yield a late
/// older version over a newer one, nor a key the newer one deleted.
#[test]
fn iterators_never_yield_a_late_older_write_over_a_newer_one() {
    for unloaded_iterator in [false, true] {
        let case = format!("unloaded iterator {unloaded_iterator}");
        let fixture = Order::new(
            "hybrid-same-key-iterator",
            Layout {
                keys: 4,
                mutexes: 2,
                value_cache: 2,
                reduced: false,
                unloaded_iterator,
                disable_unload: false,
            },
            small_config(),
        );
        fixture.durable(100);
        fixture.publish(1, &[(0, false), (1, false), (2, false), (3, false)]);
        fixture.applied(2);
        fixture.flush();
        let walk = |entries: &[(usize, (u64, u32))]| -> BTreeMap<Vec<u8>, (u64, u32)> {
            entries
                .iter()
                .map(|&(key, version)| (fixture.reduced(key), version))
                .collect()
        };
        // Version 2 is held; version 3 overwrites key 0 and deletes key 1.
        fixture.publish(3, &[(0, false), (1, true)]);
        let (cut, latch) = fixture.table.pin_checkpoint();
        let at_cut = walk(&[(0, (1, 0)), (1, (1, 1)), (2, (1, 2)), (3, (1, 3))]);
        let held = walk(&[(0, (3, 0)), (2, (1, 2)), (3, (1, 3))]);
        assert_eq!(fixture.scan(None), held, "{case}: held");
        assert_eq!(fixture.scan(Some(cut)), at_cut, "{case}: held, at cut");
        fixture.publish(2, &[(0, false), (1, false), (2, true)]);
        let late = walk(&[(0, (3, 0)), (3, (1, 3))]);
        assert_eq!(fixture.scan(None), late, "{case}: applied late");
        assert_eq!(fixture.scan(Some(cut)), at_cut, "{case}: late, at cut");
        fixture.applied(4);
        fixture.flush();
        assert_eq!(fixture.scan(None), late, "{case}: flushed under the latch");
        assert_eq!(fixture.scan(Some(cut)), at_cut, "{case}: flushed, at cut");
        drop(latch);
        fixture.flush();
        assert_eq!(fixture.scan(None), late, "{case}: flushed");
    }
}

/// Without unloading, a flush keeps the cell loaded and strips the tombstones
/// from memory once every entry is below its cut, and never before: the cut is
/// at most the applied prefix, so while an older put is held the newer delete is
/// above it and stays.
#[test]
fn a_cell_kept_loaded_keeps_a_newer_delete_until_the_older_put_arrived() {
    for l0_max_entries in [None, Some(0)] {
        for on_disk_before in [false, true] {
            let case = format!("l0 max {l0_max_entries:?}, on disk {on_disk_before}");
            let mut fixture = Order::new(
                "hybrid-same-key-loaded",
                Layout {
                    keys: 4,
                    mutexes: 1,
                    value_cache: 0,
                    reduced: false,
                    unloaded_iterator: false,
                    disable_unload: true,
                },
                HybridIndexConfig {
                    l0_max_entries,
                    ..small_config()
                },
            );
            fixture.durable(100);
            if on_disk_before {
                fixture.publish(1, &[(1, false), (0, false)]);
            } else {
                fixture.put(1, 1);
            }
            fixture.applied(2);
            fixture.flush();
            // A walk loads the cell before the writes.
            fixture.scan(None);
            // Version 2 is held; version 4 deletes the key.
            fixture.delete(4, 0);
            for flush in 0..2 {
                fixture.flush();
                let state = fixture.state(0);
                assert!(state.contains("Loaded"), "{case}: {state}");
                assert_eq!(fixture.live(0), None, "{case}: flush {flush}");
            }
            fixture.put(2, 0);
            assert_eq!(fixture.live(0), None, "{case}: the older put applied late");
            assert!(
                !fixture.scan(None).contains_key(&fixture.reduced(0)),
                "{case}: the walk revived the key"
            );
            fixture.applied(5);
            fixture.flush();
            assert_eq!(fixture.live(0), None, "{case}: cleaned");
            fixture.flush();
            assert_eq!(fixture.live(0), None, "{case}: flushed again");
            assert_eq!(fixture.live(1), Some((1, 0)), "{case}");
            fixture.reopen();
            assert_eq!(fixture.live(0), None, "{case}: reopened");
        }
    }
}

/// A flush parks before its completion, flat promotion moves what it is writing
/// out of the overlay, and then the late older write lands: the completion
/// removes only what it wrote, from both halves.
#[test]
fn a_late_write_survives_a_flush_completion_over_a_promoted_overlay() {
    for older_is_delete in [false, true] {
        let case = format!("older is delete {older_is_delete}");
        let mut fixture = Order::new(
            "hybrid-same-key-flush-promote",
            Layout {
                keys: 4,
                mutexes: 1,
                value_cache: 0,
                reduced: false,
                unloaded_iterator: false,
                disable_unload: false,
            },
            small_config(),
        );
        fixture.durable(100);
        fixture.publish(1, &[(0, false), (1, false)]);
        // Version 2 is held; the flush below captures the cut 2.
        fixture.put(3, 0);
        fixture.applied(2);
        let (latch, release) = Latch::new();
        let arrivals = Arc::new(AtomicUsize::new(0));
        fixture
            .table
            .large_table()
            .fp
            .0
            .write()
            .fp_flush_before_completion = FailPoint::latch_counting(latch, Arc::clone(&arrivals));
        std::thread::scope(|scope| {
            // Owned here so a failed assertion releases the flush.
            let release = release;
            let flush = scope.spawn(|| fixture.flush());
            wait_for_arrivals(&arrivals, 1);
            fixture
                .table
                .large_table()
                .promote_flat_job(&*fixture.table)
                .expect("promotion job");
            fixture.publish(2, &[(0, older_is_delete), (1, older_is_delete)]);
            drop(release);
            flush.join().expect("flush");
        });
        let unmerged = fixture
            .table
            .metrics()
            .flush_update
            .with_label_values(&["unmerge"])
            .get();
        let older = (!older_is_delete).then_some((2, 1));
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}");
        assert_eq!(fixture.live(1), older, "{case}");
        assert_eq!(
            unmerged, 1,
            "{case}: the flush did not complete over a change"
        );
        fixture.applied(3);
        let (cut, latch) = fixture.table.pin_checkpoint();
        assert_eq!(
            seen(&fixture.keys[0], fixture.get(0, cut)),
            (!older_is_delete).then_some((2, 0)),
            "{case}: between the two"
        );
        drop(latch);
        fixture.applied(4);
        fixture.flush();
        fixture.reopen();
        assert_eq!(fixture.live(0), Some((3, 0)), "{case}: reopened");
        assert_eq!(fixture.live(1), older, "{case}: reopened");
    }
}

/// Two full keys with one reduction are one index key: their writes share one
/// version order, and a resident value always carries the key that wrote it.
#[test]
fn full_keys_sharing_a_reduction_share_one_version_order() {
    for newer_key in [0, 1] {
        for newer_is_delete in [false, true] {
            let case = format!("newer key {newer_key}, delete {newer_is_delete}");
            let older_key = 1 - newer_key;
            let mut fixture = Order::new(
                "hybrid-same-key-reduction",
                Layout {
                    keys: 4,
                    mutexes: 1,
                    value_cache: 1,
                    reduced: true,
                    unloaded_iterator: false,
                    disable_unload: false,
                },
                small_config(),
            );
            // Key 1 becomes a second full key of key 0's reduction.
            let mut twin = fixture.keys[0].clone();
            twin[4] = 0xBB;
            fixture.keys[1] = twin;
            assert_eq!(fixture.reduced(0), fixture.reduced(1), "{case}");
            fixture.durable(100);
            fixture.applied(2);
            // Version 2 (older key) is held; version 3 writes the newer key.
            fixture.publish(3, &[(newer_key, newer_is_delete)]);
            fixture.publish(2, &[(older_key, false)]);
            let check = |fixture: &Order, stage: &str| {
                for asked in [0, 1] {
                    match fixture.get(asked, fixture.table.live_cut()) {
                        None => assert!(newer_is_delete, "{case}, {stage}: lost"),
                        Some(ResolvedValue::Position(found)) => {
                            assert!(!newer_is_delete, "{case}, {stage}: revived");
                            assert_eq!(found.batch(), version(3), "{case}, {stage}");
                        }
                        Some(ResolvedValue::Resident { full_key, value }) => {
                            assert!(!newer_is_delete, "{case}, {stage}: revived");
                            assert_eq!(
                                full_key.as_ref(),
                                fixture.keys[newer_key].as_slice(),
                                "{case}, {stage}: the older key's value is resident"
                            );
                            assert_eq!(parse_value(&value), (3, 0), "{case}, {stage}");
                        }
                    }
                }
            };
            check(&fixture, "applied late");
            fixture.applied(4);
            fixture.flush();
            check(&fixture, "flushed");
            // Evict, then read from the blob.
            fixture.put(4, 2);
            check(&fixture, "evicted");
            fixture.applied(5);
            fixture.flush();
            fixture.reopen();
            check(&fixture, "reopened");
        }
    }
}

/// Relocation reads and re-points only below a scan cut that is `<=` the applied
/// prefix, so a held write is above every entry it moves or drops.
struct Relocated {
    fixture: Order,
    /// Position of version 1, which relocation copies or drops.
    original: VersionPosition,
}

/// Byte end of the relocation target span: above version 1, below versions 2 and 3.
const TARGETS: [(u32, u64, u64); 1] = [(0, 1, 20_000)];

impl Relocated {
    fn new(flushed: bool) -> Self {
        let fixture = Order::new(
            "hybrid-same-key-relocation",
            Layout {
                keys: 4,
                mutexes: 1,
                value_cache: 0,
                reduced: false,
                unloaded_iterator: false,
                disable_unload: false,
            },
            small_config(),
        );
        fixture.durable(100);
        fixture.put(1, 0);
        fixture.applied(2);
        if flushed {
            fixture.flush();
        }
        let original = fixture.position(0, version(2));
        Self { fixture, original }
    }

    fn moved(&self) -> VersionPosition {
        self.original
            .moved_to(0, 15_000, self.original.len())
            .expect("valid moved position")
    }

    fn apply(&self, drop_entries: bool) {
        self.apply_after(drop_entries, |_| {});
    }

    /// [`Self::apply`] with `between` run after the relocation read the cell and
    /// before it re-points or drops.
    fn apply_after(&self, drop_entries: bool, between: impl FnOnce(&Order)) {
        let fixture = &self.fixture;
        let cell = fixture.cell(0);
        let scan_cut = fixture.table.last_processed();
        assert_eq!(scan_cut, version(2), "the held write bounds the scan cut");
        fixture
            .table
            .relocation_view(fixture.ks, &cell, scan_cut)
            .expect("relocation view");
        between(fixture);
        let updates = [(Bytes::from(fixture.reduced(0)), self.original, self.moved())];
        let mode = if drop_entries {
            RelocationApply::Drop
        } else {
            RelocationApply::Repoint(&updates)
        };
        fixture
            .table
            .relocation_apply(fixture.ks, &cell, mode, &TARGETS)
            .expect("relocation apply");
    }

    fn live_address(&self) -> u64 {
        self.fixture
            .position(0, self.fixture.table.live_cut())
            .offset()
    }
}

#[test]
fn a_relocation_move_never_replaces_a_held_or_newer_write() {
    for flushed in [false, true] {
        // A newer write applied before the move: the compare-and-set misses.
        let case = Relocated::new(flushed);
        case.fixture.put(3, 0);
        case.apply(false);
        assert_eq!(case.live_address(), member_address(batch_offset(3, 0)));
        case.fixture.put(2, 0);
        assert_eq!(case.live_address(), member_address(batch_offset(3, 0)));

        // A newer write applied after the move appends above the copy.
        let case = Relocated::new(flushed);
        case.apply(false);
        assert_eq!(case.live_address(), case.moved().offset());
        case.fixture.put(3, 0);
        case.fixture.put(2, 0);
        assert_eq!(case.live_address(), member_address(batch_offset(3, 0)));
        case.fixture.applied(4);
        case.fixture.flush();
        assert_eq!(case.live_address(), member_address(batch_offset(3, 0)));

        // Only the held write follows the move: it wins over the copy.
        let case = Relocated::new(flushed);
        case.apply(false);
        case.fixture.put(2, 0);
        assert_eq!(case.live_address(), member_address(batch_offset(2, 0)));
        case.fixture.applied(3);
        case.fixture.flush();
        assert_eq!(case.live_address(), member_address(batch_offset(2, 0)));
    }
}

#[test]
fn writes_between_the_relocation_read_and_the_re_point_are_not_replaced() {
    for flushed in [false, true] {
        for drop_entries in [false, true] {
            for newer_too in [false, true] {
                let case = format!("flushed {flushed}, drop {drop_entries}, newer too {newer_too}");
                let mut relocated = Relocated::new(flushed);
                relocated.apply_after(drop_entries, |fixture| {
                    if newer_too {
                        fixture.put(3, 0);
                    }
                    fixture.put(2, 0);
                });
                let latest = if newer_too { 3 } else { 2 };
                assert_eq!(relocated.fixture.live(0), Some((latest, 0)), "{case}");
                relocated.fixture.applied(latest + 1);
                relocated.fixture.flush();
                relocated.fixture.reopen();
                assert_eq!(
                    relocated.fixture.live(0),
                    Some((latest, 0)),
                    "{case}: reopened"
                );
            }
        }
    }
}

/// What runs between the relocation's read of a cell and its re-point.
#[derive(Clone, Copy, Debug)]
enum Between {
    Flush,
    Overwrite,
    CheckpointThenOverwrite,
}

/// Relocation holds no latch between its view and its re-point, so flushes run
/// there and move the entries into L0, L1 or shards. The re-point still finds
/// the copied entry, and replaces neither a newer write nor what a checkpoint
/// reads.
#[test]
fn flushes_between_the_relocation_view_and_the_re_point_keep_it_exact() {
    for (l0_max_entries, shard_threshold) in [(None, None), (Some(8), None), (Some(8), Some(1600))]
    {
        for between in [
            Between::Flush,
            Between::Overwrite,
            Between::CheckpointThenOverwrite,
        ] {
            let case =
                format!("l0 max {l0_max_entries:?}, shards {shard_threshold:?}, {between:?}");
            let mut fixture = Order::new(
                "hybrid-same-key-unlatched-relocation",
                Layout {
                    keys: 64,
                    mutexes: 1,
                    value_cache: 0,
                    reduced: false,
                    unloaded_iterator: false,
                    disable_unload: false,
                },
                HybridIndexConfig {
                    l0_max_entries,
                    index_auto_shard_threshold: shard_threshold,
                    ..small_config()
                },
            );
            let baseline: Vec<_> = (0..64).map(|key| (key, false)).collect();
            fixture.publish(1, &baseline);
            fixture.applied(2);
            fixture.durable(100);
            let cell = fixture.cell(0);
            fixture
                .table
                .relocation_view(fixture.ks, &cell, version(2))
                .expect("relocation view");
            let original = fixture.position(0, version(2));
            let moved = original
                .moved_to(0, 15_000, original.len())
                .expect("valid moved position");

            let checkpoint = matches!(between, Between::CheckpointThenOverwrite)
                .then(|| fixture.table.pin_checkpoint());
            if !matches!(between, Between::Flush) {
                fixture.put(3, 0);
                fixture.applied(4);
            }
            fixture.flush();
            let levels = fixture.levels(0);
            match (l0_max_entries, shard_threshold) {
                (_, Some(_)) => assert!(levels.is_sharded(), "{case}: {levels:?}"),
                (Some(_), None) => assert!(levels.l1().is_some(), "{case}: {levels:?}"),
                (None, None) => assert!(levels.l0().is_some(), "{case}: {levels:?}"),
            }

            let updates = [(Bytes::from(fixture.reduced(0)), original, moved)];
            fixture
                .table
                .relocation_apply(
                    fixture.ks,
                    &cell,
                    RelocationApply::Repoint(&updates),
                    &TARGETS,
                )
                .expect("relocation apply");

            let check = |fixture: &Order, stage: &str| match between {
                Between::Flush => assert_eq!(
                    fixture.position(0, fixture.table.live_cut()).offset(),
                    moved.offset(),
                    "{case}, {stage}: the copy is indexed"
                ),
                Between::Overwrite | Between::CheckpointThenOverwrite => assert_eq!(
                    fixture.live(0),
                    Some((3, 0)),
                    "{case}, {stage}: the newer write stays"
                ),
            };
            check(&fixture, "re-pointed");
            if let Some((cut, latch)) = checkpoint {
                assert_eq!(
                    fixture.position(0, cut).offset(),
                    original.offset(),
                    "{case}: the checkpoint reads what it read before"
                );
                drop(latch);
            }
            fixture.flush();
            fixture.reopen();
            check(&fixture, "reopened");
        }
    }
}

#[test]
fn a_relocation_filter_drop_never_removes_a_held_or_newer_write() {
    for flushed in [false, true] {
        // The newer write is the latest, above the span: the key stays.
        let case = Relocated::new(flushed);
        case.fixture.put(3, 0);
        case.apply(true);
        assert_eq!(case.fixture.live(0), Some((3, 0)), "flushed {flushed}");
        case.fixture.put(2, 0);
        assert_eq!(case.fixture.live(0), Some((3, 0)), "flushed {flushed}");

        // Only the held write follows the drop: it was not dropped with v1.
        for flush_tombstone in [false, true] {
            let case = Relocated::new(flushed);
            case.apply(true);
            assert_eq!(case.fixture.live(0), None, "flushed {flushed}");
            if flush_tombstone {
                case.fixture.flush();
            }
            case.fixture.put(2, 0);
            assert_eq!(
                case.fixture.live(0),
                Some((2, 0)),
                "flushed {flushed}, tombstone flushed {flush_tombstone}"
            );
        }

        // A newer write and then the held one after the drop.
        let case = Relocated::new(flushed);
        case.apply(true);
        case.fixture.put(3, 0);
        case.fixture.put(2, 0);
        assert_eq!(case.fixture.live(0), Some((3, 0)), "flushed {flushed}");
    }
}
