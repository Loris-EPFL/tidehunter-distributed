//! The coordinator's native per-cell value cache (`value_cache_size`).
//!
//! Sui sets a value cache on its hot keyspaces, so the hybrid runs the native
//! `LargeTable` LRU unchanged: publication fills it with the value the batch
//! wrote, a live read refills it, and the native invalidation paths must never
//! leave a stale value servable. These tests pin the index half of that contract
//! with no owner and no value reader: what [`HybridTable::get_value`] answers,
//! what the position-only [`HybridTable::get`] refuses, and what survives a
//! remove, a dropped cell and a relocation-filter drop.
//!
//! The owner-read count, the refill after an owner fetch and the rule that a
//! checkpoint read never refills belong to the remote-database suite, where a
//! real value path and a checkpoint exist.

use super::{position, version};
use crate::distributed::codec::{Mutation, RecordKind};
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::snapshot::rebuild_control_region;
use crate::distributed::hybrid::table::{
    HybridTable, PublishedMutation, RelocationApply, ResolvedValue,
};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::distributed::types::BatchVersion;
use crate::key_shape::{KeyShape, KeySpace, KeySpaceConfig, KeyType};
use crate::large_table::LevelStamp;
use crate::metrics::Metrics;
use crate::relocation::Decision;
use minibytes::{Bytes, BytesOwner};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// One keyspace `root` of 4-byte keys over `cells` uniform cells, with a native
/// per-cell value cache of `cache` entries (`0` is native's "no cache").
fn cached_shape(cache: usize, cells: usize) -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single_config(
        4,
        cells,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_value_cache_size(cache),
    ))
}

/// The same shape, but filtered so relocation may drop index rows. A filter
/// drop invalidates the dropped keys' resident values too.
fn filtered_shape(cache: usize, cells: usize) -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single_config(
        4,
        cells,
        KeyType::uniform(1),
        KeySpaceConfig::new()
            .with_value_cache_size(cache)
            .with_relocation_filter(|_, _| Decision::Keep),
    ))
}

struct Cached {
    _dir: tempdir::TempDir,
    table: HybridTable,
    metrics: Arc<Metrics>,
}

impl Cached {
    fn new(name: &str, cache: usize, cells: usize) -> Self {
        Self::with_shape(name, cached_shape(cache, cells))
    }

    fn filtered(name: &str, cache: usize, cells: usize) -> Self {
        Self::with_shape(name, filtered_shape(cache, cells))
    }

    fn with_shape(name: &str, shape: Arc<KeyShape>) -> Self {
        let dir = tempdir::TempDir::new(name).expect("scratch directory");
        let metrics = Metrics::new();
        let cuts = CutSources::new(1);
        let table = HybridTable::open(
            dir.path(),
            shape,
            &HybridIndexConfig::default(),
            cuts,
            metrics.clone(),
            &[0],
        )
        .expect("a keyspace with a value cache opens");
        Self {
            _dir: dir,
            table,
            metrics,
        }
    }

    fn ks(&self) -> KeySpace {
        self.table
            .shape()
            .iter_ks()
            .next()
            .expect("one keyspace")
            .id()
    }

    fn publish(&self, kind: RecordKind, key: u8, sequence: u64, value: &[u8]) {
        let value = Bytes::copy_from_slice(value);
        self.table
            .insert_published(
                &[PublishedMutation {
                    keyspace: self.ks(),
                    key: &[key; 4],
                    kind,
                    position: position(sequence, u64::from(key) * 1_000),
                    value: Some(&value),
                }],
                64,
            )
            .expect("publish");
    }

    fn lookup(&self, key: u8, cut: BatchVersion) -> Option<ResolvedValue> {
        self.table
            .get_value(self.ks(), &[key; 4], cut)
            .expect("lookup")
    }

    /// The lookup at the table's current cut.
    fn lookup_now(&self, key: u8) -> Option<ResolvedValue> {
        self.lookup(key, self.table.current())
    }

    /// The cell `key` routes to.
    fn cell(&self, key: u8) -> crate::cell::CellId {
        self.table.shape().ks(self.ks()).cell_id(&[key; 4])
    }

    /// The cell's native entry state, as the state enum's `Debug` name.
    fn state(&self, key: u8) -> String {
        self.table
            .large_table()
            .entry_state_for_test(self.table.contexts().ks_context(self.ks()), &self.cell(key))
    }

    /// Forces one snapshot pass that flushes every dirty cell and unloads it,
    /// leaving the published value only in the native per-cell LRU.
    fn flush_to_unloaded(&self, cut: BatchVersion) {
        rebuild_control_region(&self.table, true, Some(cut), &[], &[], |_| Ok(true))
            .expect("forced flush");
    }

    /// The value the LRU holds for `key`, failing the test when the index names
    /// a member position instead: a caller that expects a resident value must not
    /// silently accept a position.
    fn resident_value(&self, key: u8, cut: BatchVersion) -> Option<Bytes> {
        match self.lookup(key, cut) {
            Some(ResolvedValue::Resident { value, .. }) => Some(value),
            Some(ResolvedValue::Position(found)) => {
                panic!(
                    "key {key} at {cut:?} was not resident; the index named {}:{} member {}",
                    found.batch().epoch,
                    found.batch().sequence,
                    found.operation_index(),
                )
            }
            None => None,
        }
    }

    fn lru_hits(&self) -> u64 {
        let name = self.table.ks_desc(self.ks()).name();
        self.metrics
            .lookup_result
            .with_label_values(&[name, "found", "lru"])
            .get()
    }

    /// The value a lookup at the table's current cut answers, failing the test
    /// when it names a member position: a key its cell still holds resident must
    /// be served without the owner.
    fn value_now(&self, key: u8) -> Option<Bytes> {
        match self.lookup_now(key) {
            Some(ResolvedValue::Resident { value, .. }) => Some(value),
            Some(ResolvedValue::Position(found)) => panic!(
                "key {key} was not resident; the index named {}:{} member {}",
                found.batch().epoch,
                found.batch().sequence,
                found.operation_index(),
            ),
            None => None,
        }
    }
}

#[test]
fn a_value_cache_opens_and_a_published_put_is_resident() {
    let fixture = Cached::new("hybrid-cache-open", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.table.advance_applied(version(3));
    assert_eq!(
        fixture.resident_value(1, version(3)).as_deref(),
        Some(&b"one"[..]),
        "the value the batch wrote is resident after publication",
    );
    assert!(
        fixture.resident_value(2, version(3)).is_none(),
        "a key the batch did not write is absent",
    );
    // The position-only lookup refuses a resident answer instead of inventing a
    // position; only the value path can serve the LRU.
    let error = fixture
        .table
        .get(fixture.ks(), &[1; 4], version(3))
        .expect_err("a resident answer is not a position");
    assert!(
        error.to_string().contains("value cache"),
        "the refusal names the value cache: {error}",
    );
}

#[test]
fn an_overwrite_replaces_the_resident_value() {
    let fixture = Cached::new("hybrid-cache-overwrite", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.publish(RecordKind::Put, 1, 4, b"two");
    fixture.table.advance_applied(version(5));
    assert_eq!(
        fixture.resident_value(1, version(5)).as_deref(),
        Some(&b"two"[..]),
        "the later put is the resident value",
    );
}

/// Native's as-of guard: the LRU holds the latest value, so a cut below an
/// overwrite must not be answered from it. The index names the older member and
/// the value path fetches that, exactly as native `LargeTable::get_checkpoint`.
#[test]
fn a_cut_below_an_overwrite_never_serves_the_newer_resident_value() {
    let fixture = Cached::new("hybrid-cache-as-of", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.publish(RecordKind::Put, 1, 4, b"two");
    fixture.table.advance_applied(version(5));
    assert_eq!(
        fixture.lookup(1, version(3)).map(|found| match found {
            ResolvedValue::Position(position) => position.batch(),
            ResolvedValue::Resident { .. } => panic!("a cut below the overwrite is not resident"),
        }),
        Some(version(2)),
        "the cut resolves the member the older put wrote",
    );
}

/// A refill must not install a value whose position a newer publication has
/// already superseded. A remote fetch resolves a position at a cut, reads the
/// member over the network and only then fills, so a publish can land in
/// between; installing the older value would leave the LRU serving it to every
/// read whose cut covers the newer write (the cut check serves a resident entry
/// on the premise that it is the key's latest value).
#[test]
fn a_refill_of_a_superseded_position_keeps_the_latest_value() {
    let fixture = Cached::new("hybrid-cache-refill-guard", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.publish(RecordKind::Put, 1, 4, b"two");
    fixture.table.advance_applied(version(5));
    // A cut below the overwrite names the superseded member: that is the
    // position a fetch racing the overwrite resolved.
    let superseded = match fixture.lookup(1, version(3)) {
        Some(ResolvedValue::Position(position)) => position,
        other => panic!("the cut below the overwrite names its member, got {other:?}"),
    };
    let key = Bytes::copy_from_slice(&[1; 4]);
    fixture.table.refill_value(
        fixture.ks(),
        key.clone(),
        superseded,
        key,
        Bytes::from_static(b"one"),
    );
    assert_eq!(
        fixture.resident_value(1, version(5)).as_deref(),
        Some(&b"two"[..]),
        "a superseded refill does not replace the key's latest value",
    );
}

#[test]
fn a_delete_leaves_no_resident_value() {
    let fixture = Cached::new("hybrid-cache-delete", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.publish(RecordKind::Delete, 1, 4, b"");
    fixture.table.advance_applied(version(5));
    assert!(
        fixture.lookup(1, version(5)).is_none(),
        "the native remove pops the resident value and the tombstone hides the put",
    );
}

#[test]
fn dropping_a_cell_clears_its_resident_values() {
    let fixture = Cached::new("hybrid-cache-drop-cells", 16, 2);
    let key_of = |key: u8| [key; 4];
    let cell_of =
        |fixture: &Cached, key: u8| fixture.table.shape().ks(fixture.ks()).cell_id(&key_of(key));
    assert_ne!(
        cell_of(&fixture, 0),
        cell_of(&fixture, 255),
        "the fixture keys land in different cells",
    );
    fixture.publish(RecordKind::Put, 0, 2, b"left");
    fixture.publish(RecordKind::Put, 255, 2, b"right");
    fixture.table.advance_applied(version(3));
    assert_eq!(
        fixture.resident_value(0, version(3)).as_deref(),
        Some(&b"left"[..]),
    );
    assert_eq!(
        fixture.resident_value(255, version(3)).as_deref(),
        Some(&b"right"[..]),
    );

    let ks = fixture.ks();
    let dropped = cell_of(&fixture, 0);
    fixture
        .table
        .drop_cells(ks, dropped.clone(), dropped, version(3))
        .expect("drop one cell");

    assert!(
        fixture.lookup(0, version(3)).is_none(),
        "a dropped cell never serves its cached value",
    );
    assert!(
        fixture.lookup(0, fixture.table.live_cut()).is_none(),
        "a live read of a dropped cell reads the value cache first and finds nothing",
    );
    assert_eq!(
        fixture.resident_value(255, version(3)).as_deref(),
        Some(&b"right"[..]),
        "the untouched cell keeps its resident value",
    );
}

#[test]
fn a_relocation_filter_drop_leaves_no_stale_resident_value() {
    let fixture = Cached::new("hybrid-cache-relocation-drop", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.table.advance_applied(version(3));
    assert_eq!(
        fixture.resident_value(1, version(3)).as_deref(),
        Some(&b"one"[..]),
    );

    let ks = fixture.ks();
    let key = [1; 4];
    let cell = fixture.table.shape().ks(ks).cell_id(&key);
    // The member is below the target span (partition 0, generation 1), so the
    // filter drops the key: every version of it leaves the index and one
    // `Removed` tombstone at the dropped live position takes its place, and the
    // resident value must never be served for it again.
    fixture
        .table
        .relocation_apply(ks, &cell, RelocationApply::Drop, &[(0u32, 1u64, u64::MAX)])
        .expect("filter drop");
    assert!(
        fixture.lookup(1, version(3)).is_none(),
        "a filtered key is not-found before the LRU is consulted",
    );
    assert!(
        fixture.lookup(1, fixture.table.live_cut()).is_none(),
        "the filter drop evicted the key a live read would answer from",
    );
}

#[test]
fn a_publish_without_a_resident_value_inserts_nothing() {
    let fixture = Cached::new("hybrid-cache-no-value", 16, 1);
    let ks = fixture.ks();
    let one = Bytes::from_static(b"one");
    let error = fixture
        .table
        .insert_published(
            &[
                PublishedMutation {
                    keyspace: ks,
                    key: &[1; 4],
                    kind: RecordKind::Put,
                    position: position(2, 1_000),
                    value: Some(&one),
                },
                // The second member is a construction bug: a put with no value.
                PublishedMutation {
                    keyspace: ks,
                    key: &[2; 4],
                    kind: RecordKind::Put,
                    position: position(2, 2_000),
                    value: None,
                },
            ],
            128,
        )
        .expect_err("a put must carry the value it wrote");
    assert!(
        error.to_string().contains("no resident value"),
        "the refusal names the missing value: {error}",
    );
    assert!(
        fixture.lookup(1, version(3)).is_none(),
        "the valid member before the bad one was not inserted either",
    );
    assert!(
        fixture.lookup(2, version(3)).is_none(),
        "a refused publish inserted nothing",
    );
}

/// A batch buffer whose `Arc` tells whether any slice still holds it.
struct BatchBuffer {
    bytes: Vec<u8>,
    _held: Arc<()>,
}

impl AsRef<[u8]> for BatchBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl BytesOwner for BatchBuffer {}

/// Values of a published batch are slices of its encoded buffer. The LRU keeps
/// its own copy of each, so one small cached member does not keep the rest of
/// the batch resident, and the charged bytes are the retained ones.
#[test]
fn a_cached_member_does_not_keep_its_batch_buffer() {
    let fixture = Cached::new("hybrid-cache-retention", 16, 1);
    let ks = fixture.ks();
    let held = Arc::new(());
    let buffer = Bytes::from_owner(BatchBuffer {
        bytes: vec![7; 64 * 1024],
        _held: held.clone(),
    });
    let small = buffer.slice(..3);
    let large = buffer.slice(3..);
    let member = |key: &'static [u8], offset: u64| PublishedMutation {
        keyspace: ks,
        key,
        kind: RecordKind::Put,
        position: position(2, offset),
        value: None,
    };
    fixture
        .table
        .insert_published(
            &[
                PublishedMutation {
                    value: Some(&small),
                    ..member(&[1; 4], 1_000)
                },
                PublishedMutation {
                    value: Some(&large),
                    ..member(&[2; 4], 2_000)
                },
            ],
            64,
        )
        .expect("publish");
    fixture.table.advance_applied(version(3));
    // The lookup promotes the pending batch; the delete evicts the large member.
    assert_eq!(fixture.value_now(1).as_deref(), Some(&[7u8; 3][..]));
    fixture.publish(RecordKind::Delete, 2, 4, b"");
    fixture.table.advance_applied(version(5));
    drop((small, large, buffer));
    assert_eq!(Arc::strong_count(&held), 1, "the batch buffer is freed");
    assert_eq!(fixture.value_now(1).as_deref(), Some(&[7u8; 3][..]));
    let name = fixture.table.ks_desc(ks).name();
    assert_eq!(
        fixture
            .metrics
            .value_cache_size
            .with_label_values(&[name])
            .get(),
        4 + 4 + 3,
        "the cache charges the key, the full key and the value it holds",
    );

    // A single-member batch inserts without a pending entry.
    let held = Arc::new(());
    let buffer = Bytes::from_owner(BatchBuffer {
        bytes: vec![9; 64 * 1024],
        _held: held.clone(),
    });
    let value = buffer.slice(..3);
    fixture
        .table
        .insert_published(
            &[PublishedMutation {
                keyspace: ks,
                key: &[3; 4],
                kind: RecordKind::Put,
                position: position(6, 3_000),
                value: Some(&value),
            }],
            64,
        )
        .expect("publish");
    fixture.table.advance_applied(version(7));
    drop((value, buffer));
    assert_eq!(Arc::strong_count(&held), 1, "the batch buffer is freed");
    assert_eq!(fixture.value_now(3).as_deref(), Some(&[9u8; 3][..]));
}

/// Nor does the writer's own mutation: a key or value sliced from a large
/// caller buffer is copied.
#[test]
fn a_cached_member_does_not_keep_its_caller_buffer() {
    let fixture = Cached::new("hybrid-cache-caller-retention", 16, 1);
    let ks = fixture.ks();
    // A batch of one inserts without a pending entry.
    for (sequence, keys) in [(2u64, &[1u8][..]), (3, &[2, 3])] {
        let held = Arc::new(());
        let mut bytes = vec![0; 64 * 1024];
        for (slot, key) in keys.iter().enumerate() {
            bytes[slot * 4..][..4].fill(*key);
        }
        let buffer = Bytes::from_owner(BatchBuffer {
            bytes,
            _held: held.clone(),
        });
        let source: Vec<Mutation> = (0..keys.len())
            .map(|slot| Mutation::Put {
                keyspace: ks,
                key: buffer.slice(slot * 4..slot * 4 + 4),
                value: buffer.slice(16..19),
            })
            .collect();
        let encoded_keys: Vec<[u8; 4]> = keys.iter().map(|key| [*key; 4]).collect();
        let encoded_value = Bytes::from_static(&[0; 3]);
        let members: Vec<PublishedMutation<'_>> = encoded_keys
            .iter()
            .map(|key| PublishedMutation {
                keyspace: ks,
                key,
                kind: RecordKind::Put,
                position: position(sequence, u64::from(key[0]) * 1_000),
                value: Some(&encoded_value),
            })
            .collect();
        fixture
            .table
            .insert_published_from(&members, &source, 64)
            .expect("publish");
        fixture.table.advance_applied(version(sequence + 1));
        drop((source, buffer));
        assert_eq!(
            Arc::strong_count(&held),
            1,
            "the caller buffer of {} members is freed",
            keys.len()
        );
        for key in keys {
            assert_eq!(fixture.value_now(*key).as_deref(), Some(&[0u8; 3][..]));
        }
    }
}

/// A live hit answers from the value cache without reading the index; a cut
/// read resolves the index. The index entry is removed while the cached value
/// stays, a state no write path leaves, so the two answers show which one read
/// the index.
#[test]
fn a_live_hit_answers_from_the_value_cache_without_reading_the_index() {
    let fixture = Cached::new("hybrid-cache-live-order", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.table.advance_applied(version(3));
    let ks = fixture.ks();
    fixture
        .table
        .large_table()
        .update_cell_index(
            fixture.table.contexts().ks_context(ks),
            &fixture.cell(1),
            fixture.table.loader(),
            |index, _| {
                *index = Default::default();
                Ok(((), true))
            },
        )
        .expect("clear the cell index");
    match fixture.lookup(1, fixture.table.live_cut()) {
        Some(ResolvedValue::Resident { value, .. }) => assert_eq!(value.as_ref(), b"one"),
        other => panic!("a live hit reads only the value cache, got {other:?}"),
    }
    assert!(
        fixture.lookup(1, version(3)).is_none(),
        "a cut read resolves the index, which no longer names the key",
    );
}

/// Publishes key 1 and then key 2, which evicts key 1 from the one-entry
/// cache, and flushes both out of memory; then resolves key 1 from disk, as a
/// live read does.
fn resolved_from_disk(fixture: &Cached) -> (VersionPosition, LevelStamp) {
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.publish(RecordKind::Put, 2, 3, b"two");
    fixture.table.advance_applied(version(4));
    fixture.flush_to_unloaded(version(4));
    let mut stamp = LevelStamp::new();
    let resolved = fixture
        .table
        .resolve_value_stamped(
            fixture.ks(),
            &[1; 4],
            fixture.table.live_cut(),
            Some(&mut stamp),
        )
        .expect("resolve");
    let Some(ResolvedValue::Position(position)) = resolved else {
        panic!("key 1 is only on disk, got {resolved:?}");
    };
    assert!(!stamp.is_empty(), "the walk took a stamp");
    (position, stamp)
}

fn refill_one(fixture: &Cached, position: VersionPosition, stamp: &LevelStamp) {
    let key = Bytes::from_static(&[1; 4]);
    fixture.table.refill_resolved(
        fixture.ks(),
        key.clone(),
        position,
        stamp,
        key,
        Bytes::from_static(b"one"),
    );
}

/// As native's read, a refill also caches the value of a key that only the
/// on-disk index holds.
#[test]
fn a_refill_of_a_disk_only_key_fills_the_cache() {
    let fixture = Cached::new("hybrid-cache-refill-disk", 1, 1);
    let (position, stamp) = resolved_from_disk(&fixture);
    refill_one(&fixture, position, &stamp);
    assert_eq!(fixture.value_now(1).as_deref(), Some(&b"one"[..]));
}

/// The order resolve, newer write, refill fills nothing, also when the newer
/// write was flushed and left memory before the refill.
#[test]
fn a_refill_after_a_newer_write_of_a_disk_only_key_fills_nothing() {
    for flush in [false, true] {
        let fixture = Cached::new("hybrid-cache-refill-disk-race", 1, 1);
        let (position, stamp) = resolved_from_disk(&fixture);
        fixture.publish(RecordKind::Delete, 1, 5, b"");
        // A later put of key 2 evicts whatever key 1 has in the cache.
        fixture.publish(RecordKind::Put, 2, 6, b"two");
        fixture.table.advance_applied(version(7));
        if flush {
            fixture.flush_to_unloaded(version(7));
        }
        refill_one(&fixture, position, &stamp);
        assert!(
            fixture.lookup(1, fixture.table.live_cut()).is_none(),
            "the deleted key stays deleted (flushed: {flush})"
        );
    }
}

/// A live read answers from the value cache alone, so the cache must never hold
/// a value older than a put that returned, also while a fetch of a superseded
/// position refills it.
#[test]
fn a_live_read_never_returns_a_value_older_than_a_returned_put() {
    const LAST: u64 = 2_002;
    let fixture = Cached::new("hybrid-cache-live-refill-race", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, &2u64.to_be_bytes());
    fixture.table.advance_applied(version(3));
    let ks = fixture.ks();
    let visible = AtomicU64::new(2);
    // A writer that panics stops `visible`; the loops must still end.
    let deadline = Instant::now() + PROGRESS_CAP;
    std::thread::scope(|scope| {
        let (fixture, visible) = (&fixture, &visible);
        scope.spawn(move || {
            for sequence in 3..=LAST {
                fixture.publish(RecordKind::Put, 1, sequence, &sequence.to_be_bytes());
                // Release pairs with the readers' Acquire: a reader that sees
                // `sequence` sees its publication.
                visible.store(sequence, Ordering::Release);
            }
        });
        scope.spawn(move || {
            let key = Bytes::from_static(&[1; 4]);
            loop {
                let returned = visible.load(Ordering::Acquire);
                // The fetch of a put this one superseded completes late.
                let old = returned - 1;
                fixture.table.refill_value(
                    ks,
                    key.clone(),
                    position(old, 1_000),
                    key.clone(),
                    Bytes::copy_from_slice(&old.to_be_bytes()),
                );
                if returned == LAST {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the writer stopped at {returned}"
                );
            }
        });
        scope.spawn(move || {
            loop {
                let returned = visible.load(Ordering::Acquire);
                let seen = match fixture.lookup(1, fixture.table.live_cut()) {
                    Some(ResolvedValue::Resident { value, .. }) => {
                        u64::from_be_bytes(value.as_ref().try_into().expect("eight bytes"))
                    }
                    Some(ResolvedValue::Position(position)) => position.batch().sequence,
                    None => panic!("the key is always present"),
                };
                assert!(
                    seen >= returned,
                    "a live read after put {returned} returned {seen}",
                );
                if returned == LAST {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the writer stopped at {returned}"
                );
            }
        });
    });
}

/// The bound is native's: one `LruCache` of `value_cache_size` entries per cell,
/// so the oldest keys are evicted and a miss is reported as a position.
#[test]
fn the_cache_holds_at_most_value_cache_size_keys() {
    let fixture = Cached::new("hybrid-cache-bound", 2, 1);
    for key in 1..=4u8 {
        fixture.publish(RecordKind::Put, key, u64::from(key), &[key; 4]);
    }
    fixture.table.advance_applied(version(5));
    for key in 1..=4u8 {
        // A table-level lookup never refills: the read path owns the refill.
        fixture.lookup(key, version(5));
    }
    assert_eq!(
        fixture.lru_hits(),
        2,
        "a two-entry cache answers only the two newest keys",
    );
}

/// After a flush folds the dirty overlay into a blob and unloads the cell, a
/// cut that covers the flushed prefix answers from the resident value cache.
#[test]
fn an_unloaded_cell_serves_its_resident_value_from_the_lru() {
    let fixture = Cached::new("hybrid-cache-unloaded", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.table.advance_applied(version(3));
    fixture.flush_to_unloaded(version(3));
    assert_eq!(
        fixture.state(1),
        "Unloaded",
        "premise: the forced flush folded the overlay into the blob and unloaded the cell",
    );

    match fixture.lookup(1, version(3)) {
        Some(ResolvedValue::Resident { value, .. }) => {
            assert_eq!(
                value.as_ref(),
                b"one",
                "the resident value answers the read"
            );
        }
        Some(ResolvedValue::Position(_)) => {
            panic!("the unloaded cell must serve its resident value")
        }
        None => panic!("the put is in the blob"),
    }
    assert_eq!(
        fixture.lru_hits(),
        1,
        "the unloaded cell's resident value was consulted",
    );
}

/// A later read never returns the old value: the overwrite replaces the
/// resident one under the row lock, and a delete pops it and writes the
/// tombstone under the same lock.
#[test]
fn a_read_after_an_overwrite_and_a_delete_sees_the_new_state() {
    let fixture = Cached::new("hybrid-cache-overwrite-resident", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.table.advance_applied(version(3));
    assert_eq!(fixture.value_now(1).as_deref(), Some(&b"one"[..]));

    fixture.publish(RecordKind::Put, 1, 4, b"two");
    fixture.table.advance_applied(version(5));
    assert_eq!(
        fixture.value_now(1).as_deref(),
        Some(&b"two"[..]),
        "a read after the overwrite sees the newer value, never the resident old one",
    );

    fixture.publish(RecordKind::Delete, 1, 6, b"");
    fixture.table.advance_applied(version(7));
    assert!(
        fixture.lookup_now(1).is_none(),
        "the delete popped the resident value and the lookup answers not-found",
    );
}

/// A filtered keyspace never serves a relocation-dropped key, even after its
/// resident value was removed by the drop.
#[test]
fn a_filtered_keyspace_never_serves_a_relocation_dropped_resident_value() {
    let fixture = Cached::filtered("hybrid-cache-filtered", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.table.advance_applied(version(3));
    assert_eq!(
        fixture.value_now(1).as_deref(),
        Some(&b"one"[..]),
        "premise: the published value is resident",
    );

    fixture
        .table
        .relocation_apply(
            fixture.ks(),
            &fixture.cell(1),
            RelocationApply::Drop,
            &[(0u32, 1u64, u64::MAX)],
        )
        .expect("filter drop");
    assert!(
        fixture.lookup_now(1).is_none(),
        "the lookup resolves the index first for a filtered keyspace",
    );
    fixture.flush_to_unloaded(version(3));
    assert_eq!(
        fixture.state(1),
        "Unloaded",
        "premise: the forced pass unloaded the filtered cell",
    );
    assert!(
        fixture.lookup(1, version(3)).is_none(),
        "the dropped resident value must not reappear when the cell unloads",
    );
}

/// A dirty unloaded cell (a flush unloaded it, then another key became dirty)
/// still serves an unchanged cached key whose index entry remains in the blob.
#[test]
fn a_dirty_unloaded_cell_serves_an_unchanged_cached_key() {
    let fixture = Cached::new("hybrid-cache-dirty-unloaded", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, b"one");
    fixture.table.advance_applied(version(3));
    fixture.flush_to_unloaded(version(3));
    assert_eq!(fixture.state(1), "Unloaded", "premise: the cell unloaded");

    fixture.publish(RecordKind::Put, 2, 4, b"two");
    fixture.table.advance_applied(version(5));
    assert_eq!(
        fixture.state(1),
        "DirtyUnloaded",
        "premise: the second key dirties the unloaded cell",
    );
    assert_eq!(
        fixture.value_now(1).as_deref(),
        Some(&b"one"[..]),
        "the unchanged cached key is served without an owner round trip",
    );
    assert_eq!(
        fixture.lru_hits(),
        1,
        "the resident value answered the read"
    );
}

/// Publication writes the overlay and the LRU under one row lock, before it
/// advances the cut. A reader that has observed a later publication must never
/// see an older value afterwards, whether the cut-checked lookup answers from
/// the LRU or names the member the cut resolves.
#[test]
fn a_concurrent_overwrite_never_lets_a_later_read_return_the_old_value() {
    /// The sequence a lookup answer stands for: the value itself, or the batch
    /// the resolved member position was written by.
    fn sequence(found: Option<ResolvedValue>) -> u64 {
        match found {
            Some(ResolvedValue::Resident { value, .. }) => u64::from_be_bytes(
                value
                    .as_ref()
                    .try_into()
                    .expect("the fixture publishes eight-byte values"),
            ),
            Some(ResolvedValue::Position(position)) => position.batch().sequence,
            None => panic!("the key is present at every cut this test samples"),
        }
    }

    const LAST: u64 = 2_002;
    let fixture = Cached::new("hybrid-cache-race", 16, 1);
    fixture.publish(RecordKind::Put, 1, 2, &2u64.to_be_bytes());
    fixture.table.advance_applied(version(3));
    let visible = AtomicU64::new(2);
    let table = fixture.table.clone();
    let ks = fixture.ks();
    std::thread::scope(|scope| {
        let visible = &visible;
        let writer_table = table.clone();
        let writer = scope.spawn(move || {
            for sequence in 3..=LAST {
                let value = Bytes::copy_from_slice(&sequence.to_be_bytes());
                writer_table
                    .insert_published(
                        &[PublishedMutation {
                            keyspace: ks,
                            key: &[1; 4],
                            kind: RecordKind::Put,
                            position: position(sequence, sequence * 1_000),
                            value: Some(&value),
                        }],
                        64,
                    )
                    .expect("publish");
                writer_table.advance_applied(version(sequence + 1));
                // The value is already installed in the cell (insert precedes
                // the advance), so a reader that observes this floor and then
                // samples the cut must resolve at least this sequence.
                visible.store(sequence, Ordering::Release);
            }
        });
        let reader_table = table.clone();
        let reader = scope.spawn(move || {
            let mut last = 0u64;
            for _ in 0..10_000 {
                let floor = visible.load(Ordering::Acquire);
                // Latched: an unlatched cut behind the frontier may find its
                // version already dropped as superseded.
                let (cut, _latch) = reader_table.pin_checkpoint();
                let seen = sequence(reader_table.get_value(ks, &[1; 4], cut).expect("lookup"));
                assert!(
                    seen >= floor,
                    "a read at cut {cut:?} after observing publication {floor} returned {seen}",
                );
                assert!(seen >= last, "reads regressed from {last} to {seen}",);
                last = last.max(seen);
            }
        });
        writer.join().expect("the writer thread must not panic");
        reader.join().expect("the reader thread must not panic");
    });
    assert_eq!(
        fixture.value_now(1).as_deref(),
        Some(&LAST.to_be_bytes()[..]),
        "after the last publication every later read sees it",
    );
}

/// The native batch fence exists so a resolution that overlaps one batch's
/// insert cannot be answered from a *lower* cut: the publisher may insert a
/// later batch before an earlier one, and a cut at the earlier batch's sequence
/// would hide the newer, already-inserted value. This is the regression the
/// seqlock fence prevents.
///
/// Batch C writes key 9 at sequence 20 and is published first. A paused batch B
/// (sequence 10, keys 1 and 2) is staged but not committed. A live read of key
/// 9 must return immediately (it never waits for an uncommitted batch) with
/// C's resident value, and the value must not regress after B commits.
#[test]
fn an_unrelated_batch_insert_does_not_hide_a_newer_resident_value() {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    let fixture = Cached::new("hybrid-fence-unrelated-batch", 16, 1);
    let ks = fixture.ks();
    fixture.publish(RecordKind::Put, 9, 20, b"newer");
    let live = |key: u8| match fixture.lookup(key, fixture.table.live_cut()) {
        Some(ResolvedValue::Resident { value, .. }) => Some(value),
        Some(ResolvedValue::Position(found)) => panic!(
            "key {key} was not resident; the index named {}:{}",
            found.batch().epoch,
            found.batch().sequence
        ),
        None => None,
    };
    assert_eq!(live(9).as_deref(), Some(&b"newer"[..]));

    let (entered, resume) = fixture.table.pause_after_member(0);
    let writer = {
        let table = fixture.table.clone();
        thread::spawn(move || {
            let value = Bytes::copy_from_slice(b"b");
            let one = [1u8; 4];
            let two = [2u8; 4];
            let mutations = [
                PublishedMutation {
                    keyspace: ks,
                    key: &one,
                    kind: RecordKind::Put,
                    position: position(10, 1_000),
                    value: Some(&value),
                },
                PublishedMutation {
                    keyspace: ks,
                    key: &two,
                    kind: RecordKind::Put,
                    position: position(10, 2_000),
                    value: Some(&value),
                },
            ];
            table.insert_published(&mutations, 64)
        })
    };
    entered
        .recv_timeout(Duration::from_secs(30))
        .expect("the insert paused after staging its first shard group");

    let (answer_tx, answer_rx) = mpsc::sync_channel(1);
    let reader = {
        let table = fixture.table.clone();
        thread::spawn(move || {
            let answer = table.get_value(ks, &[9; 4], table.live_cut());
            let _ = answer_tx.send(answer);
        })
    };
    let answer = answer_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("the read answers without waiting for the uncommitted batch")
        .expect("lookup");
    match answer {
        Some(ResolvedValue::Resident { value, .. }) => {
            assert_eq!(
                value.as_ref(),
                b"newer",
                "the read must return the newer resident value, not a cut below the paused batch"
            );
        }
        Some(ResolvedValue::Position(found)) => panic!(
            "key 9 was not resident; the index named {}:{}",
            found.batch().epoch,
            found.batch().sequence
        ),
        None => panic!("the read answered from a cut below the paused batch"),
    }
    reader.join().expect("the reader joins");
    resume.send(()).expect("the insert resumes");
    writer
        .join()
        .expect("the insert thread joins")
        .expect("publish");
    assert_eq!(
        live(9).as_deref(),
        Some(&b"newer"[..]),
        "the value must not regress after the insert completes"
    );
    assert_eq!(live(1).as_deref(), Some(&b"b"[..]));
    assert_eq!(live(2).as_deref(), Some(&b"b"[..]));
}
