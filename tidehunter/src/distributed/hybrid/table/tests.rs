//! Table-level behaviour that needs no owner: the index half of put → get →
//! reopen, cut visibility, tombstones, the monotone stored target and the
//! relocation clamp. Owner drain and value reads are covered where an owner
//! exists (the leased fixture tests); the native value cache is covered by
//! [`value_cache`].

use super::{HybridTable, PublishedMutation, RelocationApply, ResolvedValue};
use crate::db::WalEntry;
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::types::{BatchVersion, PhysicalValueAddress, RecordDescriptor};
use crate::index::index_format::HEADER_SIZE;
use crate::index::index_table::IndexTable;
use crate::index::position::{IndexPosition, PositionIndexFormat};
use crate::key_shape::{KeyShape, KeyShapeBuilder, KeySpace, KeyType};
use crate::large_table::Loader;
use crate::metrics::Metrics;
use crate::wal::PreparedWalWrite;
use minibytes::Bytes;
use parking_lot::Mutex;
use std::sync::Arc;

mod access;
mod parallel_insert;
mod parallel_insert_anchor;
mod parallel_insert_drop;
mod parallel_insert_promotion;
mod same_key_order;

fn shape() -> Arc<KeyShape> {
    Arc::new(KeyShape::new_single(4, 1, KeyType::uniform(1)))
}

fn version(sequence: u64) -> BatchVersion {
    BatchVersion { epoch: 1, sequence }
}

/// Offset of the fixture member inside its batch (the descriptor's `offset`).
const DESCRIPTOR_OFFSET: u32 = 8;

/// Where `VersionPosition::member` puts the member frame of a batch at
/// `batch_offset`: the address a read fetches, not the batch address. The
/// literal layout is pinned by `the_fixture_member_address_is_the_member_frame`
/// and `position/tests.rs`.
fn member_offset(batch_offset: u64) -> u64 {
    batch_offset + u64::from(DESCRIPTOR_OFFSET)
}

fn position(sequence: u64, offset: u64) -> VersionPosition {
    VersionPosition::member(
        version(sequence),
        0,
        PhysicalValueAddress {
            partition: 0,
            segment_generation: 1,
            offset,
            len: 64,
        },
        0,
        RecordDescriptor {
            operation_index: 0,
            offset: DESCRIPTOR_OFFSET,
            len: 24,
            keyspace: 0,
            kind: RecordKind::Put,
            key_len: 4,
            value_offset: 14,
            value_len: 2,
        },
    )
    .expect("valid test position")
}

struct Fixture {
    dir: tempdir::TempDir,
    table: HybridTable,
    cuts: CutSources,
}

impl Fixture {
    fn new(name: &str) -> Self {
        Self::with_config(name, HybridIndexConfig::for_tests())
    }

    fn with_config(name: &str, config: HybridIndexConfig) -> Self {
        let dir = tempdir::TempDir::new(name).expect("scratch directory");
        let cuts = CutSources::new(1);
        let table = HybridTable::open(
            dir.path(),
            shape(),
            &config,
            cuts.clone(),
            Metrics::new(),
            &[0, 1],
        )
        .expect("open table");
        Self { dir, table, cuts }
    }

    fn reopen(&mut self) {
        self.cuts = CutSources::new(2);
        self.table = open(&self.dir, &self.cuts);
    }

    fn ks(&self) -> KeySpace {
        self.table
            .shape()
            .iter_ks()
            .next()
            .expect("one keyspace")
            .id()
    }

    fn publish(&self, kind: RecordKind, key: u8, sequence: u64, offset: u64) {
        self.table
            .insert_published(
                &[PublishedMutation {
                    keyspace: self.ks(),
                    key: &[key; 4],
                    kind,
                    position: position(sequence, offset),
                    value: (kind == RecordKind::Put)
                        .then_some(&Bytes::from_static(b"fixture value")),
                }],
                64,
            )
            .expect("publish");
    }

    fn get(&self, key: u8, cut: BatchVersion) -> Option<VersionPosition> {
        self.table.get(self.ks(), &[key; 4], cut).expect("lookup")
    }
}

fn open(dir: &tempdir::TempDir, cuts: &CutSources) -> HybridTable {
    HybridTable::open(
        dir.path(),
        shape(),
        &HybridIndexConfig::for_tests(),
        cuts.clone(),
        Metrics::new(),
        &[0, 1],
    )
    .expect("open table")
}

// ---- real index WAL: `HybridLoader::load` / `index_reader` ----
//
// Found by the S6t run: `load` once handed the index-WAL frame, with its
// 2-byte `[type][keyspace]` prefix, to the index decoder. Every test below
// writes through the loader's real index WAL writer (`Loader::flush`).

/// A position whose operation index differs per entry, so a loaded row proves
/// the fields survive the encoding.
fn varied(sequence: u64, offset: u64, operation_index: u32) -> VersionPosition {
    VersionPosition::member(
        version(sequence),
        0,
        PhysicalValueAddress {
            partition: 0,
            segment_generation: 1,
            offset,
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
        },
    )
    .expect("valid varied position")
}

/// Rows are compared on every field the encoding carries: the position's
/// `PartialEq` is logical only (batch, operation index).
fn assert_rows(table: &IndexTable<VersionPosition>, expected: &[(Bytes, VersionPosition)]) {
    let loaded: Vec<_> = table.iter().collect();
    assert_eq!(loaded.len(), expected.len(), "entry count");
    for ((loaded_key, loaded), (key, expected)) in loaded.iter().zip(expected) {
        assert_eq!(loaded_key, key);
        assert_eq!(loaded.batch(), expected.batch(), "{key:?}");
        assert_eq!(
            loaded.operation_index(),
            expected.operation_index(),
            "{key:?}"
        );
        assert_eq!(loaded.location_id(), expected.location_id(), "{key:?}");
        assert_eq!(loaded.offset(), expected.offset(), "{key:?}");
        assert_eq!(loaded.len(), expected.len(), "{key:?}");
        assert!(loaded.same_physical(expected));
    }
}

// ---- V5 location-table crash recovery and lookup equivalence ----
