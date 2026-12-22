//! Flush completion must mutate the cell table in place when no concurrent
//! write owns a second Arc: the flusher command and the completion argument
//! must not leave an extra owner for `ArcCow::make_mut` to clone.

use super::*;
use crate::LastProcessed;
use crate::background_health::BackgroundHealth;
use crate::db::DbError;
use crate::flusher::{
    FlushKind, FlusherHost, IndexFlushCommand, RelocationFlush, complete_command,
};
use crate::index::index_table::{clone_count, reset_clone_count};
use crate::index::levels::IndexLevels;
use crate::key_shape::KeyType;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

fn key(n: u64) -> Bytes {
    Bytes::from(n.to_be_bytes().to_vec())
}

struct TestLoader;

impl Loader for TestLoader {
    type Position = WalPosition;
    type Error = DbError;

    fn load(&self, _ks: &KeySpaceDesc, _position: WalPosition) -> Result<IndexTable, DbError> {
        Ok(IndexTable::default())
    }

    fn index_reader(&self, _position: WalPosition) -> Result<WalRandomRead, DbError> {
        Ok(WalRandomRead::Mapped(Bytes::new()))
    }

    fn flush_supported(&self) -> bool {
        true
    }

    fn flush(&self, _ks: KeySpace, _data: &IndexTable) -> Result<WalPosition, DbError> {
        Ok(WalPosition::test_value(500))
    }

    fn last_processed(&self) -> LastProcessed {
        LastProcessed::new(200)
    }

    fn current(&self) -> LastProcessed {
        LastProcessed::new(200)
    }

    fn min_position(&self) -> LastProcessed {
        LastProcessed::none()
    }

    fn current_position(&self) -> WalPosition {
        WalPosition::test_value(200)
    }

    fn flushed_at_bytes(&self, cut: LastProcessed) -> u64 {
        cut.byte_position()
    }
}

struct TestHost {
    table: Arc<LargeTable>,
    loader: Arc<TestLoader>,
    health: Arc<BackgroundHealth>,
}

impl TestHost {
    fn new() -> (Self, KeySpace, CellId) {
        let shape = KeyShape::new_single(8, 1, KeyType::uniform(1));
        let loader = Arc::new(TestLoader);
        let table = Arc::new(LargeTable::<WalPosition>::from_unloaded(
            &shape,
            &LargeTableContainer::new_from_key_shape(&shape, SnapshotEntryData::empty()),
            Arc::new(Config::small()),
            IndexFlusher::new_unstarted_for_test(),
            Metrics::new(),
            SharedLastProcessed::default(),
            &*loader,
            Arc::default(),
        ));
        let host = Self {
            table: Arc::clone(&table),
            loader,
            health: Arc::new(BackgroundHealth::default()),
        };
        let ks = KeySpace::first();
        let cell = host.table.ks_context(ks).ks_config.cell_id(&key(1));
        host.table
            .insert(
                host.table.ks_context(ks),
                key(1),
                key(1),
                WalPosition::test_value(100),
                &Bytes::from_static(b"v"),
                &*host.loader,
            )
            .expect("insert the dirty key");
        (host, ks, cell)
    }
}

impl Loader for TestHost {
    type Position = WalPosition;
    type Error = DbError;

    fn load(&self, ks: &KeySpaceDesc, position: WalPosition) -> Result<IndexTable, DbError> {
        self.loader.load(ks, position)
    }

    fn index_reader(&self, position: WalPosition) -> Result<WalRandomRead, DbError> {
        self.loader.index_reader(position)
    }

    fn flush_supported(&self) -> bool {
        self.loader.flush_supported()
    }

    fn flush(&self, ks: KeySpace, data: &IndexTable) -> Result<WalPosition, DbError> {
        self.loader.flush(ks, data)
    }

    fn last_processed(&self) -> LastProcessed {
        self.loader.last_processed()
    }

    fn current(&self) -> LastProcessed {
        self.loader.current()
    }

    fn min_position(&self) -> LastProcessed {
        self.loader.min_position()
    }

    fn current_position(&self) -> WalPosition {
        self.loader.current_position()
    }

    fn flushed_at_bytes(&self, cut: LastProcessed) -> u64 {
        self.loader.flushed_at_bytes(cut)
    }
}

impl FlusherHost<WalPosition> for TestHost {
    fn update_flushed_index(
        &self,
        ks: KeySpace,
        cell: CellId,
        original: Arc<IndexTable<WalPosition>>,
        new_levels: IndexLevels,
    ) {
        self.table
            .update_flushed_index(self.table.ks_context(ks), &cell, original, new_levels);
    }

    fn update_relocated_index(&self, ks: KeySpace, cell: CellId, new_levels: IndexLevels) {
        self.table
            .update_relocated_index(self.table.ks_context(ks), &cell, new_levels);
    }

    fn ks_context(&self, ks: KeySpace) -> &KsContext {
        self.table.ks_context(ks)
    }

    fn background_health(&self) -> Arc<BackgroundHealth> {
        self.health.clone()
    }
}

/// The async flusher path must drop the command's `dirty` Arc before
/// `update_flushed_index` publishes the result, and completion must push the
/// `original_index` owner in before `clear_after_flush`. Otherwise the cell is
/// not uniquely owned and `ArcCow::make_mut` clones the whole table, which is
/// immediately discarded. `handle_command`'s merge copy is the one legitimate
/// clone, so the count must be exactly one.
#[test]
fn async_flush_completion_mutates_in_place_without_a_second_owner() {
    let (host, ks, cell) = TestHost::new();
    let context = host.table.ks_context(ks);
    let (dirty, levels) = host.table.with_entry_for_test(context, &cell, |entry| {
        entry.pending_last_processed = Some(LastProcessed::new(200));
        entry.pending_flushed_at = Some(77);
        (entry.data.clone_shared(), entry.levels().clone())
    });
    let command = IndexFlushCommand::new(
        ks,
        cell.clone(),
        FlushKind::Flush {
            dirty,
            current_levels: levels,
            loaded: true,
            relocate_positions: HashSet::new(),
            cut: LastProcessed::new(200),
        },
    );
    reset_clone_count();
    complete_command(&host, command);
    assert_eq!(
        clone_count(),
        1,
        "only handle_command's merge copy may clone; completion must mutate in place",
    );
    assert_eq!(
        host.table.entry_state_for_test(context, &cell),
        "Unloaded",
        "the processed key must leave memory after the completion",
    );
}

/// The synchronous path must also drop `original_index` before
/// `clear_after_flush`; keeping it alive until the end of `sync_flush` makes
/// the same full-table clone.
#[test]
fn sync_flush_mutates_in_place_without_a_second_owner() {
    let (host, ks, cell) = TestHost::new();
    let context = host.table.ks_context(ks);
    reset_clone_count();
    host.table.with_entry_for_test(context, &cell, |entry| {
        entry
            .sync_flush(&*host.loader, RelocationFlush::None)
            .expect("sync flush");
    });
    assert_eq!(
        clone_count(),
        1,
        "only handle_command's merge copy may clone; sync clear must mutate in place",
    );
    assert_eq!(
        host.table.entry_state_for_test(context, &cell),
        "Unloaded",
        "the processed key must leave memory after sync flush",
    );
}

/// A flush that captures its flush cut and byte stamp at request time must
/// keep that stamp across the I/O even if published bytes (the live counter)
/// advance while the flush is in flight; re-reading after I/O would stamp the
/// cell fresher than its cut.
struct StampLoader {
    pin_bytes: u64,
    live_bytes: Arc<AtomicU64>,
}

impl StampLoader {
    fn new(live_bytes: Arc<AtomicU64>) -> Self {
        Self {
            pin_bytes: 1_000,
            live_bytes,
        }
    }
}

impl Loader for StampLoader {
    type Position = WalPosition;
    type Error = DbError;

    fn load(&self, _ks: &KeySpaceDesc, _position: WalPosition) -> Result<IndexTable, DbError> {
        Ok(IndexTable::default())
    }

    fn index_reader(&self, _position: WalPosition) -> Result<WalRandomRead, DbError> {
        Ok(WalRandomRead::Mapped(Bytes::new()))
    }

    fn flush_supported(&self) -> bool {
        true
    }

    fn flush(&self, _ks: KeySpace, _data: &IndexTable) -> Result<WalPosition, DbError> {
        // Concurrent ingest advances the live counter while the flush I/O runs.
        self.live_bytes.store(1_500, Ordering::Release);
        Ok(WalPosition::test_value(500))
    }

    fn last_processed(&self) -> LastProcessed {
        LastProcessed::new(200)
    }

    fn last_processed_with_bytes(&self) -> (LastProcessed, u64) {
        (LastProcessed::new(200), self.pin_bytes)
    }

    fn current(&self) -> LastProcessed {
        LastProcessed::new(200)
    }

    fn min_position(&self) -> LastProcessed {
        LastProcessed::none()
    }

    fn current_position(&self) -> WalPosition {
        WalPosition::test_value(200)
    }

    fn flushed_at_bytes(&self, _cut: LastProcessed) -> u64 {
        // Simulates a later, live-counter read (the old P2 fallback).
        self.live_bytes.load(Ordering::Acquire)
    }
}

#[test]
fn sync_flush_keeps_the_request_time_stamp_when_live_bytes_advance_during_io() {
    let live = Arc::new(AtomicU64::new(1_000));
    let loader = StampLoader::new(Arc::clone(&live));
    let shape = KeyShape::new_single(8, 1, KeyType::uniform(1));
    let table = LargeTable::<WalPosition>::from_unloaded(
        &shape,
        &LargeTableContainer::new_from_key_shape(&shape, SnapshotEntryData::empty()),
        Arc::new(Config::small()),
        IndexFlusher::new_unstarted_for_test(),
        Metrics::new(),
        SharedLastProcessed::default(),
        &loader,
        Arc::default(),
    );
    let ks = KeySpace::first();
    let context = table.ks_context(ks);
    let cell = context.ks_config.cell_id(&key(1));
    table
        .insert(
            context,
            key(1),
            key(1),
            WalPosition::test_value(100),
            &Bytes::from_static(b"v"),
            &loader,
        )
        .expect("insert");
    table.with_entry_for_test(context, &cell, |entry| {
        entry
            .sync_flush(&loader, RelocationFlush::None)
            .expect("sync flush");
        assert_eq!(
            entry.flushed_at, 1_000,
            "the stamp must be the request-time pin position, not the live counter after I/O",
        );
    });
    assert_eq!(
        live.load(Ordering::Acquire),
        1_500,
        "I/O advanced live bytes"
    );
    assert_eq!(
        table.entry_state_for_test(context, &cell),
        "Unloaded",
        "a fully processed cell leaves memory at completion",
    );
}

#[test]
fn async_flush_request_captures_combined_cut_and_stamp_at_request_time() {
    let live = Arc::new(AtomicU64::new(1_000));
    let loader = StampLoader::new(Arc::clone(&live));
    let shape = KeyShape::new_single(8, 1, KeyType::uniform(1));
    // Keep the receiver alive so the request is queued (not rejected as a
    // stopped flusher); this test only inspects the pending request state.
    let (sender, _receiver) = std::sync::mpsc::channel();
    let table = LargeTable::<WalPosition>::from_unloaded(
        &shape,
        &LargeTableContainer::new_from_key_shape(&shape, SnapshotEntryData::empty()),
        Arc::new(Config::small()),
        IndexFlusher::new(vec![sender], Metrics::new()),
        Metrics::new(),
        SharedLastProcessed::default(),
        &loader,
        Arc::default(),
    );
    let ks = KeySpace::first();
    let context = table.ks_context(ks);
    let cell = context.ks_config.cell_id(&key(1));
    table
        .insert(
            context,
            key(1),
            key(1),
            WalPosition::test_value(100),
            &Bytes::from_static(b"v"),
            &loader,
        )
        .expect("insert");
    table.with_entry_for_test(context, &cell, |entry| {
        entry
            .unload_if_ks_enabled(&table.flusher, &loader)
            .expect("request async flush");
        // Published bytes advance after the request, before the flusher thread
        // performs its I/O and completion.
        live.store(1_500, Ordering::Release);
        assert_eq!(
            entry.pending_flushed_at,
            Some(1_000),
            "the request must store the combined pin stamp, not re-read the live counter",
        );
        assert_eq!(entry.pending_last_processed, Some(LastProcessed::new(200)));
    });
}
