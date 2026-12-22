//! A flush that captures its flush cut and byte stamp at request time must
//! keep that stamp across the I/O even if published bytes (the live counter)
//! advance while the flush is in flight; re-reading after I/O would stamp the
//! cell fresher than its cut.

use super::*;
use crate::db::DbError;
use crate::flusher::RelocationFlush;
use crate::index::index_table::IndexTable;
use crate::key_shape::KeyType;
use crate::wal::test_position::{TestCut, TestPosition};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

fn key(n: u64) -> Bytes {
    Bytes::from(n.to_be_bytes().to_vec())
}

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
    type Position = TestPosition;
    type Error = DbError;

    fn load(
        &self,
        _ks: &KeySpaceDesc,
        _position: WalPosition,
    ) -> Result<IndexTable<TestPosition>, DbError> {
        Ok(IndexTable::default())
    }

    fn index_reader(&self, _position: WalPosition) -> Result<WalRandomRead, DbError> {
        Ok(WalRandomRead::Mapped(Bytes::new()))
    }

    fn flush_supported(&self) -> bool {
        true
    }

    fn flush(
        &self,
        _ks: KeySpace,
        _data: &IndexTable<TestPosition>,
    ) -> Result<WalPosition, DbError> {
        // Concurrent ingest advances the live counter while the flush I/O runs.
        self.live_bytes.store(1_500, Ordering::Release);
        Ok(WalPosition::test_value(500))
    }

    fn last_processed(&self) -> TestCut {
        TestCut(200)
    }

    fn last_processed_with_bytes(&self) -> (TestCut, u64) {
        (TestCut(200), self.pin_bytes)
    }

    fn current(&self) -> TestCut {
        TestCut(200)
    }

    fn min_position(&self) -> TestCut {
        TestCut::NONE
    }

    fn current_position(&self) -> TestPosition {
        TestPosition(WalPosition::test_value(200))
    }

    fn flushed_at_bytes(&self, _cut: TestCut) -> u64 {
        // Simulates a later, live-counter read (the old P2 fallback).
        self.live_bytes.load(Ordering::Acquire)
    }
}

#[test]
fn sync_flush_keeps_the_request_time_stamp_when_live_bytes_advance_during_io() {
    let live = Arc::new(AtomicU64::new(1_000));
    let loader = StampLoader::new(Arc::clone(&live));
    let shape = KeyShape::new_single(8, 1, KeyType::uniform(1));
    let table = LargeTable::<TestPosition>::from_unloaded(
        &shape,
        &LargeTableContainer::new_from_key_shape(&shape, SnapshotEntryData::empty()),
        Arc::new(Config::small()),
        IndexFlusher::new_unstarted_for_test(),
        Metrics::new(),
        SharedLastProcessed::default(),
        &loader,
    );
    let ks = KeySpace::first();
    let context = table.ks_context(ks);
    let cell = context.ks_config.cell_id(&key(1));
    table
        .insert(
            context,
            key(1),
            key(1),
            TestPosition(WalPosition::test_value(100)),
            &Bytes::from_static(b"v"),
            &loader,
        )
        .expect("insert");
    table.with_entry_for_test(context, &cell, |entry| {
        entry
            .sync_flush(&loader, RelocationFlush::None)
            .expect("sync flush");
        assert_eq!(
            entry.flushed_at(),
            1_000,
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
    let table = LargeTable::<TestPosition>::from_unloaded(
        &shape,
        &LargeTableContainer::new_from_key_shape(&shape, SnapshotEntryData::empty()),
        Arc::new(Config::small()),
        IndexFlusher::new(vec![sender], Metrics::new()),
        Metrics::new(),
        SharedLastProcessed::default(),
        &loader,
    );
    let ks = KeySpace::first();
    let context = table.ks_context(ks);
    let cell = context.ks_config.cell_id(&key(1));
    table
        .insert(
            context,
            key(1),
            key(1),
            TestPosition(WalPosition::test_value(100)),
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
            entry.pending_flushed_at(),
            Some(1_000),
            "the request must store the combined pin stamp, not re-read the live counter",
        );
        assert_eq!(entry.pending_last_processed, Some(TestCut(200)));
    });
}
