//! Range drop discards committed pending updates.

use super::parallel_insert::{open, single_cell_shape};
use super::{PublishedMutation, position, version};
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::failpoints::FailPoint;
use crate::latch::Latch;
use minibytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(5);

#[test]
fn hybrid_drop_cells_discards_committed_pending_updates() {
    let config = HybridIndexConfig {
        num_pending_promotion_threads: 1,
        ..HybridIndexConfig::for_tests()
    };
    let (_dir, table, _cuts) = open("hybrid-drop-pending", single_cell_shape(), config);
    let ks = table.shape().iter_ks().next().expect("one keyspace").id();
    let (latch, guard) = Latch::new();
    let arrivals = Arc::new(AtomicUsize::new(0));
    table.large_table().fp.0.write().fp_promote_dirty_pending =
        FailPoint::latch_counting(latch, arrivals.clone());
    let value = Bytes::from_static(b"v");
    let keys = [[0u8, 0, 0, 8], [0u8, 0, 0, 9]];
    let mutations: Vec<PublishedMutation<'_>> = keys
        .iter()
        .map(|key| PublishedMutation {
            keyspace: ks,
            key,
            kind: RecordKind::Put,
            position: position(9, 100),
            value: Some(&value),
        })
        .collect();
    table.insert_published(&mutations, 64).expect("publish");
    let deadline = Instant::now() + WAIT;
    while arrivals.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "a promotion thread reached its failpoint"
        );
        std::thread::yield_now();
    }
    let cell = table.shape().ks(ks).cell_id(&keys[0]);
    table
        .drop_cells(ks, cell.clone(), cell, version(10))
        .expect("hybrid drop clears the cell");
    drop(guard);
    for key in &keys {
        assert!(
            table
                .get_value(ks, key, table.live_cut())
                .unwrap()
                .is_none(),
            "a committed pending update must not survive hybrid drop_cells"
        );
    }
}
