//! Control-region and byte-cadence contract.

use super::super::location::{MAX_LOCATIONS, StreamLocation};
use super::{
    HybridControlRegion, HybridRegionStore, MAX_REGION_STREAMS, OlderStream, StreamFront,
    max_region_cells, older_replay_from, snapshot_due, stale_threshold,
};
use crate::cell::CellId;
use crate::container::LargeTableContainer;
use crate::control::ControlRegion;
use crate::db::CONTROL_REGION_FILE;
use crate::distributed::hybrid::region::CONTROL_REGION_VERSION;
use crate::distributed::types::BatchVersion;
use crate::key_shape::{KeyShape, KeyType, UniformKeyConfig};
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

mod access;

fn v(epoch: u64, sequence: u64) -> BatchVersion {
    BatchVersion { epoch, sequence }
}

fn shape() -> KeyShape {
    KeyShape::new_single(8, 1, KeyType::Uniform(UniformKeyConfig::new(1)))
}

fn streams() -> Vec<StreamFront> {
    vec![
        StreamFront {
            partition: 0,
            generation: 4,
            replay_from: 1_024,
            synced_end: 4_096,
        },
        StreamFront {
            partition: 1,
            generation: 9,
            replay_from: 2_048,
            synced_end: 8_192,
        },
    ]
}

fn cell_bytes() -> BTreeMap<(u8, CellId), u64> {
    let mut cells = BTreeMap::new();
    cells.insert((0, CellId::Integer(3)), 4_096);
    cells.insert((2, CellId::Integer(7)), 8_192);
    cells
}

fn locations() -> Vec<StreamLocation> {
    vec![
        StreamLocation {
            partition: 0,
            generation: 4,
        },
        StreamLocation {
            partition: 1,
            generation: 9,
        },
    ]
}

fn region(cut: BatchVersion) -> HybridControlRegion {
    let shape = shape();
    HybridControlRegion::new(
        LargeTableContainer { data: Vec::new() },
        cut,
        &shape,
        streams(),
        cell_bytes(),
        locations(),
        0,
        cut,
        v(0, 0),
    )
}

fn path() -> (tempdir::TempDir, PathBuf) {
    let dir = tempdir::TempDir::new("hybrid-region").expect("temp dir");
    let path = dir.path().join(CONTROL_REGION_FILE);
    (dir, path)
}

fn region_with_streams(count: usize) -> HybridControlRegion {
    let mut over = region(v(1, 1));
    over.streams = (0..count)
        .map(|index| StreamFront {
            partition: 0,
            generation: 1 + index as u64,
            replay_from: 0,
            synced_end: 0,
        })
        .collect();
    over
}
