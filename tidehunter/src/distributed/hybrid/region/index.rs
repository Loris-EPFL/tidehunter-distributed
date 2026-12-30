//! The index part of a [`super::HybridControlRegion`]: the native control
//! region's payload with a batch-version cut instead of a WAL offset.

use crate::container::LargeTableContainer;
use crate::distributed::types::BatchVersion;
use crate::key_shape::KeyShape;
use crate::large_table::SnapshotEntryData;
use serde::{Deserialize, Serialize};

/// The serialized field order is that of the native `ControlRegion`.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct IndexRegion {
    last_position: BatchVersion,
    snapshot: LargeTableContainer<SnapshotEntryData<BatchVersion>>,
    /// Keyspace names in canonical id order, to verify that the shape resolved
    /// at open is the one the snapshot was written with.
    keyspace_names: Vec<String>,
}

impl IndexRegion {
    pub(super) fn new(
        snapshot: LargeTableContainer<SnapshotEntryData<BatchVersion>>,
        last_position: BatchVersion,
        key_shape: &KeyShape,
    ) -> Self {
        Self {
            last_position,
            snapshot,
            keyspace_names: key_shape
                .iter_ks()
                .map(|ks| ks.name().to_string())
                .collect(),
        }
    }

    pub(crate) fn snapshot(&self) -> &LargeTableContainer<SnapshotEntryData<BatchVersion>> {
        &self.snapshot
    }

    pub(super) fn last_position(&self) -> BatchVersion {
        self.last_position
    }

    #[cfg(test)]
    pub(super) fn keyspace_names(&self) -> &[String] {
        &self.keyspace_names
    }

    /// Adds an empty cell map for every keyspace declared after the region was
    /// stored, as the native control region does.
    pub(super) fn extend_snapshot_if_needed(&mut self, key_shape: &KeyShape) {
        for ks in key_shape.iter_ks().skip(self.snapshot.data.len()) {
            self.snapshot.data.push(LargeTableContainer::new_keyspace(
                ks,
                SnapshotEntryData::empty(),
            ));
            self.keyspace_names.push(ks.name().to_string());
        }
    }

    /// The native control region's shape check: keyspaces can be added at the
    /// end of the canonical order, never removed or renamed.
    pub(super) fn verify_shape(&self, key_shape: &KeyShape) {
        let snapshot_len = self.snapshot.data.len();
        let num_ks = key_shape.num_ks();
        assert!(
            snapshot_len <= num_ks,
            "Control region has {snapshot_len} key spaces, while configuration has {num_ks}. Removing key spaces is not supported"
        );
        let names = key_shape.iter_ks().take(snapshot_len).map(|ks| ks.name());
        for (idx, (current_name, stored_name)) in names.zip(&self.keyspace_names).enumerate() {
            assert!(
                current_name == stored_name,
                "Keyspace mismatch at canonical position {idx}: control region has keyspace '{stored_name}', \
                 but configuration resolved to '{current_name}'. \
                 The shape file and control region disagree; renaming keyspaces is not supported."
            );
        }
    }
}
