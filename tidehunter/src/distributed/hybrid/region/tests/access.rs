//! Test access to the control region and its store.

use super::super::{HybridControlRegion, HybridRegionStore};
use crate::distributed::hybrid::location::StreamLocation;
use crate::distributed::storage::LocalDbError;
use crate::key_shape::KeyShape;
use std::path::{Path, PathBuf};

impl HybridControlRegion {
    /// Verifies the stored snapshot against the canonical shape with the
    /// native verifier (same rules as a native V3 open; a mismatch is a
    /// configuration/disk disagreement and fails loudly, as native does).
    pub(crate) fn verify_shape(&self, key_shape: &KeyShape) {
        self.region.verify_shape(key_shape);
    }
}

impl HybridRegionStore {
    /// [`Self::loaded`] over the region stored at `path`.
    pub(crate) fn open(
        path: PathBuf,
        key_shape: &KeyShape,
    ) -> Result<(Self, Option<HybridControlRegion>), LocalDbError> {
        let region = Self::read(&path)?;
        Ok(Self::loaded(path, key_shape, region))
    }

    pub(crate) fn locations(&self) -> &[StreamLocation] {
        &self.locations
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn set_after_rename_hook(&mut self, hook: Box<dyn Fn() + Send + Sync>) {
        self.hooks.after_rename = Some(hook);
    }
}
