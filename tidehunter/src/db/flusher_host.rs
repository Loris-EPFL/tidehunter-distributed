//! What the flusher threads take from a single-node [`Db`].

use super::Db;
use crate::cell::CellId;
use crate::context::KsContext;
use crate::flusher::FlusherHost;
use crate::index::index_table::IndexTable;
use crate::index::levels::IndexLevels;
use crate::key_shape::KeySpace;
use crate::wal::position::WalPosition;
use std::sync::Arc;

impl FlusherHost<WalPosition> for Db {
    fn update_flushed_index(
        &self,
        ks: KeySpace,
        cell: CellId,
        original: Arc<IndexTable>,
        new_levels: IndexLevels,
    ) {
        Db::update_flushed_index(self, ks, cell, original, new_levels)
    }

    fn update_relocated_index(&self, ks: KeySpace, cell: CellId, new_levels: IndexLevels) {
        Db::update_relocated_index(self, ks, cell, new_levels)
    }

    fn ks_context(&self, ks: KeySpace) -> &KsContext {
        Db::ks_context(self, ks)
    }

    fn before_flush_completion(&self) {
        self.large_table.fp.fp_flush_before_completion();
    }
}
