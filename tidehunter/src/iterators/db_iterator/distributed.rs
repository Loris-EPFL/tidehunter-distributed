//! What `DbIterator` does only for a [`IterationSource::Distributed`] source.

use super::*;
use crate::key_shape::KeyIndexing;

#[cfg(test)]
#[path = "distributed_source_tests.rs"]
mod tests;

impl DbIterator {
    /// Refresh the distributed source's stop bound. An unreduced keyspace
    /// compares its index key with the bound directly. A prefix reduction
    /// (`KeyIndexing::Reduction` starting at byte 0) is order preserving, so
    /// the source may stop strictly past the reduced bound and still leaves
    /// every equal-reduction candidate for `DbIterator` to check. Any other
    /// reduced or hashed index key is not the full key, so no stop bound is
    /// handed out and `DbIterator` still filters those rows itself.
    pub(super) fn update_stop_bound(&mut self) {
        let IterationSource::Distributed(source) = &mut self.source else {
            return;
        };
        let ks = source.ks(self.ks);
        let prefix_reduced = matches!(
            ks.key_indexing(),
            KeyIndexing::Reduction(_, range) if range.start == 0
        );
        let stop = if self.with_key_reduction && !prefix_reduced {
            None
        } else {
            let bound = if self.reverse {
                self.full_lower_bound.clone()
            } else {
                self.full_upper_bound.clone()
            };
            if prefix_reduced {
                bound.map(|bound| ks.reduced_key_bytes(bound))
            } else {
                bound
            }
        };
        source.set_stop_bound(stop);
    }
}
