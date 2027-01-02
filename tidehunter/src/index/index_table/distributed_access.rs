//! Accessors of [`IndexTable`] that only the distributed engine uses.

use super::*;

#[cfg(test)]
mod logical_tests;
#[cfg(test)]
mod merge_tests;
#[cfg(test)]
mod version_tests;

impl<P: IndexPosition> IndexTable<P> {
    /// Test-only: the number of entries in the flat buffer.
    #[cfg(test)]
    pub(crate) fn flat_entry_count(&self) -> usize {
        flat_count::<P>(&self.flat, self.key_size)
    }

    /// Test-only: the flat buffer, so a test can tell a zero-copy load.
    #[cfg(test)]
    pub(crate) fn flat_bytes_for_test(&self) -> &Bytes {
        &self.flat
    }

    /// Like [`Self::get`], but returns the position of the update for both
    /// inserts and deletes.
    pub(crate) fn get_update_position(&self, k: &Bytes) -> Option<P> {
        if let Some(p) = self.data_get_latest(k) {
            return Some(p.into_update_position());
        }
        self.flat_binary_search(k)
            .map(TaggedPosition::into_update_position)
    }

    /// Every version held in the overlay, over all keys.
    #[cfg(test)]
    pub(crate) fn data_position_count(&self) -> usize {
        self.data.values().map(|positions| positions.len()).sum()
    }

    /// Whether any version of `key` held here satisfies `matches`.
    pub(crate) fn holds_version(&self, key: &[u8], matches: impl Fn(P::Tagged) -> bool) -> bool {
        self.data
            .get(key)
            .is_some_and(|positions| positions.iter().any(|position| matches(*position)))
            || self.flat_binary_search(key).is_some_and(matches)
    }

    /// Whether the flat buffer holds `key`.
    pub(crate) fn holds_flat(&self, key: &[u8]) -> bool {
        self.flat_binary_search(key).is_some()
    }

    /// [`Self::apply_update`] for the version of `key` that `matches`, which
    /// need not be the latest: a held read cut resolves an older one. `update`
    /// must keep the version's order among the key's versions, as a re-point
    /// does. Returns whether a version matched.
    pub(crate) fn update_version(
        &mut self,
        key: &[u8],
        matches: impl Fn(P::Tagged) -> bool,
        update: impl FnOnce(&mut P::Tagged),
    ) -> bool {
        let shadowed_flat = self.flat_binary_search(key);
        if let Some(positions) = self.data.get_mut(key) {
            let latest = positions.len() - 1;
            if let Some(at) = positions.iter().position(|position| matches(*position)) {
                if at == latest {
                    // The latest version also carries the key's dirty count.
                    self.apply_update(key, update);
                } else {
                    update(&mut positions[at]);
                    debug_assert!(positions.is_sorted(), "a re-point moved a version");
                }
                return true;
            }
            // A flat version under newer ones is re-pointed by a copy of it
            // in `data`, which reads prefer over `flat`.
            let Some(mut version) = shadowed_flat.filter(|version| matches(*version)) else {
                return false;
            };
            update(&mut version);
            self.data_insert_sorted(Bytes::from(key.to_vec()), version);
            return true;
        }
        if !shadowed_flat.is_some_and(matches) {
            return false;
        }
        self.apply_update(key, update);
        true
    }
}
