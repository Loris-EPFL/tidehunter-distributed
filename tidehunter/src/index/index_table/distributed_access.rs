use super::*;

impl<P: IndexPosition> IndexTable<P> {
    /// Whether any version of `key` held here satisfies `matches`.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn holds_version(
        &self,
        key: &[u8],
        matches: impl Fn(IndexWalPosition<P>) -> bool,
    ) -> bool {
        self.data
            .get(key)
            .is_some_and(|positions| positions.iter().any(|position| matches(*position)))
            || self.flat_binary_search(key).is_some_and(matches)
    }

    /// Whether the flat buffer holds `key`.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn holds_flat(&self, key: &[u8]) -> bool {
        self.flat_binary_search(key).is_some()
    }

    /// [`Self::apply_update`] for the version of `key` that `matches`, which
    /// need not be the latest: a held read cut resolves an older one. `update`
    /// must keep the version's order among the key's versions, as a re-point
    /// does. Returns whether a version matched.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn update_version(
        &mut self,
        key: &[u8],
        matches: impl Fn(IndexWalPosition<P>) -> bool,
        update: impl FnOnce(&mut IndexWalPosition<P>),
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

    /// Number of entries in the flat buffer. O(1): fixed rows divide the
    /// buffer length, and the varlen form carries its count in the first word.
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn flat_entry_count(&self) -> usize {
        flat_count::<P>(&self.flat, self.key_size)
    }

    /// Number of unique keys in the dirty/in-flight overlay. O(1).
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn data_map_entries(&self) -> usize {
        self.data.len()
    }

    /// Bytes of unique keys stored in the dirty/in-flight overlay. O(1).
    #[cfg(any(test, feature = "experimental-distributed"))]
    pub(crate) fn data_map_key_bytes(&self) -> usize {
        self.key_bytes
    }
}
