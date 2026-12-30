use super::*;

/// Rejected endpoint of [`KeySpaceDesc::try_map_key_range_to_cell_range`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CellRangeError {
    /// The keyspace has variable-length index keys.
    VariableLength,
    /// `from_inclusive` has the wrong reduced length.
    InvalidFrom,
    /// `to_inclusive` has the wrong reduced length.
    InvalidTo,
    FromNotFirst,
    ToNotLast,
}

impl KeySpaceDesc {
    /// Checked form of [`Self::map_key_range_to_cell_range`] for untrusted
    /// reduced keys: the same reduction and boundary math, without panics.
    /// It does not order the endpoints; the caller rejects a reversed range.
    pub(crate) fn try_map_key_range_to_cell_range(
        &self,
        from_inclusive: &[u8],
        to_inclusive: &[u8],
    ) -> Result<(CellId, CellId), CellRangeError> {
        let key_len = self
            .index_key_size()
            .ok_or(CellRangeError::VariableLength)?;
        let prefix_len = match self.key_type {
            KeyType::Uniform(_) => CELL_PREFIX_LENGTH,
            KeyType::PrefixedUniform(config) => config.prefix_len_bytes,
        };
        let valid = |key: &[u8]| key.len() == key_len && key_len >= prefix_len && prefix_len != 0;
        if !valid(from_inclusive) {
            return Err(CellRangeError::InvalidFrom);
        }
        let from_cell = self.cell_id(from_inclusive);
        // The keyspace has fixed-length keys, so `cell_range` does not panic.
        let (first_key, _) = self.cell_range(&from_cell);
        if from_inclusive != first_key.as_slice() {
            return Err(CellRangeError::FromNotFirst);
        }
        if !valid(to_inclusive) {
            return Err(CellRangeError::InvalidTo);
        }
        let to_cell = self.cell_id(to_inclusive);
        let (_, last_key) = self.cell_range(&to_cell);
        if to_inclusive != last_key.as_slice() {
            return Err(CellRangeError::ToNotLast);
        }
        Ok((from_cell, to_cell))
    }
}
