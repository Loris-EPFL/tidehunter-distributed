//! The non-value `DropCells` member of a singleton complete batch.
//!
//! The member bytes are native `WalEntry::DropCells`: `6 | keyspace | first |
//! last`, where a `CellId` is `0 + be_u64` (integer cell) or `1 + be_u16 byte
//! count + canonical prefix bytes`. The frame writer encodes it natively.
//! Decoding is checked over a bounded cursor: native `WalEntry::from_bytes` and
//! `CellId::from_bytes` panic on malformed input and never see these bytes.
//!
//! The member has no value and no record descriptor. Its record header carries
//! the CRC of its entry, as every member does.

use super::{CodecError, Cursor, Mutation};
use crate::cell::CellId;
use crate::key_shape::{CELL_PREFIX_LENGTH, KeyShape, KeySpace, KeyType};

pub(super) const TAG: u8 = 6;

/// Validate an inclusive cell range against the storage shape: known live
/// keyspace with fixed-length index keys, cells of that keyspace's cell type
/// in canonical form, and `first <= last`.
pub(super) fn validate(
    shape: &KeyShape,
    keyspace: KeySpace,
    first: &CellId,
    last: &CellId,
) -> Result<(), CodecError> {
    let Some(descriptor) = shape
        .iter_ks()
        .find(|descriptor| descriptor.id() == keyspace)
    else {
        return Err(CodecError::UnknownKeySpace(keyspace.0));
    };
    if descriptor.destroyed() {
        return Err(CodecError::DestroyedKeySpace(keyspace.0));
    }
    let invalid = CodecError::InvalidDropCells {
        keyspace: keyspace.0,
    };
    // Native cell boundary math needs fixed-length reduced keys that cover the
    // cell prefix (four bytes for uniform cells).
    let prefix_len = match descriptor.first_cell() {
        CellId::Bytes(prefix) => prefix.len(),
        CellId::Integer(_) => CELL_PREFIX_LENGTH,
    };
    if descriptor
        .index_key_size()
        .is_none_or(|key_size| prefix_len == 0 || key_size < prefix_len)
    {
        return Err(invalid);
    }
    let canonical = |cell: &CellId| match (descriptor.key_type(), cell) {
        (KeyType::Uniform(config), CellId::Integer(id)) => config
            .cells_per_mutex()
            .checked_mul(descriptor.num_mutexes())
            .and_then(|count| u32::try_from(count).ok())
            .is_some_and(|count| (*id as u128) < u128::from(count)),
        (KeyType::PrefixedUniform(_), CellId::Bytes(prefix)) => {
            !prefix.is_empty()
                && matches!(descriptor.first_cell(), CellId::Bytes(first) if first.len() == prefix.len())
                && descriptor.cell_id(prefix) == *cell
        }
        _ => false,
    };
    // Both cells have the keyspace's cell type here, so `>` cannot panic.
    if !canonical(first) || !canonical(last) || first > last {
        return Err(invalid);
    }
    Ok(())
}

/// Heap bytes owned by spilled cell prefixes (inline up to 16 bytes).
pub(super) fn spilled_bytes(first: &CellId, last: &CellId) -> usize {
    [first, last]
        .into_iter()
        .map(|cell| match cell {
            CellId::Bytes(prefix) if prefix.spilled() => prefix.capacity(),
            _ => 0,
        })
        .sum()
}

/// Checked decode of native member bytes; validates against the shape.
pub(super) fn decode_native(shape: &KeyShape, native: &[u8]) -> Result<Mutation, CodecError> {
    let mutation = parse_native(native)?;
    super::validate_mutation(shape, &mutation)?;
    Ok(mutation)
}

/// Checked decode of native member bytes, with no schema check.
pub(super) fn parse_native(native: &[u8]) -> Result<Mutation, CodecError> {
    let mut cursor = Cursor::new(native);
    if cursor.u8()? != TAG {
        return Err(CodecError::InvalidMutation);
    }
    let keyspace = KeySpace(cursor.u8()?);
    let first_cell = decode_cell(&mut cursor, keyspace)?;
    let last_cell = decode_cell(&mut cursor, keyspace)?;
    if cursor.position != native.len() {
        return Err(CodecError::TrailingBytes);
    }
    Ok(Mutation::DropCells {
        keyspace,
        first_cell,
        last_cell,
    })
}

fn decode_cell(cursor: &mut Cursor<'_>, keyspace: KeySpace) -> Result<CellId, CodecError> {
    match cursor.u8()? {
        0 => usize::try_from(cursor.u64()?)
            .map(CellId::Integer)
            .map_err(|_| CodecError::InvalidDropCells {
                keyspace: keyspace.0,
            }),
        1 => {
            let len = usize::from(cursor.u16()?);
            Ok(CellId::Bytes(cursor.take(len)?.into()))
        }
        _ => Err(CodecError::InvalidDropCells {
            keyspace: keyspace.0,
        }),
    }
}

#[cfg(test)]
mod tests;
