use crate::index::index_format::Direction;
use crate::wal::position::IndexPosition;
use minibytes::Bytes;
use std::cmp::Ordering;

/// Represents the possible outcomes when looking for the next entry
#[derive(Debug, PartialEq)]
pub enum NextEntryResult<P> {
    /// No entry was found
    NotFound,
    /// A valid entry was found with its key and position
    Found(Bytes, P),
    /// A deleted entry was found that should be skipped
    SkipDeleted(Bytes),
}

/// k-way merge of ordered (key, position) candidates from multiple sources,
/// used by the iterator to walk an LSM level stack (in-memory overlay plus
/// L0, L1, ...).
///
/// Priority ordering is expressed by iteration order: the first source yielded
/// wins ties on equal keys. Typical call sites pass the in-memory overlay
/// first, then L0 (freshest) through older levels — so fresher data shadows
/// staler data, as required by the LSM read semantics.
///
/// - `NotFound`: every source was `None`.
/// - `Found(k, v)`: winning candidate has a valid position.
/// - `SkipDeleted(k)`: winning candidate is a tombstone (`P::INVALID`).
///   Callers advance `prev_key` past `k` and retry — the winning source's
///   tombstone shadows any lower-priority hits at the same key.
pub fn merge_levels_next_entry<P: IndexPosition, I>(
    candidates: I,
    direction: Direction,
) -> NextEntryResult<P>
where
    I: IntoIterator<Item = Option<(Bytes, P)>>,
{
    let mut winner: Option<(Bytes, P)> = None;
    for candidate in candidates {
        let Some((key, pos)) = candidate else {
            continue;
        };
        match &winner {
            None => winner = Some((key, pos)),
            Some((existing_key, _)) => {
                let cmp = key.as_ref().cmp(existing_key.as_ref());
                let replace = match direction {
                    Direction::Forward => cmp == Ordering::Less,
                    Direction::Backward => cmp == Ordering::Greater,
                };
                // On equal keys we keep the first (highest-priority) entry —
                // fresher levels shadow older ones at the same key.
                if replace {
                    winner = Some((key, pos));
                }
            }
        }
    }
    match winner {
        None => NextEntryResult::NotFound,
        Some((key, pos)) => {
            if pos.is_valid() {
                NextEntryResult::Found(key, pos)
            } else {
                NextEntryResult::SkipDeleted(key)
            }
        }
    }
}

#[cfg(test)]
mod tests;
