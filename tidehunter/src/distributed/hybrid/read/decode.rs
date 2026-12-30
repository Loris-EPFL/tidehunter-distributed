//! Verifying and decoding one fetched member frame.

use crate::db::decode_record_frame;
use crate::distributed::codec::MEMBER_HEADER_LEN;
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::storage::LocalDbError;
use crate::key_shape::{KeyIndexing, KeyShape, KeySpace, KeySpaceDesc};
use minibytes::Bytes;
use std::io;

/// The key a member must carry.
#[derive(Clone, Copy, Debug)]
pub(in crate::distributed::hybrid) enum MemberKey<K> {
    /// The caller's full key, compared with the member's full key, as native's
    /// record read compares it.
    Full(K),
    /// The index key, for a read that holds no full key (scan, relocation):
    /// the member's key must reduce to it. A hashed keyspace is not checked, as
    /// it would hash every row: as native, the address names the record.
    Indexed(K),
    /// The [`index_key_sum`] of the index key, for a relocation that does not
    /// hold the keys; otherwise as [`Self::Indexed`].
    Summed(u32),
}

/// A short stand-in for a reduced key of keyspace `desc`.
pub(crate) fn index_key_sum(desc: &KeySpaceDesc, index_key: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new_with_initial(u32::from(desc.id().0));
    hasher.update(index_key);
    hasher.finalize()
}

impl<K> MemberKey<K> {
    pub(super) fn map<U>(self, key: impl FnOnce(K) -> U) -> MemberKey<U> {
        match self {
            Self::Full(full) => MemberKey::Full(key(full)),
            Self::Indexed(indexed) => MemberKey::Indexed(key(indexed)),
            Self::Summed(sum) => MemberKey::Summed(sum),
        }
    }
}

impl MemberKey<Bytes> {
    pub(in crate::distributed::hybrid) fn borrowed(&self) -> MemberKey<&[u8]> {
        match self {
            Self::Full(key) => MemberKey::Full(key),
            Self::Indexed(key) => MemberKey::Indexed(key),
            Self::Summed(sum) => MemberKey::Summed(*sum),
        }
    }
}

/// A record's decoded entry (`None` for a tombstone) and its verified CRC.
pub(crate) type SourceRecord = (Option<(Bytes, Bytes)>, u32);

/// The CRC in a record header. Only meaningful for a frame `decode_entry_at`
/// accepted, which refuses one shorter than the header.
pub(super) fn record_crc(frame: &Bytes) -> u32 {
    frame
        .get(4..MEMBER_HEADER_LEN)
        .and_then(|bytes| bytes.try_into().ok())
        .map_or(0, u32::from_be_bytes)
}

/// Verify and decode one member frame for a read of `key`.
///
/// See [`decode_entry_at`] for the checks.
pub(super) fn decode_member(
    shape: &KeyShape,
    ks: KeySpace,
    key: &[u8],
    position: VersionPosition,
    frame: &Bytes,
) -> Result<Option<Bytes>, LocalDbError> {
    decode_entry_at(shape.ks(ks), MemberKey::Full(key), position, frame)
        .map(|entry| entry.map(|(_, value)| value))
}

/// Verify one member frame and return the member's full key with its value.
/// `Ok(None)` is a tombstone, or for [`MemberKey::Full`] a member of another
/// full key with the same index key, which native's record read answers absent.
///
/// The frame is a `Bytes` so the entry handed to the native decoder is a slice
/// of it: the returned key and value share the fetched allocation and no payload
/// byte is copied on a read.
///
/// Where the frame comes from, and what keeping a slice of it costs, is
/// documented once on [`ValueReader::fetch`].
///
/// The frame is the record `[entry length u32][CRC-32 of the entry][native
/// entry]`. As native, it is trusted when the length the position names, the
/// header length and the CRC agree and the entry carries the key: an address
/// names one record, never reused. A late zeroed page fails the first two.
pub(in crate::distributed::hybrid) fn decode_entry_at(
    desc: &KeySpaceDesc,
    expected: MemberKey<&[u8]>,
    position: VersionPosition,
    frame: &Bytes,
) -> Result<Option<(Bytes, Bytes)>, LocalDbError> {
    let header = frame
        .get(..MEMBER_HEADER_LEN)
        .ok_or_else(|| member_error(position, "member frame shorter than its header"))?;
    let declared = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let crc = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
    let len = MEMBER_HEADER_LEN + declared;
    // A large record's position bounds its length, so the fetched bytes may
    // run past it by at most `LEN_SLACK`.
    let agrees = match position.exact_len() {
        Some(exact) => frame.len() == exact as usize && len == frame.len(),
        None => len <= frame.len() && position.names_len(len),
    };
    if !agrees {
        return Err(member_error(
            position,
            "member frame length disagrees with its position or header",
        ));
    }
    let payload = frame.slice(MEMBER_HEADER_LEN..len);
    if crc32fast::hash(&payload) != crc {
        return Err(member_error(position, "member record CRC mismatch"));
    }
    // A decode failure is a content failure, whatever the native decoder's own
    // error kind: mark it `InvalidData` so the value path never retries it.
    let (key, value) = decode_record_frame(payload).map_err(|error| {
        LocalDbError::with_kind(io::ErrorKind::InvalidData, format!("{error:?}"))
    })?;
    // An index key is already reduced, so only the member's key is reduced:
    // never both sides.
    let named = match expected {
        MemberKey::Full(full) => key.as_ref() == full,
        MemberKey::Indexed(indexed) => {
            matches!(desc.key_indexing(), KeyIndexing::Hash)
                || desc.reduce_key(&key).as_ref() == indexed
        }
        MemberKey::Summed(sum) => {
            matches!(desc.key_indexing(), KeyIndexing::Hash)
                || index_key_sum(desc, &desc.reduce_key(&key)) == sum
        }
    };
    if named {
        return Ok(value.map(|value| (key, value)));
    }
    match expected {
        // Another full key under the same index key: the keys are hashed only
        // on this path.
        MemberKey::Full(full) if desc.reduce_key(&key) == desc.reduce_key(full) => Ok(None),
        _ => Err(member_error(
            position,
            "member entry names another key than the index asked for",
        )),
    }
}

/// Error for a member frame that does not match the position that names it.
///
/// The suffix names the check, because a length disagreement, a record CRC
/// mismatch and a key mismatch are different findings.
pub(super) fn member_error(position: VersionPosition, what: &str) -> LocalDbError {
    // `InvalidData` is the value path's marker for "the local member check
    // rejected these bytes": `retryable_read_error` uses it so a corrupted or
    // substituted member is never retried.
    LocalDbError::with_kind(
        io::ErrorKind::InvalidData,
        format!(
            "{what}: version {}:{} member {} (member frame check)",
            position.batch().epoch,
            position.batch().sequence,
            position.operation_index(),
        ),
    )
}
