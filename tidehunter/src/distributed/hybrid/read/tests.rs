//! Tests for the hybrid value path: bounded retry, identity-keyed cache and
//! member integrity.
//!
//! These are the acceptance tests that need no engine: the retry policy, the
//! identity-keyed cache (a relocated position keeps its cache entry), the CRC
//! check over the fetched member and the native key binding behind it. The crash-cut test
//! for a held latch and the end-to-end count of re-resolves belong to the
//! snapshot and golden suites, which own a real engine and a crash hook.

use super::decode::member_error;
use super::*;
use crate::crc::CrcFrame;
use crate::db::WalEntry;
use crate::distributed::remote_db::read_cache::ReadCache;
use crate::distributed::types::BatchVersion;
use crate::index::position::IndexPosition;
use crate::key_shape::{KeyIndexing, KeyShapeBuilder, KeySpaceConfig, KeyType};
use std::io;

mod access;

/// A one-keyspace shape; `ordinary_application_data` is the uniform keyspace
/// the Sui crosswalk uses for user data.
fn shape() -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("ordinary_application_data", 1, 1, KeyType::uniform(1));
    builder.build()
}

fn keyspace(shape: &KeyShape) -> KeySpace {
    shape
        .iter_ks()
        .next()
        .expect("the shape has one keyspace")
        .id()
}

/// A position at `batch`/`operation_index` naming `address` with `crc`.
fn position(epoch: u64, sequence: u64, address: u64) -> VersionPosition {
    VersionPosition::from_parts(BatchVersion { epoch, sequence }, 0, address, 64, 0)
        .expect("valid test position")
}

/// A position naming exactly `frame`, as the index names a record.
fn position_of(frame: &[u8]) -> VersionPosition {
    let len = u32::try_from(frame.len()).expect("a test frame fits a position");
    VersionPosition::from_parts(
        BatchVersion {
            epoch: 1,
            sequence: 1,
        },
        0,
        4096,
        len,
        0,
    )
    .expect("valid test position")
}

/// One member frame `[length][crc][entry]` holding a put of `key`/`value`.
fn member_frame(shape: &KeyShape, key: &[u8], value: &[u8]) -> Bytes {
    let entry = WalEntry::Record(
        keyspace(shape),
        Bytes::copy_from_slice(key),
        Bytes::copy_from_slice(value),
        false,
    );
    Bytes::copy_from_slice(CrcFrame::new(&entry).as_ref())
}

/// One member frame `[length][crc][entry]` holding a delete of `key`.
fn tombstone_frame(shape: &KeyShape, key: &[u8]) -> Bytes {
    let entry = WalEntry::Remove(keyspace(shape), Bytes::copy_from_slice(key));
    Bytes::copy_from_slice(CrcFrame::new(&entry).as_ref())
}

/// The checks of a scan or relocation read, which hold the index key only.
fn decode_member_entry(
    shape: &KeyShape,
    ks: KeySpace,
    indexed_key: &[u8],
    position: VersionPosition,
    frame: &Bytes,
) -> Result<Option<(Bytes, Bytes)>, LocalDbError> {
    decode_entry_at(
        shape.ks(ks),
        MemberKey::Indexed(indexed_key),
        position,
        frame,
    )
}

/// The one failure a re-resolve can repair: the owner reports ENOENT for a
/// member whose file is gone.
fn retired() -> LocalDbError {
    LocalDbError::with_kind(io::ErrorKind::NotFound, "member file is gone")
}

/// A keyspace whose index holds only the first four bytes of an eight-byte key
/// (`Reduction`), the shape Sui's reduced and hash keyspaces take: the index key
/// is already reduced, so it differs from the member's full key.
fn reduced_shape() -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config_indexing(
        "reduced",
        KeyIndexing::key_reduction(8, 0..4),
        1,
        KeyType::uniform(1),
        KeySpaceConfig::default(),
    );
    builder.build()
}

/// A keyspace indexed by a hash of the key. `Reduction(8, 0..4)` is idempotent
/// (`reduce(reduce(k)) == reduce(k)`), so it cannot tell a double reduction from
/// a single one; only a hash can. It is also the keyspace for which native's
/// `need_check_index_key()` is false, so it distinguishes that rule too.
fn hashed_shape() -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config_indexing(
        "hashed",
        KeyIndexing::hash(),
        1,
        KeyType::uniform(1),
        KeySpaceConfig::default(),
    );
    builder.build()
}

/// A record around raw entry bytes, with its length and CRC.
fn raw_member_frame(payload: &[u8]) -> Bytes {
    let mut frame = Vec::with_capacity(MEMBER_HEADER_LEN + payload.len());
    frame.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(&crc32fast::hash(payload).to_be_bytes());
    frame.extend_from_slice(payload);
    Bytes::copy_from_slice(&frame)
}
