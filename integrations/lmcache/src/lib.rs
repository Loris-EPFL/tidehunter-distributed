//! LMCache "native connector" backend on the distributed TideHunter engine.

pub mod connector;
pub mod engine;
pub mod profile;
#[cfg(feature = "python")]
mod python;

use tidehunter::key_shape::{KeyShape, KeyType};

/// Bytes of a stored key: the BLAKE2b-256 hash of the LMCache key string.
pub const KEY_BYTES: usize = 32;

/// The keyspace of every database of this backend. A reopen must declare the
/// same shape.
#[must_use]
pub fn key_shape() -> KeyShape {
    KeyShape::new_single(KEY_BYTES, 16, KeyType::uniform(64))
}
