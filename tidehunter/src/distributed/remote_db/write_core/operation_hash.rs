//! Hashing for the coordinator's maps keyed by operation id, which a put probes
//! several times.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};

/// 2^64 divided by the golden ratio, odd: the Fibonacci hashing multiplier.
const MULTIPLIER: u64 = 0x9e37_79b9_7f4a_7c15;

/// A seeded folded-multiply hash for `[u8; 16]` operation ids. Ids are
/// `epoch || counter`, so they need mixing, but not the flood resistance of
/// SipHash: they come from the database's own writers. Maps keyed by user keys
/// keep `RandomState`.
///
/// Each instance draws its own seed, so a shard choice and the map inside that
/// shard do not agree on the bits they use.
#[derive(Clone, Copy, Debug)]
pub(in crate::distributed::remote_db) struct OperationState {
    seed: u64,
}

impl OperationState {
    pub(in crate::distributed::remote_db) fn new() -> Self {
        Self {
            seed: RandomState::new().hash_one(MULTIPLIER),
        }
    }
}

impl BuildHasher for OperationState {
    type Hasher = OperationHasher;

    fn build_hasher(&self) -> OperationHasher {
        OperationHasher(self.seed)
    }
}

pub(in crate::distributed::remote_db) struct OperationHasher(u64);

impl Hasher for OperationHasher {
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.write_u64(u64::from_le_bytes(word));
        }
    }

    /// Folds the 128-bit product, so high input bits reach the low output bits
    /// that pick a shard and a bucket.
    #[allow(clippy::cast_possible_truncation)]
    fn write_u64(&mut self, word: u64) {
        let product = u128::from(self.0 ^ word) * u128::from(MULTIPLIER);
        self.0 = product as u64 ^ (product >> 64) as u64;
    }

    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

#[cfg(test)]
mod tests;
