//! The deterministic routing hash of the read cache shards.

#[cfg(test)]
mod tests;

/// Deterministic 64-bit routing hash: FNV-1a over explicit little-endian
/// bytes, then the murmur3 finalizer so every output bit depends on every
/// input bit and the low bits are usable as a power-of-two mask.
///
/// Never `RandomState`: routing must be reproducible across runs and nodes.
/// The shard map is in-memory only. No persisted format depends on this hash
/// or on the shard count.
pub(crate) struct StableHasher(u64);

impl StableHasher {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;

    pub(crate) fn new() -> Self {
        Self(Self::OFFSET)
    }

    pub(crate) fn bytes(mut self, bytes: &[u8]) -> Self {
        for &byte in bytes {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(Self::PRIME);
        }
        self
    }

    pub(crate) fn finish(self) -> u64 {
        let mut hash = self.0;
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        hash ^ (hash >> 33)
    }
}
