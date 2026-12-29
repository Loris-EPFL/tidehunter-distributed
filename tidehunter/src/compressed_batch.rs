//! Compressed write-batch payload.
//!
//! A single `WriteBatch::commit()` writes one `WalEntry::CompressedBatch` to the
//! WAL. All large-table entries in the batch share the same `WalPosition` (the
//! position of the compressed entry). On point lookups the reader knows the key
//! it wants, decompresses the batch, and linear-scans for a matching record.
//! Tombstones inside a batch are visited during WAL replay only — they are
//! never targets of point reads.
//!
//! Inner uncompressed layout:
//! ```text
//! u32 count
//! per entry:
//!   u32 entry_len
//!   bytes (WalEntry-encoded; see WalEntry::write_into_bytes)
//! ```
//! Inner entries reuse the existing `WalEntry` wire format; only the
//! `Record(_, _, _, false)` and `Remove` variants ever appear here because
//! that's all `WriteBatch` produces.
use crate::crc::IntoBytesFixed;
use crate::db::WalEntry;
use crate::key_shape::KeySpace;
use bytes::{Buf, BufMut, BytesMut};
use minibytes::Bytes;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[repr(u8)]
pub enum BatchCodec {
    Lz4 = 1,
}

impl BatchCodec {
    pub(crate) fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Lz4,
            other => panic!("Unknown compressed-batch codec byte {other} in WAL"),
        }
    }
}

/// On-the-wire body of a `WalEntry::CompressedBatch`. Owns the already-compressed
/// payload (so the surrounding WAL frame can be sized before being placed).
#[doc(hidden)] // Used by tools/tideconsole for WAL compression estimation
pub struct CompressedBatch {
    pub codec: BatchCodec,
    pub uncompressed_len: u32,
    pub body: Bytes,
}

/// Helper for the read paths: if `entry` is a `WalEntry::CompressedBatch`,
/// reassemble its body view and decompress. Returns `None` otherwise — caller
/// can fall through to the per-record `WalEntry::Record(..)` arm.
pub(crate) fn decompress_wal_entry(entry: WalEntry) -> Option<Bytes> {
    if let WalEntry::CompressedBatch(codec, uncompressed_len, body) = entry {
        Some(
            CompressedBatch {
                codec,
                uncompressed_len,
                body,
            }
            .decompress(),
        )
    } else {
        None
    }
}

impl CompressedBatch {
    #[doc(hidden)] // Used by tools/tideconsole for WAL compression estimation
    pub fn encode(entries: &[WalEntry], codec: BatchCodec) -> Self {
        let mut buf = BytesMut::new();
        buf.put_u32(entries.len() as u32);
        for e in entries {
            let entry_len = e.len();
            buf.put_u32(entry_len as u32);
            e.write_into_bytes(&mut buf);
        }
        let uncompressed_len = buf.len() as u32;
        let raw_body: bytes::Bytes = buf.into();
        let body: Bytes = match codec {
            BatchCodec::Lz4 => bytes::Bytes::from(lz4_flex::compress(&raw_body)).into(),
        };
        Self {
            codec,
            uncompressed_len,
            body,
        }
    }

    /// Decompress the body into an owned buffer suitable for repeated scanning.
    pub(crate) fn decompress(&self) -> Bytes {
        match self.codec {
            BatchCodec::Lz4 => {
                let out = lz4_flex::decompress(&self.body, self.uncompressed_len as usize)
                    .expect("CompressedBatch decompression failed");
                bytes::Bytes::from(out).into()
            }
        }
    }
}

/// Iterator over the inner `WalEntry`s of a decompressed batch body. Each
/// yielded entry's payload is a zero-copy slice into the buffer.
pub(crate) struct InnerIter {
    data: Bytes,
    offset: usize,
    remaining: u32,
}

impl InnerIter {
    pub(crate) fn new(decompressed: Bytes) -> Self {
        let count = (&decompressed[..]).get_u32();
        Self {
            data: decompressed,
            offset: 4,
            remaining: count,
        }
    }
}

impl Iterator for InnerIter {
    type Item = WalEntry;
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        let mut hdr = &self.data[self.offset..];
        let entry_len = hdr.get_u32() as usize;
        let entry_start = self.offset + 4;
        let entry_end = entry_start + entry_len;
        let entry_bytes = self.data.slice(entry_start..entry_end);
        self.offset = entry_end;
        Some(WalEntry::from_bytes(entry_bytes))
    }
}

/// Linear-scan the decompressed body for a record matching `(target_ks, target_key)`.
///
/// Returns the value bytes if found. Tombstones for `target_key` are ignored —
/// point lookups never see them because the index removes the entry on a
/// tombstone batch commit. Batch dedup at write time guarantees at most one
/// matching record per `(target_ks, target_key)`.
///
/// The returned `Bytes` is detached from `decompressed` — see `find_record_by`
/// for the rationale.
pub(crate) fn find_record(
    decompressed: &Bytes,
    target_ks: KeySpace,
    target_key: &[u8],
) -> Option<Bytes> {
    find_record_by(decompressed, target_ks, |k| k == target_key).map(|(_, v)| v)
}

/// Linear-scan with a custom key matcher. Used by the iterator and relocation
/// paths, which only have the *indexed* (possibly reduced) key — they supply a
/// closure that re-derives the indexed key from each candidate's full key and
/// compares it to the target. Batch dedup at write time guarantees at most one
/// matching record per indexed key.
///
/// Returned `(key, value)` bytes are detached from `decompressed`: callers
/// stash them in long-lived structures (LRU cache, relocation batches), and a
/// zero-copy slice would pin the multi-MB decompressed buffer behind a small
/// key/value pair via its Arc owner.
pub(crate) fn find_record_by<F>(
    decompressed: &Bytes,
    target_ks: KeySpace,
    mut matches: F,
) -> Option<(Bytes, Bytes)>
where
    F: FnMut(&[u8]) -> bool,
{
    for entry in InnerIter::new(decompressed.clone()) {
        if let WalEntry::Record(ks, key, value, _) = entry
            && ks == target_ks
            && matches(key.as_ref())
        {
            return Some((key.into_owned(), value.into_owned()));
        }
    }
    None
}

#[cfg(test)]
mod tests;
