//! The committed-prefix witness of one owner stream.
//!
//! A leased frame is acknowledged only after a [`CommitRecord`] covering it is
//! durable at the active tier (design I8). Recovery reads that record back and
//! stops at it (design I9), so a frame whose bytes are CRC-valid on the owner
//! but that no record covers is never adopted, replayed or published.
//!
//! The record is a separate append-only ledger, not a frame: the on-disk frame
//! format is unchanged (design §9). One [`CommitLedger`] exists per owner
//! partition on the coordinator; only the owner worker that owns the release
//! order writes it, and open/recovery reads a second handle of the same file
//! before any worker starts.
//!
//! Record layout (89 bytes, big-endian like the frame headers):
//!
//! ```text
//! magic   [u8; 8]  "THCOMMIT"
//! version u16      2
//! len     u16      72: the payload's length
//! mode    u8       0 witness, 1 contiguous (window 1 at the synchronous tier)
//! payload: epoch u64 || token [u8; 16] || committed_end u64
//!          || frame_count u64 || receipt_digest [u8; 32]
//! crc     u32      CRC-32 of the 85 bytes above
//! ```
//!
//! Mode invariant: a record that was not synced at the tier must never be a
//! bound that could exclude an acknowledged frame. A `contiguous` epoch
//! therefore has no byte cut at all (`witness_end` is `None`): its install
//! record is synced before the first write, but recovery uses the legacy
//! contiguous CRC-valid prefix, which cannot miss an acknowledged frame. A
//! lost ledger also yields no cut, so it likewise falls back to that bound.
//!
//! A crash can only tear the record being appended: earlier records are
//! complete and later ones do not exist. A torn tail is ignored on open and
//! overwritten by the next append; a complete record with a bad CRC is ignored
//! and leaves the previous value for its epoch standing (under-claim, which is
//! safe because that record's frames were never acknowledged). The ledger is
//! monotone per epoch: a record that would lower an epoch's committed end is
//! never written, and recovery takes the highest valid one.

use std::collections::BTreeMap;
use std::io;
use std::io::Write as _;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

const MAGIC: [u8; 8] = *b"THCOMMIT";
const VERSION: u16 = 2;
/// Bytes of one encoded record, header and CRC included.
pub(crate) const RECORD_LEN: usize = 89;
const PAYLOAD_LEN: u16 = 72;
/// The committed prefix is the bound, and every frame below it has a durable
/// record (out-of-order completion possible: window > 1).
pub(crate) const MODE_WITNESS: u8 = 0;
/// Window 1 at the synchronous tier: at most one frame is in flight, so no gap
/// can exist. The install-time record (synced once per extent) names the
/// legacy bound: the owner's contiguous CRC-valid prefix, exactly today's
/// contract. No per-frame ledger record is written, and the record must never
/// be used as a `committed_end` bound that could exclude an acknowledged
/// frame: the contiguous bound is the only safe one for this epoch.
pub(crate) const MODE_CONTIGUOUS: u8 = 1;
/// The ledger is compacted after this many appends: a bounded file is a
/// bounded recovery read, and compaction keeps one record per epoch.
const COMPACT_RECORDS: usize = 1 << 13;

/// One durable commit of an owner extent's prefix.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CommitRecord {
    pub mode: u8,
    pub epoch: u64,
    pub token: [u8; 16],
    /// End of the acknowledged prefix, an absolute WAL offset.
    pub committed_end: u64,
    /// Cumulative receipts at `committed_end`, the same tuple the adoption
    /// proof carries.
    pub frame_count: u64,
    pub receipt_digest: [u8; 32],
}

impl CommitRecord {
    fn encode(self) -> [u8; RECORD_LEN] {
        let mut buffer = [0u8; RECORD_LEN];
        buffer[0..8].copy_from_slice(&MAGIC);
        buffer[8..10].copy_from_slice(&VERSION.to_be_bytes());
        buffer[10..12].copy_from_slice(&PAYLOAD_LEN.to_be_bytes());
        buffer[12] = self.mode;
        let mut at = 13;
        buffer[at..at + 8].copy_from_slice(&self.epoch.to_be_bytes());
        at += 8;
        buffer[at..at + 16].copy_from_slice(&self.token);
        at += 16;
        buffer[at..at + 8].copy_from_slice(&self.committed_end.to_be_bytes());
        at += 8;
        buffer[at..at + 8].copy_from_slice(&self.frame_count.to_be_bytes());
        at += 8;
        buffer[at..at + 32].copy_from_slice(&self.receipt_digest);
        at += 32;
        let crc = crc32fast::hash(&buffer[..at]);
        buffer[at..at + 4].copy_from_slice(&crc.to_be_bytes());
        buffer
    }

    /// `None` for a torn, a corrupt or a foreign-version record.
    fn decode(buffer: &[u8]) -> Option<Self> {
        if buffer.len() != RECORD_LEN
            || buffer[0..8] != MAGIC
            || u16::from_be_bytes([buffer[8], buffer[9]]) != VERSION
            || u16::from_be_bytes([buffer[10], buffer[11]]) != PAYLOAD_LEN
            || !matches!(buffer[12], MODE_WITNESS | MODE_CONTIGUOUS)
        {
            return None;
        }
        let body = RECORD_LEN - 4;
        let expected = u32::from_be_bytes([
            buffer[body],
            buffer[body + 1],
            buffer[body + 2],
            buffer[body + 3],
        ]);
        if crc32fast::hash(&buffer[..body]) != expected {
            return None;
        }
        let mode = buffer[12];
        let mut at = 13;
        let epoch = u64::from_be_bytes(buffer[at..at + 8].try_into().ok()?);
        at += 8;
        let token = <[u8; 16]>::try_from(&buffer[at..at + 16]).ok()?;
        at += 16;
        let committed_end = u64::from_be_bytes(buffer[at..at + 8].try_into().ok()?);
        at += 8;
        let frame_count = u64::from_be_bytes(buffer[at..at + 8].try_into().ok()?);
        at += 8;
        let receipt_digest = <[u8; 32]>::try_from(&buffer[at..at + 32]).ok()?;
        Some(Self {
            mode,
            epoch,
            token,
            committed_end,
            frame_count,
            receipt_digest,
        })
    }
}

/// The per-owner commit ledger. One writer, no lock: the owner worker owns the
/// append order and recovery opens its own read handle before any worker runs.
pub(crate) struct CommitLedger {
    /// `None` in volatile mode: a direct-`Client` test fixture keeps the gate
    /// and the recovery map but writes no file. Production always opens a file
    /// (`remote_db` sets the path before any write).
    file: Option<std::fs::File>,
    path: Option<PathBuf>,
    /// Append offset: the end of the last complete record.
    offset: u64,
    /// Highest valid record per epoch.
    per_epoch: BTreeMap<u64, CommitRecord>,
    since_compact: usize,
}

impl Default for CommitLedger {
    fn default() -> Self {
        Self::volatile()
    }
}

impl CommitLedger {
    /// Open (or create) the ledger at `path` and read every complete record.
    ///
    /// A torn tail is not an error: the bytes after the last complete record
    /// were never durably accepted, and the next append overwrites them.
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let existed = path.exists();
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        // The synchronous tier's first sync must cover the directory entry, not
        // only the record: a record whose name is not durable is gone after a
        // power loss even though its bytes reached the device.
        if !existed && let Some(directory) = path.parent() {
            std::fs::File::open(directory)?.sync_all()?;
        }
        let bytes = std::fs::read(path)?;
        let mut ledger = Self {
            file: Some(file),
            path: Some(path.to_path_buf()),
            offset: 0,
            per_epoch: BTreeMap::new(),
            since_compact: 0,
        };
        let complete = bytes.len() / RECORD_LEN;
        for chunk in bytes.chunks_exact(RECORD_LEN) {
            // A corrupt complete record is ignored: the previous value of its
            // epoch stands, so the prefix can only under-claim.
            if let Some(record) = CommitRecord::decode(chunk) {
                ledger.absorb(record);
            }
        }
        // The append point is the end of the last complete record, so a
        // trailing fragment (a torn append) is overwritten instead of
        // corrupting every record after it.
        ledger.offset = (complete * RECORD_LEN) as u64;
        // A restart must not inherit the growth of previous runs: `since_compact`
        // starts at zero every process, so a database that appends fewer than
        // `COMPACT_RECORDS` records per run would grow without bound. Whenever
        // the file holds more records than there are epochs, rewrite it to the
        // one-per-epoch form. This is the open path, so it may block and sync.
        if complete > ledger.per_epoch.len() {
            ledger.compact_durable(true)?;
        }
        Ok(ledger)
    }

    /// A ledger with the gate and the recovery map but no file. Only a test
    /// fixture that never crashes uses it; every production client opens a
    /// path in `remote_db` before the first write.
    pub(crate) fn volatile() -> Self {
        Self {
            file: None,
            path: None,
            offset: 0,
            per_epoch: BTreeMap::new(),
            since_compact: 0,
        }
    }

    /// Record `record` as committed. The append is a single positioned write;
    /// nothing is durable until [`Self::sync`] returns, so a caller may append
    /// and sync once per release group at the synchronous tier.
    ///
    /// A record that does not advance its epoch is refused and cannot lower the
    /// committed prefix (I10).
    pub(crate) fn append(&mut self, record: CommitRecord) -> io::Result<()> {
        if self
            .per_epoch
            .get(&record.epoch)
            .is_some_and(|current| record.committed_end <= current.committed_end)
        {
            return Ok(());
        }
        if let Some(file) = &self.file {
            file.write_all_at(&record.encode(), self.offset)?;
        }
        self.offset += RECORD_LEN as u64;
        self.since_compact += 1;
        self.absorb(record);
        Ok(())
    }

    /// Make every appended record durable on the storage device. This is the
    /// synchronous tier's extra step; the native tier keeps today's contract
    /// (a page-cache append, no fsync).
    pub(crate) fn sync(&mut self) -> io::Result<()> {
        match &self.file {
            Some(file) => file.sync_data(),
            None => Ok(()),
        }
    }

    /// The highest valid record of `epoch`, when one exists.
    pub(crate) fn durable(&self, epoch: u64) -> Option<CommitRecord> {
        self.per_epoch.get(&epoch).copied()
    }

    /// The replay cut of `epoch`, only when the epoch is a witness epoch. A
    /// contiguous epoch (window 1 at the synchronous tier) deliberately has no
    /// cut: its install record was synced before the first write, but the
    /// record itself must never exclude an acknowledged frame, so recovery
    /// uses the legacy contiguous CRC-valid prefix instead. `None` here also
    /// covers a lost ledger, which must fall back to that same legacy bound.
    pub(crate) fn witness_end(&self, epoch: u64) -> Option<u64> {
        self.per_epoch
            .get(&epoch)
            .filter(|record| record.mode == MODE_WITNESS)
            .map(|record| record.committed_end)
    }

    /// Whether this ledger owns a file. A volatile ledger (a direct-`Client`
    /// test fixture, or the worker after the synchronous witness ledger moved
    /// to its committer) has nothing to sync, so it needs no committer.
    pub(crate) fn is_backed(&self) -> bool {
        self.file.is_some()
    }

    /// The mode of `epoch`'s record, for tests and recovery diagnostics.
    #[cfg(test)]
    pub(crate) fn mode(&self, epoch: u64) -> Option<u8> {
        self.per_epoch.get(&epoch).map(|record| record.mode)
    }

    /// Byte offset the next record is written at, for tests.
    #[cfg(test)]
    pub(crate) fn offset(&self) -> u64 {
        self.offset
    }

    /// Compact the ledger to one record per epoch when it has grown past
    /// [`COMPACT_RECORDS`] appends. `durable` is the tier of the appending
    /// writer: the synchronous tier must fsync the replacement before the
    /// rename; the native tier keeps its page-cache contract and pays no fsync.
    /// A crash at any step leaves either the old file or the atomically
    /// renamed new one.
    pub(crate) fn compact_if_due(&mut self, durable: bool) -> io::Result<()> {
        if self.since_compact < COMPACT_RECORDS {
            return Ok(());
        }
        self.compact_durable(durable)
    }

    /// Drop the records of epochs no longer retained by the control region.
    /// The caller passes the oldest retained fencing generation; a pruned
    /// epoch is never replayed, so its cut has no reader. The rewrite is
    /// durable because it runs on the open path.
    pub(crate) fn retain_from(&mut self, min_epoch: u64) -> io::Result<()> {
        let before = self.per_epoch.len();
        self.per_epoch.retain(|epoch, _| *epoch >= min_epoch);
        if self.per_epoch.len() == before {
            return Ok(());
        }
        self.compact_durable(true)
    }

    /// Rewrite the ledger with the highest record of every epoch, durably.
    #[cfg(test)]
    pub(crate) fn compact(&mut self) -> io::Result<()> {
        self.compact_durable(true)
    }

    fn compact_durable(&mut self, durable: bool) -> io::Result<()> {
        let Some(path) = self.path.clone() else {
            self.since_compact = 0;
            return Ok(());
        };
        let records: Vec<CommitRecord> = self.per_epoch.values().copied().collect();
        let mut temp = path.clone();
        temp.set_extension("log.tmp");
        {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&temp)?;
            for record in &records {
                file.write_all(&record.encode())?;
            }
            if durable {
                file.sync_data()?;
            }
        }
        std::fs::rename(&temp, &path)?;
        if durable && let Some(directory) = path.parent() {
            std::fs::File::open(directory)?.sync_all()?;
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;
        self.file = Some(file);
        self.offset = (records.len() * RECORD_LEN) as u64;
        self.since_compact = 0;
        Ok(())
    }

    fn absorb(&mut self, record: CommitRecord) {
        let entry = self.per_epoch.entry(record.epoch).or_insert(record);
        if record.committed_end > entry.committed_end {
            *entry = record;
        }
    }
}

#[cfg(test)]
#[path = "commit_tests.rs"]
mod commit_tests;
