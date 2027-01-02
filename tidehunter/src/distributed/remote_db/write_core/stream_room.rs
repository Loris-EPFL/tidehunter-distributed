//! Room left in each owner's serving stream.
//!
//! A stream ends at [`MAX_STREAM_END`] bytes and holds at most
//! [`MAX_UNRETIRED_FILES_PER_OWNER`] unretired WAL files. An owner refuses an
//! extent past either limit, and a refused extent fails the database. With an
//! RDMA device budget, a stream is also held to the subsystem controllers the
//! device has room for, counted from its oldest unretired file: retired
//! subsystems give theirs back. New batches therefore stop going to an owner a
//! reserve before its limits.
//!
//! Every value here is a hint that publishes no other data, so all accesses
//! are `Relaxed` and the reserve covers a stale read; the one exception is
//! `OwnerStream::first_file`, which moves a window because controllers were
//! released.

use crate::distributed::nvmeof::MAX_UNRETIRED_FILES_PER_OWNER;
use crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM;
use crate::distributed::storage::MAX_STREAM_END;
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};

pub(in crate::distributed::remote_db) struct StreamRoom {
    owners: Box<[OwnerStream]>,
    wal_file_bytes: u64,
    /// Bytes that batches already admitted may still need.
    reserve: AtomicU64,
    byte_limit: AtomicU64,
    file_limit: AtomicU64,
    /// The bytes of the subsystems whose controllers one writer can hold under
    /// the RDMA budget; `u64::MAX` without one.
    controller_window: AtomicU64,
}

/// The limit a stream is full at.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::distributed::remote_db) enum Full {
    /// [`MAX_STREAM_END`], or the RDMA controller window below it.
    Bytes,
    /// Unretired WAL files.
    Files,
}

#[derive(Default)]
struct OwnerStream {
    /// Files of the serving stream retired so far.
    retired_files: AtomicU64,
    /// Index of the oldest unretired file of the serving stream.
    first_file: AtomicU64,
    warned: AtomicBool,
}

impl StreamRoom {
    pub(in crate::distributed::remote_db) fn new(
        owners: usize,
        wal_file_bytes: u64,
        reserve: u64,
        controller_window: u64,
    ) -> Self {
        Self {
            owners: (0..owners).map(|_| OwnerStream::default()).collect(),
            wal_file_bytes,
            reserve: AtomicU64::new(reserve),
            byte_limit: AtomicU64::new(MAX_STREAM_END),
            file_limit: AtomicU64::new(MAX_UNRETIRED_FILES_PER_OWNER),
            controller_window: AtomicU64::new(controller_window),
        }
    }

    fn controller_bound(&self) -> bool {
        self.controller_window.load(Relaxed) < MAX_STREAM_END
    }

    /// Where the byte use of `stream` counts from and where it ends. Under an
    /// RDMA budget the writer and the reads hold controllers of the subsystems
    /// from the oldest unretired file on, so the end moves up as retirement
    /// frees the older ones; without one it is 0 and the byte limit.
    fn window(&self, stream: &OwnerStream) -> (u64, u64) {
        let limit = self.byte_limit.load(Relaxed);
        let window = self.controller_window.load(Relaxed);
        if window >= MAX_STREAM_END {
            return (0, limit);
        }
        // Acquire pairs with `retired`: a writer let into a further subsystem
        // sees that the controllers behind it were released.
        let first = stream.first_file.load(Acquire) / FILES_PER_SUBSYSTEM * FILES_PER_SUBSYSTEM;
        let start = first.saturating_mul(self.wal_file_bytes).min(limit);
        (start, start.saturating_add(window).min(limit))
    }

    /// The refusal of a batch that no owner has room for, naming the limit the
    /// last of them hit.
    pub(in crate::distributed::remote_db) fn full_error(&self, hit: Full) -> &'static str {
        if hit == Full::Bytes && self.controller_bound() {
            "every owner WAL stream is at the RDMA controller limit of this device, counted from \
             its oldest unretired file; relocation frees files, a reopen starts new streams, larger \
             wal_file_bytes or fewer owners per device raise the limit"
        } else {
            "every owner WAL stream is full; relocation frees files, a reopen starts new streams"
        }
    }

    /// The limit for which the stream of `owner`, granted up to `granted_end`,
    /// takes no more batches, if any. `cold` batches (relocation copies, cell
    /// drops) free space and keep only half the reserve. Warns once at 90
    /// percent of the byte limit or 80 percent of the file limit.
    pub(in crate::distributed::remote_db) fn full(
        &self,
        owner: usize,
        granted_end: u64,
        cold: bool,
    ) -> Option<Full> {
        let stream = self.owners.get(owner)?;
        let reserve = self.reserve.load(Relaxed);
        // What admitted writes may still add past `granted_end`.
        let in_flight = reserve / 4;
        let reserve = reserve >> u32::from(cold);
        let (start, byte_limit) = self.window(stream);
        let span = byte_limit - start;
        let file_limit = self.file_limit.load(Relaxed);
        // As for files below: under a small limit the reserve alone would
        // refuse every batch. It never drops below what is in flight.
        let end = granted_end.saturating_add(reserve.min(span / 4).max(in_flight));
        // With small files the reserve alone would fill the file limit, so it
        // counts for at most a quarter of it.
        let files = granted_end
            .div_ceil(self.wal_file_bytes)
            .saturating_add(reserve.div_ceil(self.wal_file_bytes).min(file_limit / 4))
            .saturating_sub(stream.retired_files.load(Relaxed));
        let bytes_high = end.saturating_sub(start) > span / 10 * 9;
        if (bytes_high || files.saturating_mul(5) > file_limit.saturating_mul(4))
            && !stream.warned.load(Relaxed)
            && !stream.warned.swap(true, Relaxed)
        {
            let remedy = if self.controller_bound() && bytes_high {
                "the byte limit is the RDMA controller limit; relocation frees files, a reopen \
                 starts a new stream"
            } else {
                "relocation frees files, a reopen starts a new stream"
            };
            eprintln!(
                "warning: the WAL stream of owner {owner} is nearly full ({end} of {byte_limit} \
                 bytes, {files} of {file_limit} unretired files); {remedy}"
            );
        }
        if end > byte_limit {
            Some(Full::Bytes)
        } else {
            (files > file_limit).then_some(Full::Files)
        }
    }

    /// The percent of the byte limit that the stream of `owner`, granted up to
    /// `granted_end`, used.
    pub(in crate::distributed::remote_db) fn used_percent(
        &self,
        owner: usize,
        granted_end: u64,
    ) -> u64 {
        let Some(stream) = self.owners.get(owner) else {
            return 0;
        };
        let (start, end) = self.window(stream);
        granted_end.saturating_sub(start) / ((end - start) / 100).max(1)
    }

    /// Records that `files` files of the serving stream of `owner` are retired
    /// and that `first_file` is the oldest one that is not.
    pub(in crate::distributed::remote_db) fn retired(
        &self,
        owner: usize,
        files: u64,
        first_file: u64,
    ) {
        if let Some(stream) = self.owners.get(owner) {
            stream.retired_files.fetch_max(files, Relaxed);
            // Release: after the grants of the retired files were dropped.
            stream.first_file.fetch_max(first_file, Release);
        }
    }
}

#[cfg(test)]
mod test_access;
