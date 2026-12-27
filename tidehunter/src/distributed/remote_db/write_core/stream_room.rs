//! Room left in each owner's serving stream.
//!
//! A stream ends at [`MAX_STREAM_END`] bytes and holds at most
//! [`MAX_UNRETIRED_FILES_PER_OWNER`] unretired WAL files. An owner refuses an
//! extent past either limit, and a refused extent fails the database. With an
//! RDMA device budget, a stream also ends where the writer could connect no
//! further subsystem controller, which would fail the database too. New
//! batches therefore stop going to an owner a reserve before its limits.
//!
//! Every value here is a hint that publishes no other data, so all accesses
//! are `Relaxed`; the reserve covers a stale read.

use crate::distributed::nvmeof::MAX_UNRETIRED_FILES_PER_OWNER;
use crate::distributed::storage::MAX_STREAM_END;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

pub(in crate::distributed::remote_db) struct StreamRoom {
    owners: Box<[OwnerStream]>,
    wal_file_bytes: u64,
    /// Bytes that batches already admitted may still need.
    reserve: AtomicU64,
    byte_limit: AtomicU64,
    file_limit: AtomicU64,
    /// `byte_limit` comes from the RDMA controller budget.
    controller_bound: bool,
}

/// The limit a stream is full at.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::distributed::remote_db) enum Full {
    /// [`MAX_STREAM_END`], or the RDMA controller limit below it.
    Bytes,
    /// Unretired WAL files.
    Files,
}

#[derive(Default)]
struct OwnerStream {
    /// Files of the serving stream retired so far.
    retired_files: AtomicU64,
    warned: AtomicBool,
}

impl StreamRoom {
    pub(in crate::distributed::remote_db) fn new(
        owners: usize,
        wal_file_bytes: u64,
        reserve: u64,
        controller_end: u64,
    ) -> Self {
        Self {
            owners: (0..owners).map(|_| OwnerStream::default()).collect(),
            wal_file_bytes,
            reserve: AtomicU64::new(reserve),
            byte_limit: AtomicU64::new(MAX_STREAM_END.min(controller_end)),
            file_limit: AtomicU64::new(MAX_UNRETIRED_FILES_PER_OWNER),
            controller_bound: controller_end < MAX_STREAM_END,
        }
    }

    /// The refusal of a batch that no owner has room for, naming the limit the
    /// last of them hit.
    pub(in crate::distributed::remote_db) fn full_error(&self, hit: Full) -> &'static str {
        if hit == Full::Bytes && self.controller_bound {
            "every owner WAL stream is at the RDMA controller limit of this device; a reopen \
             starts new streams, larger wal_file_bytes or fewer owners per device raise the limit"
        } else {
            "every owner WAL stream is full; relocation frees files, a reopen starts new streams"
        }
    }

    /// The limit for which the stream of `owner`, granted up to `granted_end`,
    /// takes no more batches, if any. `cold` batches (relocation copies, cell
    /// drops) free space and keep only half the reserve. Warns once at 80
    /// percent of a limit.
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
        let byte_limit = self.byte_limit.load(Relaxed);
        let file_limit = self.file_limit.load(Relaxed);
        // As for files below: under a small limit the reserve alone would
        // refuse every batch. It never drops below what is in flight.
        let end = granted_end.saturating_add(reserve.min(byte_limit / 4).max(in_flight));
        // With small files the reserve alone would fill the file limit, so it
        // counts for at most a quarter of it.
        let files = granted_end
            .div_ceil(self.wal_file_bytes)
            .saturating_add(reserve.div_ceil(self.wal_file_bytes).min(file_limit / 4))
            .saturating_sub(stream.retired_files.load(Relaxed));
        if (end > byte_limit / 5 * 4 || files.saturating_mul(5) > file_limit.saturating_mul(4))
            && !stream.warned.load(Relaxed)
            && !stream.warned.swap(true, Relaxed)
        {
            let remedy = if self.controller_bound && end > byte_limit / 5 * 4 {
                "the byte limit is the RDMA controller limit; a reopen starts a new stream"
            } else {
                "relocation frees files, a reopen starts a new stream"
            };
            eprintln!(
                "warning: the WAL stream of owner {owner} is 80 percent full ({end} of \
                 {byte_limit} bytes, {files} of {file_limit} unretired files); {remedy}"
            );
        }
        if end > byte_limit {
            Some(Full::Bytes)
        } else {
            (files > file_limit).then_some(Full::Files)
        }
    }

    /// Whether the stream of `owner`, granted up to `granted_end`, is past half
    /// of its byte or file limit.
    pub(in crate::distributed::remote_db) fn past_half(
        &self,
        owner: usize,
        granted_end: u64,
    ) -> bool {
        let Some(stream) = self.owners.get(owner) else {
            return false;
        };
        let files = granted_end
            .div_ceil(self.wal_file_bytes)
            .saturating_sub(stream.retired_files.load(Relaxed));
        granted_end > self.byte_limit.load(Relaxed) / 2 || files > self.file_limit.load(Relaxed) / 2
    }

    /// Records that `files` files of the serving stream of `owner` are retired.
    pub(in crate::distributed::remote_db) fn retired(&self, owner: usize, files: u64) {
        if let Some(stream) = self.owners.get(owner) {
            stream.retired_files.fetch_max(files, Relaxed);
        }
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn set_limits_for_test(
        &self,
        byte_limit: u64,
        file_limit: u64,
        reserve: u64,
    ) {
        self.byte_limit.store(byte_limit, Relaxed);
        self.file_limit.store(file_limit, Relaxed);
        self.reserve.store(reserve, Relaxed);
    }
}
