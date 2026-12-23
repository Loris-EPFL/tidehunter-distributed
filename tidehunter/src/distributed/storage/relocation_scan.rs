//! R1 relocation scan (CAPACITY-R0-R1.md §5): one bounded metadata page of
//! original WAL batches of one stream, active or sealed, in file order.
//!
//! The page names every complete batch that starts in `[from, end)`,
//! including batches without a put (they still order Stop against other
//! streams), and every put member with its exact index position and reduced
//! key. Groups are read whole, so the cursor can pass `end`. No payload is
//! copied into the page: the coordinator reads a callback's value at its
//! position through the ordinary position read. Recovery replay stays
//! sealed-only.
//!
//! A pass without a relocation filter runs no callback, so it asks with its
//! scan cut: the page then names only the first batch at or above the cut,
//! without its puts.
//!
//! A reply holds at most one TCP frame: a page that does not fit ends between
//! batches or between the puts of one, and its cursor names the rest, as a
//! replay page does.
//!
//! The position is an owner-side full-address DTO ([`OwnerPosition`]): the
//! owner has no location table, so it carries `(partition, generation)`
//! directly and the coordinator translates it at the boundary. The copy ladder
//! re-points positions taken from the index view and compares each copy with
//! the CRC of the record it verified.
//!
//! The scan reads only bytes the owner already adopted (`end` at or below the
//! adopted end), so it never races a leased write; a corrupt group below that
//! end is an error, never an end of history.
use super::wal_replay::{FRAME_BOUNDARY, ReplayStart, StartProof};
use super::*;
use crate::distributed::types::OwnerPosition;
use minibytes::Bytes;

/// One put member of a scanned batch: its keyspace, index position and reduced
/// key.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RelocationPut {
    pub keyspace: u8,
    /// Crate-internal: the owner-side full-address position; the coordinator
    /// translates it to a `VersionPosition` at the boundary.
    pub(crate) position: OwnerPosition,
    pub reduced_key: Bytes,
}

/// One original batch in stream order. `puts` keeps member order.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RelocationBatch {
    pub version: BatchVersion,
    pub address: PhysicalValueAddress,
    pub puts: Vec<RelocationPut>,
}

/// Where a relocation page starts: the group frame at WAL offset `offset`,
/// after `batches` of its batches and `puts` puts of the next batch. Both
/// counts are zero at a frame boundary.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct RelocationCursor {
    pub offset: u64,
    pub batches: u32,
    pub puts: u32,
}

impl RelocationCursor {
    pub(crate) fn at(offset: u64) -> Self {
        Self {
            offset,
            batches: 0,
            puts: 0,
        }
    }

    /// Inside a group frame, so the reply that names it ends inside a page.
    pub(crate) fn is_split(self) -> bool {
        self.batches != 0 || self.puts != 0
    }
}

/// Wire bytes of a page reply besides its batches (fixed-width encoding):
/// envelope, tags, start, adopted end, batch count and cursor.
const REPLY_BYTES: usize = 128;
/// Wire bytes of a batch besides its puts: version, address and put count.
const BATCH_BYTES: usize = 48;
/// Wire bytes of a put besides its reduced key: keyspace, position and key
/// length.
const PUT_BYTES: usize = 53;

/// One page of the relocation scan.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct RelocationPage {
    /// First offset at or after the requested start that is not inside a
    /// retired interval: the stream's oldest unretired position at `from`.
    pub start: u64,
    /// Adopted end of the stream when the page was taken. Below the requested
    /// end the page is empty and the coordinator retries later.
    pub available_end: u64,
    pub batches: Vec<RelocationBatch>,
    /// Next cursor, or `None` once `end` is reached.
    pub next: Option<RelocationCursor>,
}

impl PartitionLog {
    /// Metadata of the complete batches in `[from, end)`, at most `max_bytes`
    /// of reply (one put at least). `end` must not
    /// exceed the adopted end; otherwise the page is empty with the current
    /// `available_end`, a deferral and not an error. A deferred page raises a
    /// barrier demand so the syncer's adoption publishes leased bytes above
    /// the adopted end before it persists. Takes `state` only to copy the
    /// root and adopted end; reads and decoding run without it.
    pub fn relocation_page(
        &self,
        from: RelocationCursor,
        end: u64,
        cut: Option<BatchVersion>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<RelocationPage, StorageError> {
        let (available_end, root) = {
            let state = self.state.lock();
            if state.poison.is_some() {
                return Err(StorageError::Poisoned);
            }
            (state.appended_end, state.wal_root.clone())
        };
        let mut start = from.offset;
        while start < end {
            let file_start = start / self.config().wal_file_bytes * self.config().wal_file_bytes;
            // The WAL root is the only retirement record; no root, none retired.
            let skip = root
                .as_deref()
                .and_then(|root| root.retired.skip_end(file_start));
            match skip {
                Some(skip) => start = skip.min(end),
                None => break,
            }
        }
        if end > available_end {
            // The cut is above the adopted end: leased bytes become visible
            // in `appended_end` only when the syncer's adoption publishes
            // them. Raise a barrier demand so the serving round adopts before
            // it persists; the coordinator's next poll then sees the fresh
            // end. Memory-only: this worker runs no file I/O, and a failed or
            // ended frontier leaves the page deferred as before.
            if let Some(frontier) = self.frontier.get() {
                let _ = frontier.request_barrier_sync();
            }
            return Ok(RelocationPage {
                start,
                available_end,
                batches: Vec::new(),
                next: Some(from),
            });
        }
        if let Some(cut) = cut {
            let (batches, next) = self.cut_page(
                cut,
                from.offset,
                end,
                available_end,
                root.as_deref(),
                limit,
                max_bytes,
            )?;
            return Ok(RelocationPage {
                start,
                available_end,
                batches,
                next: next.map(RelocationCursor::at),
            });
        }
        // `end` is a coverage requirement, not a frame bound: a receipt end
        // can lie inside its group frame. Read every group that starts below
        // `end` whole, up to the adopted end, and name only its batches that
        // start below `end`.
        let page = self.replay_groups(
            ReplayStart {
                at: from.offset,
                end,
                proof: StartProof::Walk,
                live: self.live_stream,
            },
            available_end,
            root.as_deref(),
            None,
            limit,
            max_bytes,
        )?;
        if from.is_split()
            && page
                .groups
                .first()
                .is_none_or(|group| group.position.offset() != from.offset)
        {
            return Err(StorageError::Invalid(
                "relocation cursor names no group frame",
            ));
        }
        let shape = self.shape.load();
        let mut room = max_bytes.saturating_sub(REPLY_BYTES);
        let mut batches: Vec<RelocationBatch> =
            Vec::with_capacity(page.groups.iter().map(|g| g.receipts.len()).sum());
        let mut next = page.next.map(RelocationCursor::at);
        'page: for decoded in &page.groups {
            let offset = decoded.position.offset();
            let (skipped, mut sent) = if offset == from.offset {
                (from.batches, from.puts)
            } else {
                (0, 0)
            };
            let members = decoded.group.batches().iter().zip(&decoded.receipts);
            for (index, (batch, receipt)) in (0u32..).zip(members).skip(skipped as usize) {
                if receipt.address().offset >= end {
                    break;
                }
                // Recovery accepts frames without the schema; reducing a key
                // needs it.
                batch.validate_for(&shape, BatchLimits::UNBOUNDED)?;
                let done = std::mem::take(&mut sent);
                let cut_at = |puts| {
                    Some(RelocationCursor {
                        offset,
                        batches: index,
                        puts,
                    })
                };
                // What does not fit starts the next reply; a reply takes at
                // least one batch and one of its puts.
                if room < BATCH_BYTES && !batches.is_empty() {
                    next = cut_at(done);
                    break 'page;
                }
                room = room.saturating_sub(BATCH_BYTES);
                let mut puts = Vec::new();
                let mut full = None;
                let members =
                    batch
                        .mutations()
                        .iter()
                        .enumerate()
                        .filter_map(|(member, mutation)| match mutation {
                            Mutation::Put { keyspace, key, .. } => Some((member, *keyspace, key)),
                            _ => None,
                        });
                for (put, (member, keyspace, key)) in (0u32..).zip(members).skip(done as usize) {
                    let reduced_key = shape.ks(keyspace).reduce_key(key);
                    let size = PUT_BYTES + reduced_key.len();
                    if size > room && !(batches.is_empty() && puts.is_empty()) {
                        full = Some(put);
                        break;
                    }
                    room = room.saturating_sub(size);
                    let descriptor = batch
                        .record_descriptors()
                        .get(member)
                        .ok_or(StorageError::Invalid(FRAME_BOUNDARY))?;
                    let address = OwnerPosition::member_address(receipt.address(), *descriptor)
                        .ok_or(StorageError::Invalid(FRAME_BOUNDARY))?;
                    let position = OwnerPosition {
                        batch: batch.version(),
                        operation_index: descriptor.operation_index,
                        address,
                    };
                    puts.push(RelocationPut {
                        keyspace: keyspace.0,
                        position,
                        reduced_key: Bytes::from(reduced_key.into_owned()),
                    });
                }
                if full.is_none() || !puts.is_empty() {
                    batches.push(RelocationBatch {
                        version: batch.version(),
                        address: receipt.address(),
                        puts,
                    });
                }
                if let Some(put) = full {
                    next = cut_at(put);
                    break 'page;
                }
            }
        }
        // A reply cut inside this read resumes at a frame before its end, which
        // `replay_groups` cached: keep the boundary proof at the resume frame,
        // or the next request walks its fragment again.
        if let Some(next) = next {
            // Relaxed, as in `replay_groups`: a proof about immutable bytes.
            self.replay_next.store(next.offset, Ordering::Relaxed);
        }
        Ok(RelocationPage {
            start,
            available_end,
            batches,
            next,
        })
    }

    /// The first batch at or above `cut` that starts in `[from, end)`, without
    /// its puts, and the cursor to continue from when it was not reached. One
    /// call reads about `max_bytes` of batches.
    ///
    /// Versions rise with the offsets of one stream, so a sealed file whose
    /// last batch is below the cut, and every file before it, needs no read.
    #[allow(
        clippy::too_many_arguments,
        reason = "the bounds of one page request; one call site"
    )]
    fn cut_page(
        &self,
        cut: BatchVersion,
        from: u64,
        end: u64,
        available_end: u64,
        root: Option<&WalRoot>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<(Vec<RelocationBatch>, Option<u64>), StorageError> {
        // Every batch of this log has its fencing generation as its epoch.
        let epoch = self.config().inventory.epoch;
        if epoch < cut.epoch {
            return Ok((Vec::new(), None));
        }
        let below = root
            .into_iter()
            .flat_map(|root| &root.sealed_files)
            .filter(|seal| {
                epoch == cut.epoch
                    && seal
                        .last_batch_sequence
                        .is_some_and(|last| last < cut.sequence)
            })
            .map(|seal| seal.end)
            .max();
        let mut cursor = below.map_or(from, |below| below.max(from));
        let mut read = 0usize;
        // Each page moves the cursor toward `end`.
        while cursor < end {
            let page = self.replay_groups(
                ReplayStart {
                    at: cursor,
                    end,
                    proof: StartProof::Walk,
                    live: self.live_stream,
                },
                available_end,
                root,
                None,
                limit,
                max_bytes,
            )?;
            for decoded in &page.groups {
                for (batch, receipt) in decoded.group.batches().iter().zip(&decoded.receipts) {
                    let address = receipt.address();
                    if address.offset >= end {
                        return Ok((Vec::new(), None));
                    }
                    if batch.version() >= cut {
                        let found = RelocationBatch {
                            version: batch.version(),
                            address,
                            puts: Vec::new(),
                        };
                        return Ok((vec![found], None));
                    }
                    read = read.saturating_add(address.len as usize);
                }
            }
            match page.next {
                Some(next) if read >= max_bytes => return Ok((Vec::new(), Some(next))),
                Some(next) => cursor = next,
                None => break,
            }
        }
        Ok((Vec::new(), None))
    }
}
