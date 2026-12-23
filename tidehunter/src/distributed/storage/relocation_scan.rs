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
    pub next: Option<u64>,
}

impl PartitionLog {
    /// Metadata of the complete batches in `[from, end)`. `end` must not
    /// exceed the adopted end; otherwise the page is empty with the current
    /// `available_end`, a deferral and not an error. A deferred page raises a
    /// barrier demand so the syncer's adoption publishes leased bytes above
    /// the adopted end before it persists. Takes `state` only to copy the
    /// root and adopted end; reads and decoding run without it.
    pub fn relocation_page(
        &self,
        from: u64,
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
        let mut start = from;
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
                from,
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
                next,
            });
        }
        // `end` is a coverage requirement, not a frame bound: a receipt end
        // can lie inside its group frame. Read every group that starts below
        // `end` whole, up to the adopted end, and name only its batches that
        // start below `end`.
        let page = self.replay_groups(
            ReplayStart {
                at: from,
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
        let shape = self.shape.load();
        let mut batches = Vec::with_capacity(page.groups.iter().map(|g| g.receipts.len()).sum());
        for decoded in &page.groups {
            for (batch, receipt) in decoded.group.batches().iter().zip(&decoded.receipts) {
                if receipt.address().offset >= end {
                    break;
                }
                // Recovery accepts frames without the schema; reducing a key
                // needs it.
                batch.validate_for(&shape, BatchLimits::UNBOUNDED)?;
                let mut puts = Vec::new();
                for (index, mutation) in batch.mutations().iter().enumerate() {
                    let Mutation::Put { keyspace, key, .. } = mutation else {
                        continue;
                    };
                    let descriptor = batch
                        .record_descriptors()
                        .get(index)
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
                        reduced_key: Bytes::from(shape.ks(*keyspace).reduce_key(key).into_owned()),
                    });
                }
                batches.push(RelocationBatch {
                    version: batch.version(),
                    address: receipt.address(),
                    puts,
                });
            }
        }
        Ok(RelocationPage {
            start,
            available_end,
            batches,
            next: page.next,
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
