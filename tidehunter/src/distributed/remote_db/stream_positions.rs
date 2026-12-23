//! The coordinator's per-stream positions: what the relocation scan, dead-file
//! retirement and generation trim know about each `(owner partition, fencing
//! generation)` stream.
//!
//! Every reader treats a stream **without an entry as unproven**, never as
//! empty: a missing entry skips scan and retirement and blocks trim. So every
//! retained stream gets an entry, either from the owner's report at open
//! ([`seed_positions`]) or from the first publication on it
//! ([`admit_stream`] then [`record_extent`]).
//!
//! The table is bounded by [`MAX_REGION_STREAMS`] at both writers; a stream
//! past the bound is an error, never a dropped entry.

use super::StreamPosition;
use super::pending_read::PositionHashBuilder;
use crate::distributed::hybrid::region::MAX_REGION_STREAMS;
use crate::distributed::storage::LocalDbError;
use std::collections::{BTreeMap, HashMap};

/// What an owner reported in the fence sweep about one retained older
/// generation it holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct OwnerTail {
    pub partition: u32,
    pub generation: u64,
    /// End of the highest durable frame of the generation's log, as the owner
    /// computed it from that log.
    pub durable_end: u64,
    /// The owner's generation is final: no byte can be appended any more.
    pub complete: bool,
}

/// Streams of `owners` owners with `retained` older generations: one per owner
/// for each retained generation plus the serving one (what the control region
/// stores). The one bound arithmetic of the table.
fn stream_count(owners: usize, retained: usize) -> usize {
    owners.saturating_mul(retained.saturating_add(1))
}

/// The generation reservation's bound check, run before anything is persisted.
///
/// # Errors
/// `owners × (retained + 1)` exceeds [`MAX_REGION_STREAMS`]. The message is the
/// operator-facing one: there is no in-band recovery at the bound, because a
/// refused open runs no relocation and so cannot retire old generations (trim
/// itself needs the fenced new generation, `fencing_generations::maintain`).
pub(super) fn check_stream_bound(owners: usize, retained: usize) -> Result<(), LocalDbError> {
    let streams = stream_count(owners, retained);
    if streams > MAX_REGION_STREAMS {
        return Err(LocalDbError::new(format!(
            "refusing this open: {owners} owners x ({retained} retained fencing generations + 1 \
             serving) = {streams} owner streams exceeds the control-region stream bound of \
             {MAX_REGION_STREAMS}. No generation was reserved and the database on disk is \
             unchanged and valid. There is no in-band recovery: a refused open runs no \
             relocation, so old generations cannot be retired from here. Act on the \
             `retained_stream_pressure` gauge (it fires at {SOFT_PRESSURE_PERCENT}% of the bound, \
             while the database still opens and its relocation retires old generations); at the \
             bound, escalate for the offline fenced trim tool (not built)."
        )));
    }
    if (StreamPressure { streams }).is_soft() {
        eprintln!(
            "warning: {streams} of {MAX_REGION_STREAMS} owner streams are in use; a generation \
             with data stays until relocation retires it, and an open past the bound is refused"
        );
    }
    Ok(())
}

/// Share of the stream bound at which the open and the metrics report pressure.
pub(crate) const SOFT_PRESSURE_PERCENT: usize = 75;

/// How full the stream table is, against [`MAX_REGION_STREAMS`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StreamPressure {
    pub(crate) streams: usize,
}

impl StreamPressure {
    pub(crate) fn new(streams: usize) -> Self {
        Self { streams }
    }

    /// At or above [`SOFT_PRESSURE_PERCENT`] of the bound, and not before.
    pub(crate) fn is_soft(self) -> bool {
        self.streams.saturating_mul(100) >= MAX_REGION_STREAMS.saturating_mul(SOFT_PRESSURE_PERCENT)
    }
}

/// The stream positions an open starts with: one entry per owner partition and
/// served retained generation.
///
/// `retained` is the manifest's retained generations below the serving one,
/// each with `true` for an aborted reservation. An owner that reports a tail
/// gets exactly that tail; only a final (sealed or abandoned) generation is
/// `complete`, and the relocation scan and trim eligibility treat an incomplete
/// one as blocking. A served generation an owner does not report has no proof
/// of its tail and fails the open. An aborted one gets no entry; an owner that
/// reports data in it fails the open.
///
/// The tail is never derived from replay: replay stops at the stored front's
/// suffix, so its end can be below the real tail, which would make the
/// generation look covered sooner and end the relocation scan before live tail
/// members.
///
/// # Errors
/// More streams than [`MAX_REGION_STREAMS`], or a non-aborted retained
/// generation an owner did not report.
pub(super) fn seed_positions(
    partitions: &[u32],
    retained: &[(u64, bool)],
    tails: &[OwnerTail],
) -> Result<BTreeMap<(u32, u64), StreamPosition>, LocalDbError> {
    // The reservation already refused an over-bound table (`check_stream_bound`),
    // and trim only shrinks `retained`; this is the invariant, not a user error.
    let served = retained.iter().filter(|(_, aborted)| !aborted).count();
    if stream_count(partitions.len(), served) > MAX_REGION_STREAMS {
        return Err(LocalDbError::new(format!(
            "{} owners with {served} retained generations exceed the {MAX_REGION_STREAMS}-stream \
             bound",
            partitions.len()
        )));
    }
    let reported: BTreeMap<(u32, u64), &OwnerTail> = tails
        .iter()
        .map(|tail| ((tail.partition, tail.generation), tail))
        .collect();
    let mut positions = BTreeMap::new();
    for &partition in partitions {
        for &(generation, aborted) in retained {
            let tail = reported.get(&(partition, generation));
            if aborted {
                // An aborted reservation never acknowledged a write
                // (`fencing_generations::retained_below`): bytes in its log are
                // state this authority cannot explain. The open fails closed
                // here, before any trim decision, and reads nothing beyond the
                // tails the fence sweep already collected. An empty one holds
                // nothing to scan or cover: it gets no stream.
                if tail.is_some_and(|tail| tail.durable_end > 0) {
                    return Err(LocalDbError::with_kind(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "aborted fencing generation {generation} contains accepted WAL data \
                             (owner {partition})"
                        ),
                    ));
                }
                continue;
            }
            let Some(tail) = tail else {
                return Err(LocalDbError::new(format!(
                    "owner {partition} did not report retained generation {generation}"
                )));
            };
            positions.insert(
                (partition, generation),
                StreamPosition {
                    partition,
                    epoch: generation,
                    last_offset: None,
                    durable_end: tail.durable_end,
                    complete: tail.complete,
                },
            );
        }
    }
    Ok(positions)
}

/// Checks, before a batch is published, that the stream its address names is
/// one the scan can read: a retained fencing generation of that owner, within
/// the stream bound. Publication keys positions by the address; an address
/// whose segment generation is not a retained fencing generation would create an
/// entry nothing reads, and the stream's file could then be retired unseen.
///
/// # Errors
/// An address naming an unretained stream, or a new stream past the bound.
/// Either is an invariant break; the caller fails the database.
pub(super) fn admit_stream(
    positions: &BTreeMap<(u32, u64), StreamPosition>,
    retained_epochs: &[Vec<u64>],
    partition_indexes: &HashMap<u32, usize, PositionHashBuilder>,
    partition: u32,
    generation: u64,
) -> Result<(), LocalDbError> {
    let retained = partition_indexes
        .get(&partition)
        .and_then(|node| retained_epochs.get(*node))
        // The serving generation is last; publications name it almost always.
        .is_some_and(|generations| {
            generations.last() == Some(&generation) || generations.contains(&generation)
        });
    if !retained {
        return Err(LocalDbError::new(format!(
            "owner address names partition {partition} segment generation {generation}, which \
             is not a retained fencing generation of that owner"
        )));
    }
    if positions.len() >= MAX_REGION_STREAMS && !positions.contains_key(&(partition, generation)) {
        return Err(LocalDbError::new(format!(
            "stream ({partition}, {generation}) would exceed the {MAX_REGION_STREAMS}-stream bound"
        )));
    }
    Ok(())
}

/// Records one published extent. The caller ran [`admit_stream`] first. A
/// stream's durable end only grows.
pub(super) fn record_extent(
    positions: &mut BTreeMap<(u32, u64), StreamPosition>,
    partition: u32,
    generation: u64,
    offset: u64,
    len: u32,
) {
    let position = positions
        .entry((partition, generation))
        .or_insert(StreamPosition {
            partition,
            epoch: generation,
            last_offset: None,
            durable_end: 0,
            complete: true,
        });
    position.durable_end = position
        .durable_end
        .max(offset.saturating_add(u64::from(len)));
    position.last_offset = Some(position.last_offset.map_or(offset, |last| last.max(offset)));
    position.complete = true;
}

#[cfg(test)]
mod tests;
