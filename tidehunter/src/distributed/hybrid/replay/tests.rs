//! Source-level tests for the hybrid replay merge.
//!
//! These drive [`HybridReplaySource`] through a scripted owner: no cluster, no
//! kernel target, no timing. The table-level crash cuts (an acknowledged batch
//! above the stored region, a held latch, the allocation floor next to an
//! applied batch, a snapshot whose `stored_target` must advance past a skipped
//! epoch) belong to the composition that owns the durable cut, the latches and
//! the owner drain. This file proves the half that decides *which* batches reach
//! the index, in what order, and which streams are replayed at all.

use super::producer::produce_step;
use super::{
    HybridReplaySource, OwnerPages, ReplayOutcome, ReplaySourceError, replay_pages, replay_start,
    stream_starts,
};

use crate::cell::CellId;
use crate::db::WalEntry;
use crate::distributed::codec::{BatchLimits, CompleteBatch, Mutation, ReplayBatch};
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::CutSources;
use crate::distributed::hybrid::location::{LocationTable, StreamLocation};
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::region::StreamFront;
use crate::distributed::hybrid::table::{HybridTable, PublishedMutation};
use crate::distributed::storage::{DurableBatch, aligned_replay_start};
use crate::distributed::tcp::{RecoveryControl, RecoveryPage, TcpError};
use crate::distributed::types::{BatchVersion, PhysicalValueAddress, RecordDescriptor, RecordKind};
use crate::key_shape::{KeyShape, KeyType};
use crate::wal_replay::{ReplayFrame, ReplaySource};
use minibytes::Bytes;
use std::collections::HashMap;
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

mod merge;
mod region_cut;
mod relocated;

fn shape() -> KeyShape {
    KeyShape::new_single(4, 1, KeyType::uniform(1))
}

fn limits() -> BatchLimits {
    BatchLimits {
        max_operations: 16,
        max_encoded_bytes: 4096,
    }
}

fn version(sequence: u64) -> BatchVersion {
    version_of(1, sequence)
}

fn version_of(epoch: u64, sequence: u64) -> BatchVersion {
    BatchVersion { epoch, sequence }
}

/// No region: nothing is below the cut, as in a database that never stored one.
const NO_CUT: BatchVersion = BatchVersion {
    epoch: 0,
    sequence: 0,
};

fn batch(sequence: u64, keys: &[([u8; 4], &[u8])]) -> CompleteBatch {
    batch_of(1, sequence, keys)
}

fn batch_of(epoch: u64, sequence: u64, keys: &[([u8; 4], &[u8])]) -> CompleteBatch {
    let shape = shape();
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    let mutations = keys
        .iter()
        .map(|(key, value)| Mutation::Put {
            keyspace,
            key: key.to_vec().into(),
            value: value.to_vec().into(),
        })
        .collect();
    CompleteBatch::new(
        &shape,
        [7; 16],
        version_of(epoch, sequence),
        mutations,
        limits(),
    )
    .expect("valid batch")
}

fn address(partition: u32, offset: u64, batch: &CompleteBatch) -> PhysicalValueAddress {
    PhysicalValueAddress {
        partition,
        segment_generation: batch.version().epoch,
        offset,
        len: batch.encoded().len() as u32,
    }
}

/// The batch as an owner page carries it.
fn replayed(batch: &CompleteBatch) -> ReplayBatch {
    let len = u32::try_from(batch.encoded().len()).unwrap();
    ReplayBatch::decode(&shape(), batch.replay_bytes(), len).unwrap()
}

/// Owner pages keyed by their `(partition, generation, from)` request. A page is
/// consumed by the read, so an unexpected or repeated request fails the test.
struct ScriptedPages {
    pages: HashMap<(u32, u64, u64), RecoveryPage>,
    reads: usize,
}

impl ScriptedPages {
    fn new() -> Self {
        Self {
            pages: HashMap::new(),
            reads: 0,
        }
    }

    fn page(
        mut self,
        partition: u32,
        generation: u64,
        from: u64,
        batches: Vec<(CompleteBatch, u64)>,
        next: Option<usize>,
    ) -> Self {
        let entries = batches
            .into_iter()
            .map(|(batch, offset)| {
                let receipt = DurableBatch::from_validated_parts(
                    batch.id(),
                    batch.version(),
                    address(partition, offset, &batch),
                );
                (replayed(&batch), receipt)
            })
            .collect();
        self.pages.insert(
            (partition, generation, from),
            RecoveryPage {
                batches: entries,
                next,
            },
        );
        self
    }
}

impl OwnerPages for ScriptedPages {
    fn read_page(
        &mut self,
        partition: u32,
        generation: u64,
        from: u64,
        _limit: usize,
        _require_end: u64,
    ) -> Result<RecoveryPage, ReplaySourceError> {
        self.reads += 1;
        self.pages
            .remove(&(partition, generation, from))
            .ok_or(ReplaySourceError::InvalidPage("unexpected page request"))
    }
}

fn front(partition: u32, generation: u64, replay_from: u64) -> StreamFront {
    StreamFront {
        partition,
        generation,
        replay_from,
        synced_end: 0,
    }
}

fn live_of(fronts: &[StreamFront]) -> Vec<(u32, u64)> {
    fronts
        .iter()
        .map(|front| (front.partition, front.generation))
        .collect()
}

/// The frozen location table covering every stream the test can name.
fn locations_for(fronts: &[StreamFront], live_streams: &[(u32, u64)]) -> LocationTable {
    let mut streams: Vec<StreamLocation> = fronts
        .iter()
        .map(|front| StreamLocation {
            partition: front.partition,
            generation: front.generation,
        })
        .collect();
    for &(partition, generation) in live_streams {
        if !streams
            .iter()
            .any(|stream| stream.partition == partition && stream.generation == generation)
        {
            streams.push(StreamLocation {
                partition,
                generation,
            });
        }
    }
    let mut partitions: Vec<u32> = streams.iter().map(|stream| stream.partition).collect();
    partitions.sort_unstable();
    partitions.dedup();
    LocationTable::from_stored(&streams, &partitions).expect("location table")
}

/// A source with every front live, a page limit of 8 and no region cut.
fn source<P: OwnerPages, K: FnMut(BatchVersion) -> bool>(
    pages: P,
    keep: K,
    fronts: &[StreamFront],
) -> Result<HybridReplaySource<P, K>, ReplaySourceError> {
    source_at(pages, keep, fronts, NO_CUT)
}

/// [`source`] started at the region cut `region_cut`.
fn source_at<P: OwnerPages, K: FnMut(BatchVersion) -> bool>(
    pages: P,
    keep: K,
    fronts: &[StreamFront],
    region_cut: BatchVersion,
) -> Result<HybridReplaySource<P, K>, ReplaySourceError> {
    let live = live_of(fronts);
    let locations = locations_for(fronts, &live);
    HybridReplaySource::new(
        pages, keep, fronts, &live, region_cut, region_cut, 8, 64, &locations,
    )
}

/// Acknowledges everything below `exclusive` in epoch 1, like a plan whose open
/// cut is `exclusive`.
fn below(exclusive: u64) -> impl FnMut(BatchVersion) -> bool {
    move |version| version.epoch != 1 || version.sequence < exclusive
}

/// Drains every frame in the order the index would receive it.
fn drain(
    source: impl ReplaySource<VersionPosition, Output = ReplayOutcome>,
) -> (Vec<BatchVersion>, ReplayOutcome) {
    let mut source = source;
    let mut versions = Vec::new();
    loop {
        match source.next().expect("scripted source cannot fail") {
            Some(ReplayFrame::BatchStart { position, count }) => {
                assert!(count > 0, "an empty batch group");
                versions.push(position.batch());
            }
            Some(ReplayFrame::Entry { position, entry }) => {
                assert!(
                    matches!(
                        entry,
                        WalEntry::Record(..) | WalEntry::Remove(..) | WalEntry::DropCells(..)
                    ),
                    "unexpected replayed entry"
                );
                versions.push(position.batch());
            }
            None => break,
        }
    }
    let outcome = source.finish(None).expect("clean end");
    (versions, outcome)
}

fn sequences(per_frame: &[BatchVersion]) -> Vec<u64> {
    let mut seen: Vec<u64> = per_frame.iter().map(|version| version.sequence).collect();
    seen.dedup();
    seen
}

/// A relocation copy: a durable owner batch that consumed an allocator version
/// and was never published.
fn relocated_batch(sequence: u64, keys: &[([u8; 4], &[u8])]) -> CompleteBatch {
    let shape = shape();
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    let mutations = keys
        .iter()
        .map(|(key, value)| Mutation::Put {
            keyspace,
            key: key.to_vec().into(),
            value: value.to_vec().into(),
        })
        .collect();
    CompleteBatch::new_relocated(&shape, [7; 16], version(sequence), mutations, limits())
        .expect("valid relocated batch")
}

/// Folds the frames the index would receive into "which version wrote each key
/// last", the way the replay buffer resolves overwrites (ascending order, the
/// later position wins).
fn last_writers(
    source: impl ReplaySource<VersionPosition, Output = ReplayOutcome>,
) -> (HashMap<Vec<u8>, BatchVersion>, ReplayOutcome) {
    let mut source = source;
    let mut writers = HashMap::new();
    while let Some(frame) = source.next().expect("scripted source cannot fail") {
        if let ReplayFrame::Entry {
            position,
            entry: WalEntry::Record(_, key, _, _),
        } = frame
        {
            writers.insert(key.to_vec(), position.batch());
        }
    }
    (writers, source.finish(None).expect("clean end"))
}

const KEY: [u8; 4] = [1, 0, 0, 0];

/// A one-cell shape whose dirty bound is two batch versions, so replay spills
/// after every two-member batch.
fn spill_shape() -> KeyShape {
    KeyShape::new_single_config(
        4,
        1,
        KeyType::uniform(1),
        crate::key_shape::KeySpaceConfig::default().with_max_dirty_keys(2),
    )
}

#[test]
fn replay_spills_within_the_dirty_budget_and_reaches_the_same_index() {
    use crate::wal_replay::hooks;
    use std::cell::RefCell;
    use std::rc::Rc;

    let shape = Arc::new(spill_shape());
    let dir = tempdir::TempDir::new("hybrid-replay-spill").expect("scratch directory");
    let cuts = CutSources::new(1);
    let table = HybridTable::open(
        dir.path(),
        shape.clone(),
        &HybridIndexConfig::default(),
        cuts,
        crate::metrics::Metrics::new(),
        &[0, 1],
    )
    .expect("open table");

    // Ten two-member batches: with a budget of two entries, the driver buffers
    // one batch and spills at the next boundary. The last batch of each key
    // wins, and every batch lands in version order.
    const BATCHES: u64 = 8;
    let mut pages = ScriptedPages::new();
    let mut written = Vec::new();
    let mut batches = Vec::new();
    for sequence in 1..=BATCHES {
        let key = [sequence as u8, 0, 0, 0];
        let second = [0, sequence as u8, 0, 0];
        written.push((key, sequence));
        written.push((second, sequence));
        batches.push((
            batch(
                sequence,
                &[
                    (key, format!("v{sequence}").as_bytes()),
                    (second, format!("w{sequence}").as_bytes()),
                ],
            ),
            (sequence - 1) * 128,
        ));
    }
    pages = pages.page(0, 1, 0, batches, None);
    let fronts = [front(0, 1, 0)];

    let spills = Rc::new(RefCell::new(Vec::new()));
    let log = spills.clone();
    let hook = hooks::install(move |spill| log.borrow_mut().push(*spill));
    let report =
        replay_pages(&table, pages, |_| true, &fronts, &live_of(&fronts), 8, 64).expect("replay");
    drop(hook);

    let logged = spills.borrow();
    assert!(
        !logged.is_empty(),
        "the replay buffered more than its budget of {} entries without spilling",
        table.large_table().replay_buffer_budget()
    );
    for spill in logged.iter() {
        assert!(
            spill.buffered <= spill.budget,
            "spill {} buffered {} entries, above its budget of {}",
            spill.ordinal,
            spill.buffered,
            spill.budget
        );
    }
    assert_eq!(
        report.tail_batches, BATCHES,
        "every batch is a replayed tail batch"
    );
    for (key, sequence) in written {
        let position = indexed(&table, key)
            .unwrap_or_else(|| panic!("key {key:?} written at version {sequence} is not indexed"));
        assert_eq!(
            position.batch(),
            version(sequence),
            "key {key:?} must keep its newest version"
        );
    }
}

#[test]
fn cancelled_producer_releases_client_lock_before_blocking_send() {
    let client = Arc::new(Mutex::new(()));
    let control = Arc::new(RecoveryControl::new(Duration::from_secs(5)));
    let (sender, receiver) = sync_channel(0);
    let guard = client.lock().expect("test holds the partition client lock");
    let entered = Arc::new(Barrier::new(2));
    let proceed = Arc::new(Barrier::new(2));
    let producer_client = Arc::clone(&client);
    let producer_control = Arc::clone(&control);
    let producer_entered = Arc::clone(&entered);
    let producer_proceed = Arc::clone(&proceed);
    let producer = std::thread::spawn(move || {
        let _ = produce_step(
            producer_client.as_ref(),
            0,
            &sender,
            producer_control.as_ref(),
            |_, _| -> Result<RecoveryPage, TcpError> {
                panic!("a cancelled recovery step must not read the client")
            },
            move || {
                producer_entered.wait();
                producer_proceed.wait();
            },
        );
    });
    drop(guard);
    entered.wait();
    control.cancel_with(&TcpError::with_kind(
        std::io::ErrorKind::ConnectionAborted,
        "peer stream failed",
    ));
    proceed.wait();
    let (signal, ready) = sync_channel::<()>(1);
    let contender_client = Arc::clone(&client);
    let contender = std::thread::spawn(move || {
        let _guard = contender_client
            .as_ref()
            .lock()
            .expect("the partition client lock must not be poisoned");
        let _ = signal.send(());
    });
    let acquired = ready.recv_timeout(Duration::from_secs(5)).is_ok();
    drop(receiver);
    let _ = producer.join();
    let _ = contender.join();
    assert!(
        acquired,
        "a cancelled producer must release the client lock before blocking on its rendezvous send"
    );
}

fn indexed(table: &HybridTable, key: [u8; 4]) -> Option<VersionPosition> {
    let shape = shape();
    let keyspace = shape.iter_ks().next().expect("one keyspace").id();
    table.get(keyspace, &key, version(10)).expect("lookup")
}
