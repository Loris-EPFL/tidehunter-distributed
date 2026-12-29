use super::*;

const STREAM: u32 = 0;

fn version(sequence: u64) -> BatchVersion {
    BatchVersion { epoch: 7, sequence }
}

fn view() -> Arc<AllocationView> {
    Arc::new(AllocationView::new(1))
}

fn queue(view: &Arc<AllocationView>, capacity: usize) -> ExtentQueue {
    let capacity = NonZeroUsize::new(capacity).expect("test capacity is nonzero");
    ExtentQueue::new(Arc::clone(view), STREAM, 5, 9, capacity)
}

fn replay_from(view: &AllocationView) -> u64 {
    let fronts = view.fronts();
    assert_eq!(fronts.len(), 1);
    fronts[0].replay_from
}

/// An empty stream replays from its tail, which starts at zero: no extent has
/// been allocated yet.
#[test]
fn an_empty_stream_replays_from_the_tail() {
    let view = view();
    assert_eq!(replay_from(&view), 0);
}

/// The start is published before the end, and it is the oldest outstanding
/// extent: recovery must not begin after a batch the index has not seen.
#[test]
fn reserve_keeps_the_oldest_outstanding_start() {
    let view = view();
    let mut queue = queue(&view, 8);
    queue.reserve(version(1), 0, 100);
    assert_eq!(replay_from(&view), 0);
    queue.reserve(version(2), 100, 250);
    assert_eq!(replay_from(&view), 0);
    assert_eq!(queue.queued(), 2);
    // Tail is the end of the newest extent.
    assert_eq!(view.raw(STREAM).0, 250);
}

/// Draining is exclusive at the target: only batches strictly below the stored
/// cut are represented by the region the snapshot writes.
#[test]
fn drain_pops_only_below_the_stored_target() {
    let view = view();
    let mut queue = queue(&view, 8);
    queue.reserve(version(1), 0, 100);
    queue.reserve(version(2), 100, 200);
    queue.reserve(version(3), 200, 300);
    queue.drain_to(version(3));
    // Batch 3 is not below its own target, so it stays.
    assert_eq!(queue.queued(), 1);
    assert_eq!(replay_from(&view), 200);
    queue.drain_to(version(4));
    assert_eq!(queue.queued(), 0);
    // Empty again: the tail is the start.
    assert_eq!(replay_from(&view), 300);
}

/// A full queue merges its oldest neighbours. A run a cut covers only in part
/// keeps the start at its first extent.
#[test]
fn a_cap_hit_merges_the_oldest_neighbours() {
    let view = view();
    let mut queue = queue(&view, 4);
    queue.reserve(version(1), 0, 100);
    queue.reserve(version(2), 100, 200);
    queue.reserve(version(3), 200, 300);
    assert_eq!(queue.span(), 2);
    assert_eq!(queue.queued(), 2);
    // Batch 1 is below this cut and batch 2 is not: their run stays whole.
    queue.drain_to(version(2));
    assert_eq!(replay_from(&view), 0);
    queue.drain_to(version(3));
    assert_eq!(replay_from(&view), 200);
    queue.drain_to(version(4));
    assert_eq!(replay_from(&view), 300);
}

/// Far more batches than the queue holds, stored while writes go on: the start
/// stays within a run of the cut. Folding everything past the cap into the
/// newest entry left it where the queue filled.
#[test]
fn a_store_past_the_cap_starts_replay_near_its_cut() {
    let view = view();
    let mut queue = queue(&view, 128);
    let batches = 16 * 128;
    for next in 0..batches {
        queue.reserve(version(next), next * 100, (next + 1) * 100);
    }
    let cut = batches - 40;
    queue.drain_to(version(cut));
    let start = replay_from(&view) / 100;
    // 2,048 batches in 64 entries: runs of at most 64.
    assert!(
        start <= cut && cut - start < 64,
        "the store at {cut} starts replay at {start}"
    );
    assert!(queue.queued() <= 64, "{}", queue.queued());
}

/// A capacity of one still keeps two entries, so that the run can close behind
/// the head.
#[test]
fn a_capacity_of_one_still_advances() {
    let view = view();
    let mut queue = queue(&view, 1);
    queue.reserve(version(1), 0, 100);
    queue.reserve(version(2), 100, 200);
    queue.reserve(version(3), 200, 300);
    queue.drain_to(version(3));
    assert_eq!(replay_from(&view), 200);
    // Batch 4 joins the run of batch 3.
    queue.reserve(version(4), 300, 400);
    queue.drain_to(version(4));
    assert_eq!(replay_from(&view), 200);
    queue.drain_to(version(5));
    assert_eq!(replay_from(&view), 400);
}

/// A cut that trails the writes by far more than the queue holds: the start
/// follows it within a run, store after store.
#[test]
fn the_start_follows_a_cut_that_trails_far_behind() {
    // (entries, batches per store, batches the cut trails by)
    let mut cases = vec![(64, 64, 512), (64, 64, 4096)];
    if !cfg!(miri) {
        cases.push((16_384, 16_384, 16 * 16_384));
    }
    for (limit, per_store, trail) in cases {
        let view = view();
        let mut queue = queue(&view, 2 * limit);
        // Twice the queued batches over the entries is one run; twice that here.
        let bound = 4 * (trail + per_store) / limit as u64;
        let mut next = 0;
        for store in 0..80 {
            for _ in 0..per_store {
                queue.reserve(version(next), next * 100, (next + 1) * 100);
                next += 1;
            }
            let Some(cut) = next.checked_sub(trail) else {
                continue;
            };
            queue.drain_to(version(cut));
            let start = replay_from(&view) / 100;
            assert!(
                start <= cut && cut - start <= bound,
                "limit {limit} trail {trail} store {store}: cut {cut}, start {start}"
            );
        }
    }
}

/// Continuous writes at the cap with a drain that trails them: the start must
/// keep moving, or no value-WAL file is ever retired while writes run.
#[test]
fn the_start_advances_under_continuous_writes_at_the_cap() {
    let view = view();
    let mut queue = queue(&view, 8);
    let mut next = 0;
    let mut starts = Vec::new();
    let mut merged = false;
    for _ in 0..20 {
        for _ in 0..10 {
            queue.reserve(version(next), next * 100, (next + 1) * 100);
            next += 1;
        }
        merged |= queue.span() > 1;
        // The cut trails the newest write by half a round.
        queue.drain_to(version(next - 5));
        starts.push(replay_from(&view));
    }
    assert!(merged, "premise: the queue was full");
    assert!(
        starts.windows(2).all(|pair| pair[0] <= pair[1]),
        "{starts:?}"
    );
    assert!(
        starts[19] > starts[10],
        "the replay start is pinned under continuous writes: {starts:?}"
    );
}

/// The older of two merged extents keeps the run at its start, whichever of the
/// two has the higher version.
#[test]
fn a_merged_pair_out_of_version_order_waits_for_its_highest() {
    let view = view();
    let mut queue = queue(&view, 4);
    queue.reserve(version(5), 0, 100);
    queue.reserve(version(2), 100, 200);
    queue.reserve(version(3), 200, 300);
    queue.drain_to(version(3));
    assert_eq!(replay_from(&view), 0);
    queue.drain_to(version(6));
    assert_eq!(replay_from(&view), 300);
}

/// One owner stream of the model: the capped queue beside a list of every
/// extent, `popped` of which a queue without a cap would have dropped.
struct Modelled {
    queue: ExtentQueue,
    extents: Vec<(u64, u64)>,
    popped: usize,
}

const OWNERS: u32 = 3;

fn open_streams(capacity: usize, generation: u64) -> (Arc<AllocationView>, Vec<Modelled>) {
    let view = Arc::new(AllocationView::new(OWNERS as usize));
    let capacity = NonZeroUsize::new(capacity).expect("test capacity is nonzero");
    let streams = (0..OWNERS)
        .map(|owner| Modelled {
            queue: ExtentQueue::new(Arc::clone(&view), owner, owner, generation, capacity),
            extents: Vec::new(),
            popped: 0,
        })
        .collect();
    (view, streams)
}

/// Writes of several owners with versions out of offset order, stores that
/// succeed or fail after their drain, and takeovers, against queues without a
/// cap: no published start is above that queue's, and it is the start of the
/// run that holds the queue's first extent.
#[test]
fn the_start_never_passes_that_of_a_queue_without_a_cap() {
    let seeds = if cfg!(miri) { 3 } else { 60 };
    for capacity in [1, 4, 6, 8, 14, 32] {
        for seed in 1_u64..seeds {
            let mut generation = 1;
            let (mut view, mut streams) = open_streams(capacity, generation);
            let mut written = 0_u64;
            // The highest cut a drain ran with, and the last stored one.
            let mut drained = 0;
            let mut stored = 0;
            let mut state = seed;
            for _ in 0..600 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                match state % 32 {
                    0..=26 => {
                        let stream = &mut streams[(state / 32 % u64::from(OWNERS)) as usize];
                        // Versions leave the allocator in order and reach the
                        // owners out of it within eight.
                        let sequence = written / 8 * 8 + (written % 8) * 5 % 8;
                        written += 1;
                        let offset = stream.extents.len() as u64 * 100;
                        stream
                            .queue
                            .reserve(version(sequence), offset, offset + 100);
                        stream.extents.push((sequence, offset));
                    }
                    27..=30 => {
                        // A cut at or above the stored one, also below a cut
                        // a failed store drained to.
                        let cut = stored + state / 32 % (written + 9 - stored);
                        for stream in &mut streams {
                            stream.queue.drain_to(version(cut));
                            while stream
                                .extents
                                .get(stream.popped)
                                .is_some_and(|extent| extent.0 < cut)
                            {
                                stream.popped += 1;
                            }
                        }
                        drained = drained.max(cut);
                        if !(state / 7).is_multiple_of(3) {
                            stored = cut;
                        }
                    }
                    _ => {
                        // A takeover: new streams, nothing queued.
                        generation += 1;
                        (view, streams) = open_streams(capacity, generation);
                    }
                }
                for (owner, (stream, front)) in streams.iter().zip(view.fronts()).enumerate() {
                    let start = front.replay_from;
                    let at = format!("capacity {capacity} seed {seed} owner {owner}");
                    let tail = stream.extents.len() as u64 * 100;
                    let uncapped = stream.extents.get(stream.popped).map_or(tail, |e| e.1);
                    assert!(start <= uncapped, "{at}: {start} above {uncapped}");
                    for &(sequence, offset) in &stream.extents {
                        assert!(
                            sequence < drained || start <= offset,
                            "{at}: {start} above extent {sequence}"
                        );
                    }
                    // Only the first entry can be before the uncapped start.
                    if let Some(&second) = stream.queue.starts().get(1) {
                        assert!(second > uncapped, "{at}: {second} at or below {uncapped}");
                    }
                    assert!(stream.queue.queued() <= (capacity / 2).max(2), "{at}");
                }
            }
            // Once a cut covers everything, the start is the tail.
            for stream in &mut streams {
                stream.queue.drain_to(version(written + 8));
            }
            for (stream, front) in streams.iter().zip(view.fronts()) {
                assert_eq!(front.replay_from, stream.extents.len() as u64 * 100);
            }
        }
    }
}

/// A drain that removes nothing must leave the published start untouched.
#[test]
fn a_no_op_drain_does_not_move_the_start() {
    let view = view();
    let mut queue = queue(&view, 8);
    queue.reserve(version(5), 4096, 8192);
    queue.drain_to(version(5));
    assert_eq!(queue.queued(), 1);
    assert_eq!(replay_from(&view), 4096);
    // A later real store advances it.
    queue.drain_to(version(6));
    assert_eq!(replay_from(&view), 8192);
}

/// The allocated-but-unpublished crash cut, at the queue that defines it.
///
/// A store drained the stream through `v1`; `v2` is then written at the owner and
/// not yet published. A snapshot taken at that instant must still start replay at
/// `v2`'s offset: `v2` can publish before the process dies, and its member frame
/// is then the only copy of a published value. Skipping the frame loses it.
///
/// Negative control: the drained queue is empty, which is exactly the state in
/// which `front` is [`UNSET_OFFSET`]. A `reserve` that published only `tail`
/// leaves `fronts()` at the tail — the *end* of the frame the store does not
/// cover — so the assertion below fails with `replay_from == 200`. The store
/// half of the cut is the load-bearing one: `drain_to` already republishes the
/// head it leaves behind, and its own test (`a_no_op_drain_does_not_move_the_start`)
/// keeps that covered.
#[test]
fn an_unpublished_reservation_after_a_store_stays_in_the_replay_window() {
    let view = view();
    let mut queue = queue(&view, 8);
    queue.reserve(version(1), 0, 100);
    queue.drain_to(version(2));
    assert_eq!(queue.queued(), 0);
    assert_eq!(replay_from(&view), 100);
    // v2 is allocated at [100, 200) and its publication has not run.
    queue.reserve(version(2), 100, 200);
    let (tail, ..) = view.raw(STREAM);
    assert_eq!(tail, 200, "the reservation must move the tail");
    assert_eq!(
        replay_from(&view),
        100,
        "a snapshot taken now would skip the unpublished frame at 100",
    );
    // The next store covers it and only then may the start move past it.
    queue.drain_to(version(3));
    assert_eq!(queue.queued(), 0);
    assert_eq!(replay_from(&view), 200);
}
