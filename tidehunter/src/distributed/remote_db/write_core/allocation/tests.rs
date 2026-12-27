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

/// A reservation the cap cannot hold is folded into the newest entry: the start
/// stays at or below it until the stored cut passes the run's highest version.
#[test]
fn a_cap_hit_keeps_the_extent_until_the_target_passes_its_run() {
    let view = view();
    let mut queue = queue(&view, 2);
    queue.reserve(version(1), 0, 100);
    queue.reserve(version(2), 100, 200);
    queue.reserve(version(3), 200, 300);
    assert_eq!(queue.cap_hits(), 1);
    assert_eq!(queue.queued(), 2);
    // Batch 3 is not below its own target: the run (2 and 3) stays whole.
    queue.drain_to(version(3));
    assert_eq!(replay_from(&view), 100);
    queue.drain_to(version(4));
    assert_eq!(replay_from(&view), 300);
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
    assert_eq!(replay_from(&view), 100);
    queue.reserve(version(4), 300, 400);
    queue.drain_to(version(4));
    assert_eq!(replay_from(&view), 300);
}

/// Continuous writes at the cap with a drain that trails them: the start must
/// keep moving, or no value-WAL file is ever retired while writes run.
#[test]
fn the_start_advances_under_continuous_writes_at_the_cap() {
    let view = view();
    let mut queue = queue(&view, 8);
    let mut next = 0;
    let mut starts = Vec::new();
    for _ in 0..20 {
        for _ in 0..10 {
            queue.reserve(version(next), next * 100, (next + 1) * 100);
            next += 1;
        }
        // The cut trails the newest write by half a round.
        queue.drain_to(version(next - 5));
        starts.push(replay_from(&view));
    }
    assert!(queue.cap_hits() > 0);
    assert!(
        starts.windows(2).all(|pair| pair[0] <= pair[1]),
        "{starts:?}"
    );
    assert!(
        starts[19] > starts[10],
        "the replay start is pinned under continuous writes: {starts:?}"
    );
}

/// Any interleaving of reservations and drains, against a list of every extent:
/// the published start is never above an extent that no stored cut represents.
#[test]
fn the_start_never_passes_an_unrepresented_extent() {
    let seeds = if cfg!(miri) { 3 } else { 40 };
    for capacity in [1, 2, 3, 7] {
        for seed in 1_u64..seeds {
            let view = view();
            let mut queue = queue(&view, capacity);
            let mut extents: Vec<(u64, u64)> = Vec::new();
            let mut covered = 0;
            let mut state = seed;
            for _ in 0..200 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let next = extents.len() as u64;
                if !state.is_multiple_of(4) {
                    queue.reserve(version(next), next * 100, (next + 1) * 100);
                    extents.push((next, next * 100));
                } else {
                    covered = covered.max(state / 4 % (next + 1));
                    queue.drain_to(version(covered));
                }
                let start = replay_from(&view);
                for &(sequence, offset) in &extents {
                    assert!(
                        sequence < covered || start <= offset,
                        "capacity {capacity} seed {seed}: start {start} above extent {sequence}"
                    );
                }
            }
            // Once a cut covers everything, the start is the tail.
            queue.drain_to(version(extents.len() as u64));
            assert_eq!(replay_from(&view), extents.len() as u64 * 100);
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
