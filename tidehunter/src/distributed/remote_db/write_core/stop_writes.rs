//! The last writes of a fail-stop.
//!
//! A batch in an owner's queue already has its version, and recovery keeps
//! only the versions below the first missing one: a batch left behind here
//! drops every confirmed write above it, on every owner. So a worker that
//! stops first writes out what it holds. The data path ends in the storage
//! server's kernel target, which outlives the owner process, so this works
//! while the control session is dead. It opens no session and resumes none;
//! the lease check before every write bounds it like any other write.

use super::owner_queue::OwnerQueue;
use crate::distributed::group::{FRAME_HEADER_LEN, FrameBatches};
use crate::distributed::tcp::{Client, LeasedSubmit, LiveGroupBudget, Receipts};
use crate::distributed::write_timeline::WriteTimeline;
use parking_lot::Mutex;
use smallvec::smallvec;
use std::thread;
use std::time::{Duration, Instant};

/// The longest one owner's last writes go on. Healthy ones take milliseconds;
/// this ends the wait for a caller that never hands its batch over and for a
/// stuck device.
const STOP_WRITE_BOUND: Duration = Duration::from_secs(1);

/// Writes `held`, the groups this worker had taken, and then every batch of
/// `queue`, in version order. It stops at the first group this writer cannot
/// place: later ones would be above a missing version.
///
/// The caller has published the failure, so no version is drawn any more.
pub(super) fn write_held(
    client: &Mutex<Client>,
    held: impl IntoIterator<Item = FrameBatches>,
    queue: &OwnerQueue,
    timeline: &WriteTimeline,
    partition: u32,
) {
    // A draw holds this lock while it checks for the failure, so the
    // reservations of this queue end here.
    let until = queue.capture_order(|next| next);
    let deadline = Instant::now() + STOP_WRITE_BOUND;
    if !client.lock().begin_stop_writes(deadline) {
        return;
    }
    let mut held = held.into_iter();
    let mut released = Vec::new();
    // The groups are placed in the order of the owner's log.
    let mut last = None;
    while Instant::now() < deadline {
        let next = held.next().or_else(|| {
            queue
                .take_ready_before(until, |_| true)
                .map(|(_, batch, _)| smallvec![batch])
        });
        let Some(batches) = next else {
            if queue.head() >= until {
                break;
            }
            // The caller of the head has its version and still encodes it.
            // The client is not locked here: that caller may need it.
            thread::yield_now();
            continue;
        };
        debug_assert!(
            batches.iter().all(|batch| {
                let sequence = batch.version().sequence;
                last.replace(sequence).is_none_or(|last| last < sequence)
            }),
            "the last writes of an owner left its log order"
        );
        let mut client = client.lock();
        if !write_group(&mut client, batches, timeline, partition, &mut released) {
            break;
        }
    }
    let mut client = client.lock();
    // A frame can still wait in its page for a flush. An error leaves the
    // failure as it is: there is no one to report it to.
    let _ = client.drain_leased_flights(&mut released, Some(timeline));
    client.end_stop_writes();
}

/// Frames one group behind everything framed before it. `false`: this writer
/// can place no more.
fn write_group(
    client: &mut Client,
    mut batches: FrameBatches,
    timeline: &WriteTimeline,
    partition: u32,
    released: &mut Vec<(u64, Receipts)>,
) -> bool {
    let frame_len = client
        .live_group_budget()
        .extend(0, LiveGroupBudget::EMPTY_PAYLOAD, &batches)
        .map_or(usize::MAX, |(_, payload)| {
            payload.saturating_add(FRAME_HEADER_LEN)
        });
    let mut deferred = false;
    // A switch of extent defers the frame until the skip marker landed.
    for _ in 0..4 {
        // Wait only where the writer's own gate would: a frame that ends in a
        // page still in flight, or a full window.
        if deferred || client.leased_packed_seal_withheld(frame_len) {
            if client
                .drain_leased_flights(released, Some(timeline))
                .is_err()
            {
                return false;
            }
            // Nothing is published: the callers have their outcome.
            released.clear();
            drop(client.drain_released_members());
        }
        let epoch = batches[0].version().epoch;
        match client.submit_leased_group(epoch, batches, timeline, partition, false, false) {
            Ok(LeasedSubmit::Submitted(_)) => return true,
            Ok(LeasedSubmit::Deferred(returned)) => batches = returned,
            Err(_) => return false,
        }
        deferred = true;
    }
    false
}
