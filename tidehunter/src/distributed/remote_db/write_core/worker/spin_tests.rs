//! Tests for the owner worker's bounded pre-park spin on the command channel.
//!
//! `spin_for_command` mirrors the publication actor's `wait_control` spin: it
//! takes a command that lands inside the budget without paying the park-to-wake
//! latency, and reports expiry so the caller falls back to its blocking receive.
//! Each test drives one path through a real bounded channel. The only timing
//! dependency is the budget expiry itself, which the spin bounds internally, so
//! every assertion is deterministic.
use super::{SpinWait, spin_for_command};
use crate::distributed::nvmeof::live_metrics::LiveNvmeCounters;
use crate::distributed::remote_db::Command;
use crate::distributed::remote_db::write_core::owner_queue::OwnerQueue;
use crate::distributed::remote_db::write_core::owner_sender::OwnerSender;
use std::sync::Arc;
use std::time::Duration;

/// A command queued before the spin starts is taken as a message, not a park.
#[test]
fn spin_takes_a_command_queued_before_the_spin() {
    let queue = Arc::new(OwnerQueue::new(8));
    let (sender, receiver) = OwnerSender::channel(8, Arc::clone(&queue), Duration::from_secs(60));
    sender
        .try_send(Command::QueueReady)
        .expect("the bounded channel admits one command");
    let counters = LiveNvmeCounters::default();
    match spin_for_command(&receiver, Some(&counters)) {
        SpinWait::Message(ordered) => assert!(
            matches!(ordered.command, Command::QueueReady),
            "the spin returns the queued command"
        ),
        SpinWait::Disconnected => panic!("the channel is connected"),
        SpinWait::Expired => panic!("a queued command is taken before the budget expires"),
    }
    let snap = counters.counts();
    assert_eq!(
        snap.owner_worker_spin_hits, 1,
        "the spin hit is counted: {}",
        snap.owner_worker_spin_hits
    );
    assert_eq!(
        snap.owner_worker_parks, 0,
        "a spin hit is not a park: {}",
        snap.owner_worker_parks
    );
}

/// An empty channel expires the spin so the caller blocks exactly as before,
/// and the fallback is counted as a park.
#[test]
fn spin_expires_on_an_empty_channel_and_counts_the_park() {
    let queue = Arc::new(OwnerQueue::new(8));
    // `_sender` stays bound so the channel remains connected for the whole spin.
    let (_sender, receiver) = OwnerSender::channel(8, Arc::clone(&queue), Duration::from_secs(60));
    let counters = LiveNvmeCounters::default();
    assert!(
        matches!(
            spin_for_command(&receiver, Some(&counters)),
            SpinWait::Expired
        ),
        "an empty channel expires the spin so the caller falls back to its blocking receive"
    );
    let snap = counters.counts();
    assert_eq!(
        snap.owner_worker_parks, 1,
        "the expired spin counts one park: {}",
        snap.owner_worker_parks
    );
    assert_eq!(
        snap.owner_worker_spin_hits, 0,
        "an expired spin is not a hit: {}",
        snap.owner_worker_spin_hits
    );
}

/// A dropped sender ends the spin as a disconnect, which the caller reports as
/// a closed worker rather than a park.
#[test]
fn spin_reports_a_disconnected_channel() {
    let queue = Arc::new(OwnerQueue::new(8));
    let (sender, receiver) = OwnerSender::channel(8, Arc::clone(&queue), Duration::from_secs(60));
    drop(sender);
    let counters = LiveNvmeCounters::default();
    assert!(
        matches!(
            spin_for_command(&receiver, Some(&counters)),
            SpinWait::Disconnected
        ),
        "a dropped sender ends the spin as a disconnect"
    );
}
