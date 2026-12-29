// The transport worker uses its enclosing database's private control types.
#[allow(clippy::wildcard_imports)]
use super::super::*;
use super::allocation::ExtentQueue;
use crate::distributed::hybrid::loader::AllocationView;

mod owner_loop;
mod submit;

use owner_loop::{OwnerLoop, Shared};

/// Fail-stops the database when a write worker unwinds from a panic. The
/// unwind skips the report at the end of its loop: without this one no waiting
/// caller is answered before its deadline and the database stays writable. Only
/// an unwinding build gets here; the release profile aborts.
struct FailOnUnwind<'a> {
    completion: &'a dyn AppendCompletion,
    partition: u32,
}

impl Drop for FailOnUnwind<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            let error = LocalDbError::new("owner worker thread panicked");
            self.completion.failed(self.partition, &[], error);
        }
    }
}

/// Move every per-batch extent the leased writer allocated since the last call
/// into this stream's allocation queue, in WAL offset order.
///
/// A frame is written contiguously by one worker, so reservation order is
/// offset order. A frame whose reservation is not yet recorded only makes the
/// next snapshot's `replay_from` over-wide (its `tail` is the end of the last
/// recorded extent, which is at or below the unrecorded frame), never narrow;
/// a reservation is what lets the queue drop an extent the snapshot's stored
/// cut already covers.
///
/// The queue's cap hits are republished here, the only place the queue grows, so
/// `PipelineStats::allocation_cap_hits` is readable without touching the worker
/// thread's state.
fn record_lease_reservations(
    client: &mut Client,
    queue: &mut ExtentQueue,
    accounting: &WorkerAccounting,
) {
    client.take_lease_reservations(|version, address| {
        // The next member starts on the frame grid, so the tail rounded up to
        // it skips no batch. A tail at the raw member end is below the sealed
        // stream end and off the grid, which replays the whole fragment.
        let end = address
            .offset
            .saturating_add(u64::from(address.len))
            .next_multiple_of(8);
        queue.reserve(version, address.offset, end);
    });
    accounting.record_allocation_cap_hits(queue.cap_hits());
}

/// The stage a leased write failure belongs to. A resume that refused or
/// failed names `live_resume`, so an operator can tell a broken link from a
/// broken frame in the first-failure record.
fn leased_failure_stage(client: &mut Client, stage: &'static str) -> &'static str {
    if client.take_resume_failure() {
        "live_resume"
    } else {
        stage
    }
}

impl ClientWorker {
    #[allow(
        clippy::too_many_arguments,
        reason = "construction takes the bounded control channels, the shared diagnostics and the one allocation stream; a builder would duplicate this list without removing a parameter"
    )]
    pub(in crate::distributed::remote_db) fn start(
        mut client: Client,
        queue_capacity: usize,
        failure: Arc<std::sync::atomic::AtomicBool>,
        diagnostics: WorkerDiagnostics,
        completion: Arc<dyn AppendCompletion>,
        allocations: Arc<AllocationView>,
        stream: u32,
        allocation_generation: u64,
        allocation_capacity: std::num::NonZeroUsize,
    ) -> std::io::Result<Self> {
        let WorkerDiagnostics {
            timeout,
            first_failure,
            partition,
            policy,
            #[cfg(test)]
            before_submit,
        } = diagnostics;
        let worker_wake = Arc::new(crate::distributed::sys::eventfd()?);
        client.set_worker_wake(std::os::fd::AsRawFd::as_raw_fd(&*worker_wake));
        // The hybrid index needs every owner allocation (position and replay
        // start); recording is opt-in so no other route retains an entry, and the
        // worker drains it after each submission.
        client.enable_lease_reservations();
        let granted_end = client.granted_end();
        let thread_wake = Arc::clone(&worker_wake);
        let leased_write_window = client.leased_write_window();
        let client = Arc::new(Mutex::new(client));
        let worker_client = Arc::clone(&client);
        let queue = Arc::new(OwnerQueue::new(policy.window));
        let (sender, receiver) = OwnerSender::channel(queue_capacity, Arc::clone(&queue), timeout);
        sender.set_worker_wake(Arc::clone(&worker_wake));
        let worker_queue = Arc::clone(&queue);
        let accounting = Arc::new(WorkerAccounting::default());
        let worker_accounting = Arc::clone(&accounting);
        #[cfg(test)]
        let caller_failure = Arc::clone(&failure);
        #[cfg(test)]
        let caller_first_failure = Arc::clone(&first_failure);
        #[cfg(test)]
        let test_allocation = Arc::clone(&allocations);
        let thread = thread::Builder::new()
            .name("value-wal-tcp".into())
            .spawn(move || {
                // Declared first, so it drops after every guard of the loop:
                // the fail-stop takes their locks.
                let _fail_on_unwind = FailOnUnwind {
                    completion: &*completion,
                    partition,
                };
                let allocations = ExtentQueue::new(
                    allocations,
                    stream,
                    partition,
                    allocation_generation,
                    allocation_capacity,
                );
                let shared = Shared {
                    client: &worker_client,
                    completion: &completion,
                    failure: &failure,
                    first_failure: &first_failure,
                    queue: &worker_queue,
                    receiver: &receiver,
                    accounting: &worker_accounting,
                    policy: &policy,
                    partition,
                    queue_capacity,
                    worker_wake_fd: std::os::fd::AsRawFd::as_raw_fd(&*thread_wake),
                };
                let mut owner = OwnerLoop::new(
                    shared,
                    allocations,
                    leased_write_window,
                    #[cfg(test)]
                    before_submit,
                );
                owner.run();
                owner.finish();
            })?;
        sender.set_worker(thread.thread().clone());
        Ok(Self {
            client,
            granted_end,
            sender: Some(Arc::new(sender)),
            worker_wake,
            thread: Mutex::new(Some(thread)),
            queue,
            accounting,
            #[cfg(test)]
            failure: caller_failure,
            #[cfg(test)]
            first_failure: caller_first_failure,
            #[cfg(test)]
            partition,
            #[cfg(test)]
            test_completion: None,
            #[cfg(test)]
            allocation: test_allocation,
        })
    }
}

#[cfg(test)]
mod seal_policy_tests;
