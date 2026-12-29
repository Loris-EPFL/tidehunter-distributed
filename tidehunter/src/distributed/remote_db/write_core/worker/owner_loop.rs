//! The loop of one owner worker: each turn takes what its queue and control
//! channel hold, harvests and submits frames, runs ordered controls and then
//! waits for what can unblock the next turn.

use super::super::allocation::ExtentQueue;
use super::super::completion::{AppendCompletion, WorkerAccounting};
use super::super::hooks;
use super::super::owner_queue::OwnerQueue;
use super::super::owner_sender::OwnerReceiver;
use super::super::stop_writes;
use super::super::worker_group::WorkerPolicy;
use super::{leased_failure_stage, record_lease_reservations};
use crate::distributed::group::FrameBatches;
#[cfg(test)]
use crate::distributed::remote_db::SubmitSeam;
use crate::distributed::remote_db::{
    Command, FirstFailure, GroupDrain, LeasedMembers, LocalDbError, OrderedCommand, WorkerItem,
    failure_context, first_unresolved_leased, record_first_failure, release_leased_replies,
    take_ready_group,
};
use crate::distributed::tcp::{BreakKind, Client, Receipts, TcpError};
use crate::distributed::types::BatchVersion;
use parking_lot::{Mutex, MutexGuard};
use std::collections::VecDeque;
use std::ops::ControlFlow;
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, mpsc};
use std::thread;
use std::time::Instant;
use tidehunter_sync_core::wake::WaitAt;

/// What the owner thread shares with the database and its callers.
#[derive(Clone, Copy)]
pub(super) struct Shared<'a> {
    pub(super) client: &'a Mutex<Client>,
    pub(super) completion: &'a Arc<dyn AppendCompletion>,
    pub(super) failure: &'a AtomicBool,
    pub(super) first_failure: &'a OnceLock<FirstFailure>,
    pub(super) queue: &'a OwnerQueue,
    pub(super) receiver: &'a OwnerReceiver,
    pub(super) accounting: &'a Arc<WorkerAccounting>,
    pub(super) policy: &'a WorkerPolicy,
    pub(super) partition: u32,
    pub(super) queue_capacity: usize,
    pub(super) worker_wake_fd: RawFd,
}

/// The frame a turn assembled but could not submit yet.
pub(super) type DeferredFrame = (u64, FrameBatches, LeasedMembers);

/// The state that belongs to the owner thread alone. Fields drop in this
/// order.
pub(super) struct OwnerLoop<'a> {
    pub(super) shared: Shared<'a>,
    /// Append groups a failing exit answered without sending: the stop writes
    /// them with what the queue holds.
    unsent: Vec<FrameBatches>,
    /// Harvested receipts that publication has not taken yet.
    pub(super) released: Vec<(u64, Receipts)>,
    pub(super) deferred: Option<DeferredFrame>,
    pub(super) controls: VecDeque<OrderedCommand>,
    pub(super) queued: VecDeque<WorkerItem>,
    /// The per-stream extent queue belongs to this thread alone: it reserves on
    /// submission and drops extents only on a cold `DrainTo`, so it needs no
    /// lock.
    pub(super) allocations: ExtentQueue,
    pub(super) disconnected: bool,
    /// First turn a ready stage found no free flight below `K_target`. Read
    /// only when `max_wait_us` is non-zero.
    pub(super) seal_wait_since: Option<Instant>,
    #[cfg(test)]
    pub(super) before_submit: Option<SubmitSeam>,
}

impl<'a> OwnerLoop<'a> {
    pub(super) fn new(
        shared: Shared<'a>,
        allocations: ExtentQueue,
        write_window: usize,
        #[cfg(test)] before_submit: Option<SubmitSeam>,
    ) -> Self {
        Self {
            shared,
            unsent: Vec::new(),
            released: Vec::with_capacity(write_window),
            deferred: None,
            controls: VecDeque::with_capacity(shared.queue_capacity),
            queued: VecDeque::new(),
            allocations,
            disconnected: false,
            seal_wait_since: None,
            #[cfg(test)]
            before_submit,
        }
    }

    /// Long-lived owner: bounded work each turn, ending on drained
    /// disconnection or the first fail-stop condition.
    pub(super) fn run(&mut self) {
        let client = self.shared.client;
        loop {
            if self.failed() {
                client.lock().record_live_write_error();
                break;
            }
            if self.turn(client.lock()).is_break() {
                break;
            }
        }
    }

    /// Acquire observes an authority or another owner's failure before anything
    /// else is admitted.
    pub(super) fn failed(&self) -> bool {
        self.shared.failure.load(Ordering::Acquire)
    }

    /// Records the cause and fail-stops the database. Release publishes the
    /// failure before any queued command runs.
    pub(super) fn fail(
        &self,
        uncertain: Option<BatchVersion>,
        stage: &'static str,
        error: &dyn std::fmt::Display,
    ) {
        record_first_failure(
            self.shared.first_failure,
            Some(self.shared.partition),
            uncertain,
            stage,
            error,
        );
        self.shared.failure.store(true, Ordering::Release);
    }

    /// The first version whose outcome a transport failure leaves unknown.
    pub(super) fn first_unresolved(&self, client: &Client) -> Option<BatchVersion> {
        first_unresolved_leased(
            client,
            self.deferred.as_ref().map(|(_, _, members)| members),
        )
    }

    fn turn(&mut self, mut client: MutexGuard<'_, Client>) -> ControlFlow<()> {
        // Failure may have arrived while a control or test holder kept the
        // client. Recheck before taking any READY queue entry.
        if self.failed() {
            client.record_live_write_error();
            return ControlFlow::Break(());
        }
        let credit_blocked = self.drain_queue(&client)?;
        if client.live_nvme_configured() {
            if self.failed() {
                client.record_live_write_error();
                return ControlFlow::Break(());
            }
            // Reap completions first: a harvested flight is the slot the next
            // frame may use, and harvesting publishes nothing.
            self.harvest(&mut client)?;
            // Submit the next READY frame before the harvested receipts
            // publish. Publication runs on this thread and orders by
            // `BatchVersion.sequence`, not by submit order, so frame N+1 may
            // reach the owner WAL while N is still unpublished: the state any
            // frame is in before its own publication. The submit then overlaps
            // N's publication with N+1's remote wait instead of running behind
            // it. Bounds are unchanged: one frame per turn, within the flight
            // window, and nothing is retained past the adopted prefix.
            //
            // A failure after N+1 is submitted still fail-stops: N+1 is
            // already in the slot ring, so the teardown resolves it as unknown
            // and its frame is replayed after a restart.
            let submitted = self.submit_queued(&mut client)?;
            self.publish_released(&mut client)?;
            self.advance_adoption(&mut client)?;
            if submitted {
                // This turn's frame is out and the harvested receipts of its
                // predecessor are published; the next turn harvests before it
                // submits again. A deferred frame falls through to the wait
                // below instead of spinning.
                return ControlFlow::Continue(());
            }
            if client.leased_adoption_pending()
                && client.leased_flights_in_flight() == 0
                && !matches!(self.queued.front(), Some(WorkerItem::Append(..)))
            {
                return self.wait_adoption_reply(&mut client, credit_blocked);
            }
        }

        if !self.disconnected
            && self.queued.is_empty()
            && !client.has_pending_io()
            && client.leased_flights_in_flight() == 0
            && self.deferred.is_none()
        {
            if self.shared.queue.park(WaitAt::Thread) {
                drop(client);
                self.park_for_command();
            }
            return ControlFlow::Continue(());
        }
        if self.submit_deferred(&mut client)? {
            return ControlFlow::Continue(());
        }
        // Wait for a completion only when this turn cannot make progress. A
        // deferred frame needs a free slot and a full window has none to give.
        // A queued control is progress: it drains the flights itself, so the
        // "front is not an append" park is dropped while the window has room.
        if client.leased_flights_in_flight() != 0
            && (self.deferred.is_some()
                || client.leased_flights_in_flight() >= client.leased_write_window()
                || !matches!(self.queued.front(), Some(WorkerItem::Control(_))))
        {
            return self.wait_flights(&mut client, credit_blocked);
        }
        self.progress_session(&mut client)?;
        // Acquire observes an authority failure in this turn before queued
        // commands or close.
        if client.live_nvme_configured() && self.failed() {
            client.record_live_write_error();
            return ControlFlow::Break(());
        }
        let progressed = self.run_control(&mut client)?;
        if self.disconnected && self.queued.is_empty() && self.controls.is_empty() {
            self.close_extent(&mut client);
            return ControlFlow::Break(());
        }
        drop(client);
        if !progressed {
            thread::yield_now();
        }
        ControlFlow::Continue(())
    }

    /// Takes the controls and the READY groups that fit the local bounds.
    /// `true`: the transport credit refused a READY batch.
    fn drain_queue(&mut self, client: &Client) -> ControlFlow<(), bool> {
        // Snapshot allocations and all controls that fit the bounded local
        // metadata under owner.order. A later successful send cannot fence any
        // entry below this captured bound.
        let snapshot = self.poll_controls();
        let mut credit_blocked = false;
        for _ in 0..self.shared.queue_capacity + self.shared.policy.append_occupancy {
            if self
                .controls
                .front()
                .is_some_and(|control| self.shared.queue.head() >= control.before_owner_seq)
            {
                let Some(control) = self.controls.pop_front() else {
                    unreachable!("observed ordered control");
                };
                self.queued.push_back(WorkerItem::Control(control.command));
                continue;
            }
            match self.take_group(client, snapshot)? {
                GroupDrain::Ready(group) => self.queued.push_back(group),
                GroupDrain::Empty => {
                    // An empty drain may have reached the fence without forming
                    // another append group.
                    if self
                        .controls
                        .front()
                        .is_some_and(|control| self.shared.queue.head() >= control.before_owner_seq)
                    {
                        continue;
                    }
                    break;
                }
                GroupDrain::CreditBlocked => {
                    credit_blocked = true;
                    break;
                }
            }
        }
        ControlFlow::Continue(credit_blocked)
    }

    /// Receives the controls that fit and returns the allocation bound captured
    /// with them.
    pub(super) fn poll_controls(&mut self) -> u64 {
        let Self {
            shared,
            queued,
            controls,
            disconnected,
            ..
        } = self;
        let budget = shared
            .queue_capacity
            .saturating_sub(queued.len() + controls.len());
        let (bound, closed) = shared.receiver.poll(shared.queue, budget, |ordered| {
            if !matches!(ordered.command, Command::QueueReady) {
                controls.push_back(ordered);
            }
        });
        *disconnected |= closed;
        bound
    }

    /// One READY group below the first ordered control, else below `bound`.
    pub(super) fn take_group(&self, client: &Client, bound: u64) -> ControlFlow<(), GroupDrain> {
        let control = self
            .controls
            .front()
            .map(|control| control.before_owner_seq);
        match take_ready_group(
            client,
            self.shared.queue,
            control.unwrap_or(bound),
            control.is_some(),
            self.shared.policy,
            self.shared.accounting,
            self.shared.completion,
        ) {
            Ok(drained) => ControlFlow::Continue(drained),
            Err(error) => {
                self.fail(None, "owner_queue", &error);
                self.shared
                    .completion
                    .failed(self.shared.partition, &[], error);
                ControlFlow::Break(())
            }
        }
    }

    /// Fail-stops on an error of the leased writer. A failed write resume names
    /// its own stage, so a broken link reads differently from a broken frame.
    pub(super) fn leased_failed(
        &self,
        client: &mut Client,
        stage: &'static str,
        uncertain: Option<BatchVersion>,
        error: &TcpError,
    ) {
        client.record_live_write_error();
        let stage = leased_failure_stage(client, stage);
        self.fail(uncertain, stage, error);
    }

    fn harvest(&mut self, client: &mut Client) -> ControlFlow<()> {
        if let Err(error) = client.progress_leased_flights(&mut self.released) {
            // Every frame still in flight has an unknown outcome.
            client.record_live_write_error();
            let stage = leased_failure_stage(client, "live_group");
            self.fail(self.first_unresolved(client), stage, &error);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Publishes the harvested receipts.
    fn publish_released(&mut self, client: &mut Client) -> ControlFlow<()> {
        if let Err(error) =
            release_leased_replies(&mut self.released, client.drain_released_members())
        {
            record_first_failure(
                self.shared.first_failure,
                Some(self.shared.partition),
                first_unresolved_leased(client, None),
                "leased_release_order",
                &error,
            );
            client.record_live_write_error();
            self.shared.failure.store(true, Ordering::Release);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Adoption follows publication. `written_end` advances only on harvested
    /// completions, so a request never names a frame whose write landed
    /// unobserved.
    fn advance_adoption(&mut self, client: &mut Client) -> ControlFlow<()> {
        if let Err(error) = self.try_advance_adoption(client) {
            // Every frame still in flight has an unknown outcome.
            client.record_live_write_error();
            let stage = leased_failure_stage(client, "leased_adoption");
            self.fail(self.first_unresolved(client), stage, &error);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn try_advance_adoption(&self, client: &mut Client) -> Result<(), TcpError> {
        if client.leased_adoption_pending() {
            client.progress_session()?;
            // A refusal here is the owner's verdict and still fails the
            // database; a transport break resumes inside the step.
            client.leased_step(BreakKind::Session, "harvest_adoption", |client| {
                client.harvest_leased_adoption()
            })?;
        }
        if matches!(self.queued.front(), Some(WorkerItem::Append(..)) | None) {
            client.leased_step(BreakKind::Session, "submit_adoption", |client| {
                client.submit_leased_adoption(false)
            })?;
        }
        Ok(())
    }

    /// The control slot progresses only on this thread: waits for its reply or
    /// its deadline on the session socket, and for a queue entry, a command or
    /// a close on the eventfd they signal. The next turn takes what woke it.
    /// The client stays locked: no other exchange can start while the slot is
    /// taken. A guard regression would wait here with a frame in flight.
    fn wait_adoption_reply(
        &mut self,
        client: &mut Client,
        credit_blocked: bool,
    ) -> ControlFlow<()> {
        hooks::adoption_wait(client);
        // With credit blocked a READY entry cannot be taken either, so waiting
        // without its wake is correct.
        if !self.shared.queue.park(WaitAt::Io) && !credit_blocked {
            return ControlFlow::Continue(());
        }
        if self.controls.len() == self.shared.queue_capacity {
            self.shared.receiver.note_full_park();
        } else if !self.disconnected
            && self.queued.len() + self.controls.len() < self.shared.queue_capacity
        {
            // A ring progress pass may have consumed the signal of a command
            // sent since this turn's poll: look at the channel before
            // sleeping.
            match self.shared.receiver.try_recv() {
                Ok(ordered) => {
                    if !matches!(ordered.command, Command::QueueReady) {
                        self.controls.push_back(ordered);
                    }
                    self.shared.queue.unpark();
                    return ControlFlow::Continue(());
                }
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.disconnected = true;
                    self.shared.queue.unpark();
                    return ControlFlow::Continue(());
                }
            }
        }
        // Nothing between the channel check and this wait reads the eventfd.
        let waited = client.wait_session_reply_or_wake(self.shared.worker_wake_fd);
        self.shared.queue.unpark();
        if let Err(error) = waited {
            client.record_live_write_error();
            self.fail(
                first_unresolved_leased(client, None),
                "leased_adoption_wait",
                &error,
            );
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Sleeps until a command, a READY entry or a close. The caller published
    /// the thread park in the owner queue and dropped the client.
    fn park_for_command(&mut self) {
        if self.controls.len() == self.shared.queue_capacity {
            self.shared.receiver.park_full();
        } else {
            match self.shared.receiver.park_recv() {
                Ok(ordered) if matches!(ordered.command, Command::QueueReady) => {}
                Ok(ordered) => self.controls.push_back(ordered),
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => self.disconnected = true,
            }
        }
        self.shared.queue.unpark();
    }

    fn wait_flights(&mut self, client: &mut Client, credit_blocked: bool) -> ControlFlow<()> {
        if !self.shared.queue.park(WaitAt::Io) && !credit_blocked {
            return ControlFlow::Continue(());
        }
        let waited = client.wait_leased_flights();
        self.shared.queue.unpark();
        if let Err(error) = waited {
            client.record_live_write_error();
            let stage = leased_failure_stage(client, "live_group");
            self.fail(self.first_unresolved(client), stage, &error);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Progresses the control session. A broken session answers the queued work
    /// and keeps its batches for the last writes.
    fn progress_session(&mut self, client: &mut Client) -> ControlFlow<()> {
        if client.has_pending_io()
            && let Err(error) = client.progress_session()
        {
            self.fail(None, "transport_progress", &error);
            let message = error.to_string();
            for command in self.queued.drain(..) {
                match command {
                    WorkerItem::Append(batches, reply) => {
                        let first = batches[0].version();
                        let _ = reply.send(Err(LocalDbError::unknown(first, &message)));
                        self.unsent.push(batches);
                    }
                    WorkerItem::Control(Command::Seal(_, reply)) => {
                        let _ = reply.send(Err(LocalDbError::new(&message)));
                    }
                    WorkerItem::Control(Command::Control(_)) => {}
                    WorkerItem::Control(Command::QueueReady) => {}
                    // The ack sender is dropped: the snapshot sees a
                    // disconnect and treats the drain as unperformed instead of
                    // covering a failed queue.
                    WorkerItem::Control(Command::DrainTo(..)) => {}
                }
            }
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    /// Settles the leased route before the control at the front of the queue
    /// runs. `false`: the database failed and the control must not run.
    fn prepare_control(&mut self, client: &mut Client) -> bool {
        if !client.live_nvme_configured() {
            return true;
        }
        // Acquire observes a fatal checkpoint or another owner's failure
        // immediately before dispatching another command.
        if self.failed() {
            client.record_live_write_error();
            return false;
        }
        let result = match self.queued.front() {
            Some(WorkerItem::Control(Command::Seal(..) | Command::Control(_))) => {
                // A checkpoint or lifecycle exchange settles the leased route
                // first and records what it waited for a pending asynchronous
                // adoption.
                client.close_leased_extent_for_control(&mut self.released)
            }
            // A save's drain needs only the reservations this worker recorded
            // at each submission: the frames in flight and their adoption need
            // no wait.
            _ => Ok(()),
        };
        let result = result.and_then(|()| {
            release_leased_replies(&mut self.released, client.drain_released_members())
        });
        if let Err(error) = result {
            client.record_live_write_error();
            self.fail(
                first_unresolved_leased(client, None),
                "leased_command",
                &error,
            );
            return false;
        }
        true
    }

    /// Runs the control at the front of the queue, if there is one. `true`: one
    /// ran.
    fn run_control(&mut self, client: &mut Client) -> ControlFlow<(), bool> {
        if !matches!(
            self.queued.front(),
            Some(WorkerItem::Control(
                Command::Seal(..) | Command::DrainTo(..) | Command::Control(_)
            ))
        ) {
            return ControlFlow::Continue(false);
        }
        if !self.prepare_control(client) {
            return ControlFlow::Break(());
        }
        let Some(WorkerItem::Control(command)) = self.queued.pop_front() else {
            return ControlFlow::Break(());
        };
        match command {
            Command::Control(operation) => operation(client),
            Command::DrainTo(target, ack) => {
                // Cold path, at most once per real snapshot store. Reserve
                // everything the writer has allocated first, then treat the
                // snapshot's stored cut as authoritative: every extent below it
                // is covered by the region and must not be replayed.
                record_lease_reservations(client, &mut self.allocations, self.shared.accounting);
                self.allocations.drain_to(target);
                let _ = ack.send(Ok(()));
            }
            Command::Seal(epoch, reply) => {
                let _ = reply.send(client.seal(epoch).map_err(LocalDbError::component));
            }
            Command::QueueReady => {}
        }
        ControlFlow::Continue(true)
    }

    /// The last step of a drained, disconnected worker.
    fn close_extent(&mut self, client: &mut Client) {
        if client.live_nvme_configured()
            && let Err(error) = client.close_leased_extent(&mut self.released)
        {
            self.leased_failed(client, "leased_close", None, &error);
        }
    }

    /// Answers every caller the loop still holds, writes what a failed database
    /// left unsent and drains a failed writer.
    pub(super) fn finish(mut self) {
        let Shared {
            client,
            completion,
            first_failure,
            queue,
            partition,
            ..
        } = self.shared;
        let message = failure_context(
            first_failure,
            "leased worker stopped with unknown write outcome",
        );
        // Every frame still in the ring, and every walk whose receipts were not
        // yet handed to publication, resolves its callers as unknown. Take them
        // under the lock, then reply after it is released: a reply runs caller
        // and publisher callbacks that must not run under this mutex.
        let unresolved = client.lock().take_unresolved_members();
        for members in unresolved {
            for (version, _, reply) in members {
                let _ = reply.send(Err(LocalDbError::unknown(version, &message)));
            }
        }
        let deferred_batches = self.deferred.take().map(|(_, batches, members)| {
            for (version, _, reply) in members {
                let _ = reply.send(Err(LocalDbError::unknown(version, &message)));
            }
            batches
        });
        if self.failed() {
            let message =
                failure_context(first_failure, "owner worker stopped with unresolved writes");
            // Before the last writes, so that no caller waits for them.
            completion.failed(partition, &[], LocalDbError::new(message));
            let refused = client.lock().take_refused_group();
            // Oldest first: taken from the queue in this order.
            let held = refused
                .into_iter()
                .chain(deferred_batches.filter(|batches| !batches.is_empty()))
                .chain(std::mem::take(&mut self.unsent))
                .chain(std::mem::take(&mut self.queued).into_iter().filter_map(
                    |item| match item {
                        WorkerItem::Append(batches, _) => Some(batches),
                        WorkerItem::Control(_) => None,
                    },
                ));
            stop_writes::write_held(client, held, queue);
        }
        // Take only ownership under the lock. Terminal DMA drain stays on this
        // worker, outside the mutex needed by shutdown.
        let failed_writer = client.lock().take_failed_live_writer();
        if let Some(mut writer) = failed_writer
            && let Err(error) = writer.drain_failed()
        {
            // Release publishes drain failure without returning DMA.
            self.fail(None, "leased_drain", &error);
            completion.failed(partition, &[], LocalDbError::new(error.to_string()));
        }
    }
}
