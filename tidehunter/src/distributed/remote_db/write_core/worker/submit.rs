//! Frame assembly and submission: which queued groups go into the next frame,
//! whether it is sealed now, and what happens when the writer takes, defers or
//! refuses it.

use super::super::worker_group::ready_left;
use super::owner_loop::OwnerLoop;
use super::{leased_failure_stage, record_lease_reservations};
use crate::distributed::group::{FRAME_HEADER_LEN, FrameBatches};
use crate::distributed::remote_db::{
    GroupDrain, LeasedMembers, LeasedSealMode, LocalDbError, WorkerItem,
};
use crate::distributed::tcp::{Client, LeasedSubmit, LiveGroupBudget};
use std::ops::ControlFlow;
use std::time::Instant;

/// The queued groups that go into the next frame.
struct NextFrame {
    /// Groups at the front of the local queue.
    take: usize,
    len: usize,
    /// The frame cannot grow.
    full: bool,
}

impl OwnerLoop<'_> {
    /// Assembles the next frame from the queued groups and submits it. `true`:
    /// a frame was submitted.
    pub(super) fn submit_queued(&mut self, client: &mut Client) -> ControlFlow<(), bool> {
        if self.deferred.is_some()
            || client.leased_flights_in_flight() >= client.leased_write_window()
        {
            return ControlFlow::Continue(false);
        }
        let Some(WorkerItem::Append(batches, _)) = self.queued.front() else {
            return ControlFlow::Continue(false);
        };
        let epoch = batches[0].version().epoch;
        #[cfg(test)]
        if let Some(action) = self
            .before_submit
            .as_ref()
            .and_then(crate::distributed::remote_db::SubmitSeam::take)
        {
            // Test seam: a group the top-of-turn drain left ALLOCATED becomes
            // READY here, before the re-drain below and before any submission,
            // which is the window that re-drain exists for.
            action();
        }
        self.merge_ready_groups(client)?;
        let frame = self.next_frame(client, epoch);
        if !self.seals_now(client, &frame) {
            return ControlFlow::Continue(false);
        }
        self.submit_frame(client, epoch, frame)
    }

    /// Last-moment merge: takes groups that became READY after this turn's
    /// drain. Re-polls first, as at the top of the turn: the fresh allocation
    /// snapshot and every control sent before it are captured together, so a
    /// newer entry can never pass a control. An empty or ALLOCATED head ends it
    /// at once; a lone batch is never held back.
    fn merge_ready_groups(&mut self, client: &Client) -> ControlFlow<()> {
        let fresh = self.poll_controls();
        for _ in 0..self.shared.queue_capacity {
            match self.take_group(client, fresh)? {
                GroupDrain::Ready(group) => self.queued.push_back(group),
                GroupDrain::Empty | GroupDrain::CreditBlocked => break,
            }
        }
        ControlFlow::Continue(())
    }

    fn next_frame(&self, client: &Client, epoch: u64) -> NextFrame {
        let budget = client.live_group_budget();
        let mut take = 0usize;
        let mut count = 0usize;
        let mut full = false;
        let mut payload = LiveGroupBudget::EMPTY_PAYLOAD;
        for command in &self.queued {
            let WorkerItem::Append(batches, _) = command else {
                break;
            };
            if batches[0].version().epoch != epoch {
                break;
            }
            match budget.extend(count, payload, batches) {
                Some((next_count, next_payload)) => {
                    count = next_count;
                    payload = next_payload;
                    take += 1;
                }
                // The first group is sent alone even if it exceeds the budget,
                // so the owner reports the real limit error.
                None if take == 0 => {
                    take = 1;
                    break;
                }
                None => {
                    full = true;
                    break;
                }
            }
        }
        // A frame at its member cap cannot grow even when no further group is
        // queued to prove it.
        full |= count >= budget.max_batches();
        NextFrame {
            take,
            len: payload.saturating_add(FRAME_HEADER_LEN),
            full,
        }
    }

    /// The seal rule, and the start of the wait of a frame it holds back.
    fn seals_now(&mut self, client: &mut Client, frame: &NextFrame) -> bool {
        let seal = &self.shared.policy.seal;
        // Adaptive seal: `unresolved` counts this owner's READY groups plus the
        // members of every frame still in flight, the caller occupancy the
        // coalescing bound divides by `p_min`. The bound is structural, not a
        // timer. Only the adaptive rule reads it, so the default does not walk
        // the queue.
        let unresolved = match seal.mode {
            LeasedSealMode::Adaptive => self
                .queued
                .iter()
                .map(|item| match item {
                    WorkerItem::Append(batches, _) => batches.len(),
                    WorkerItem::Control(_) => 0,
                })
                .sum::<usize>()
                .saturating_add(client.leased_members_in_flight()),
            LeasedSealMode::WorkConserving => 0,
        };
        let k_target = seal.k_target(unresolved, client.leased_seal_limit());
        // `max_wait_us == 0` keeps the default path free of any clock read.
        let waited_us = if seal.max_wait_us == 0 {
            0
        } else {
            self.seal_wait_since.map_or(0, |since| {
                since.elapsed().as_micros().min(u128::from(u64::MAX)) as u64
            })
        };
        let seal_now = frame.take != 0
            && !client.leased_packed_seal_withheld(frame.len)
            && client.leased_seal_now(k_target, seal.max_wait_us, frame.full, waited_us);
        if seal_now {
            self.seal_wait_since = None;
        } else if frame.take != 0 && seal.max_wait_us != 0 {
            // The ready stage waits for a free flight, or for an in-flight
            // packed page to finish before its seal gate admits it. The page
            // write's own deadline bounds the latter; this knob bounds the
            // flight wait.
            self.seal_wait_since.get_or_insert_with(Instant::now);
        } else if frame.take == 0 {
            self.seal_wait_since = None;
        }
        seal_now
    }

    fn submit_frame(
        &mut self,
        client: &mut Client,
        epoch: u64,
        frame: NextFrame,
    ) -> ControlFlow<(), bool> {
        let mut merged = FrameBatches::new();
        let mut members = LeasedMembers::with_capacity(frame.take);
        for _ in 0..frame.take {
            let Some(WorkerItem::Append(batches, reply)) = self.queued.pop_front() else {
                unreachable!("append queue front changed");
            };
            members.push((batches[0].version(), batches.len(), reply));
            if merged.is_empty() {
                // Transfer the first command's allocation with its batches.
                merged = batches;
            } else {
                merged.extend(batches);
            }
        }
        let first = members[0].0;
        // READY entries before the first ordered control.
        let left = ready_left(
            self.shared.queue,
            self.controls
                .front()
                .map_or(u64::MAX, |control| control.before_owner_seq),
            self.shared.policy,
            &self.queued,
        );
        match client.submit_leased_group(epoch, merged, self.queued.is_empty()) {
            Ok(LeasedSubmit::Submitted(id)) => {
                record_lease_reservations(client, &mut self.allocations, self.shared.accounting);
                if let Some(counters) = client.live_counters() {
                    counters.record_submit_ready_left(left, frame.full);
                }
                self.attach_members(client, id, members)?;
                ControlFlow::Continue(true)
            }
            Ok(LeasedSubmit::Deferred(batches)) => {
                self.deferred = Some((epoch, batches, members));
                ControlFlow::Continue(false)
            }
            Err(error) => {
                self.deferred = Some((epoch, FrameBatches::new(), members));
                client.record_live_write_error();
                let stage = leased_failure_stage(client, "live_group");
                self.fail(Some(first), stage, &error);
                ControlFlow::Break(())
            }
        }
    }

    /// Submits the frame an earlier turn could not. `true`: it went out.
    pub(super) fn submit_deferred(&mut self, client: &mut Client) -> ControlFlow<(), bool> {
        let Some((epoch, batches, members)) = self.deferred.take() else {
            return ControlFlow::Continue(false);
        };
        match client.submit_leased_group(epoch, batches, self.queued.is_empty()) {
            Ok(LeasedSubmit::Submitted(id)) => {
                record_lease_reservations(client, &mut self.allocations, self.shared.accounting);
                if let Some(counters) = client.live_counters() {
                    counters.record_deferred_submit();
                }
                self.attach_members(client, id, members)?;
                ControlFlow::Continue(true)
            }
            Ok(LeasedSubmit::Deferred(batches)) => {
                self.deferred = Some((epoch, batches, members));
                ControlFlow::Continue(false)
            }
            Err(error) => {
                self.deferred = Some((epoch, FrameBatches::new(), members));
                client.record_live_write_error();
                let stage = leased_failure_stage(client, "live_group");
                self.fail(None, stage, &error);
                ControlFlow::Break(())
            }
        }
    }

    /// The frame's caller handles live in its slot from here until the release
    /// walk exports them with its receipts.
    fn attach_members(
        &self,
        client: &mut Client,
        id: u64,
        mut members: LeasedMembers,
    ) -> ControlFlow<()> {
        if let Err(error) = client.attach_leased_members(id, &mut members) {
            let message = error.to_string();
            for (version, _, reply) in members {
                let _ = reply.send(Err(LocalDbError::unknown(version, &message)));
            }
            client.record_live_write_error();
            self.fail(None, "leased_slot", &error);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}
