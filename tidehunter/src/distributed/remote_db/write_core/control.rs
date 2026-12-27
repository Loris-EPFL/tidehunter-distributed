use super::super::{
    AuthorityWriteStats, LocalDbError, LocalDbStats, PipelineStats, WriteProfileSnapshot,
    failure_context, receive,
};
use super::completion::DrainStop;
use super::core::WriteCore;
use super::publisher_actor::{CaptureView, ColdWaiterGuard, ControlMsg};
use crate::distributed::hybrid::StoredSnapshot;
use crate::distributed::hybrid::pacing::PaceSignals;
use crate::distributed::hybrid::region::OlderStream;
use crate::distributed::types::BatchVersion;
use crate::lock_metrics::{self, EvidenceSource};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

impl WriteCore {
    pub(in crate::distributed::remote_db) fn drain(&self) -> Result<(), LocalDbError> {
        self.ensure_healthy()
            .map_err(|error| self.with_first_failure_version(error))?;
        let next = self.sequencer.next();
        #[cfg(test)]
        if !self.floor.covers(next) {
            let entered = self.test_hooks.lock().drain_wait_entered.take();
            if let Some(entered) = entered {
                let _ = entered.try_send(());
            }
        }
        self.wait_published_before(next)
    }

    /// Native `flush`: waits for the published prefix, then runs one native
    /// snapshot pass, which stores only what the owners synced. A wait that
    /// ends first is returned to the caller; any other failed pass is
    /// fail-stop, as native's snapshot thread is.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn flush_index(
        self: &Arc<Self>,
    ) -> Result<StoredSnapshot, LocalDbError> {
        let next = self.sequencer.next();
        self.wait_published_before(next)?;
        let never = AtomicBool::new(false);
        let mut deferral = None;
        let result = self.snapshot_with_gate(&never, &mut deferral);
        match (result, deferral) {
            (_, Some(deferral)) => Err(deferral),
            (Err(error), None) => {
                self.fail(LocalDbError::new(error.message()));
                Err(error)
            }
            (result, None) => result,
        }
    }

    /// One cadence snapshot pass over the index, with the retained older
    /// generations named so the stored region keeps a row for each. A wait for
    /// the owners that ends first leaves the previous region and files in place,
    /// and the next cadence check retries; a failed owner or store is an error.
    pub(in crate::distributed::remote_db) fn snapshot_table(
        &self,
    ) -> Result<StoredSnapshot, LocalDbError> {
        self.snapshot_with_gate(&AtomicBool::new(false), &mut None)
    }

    fn snapshot_with_gate(
        &self,
        cancel: &AtomicBool,
        deferral: &mut Option<LocalDbError>,
    ) -> Result<StoredSnapshot, LocalDbError> {
        let (older, durable_ends) = self.region_streams()?;
        self.table.snapshot_with(&older, &durable_ends, |named| {
            // An older epoch's streams were synced when they were sealed.
            let next = if named.epoch < self.epoch {
                0
            } else {
                named.sequence
            };
            self.await_store_durable(next, cancel, deferral)
        })
    }

    /// A snapshot that covers a relocation scan cut; see
    /// `HybridTable::snapshot_for_relocation_with`.
    ///
    /// It is the store that covers each relocation stripe. A re-point is in no
    /// WAL, so this store must find it written before the old file goes, and a
    /// periodic store leaves a cell it flushed recently. It waits until every version
    /// allocated when it runs is synced: the stripe's copies and the newer
    /// writes that hide its old values, whose files the adopted starts retire;
    /// native syncs the value WAL before it deletes files. Setting `cancel`
    /// ends the wait.
    pub(in crate::distributed::remote_db) fn snapshot_table_for_relocation(
        &self,
        q: BatchVersion,
        cancel: &AtomicBool,
    ) -> Result<StoredSnapshot, LocalDbError> {
        self.store_for_scan(q, cancel, None)
    }

    /// [`Self::snapshot_table_for_relocation`] after one stripe of a
    /// relocation pass: paced when the index is configured so
    /// (`hybrid/pacing.rs`).
    pub(in crate::distributed::remote_db) fn snapshot_table_for_stripe(
        &self,
        q: BatchVersion,
        cancel: &AtomicBool,
    ) -> Result<StoredSnapshot, LocalDbError> {
        let owner_near_full = || {
            self.clients.iter().enumerate().any(|(owner, client)| {
                // Relaxed: a hint, as in admission.
                let end = client.granted_end.load(Ordering::Relaxed);
                self.room.past_half(owner, end)
            })
        };
        let signals = PaceSignals {
            cancel,
            gate: &self.save_pause,
            owner_near_full: &owner_near_full,
        };
        let pace = self.table.config().paced_cleanup_save.then_some(&signals);
        self.store_for_scan(q, cancel, pace)
    }

    fn store_for_scan(
        &self,
        q: BatchVersion,
        cancel: &AtomicBool,
        pace: Option<&PaceSignals<'_>>,
    ) -> Result<StoredSnapshot, LocalDbError> {
        let (older, durable_ends) = self.region_streams()?;
        self.table
            .snapshot_for_relocation_with(q, pace, &older, &durable_ends, |_| {
                self.await_store_durable(self.sequencer.next(), cancel, &mut None)
            })
    }

    /// The durability gate of a control-region store, native's value WAL sync
    /// before the region: every batch below `next` is published and synced on
    /// its owner. The store runs it after its passes captured the cells.
    ///
    /// `Ok(false)`: the wait ended first (a slow owner, or `cancel`); the pass
    /// stores nothing, the previous region stays and `deferral` names why.
    ///
    /// # Errors
    /// A failed owner or database: the prefix cannot become durable.
    fn await_store_durable(
        &self,
        next: u64,
        cancel: &AtomicBool,
        deferral: &mut Option<LocalDbError>,
    ) -> Result<bool, LocalDbError> {
        let Some(cut) = self.durable_cut.get() else {
            return Ok(true);
        };
        let published = self.wait_published_before(next);
        // The log bit of the step that did not finish.
        let reason = if published.is_err() { 1 } else { 2 };
        let waited = published.and_then(|()| {
            cut.wait_through(next, self.config.timeout, || {
                // Relaxed: the canceller sets the flag and then takes the wait
                // lock, held by this reader until it parks, to notify.
                if cancel.load(Ordering::Relaxed) {
                    return Err(LocalDbError::new("durable cut wait cancelled"));
                }
                self.ensure_healthy()
            })
        });
        match waited {
            Ok(()) => Ok(true),
            Err(error) if error.is_durable_cut_failed() || self.ensure_healthy().is_err() => {
                Err(error)
            }
            Err(error) => {
                // Relaxed: a diagnostic count and its log limit order nothing.
                self.store_deferrals.fetch_add(1, Ordering::Relaxed);
                if self
                    .store_deferrals_logged
                    .fetch_or(reason, Ordering::Relaxed)
                    & reason
                    == 0
                {
                    eprintln!("warning: region store deferred, the previous one stays: {error}");
                }
                *deferral = Some(error);
                Ok(false)
            }
        }
    }

    /// What one store needs to know about the owner streams.
    ///
    /// First, every retained older `(owner partition, fencing generation)`
    /// stream: the manifest's retained set below the serving generation, each
    /// with the publisher position's `durable_end`.
    ///
    /// Second, per owner partition, the proven durable byte end of its serving
    /// stream: the counter of the end the owner reported as synced to the
    /// durable cut. The store reads it under its pass lock, so a later store
    /// never names an earlier bound. Before the durable cut starts nothing of
    /// this generation is proven durable, so the bound is zero.
    ///
    /// Read cold from one actor capture, the way `take_snapshot` reads it, and
    /// released before the pass starts (no lock is held across the store). The
    /// retained set changes only at open (`fencing_generations::maintain`) or by
    /// an offline trim, and an older stream is sealed, so the set and its ends
    /// cannot change between this read and the store that uses it.
    #[allow(
        clippy::type_complexity,
        reason = "the two inputs of one store; a struct would only rename them"
    )]
    pub(super) fn region_streams(
        &self,
    ) -> Result<(Vec<OlderStream>, Vec<(u32, &AtomicU64)>), LocalDbError> {
        // A failed capture must fail the store, never shorten it: a region that
        // does not name a retained generation loses that stream's replay floor.
        let state = self.capture_publisher()?;
        let retained = super::super::fencing_generations::served_below(&state.manifest, self.epoch);
        let mut streams = Vec::with_capacity(self.config.endpoints.len() * retained.len());
        for endpoint in &self.config.endpoints {
            for &generation in &retained {
                streams.push(OlderStream {
                    partition: endpoint.partition,
                    generation,
                    durable_end: state
                        .positions
                        .get(&(endpoint.partition, generation))
                        .map(|position| position.durable_end),
                });
            }
        }
        static NOTHING_DURABLE: AtomicU64 = AtomicU64::new(0);
        let cut = self.durable_cut.get();
        let durable_ends = self
            .config
            .endpoints
            .iter()
            .enumerate()
            .map(|(node, endpoint)| {
                let end = cut.and_then(|cut| cut.synced_end(node));
                (endpoint.partition, end.unwrap_or(&NOTHING_DURABLE))
            })
            .collect();
        Ok((streams, durable_ends))
    }

    /// One consistent view of the checkpoint-visible state, taken from the
    /// publication actor. Cold: one control round trip, no lock held across the
    /// caller's store.
    pub(in crate::distributed::remote_db) fn capture_publisher(
        &self,
    ) -> Result<CaptureView, LocalDbError> {
        // Parallel publication: register as a cold waiter, so harvesters
        // publishing during the round trip wake the tracker; the guard is a
        // no-op in default mode.
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        self.publisher
            .request(|reply| ControlMsg::Capture { reply })
    }

    /// The owner-stream table's fill against the control-region bound.
    pub(in crate::distributed::remote_db) fn stream_pressure(
        &self,
    ) -> super::super::stream_positions::StreamPressure {
        super::super::stream_positions::StreamPressure::new(
            self.capture_publisher()
                .map(|state| state.positions.len())
                .unwrap_or_default(),
        )
    }

    /// Explicit durability barrier for the prefix captured at entry: every
    /// batch below `next` is published, synced on its owner and covered by the
    /// durable cut before this returns.
    ///
    /// Concurrent writers take sequences at or above `next`. A write above the
    /// target on another owner can add at most one sync of that owner (its next
    /// sync covers the newer batch); if that owner is wedged, this flush ends in
    /// the timeout below. A terminal owner failure returns
    /// [`LocalDbError::durable_cut_failed`]; a wedged owner returns a
    /// `TimedOut` error after `config.timeout`. Open attaches the durable cut
    /// before it returns the database; without an attached cut this waits only
    /// for publication.
    pub(in crate::distributed::remote_db) fn flush_durable(&self) -> Result<(), LocalDbError> {
        self.ensure_healthy()?;
        let next = self.sequencer.next();
        self.wait_published_before(next)?;
        if let Some(cut) = self.durable_cut.get() {
            cut.wait_through(next, self.config.timeout, || Ok(()))?;
        }
        self.ensure_healthy()
    }

    /// Test hook: how many times the poller of `owner` has entered its idle
    /// park (a `DurableCut` is open only on the Native tier).
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn durable_cut_park_samples(&self, owner: usize) -> u64 {
        self.durable_cut
            .get()
            .map_or(0, |cut| cut.park_samples(owner))
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn lose_next_durable_poll_wait(&self, owner: usize) {
        if let Some(cut) = self.durable_cut.get() {
            cut.lose_next_wait(owner);
        }
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn durable_cut_park_entries(&self, owner: usize) -> u64 {
        self.durable_cut
            .get()
            .map_or(0, |cut| cut.park_entries(owner))
    }

    pub(in crate::distributed::remote_db) fn durable_cut_stats(
        &self,
    ) -> super::super::DurableCutStats {
        self.durable_cut
            .get()
            .map_or_else(super::super::DurableCutStats::default, |cut| cut.stats())
    }

    /// Test hook: how many nudge requests `wait_through` issued to `owner`.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn durable_cut_owner_nudges(&self, owner: usize) -> u64 {
        self.durable_cut
            .get()
            .map_or(0, |cut| cut.owner_nudges(owner))
    }

    pub(in crate::distributed::remote_db) fn database_stats(&self) -> LocalDbStats {
        let mut stats = self.stats.database();
        // Relaxed counters carry diagnostic time only, not publication authority.
        stats.read_resolve_ns += self.read_resolve_ns.load(Ordering::Relaxed);
        stats.value_read_ns += self.value_read_ns.load(Ordering::Relaxed);
        stats.read_resolve_ns_available = stats.read_resolve_ns != 0;
        stats
    }

    pub(in crate::distributed::remote_db) fn authority_write_stats(&self) -> AuthorityWriteStats {
        self.stats.write()
    }

    pub(in crate::distributed::remote_db) fn pipeline_stats(&self) -> PipelineStats {
        let mut stats = self.stats.pipeline();
        let (requests, bytes) = self.admission.pipeline_peaks();
        stats.concurrent_pending_peak = requests;
        stats.concurrent_queue_bytes_peak = bytes;
        stats.concurrent_queued_peak = requests;
        // These are weakly consistent diagnostic counters. No ownership or
        // payload depends on observing the same instant across owner workers.
        stats.append_requests = self
            .clients
            .iter()
            .map(|worker| worker.accounting.formed.load(Ordering::Relaxed))
            .sum();
        for worker in &self.clients {
            let accounting = &worker.accounting;
            let stop =
                |reason: DrainStop| accounting.drain_stops[reason as usize].load(Ordering::Relaxed);
            stats.owner_drains += accounting.drains.load(Ordering::Relaxed);
            stats.owner_drain_batches += accounting.drain_batches.load(Ordering::Relaxed);
            stats.owner_drain_stop_empty += stop(DrainStop::Empty);
            stats.owner_drain_stop_allocated += stop(DrainStop::Allocated);
            stats.owner_drain_stop_fence += stop(DrainStop::Fence);
            stats.owner_drain_stop_limit += stop(DrainStop::Limit);
            stats.owner_drain_stop_credit += stop(DrainStop::Credit);
            // Extents merged into the newest queue entry at the cap. Not a loss:
            // the replay start stays at or below them, only coarser. The queue
            // holds one entry per batch and is sized in 4 KiB frames, so small
            // batches packed into pages reach the cap without any lag.
            stats.allocation_cap_hits += accounting.cap_hits.load(Ordering::Relaxed);
        }
        stats
    }

    #[cfg(test)]
    pub(super) fn report_progress(&self) {
        let sender = self.test_hooks.lock().concurrent_progress.clone();
        if let Some(sender) = sender {
            let _ = sender.try_send(self.pipeline_stats());
        }
    }

    pub(in crate::distributed::remote_db) fn arm_write_profile(
        self: &Arc<Self>,
        limit: usize,
    ) -> Result<(), LocalDbError> {
        if limit > 65_536 {
            return Err(LocalDbError::new("write profile limit exceeds 65536"));
        }
        self.drain()?;
        lock_metrics::arm(EvidenceSource::WriteProfile, limit != 0);
        *self.write_profile.lock() = WriteProfileSnapshot {
            limit_per_connection: limit,
            expected_connections: self.clients.len(),
            ..WriteProfileSnapshot::default()
        };
        // The leased put stage timers share this sample budget: at most `limit`
        // puts are timed, then they disarm. Every producer reads the same gate.
        if let Some(metrics) = &self.live_metrics {
            metrics.arm_write_stages(limit as u64);
        }
        for worker in &self.clients {
            worker.arm_profile(limit)?;
        }
        Ok(())
    }

    pub(in crate::distributed::remote_db) fn finish_write_profile(
        &self,
    ) -> Result<(), LocalDbError> {
        self.drain()?;
        // The capture is complete: stop timing puts even if the budget is not
        // spent, so no case pays for a stage timer it does not report.
        if let Some(metrics) = &self.live_metrics {
            metrics.arm_write_stages(0);
        }
        lock_metrics::arm(EvidenceSource::WriteProfile, false);
        if self.write_profile.lock().limit_per_connection == 0 {
            return Ok(());
        }
        let mut result = Ok(());
        for worker in &self.clients {
            if let Err(error) = worker.finish_profile() {
                combine_error(&mut result, error);
            }
        }
        result
    }

    pub(in crate::distributed::remote_db) fn shutdown(
        self: &Arc<Self>,
    ) -> Result<(), LocalDbError> {
        self.shutdown_with(|_| Ok(()))
    }

    pub(in crate::distributed::remote_db) fn shutdown_live_target_final(
        self: &Arc<Self>,
    ) -> Result<Vec<(u32, crate::distributed::nvmeof::LiveTargetStats)>, LocalDbError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(LocalDbError::new(
                "final live shutdown requires an open live database",
            ));
        }
        let mut targets = Vec::with_capacity(self.clients.len());
        self.shutdown_with(|core| {
            for (endpoint, worker) in core.config.endpoints.iter().zip(&core.clients) {
                let target = worker
                    .client
                    .lock()
                    .shutdown_live_target(core.epoch)
                    .map_err(LocalDbError::component)?;
                targets.push((endpoint.partition, target));
            }
            Ok(())
        })?;
        if targets.len() != self.clients.len() {
            return Err(LocalDbError::new(
                "another shutdown already owns final target teardown",
            ));
        }
        Ok(targets)
    }

    fn shutdown_result(&self) -> Result<(), LocalDbError> {
        if self.concurrent_failure.load(Ordering::Acquire) || self.reads.failed() {
            Err(LocalDbError::new(failure_context(
                &self.first_failure,
                "write core requires recovery",
            )))
        } else {
            Ok(())
        }
    }

    pub(in crate::distributed::remote_db) fn shutdown_with(
        self: &Arc<Self>,
        after_seal: impl FnOnce(&Self) -> Result<(), LocalDbError>,
    ) -> Result<(), LocalDbError> {
        // A repeated shutdown returns Ok after a successful one, exactly as the
        // pre-cutover authority did. After a failed one it reports the failure
        // again: the old engine returned early without stopping, so its retry
        // failed too. Every failed teardown fail-stops the core (or poisoned
        // reads), which shutdown_result reports.
        if self.stopped.load(Ordering::Acquire) {
            return self.shutdown_result();
        }
        let Some(next) = self.close_allocations() else {
            self.admission.wait_until(
                Instant::now() + self.config.timeout,
                || self.stopped.load(Ordering::Acquire),
                || Ok(()),
            )?;
            return self.shutdown_result();
        };
        let deadline = Instant::now() + self.stop_timeout();
        let mut result;
        // Retirement advances only on tracker passes (the cursor crossings
        // finalize the slots), and those wakes are batched behind the cursor
        // backlog. This drain is a cold consumer of the cursor: wake the
        // tracker and re-check in short slices, so in-flight publications keep
        // draining and a single wake can never strand the wait. `healthy` is
        // pre-checked, so an Err from the wait is always the deadline. Every
        // break below assigns `result` first, so it is initialized on every
        // path that reaches the post-loop use. The guard keeps harvesters
        // waking the tracker on every publish meanwhile.
        let _cold = ColdWaiterGuard::new(&self.publisher.shared);
        loop {
            if let Err(error) = self.ensure_healthy() {
                result = Err(error);
                break;
            }
            self.publisher.wake();
            let now = Instant::now();
            result = self.admission.wait_until(
                deadline.min(now + std::time::Duration::from_millis(50)),
                || self.sequencer.reuse_next() == next,
                || Ok(()),
            );
            if result.is_ok() || Instant::now() >= deadline {
                break;
            }
        }
        #[cfg(test)]
        let skip_checkpoint = std::mem::take(&mut self.test_hooks.lock().skip_shutdown_checkpoint);
        #[cfg(not(test))]
        let skip_checkpoint = false;
        let mut deferred_store = None;
        if result.is_ok() && !skip_checkpoint {
            // Test hooks at the shutdown snapshot: park here (so a test can
            // observe the closed allocation state), or fail before it stores
            // anything (a crash between the drain and the region).
            #[cfg(test)]
            let (pause, interruption) = {
                let mut hooks = self.test_hooks.lock();
                (
                    hooks.checkpoint_pause.take(),
                    hooks.checkpoint_interruption.take(),
                )
            };
            #[cfg(test)]
            if let Some((entered, resume)) = pause {
                let _ = entered.send(());
                let _ = resume.recv();
            }
            #[cfg(test)]
            let interrupted = interruption.is_some();
            #[cfg(not(test))]
            let interrupted = false;
            result = if interrupted {
                Err(LocalDbError::new("injected shutdown snapshot interruption"))
            } else {
                self.snapshot_with_gate(&AtomicBool::new(false), &mut deferred_store)
                    .map(|_| {
                        if deferred_store.is_none() {
                            self.retire_left_files();
                        }
                    })
            };
        }
        // Stop the publication actor after the checkpoint captured its
        // frontier: its drain publishes anything the shutdown drain left
        // durable, fails every leftover floor waiter and joins the thread. The
        // capture above already names a prefix the stored region covers.
        self.publisher.stop_and_join();
        // After the checkpoint: its owner syncs end every parked poll, and the
        // checkpoint then covers everything the cut covered.
        if let Some(cut) = self.durable_cut.get() {
            cut.stop();
        }
        if let Err(error) = self.reads.stop()
            && result.is_ok()
        {
            result = Err(error);
        }
        if self.reads.failed() && result.is_ok() {
            result = Err(LocalDbError::new(
                "asynchronous read failed before shutdown",
            ));
        }
        #[cfg(test)]
        {
            let pause = self.test_hooks.lock().writer_close_pause.take();
            if let Some((entered, resume)) = pause {
                let _ = entered.send(());
                let _ = resume.recv();
            }
        }
        let mut drain_failed = false;
        let shutdown_deadline = Instant::now() + self.config.timeout;
        // One thread per owner: a writer close waits for that owner's last
        // adoption and syncs. Every accepted asynchronous control request must
        // receive its reply before a session closes; otherwise the owner sees a
        // peer close with accepted requests outstanding and must fail-stop into
        // sealed recovery. So each thread drains its session after its writer,
        // before the pool teardown.
        let close_writers = self.live_pool.is_some();
        let mut workers: Vec<_> = self.clients.iter().collect();
        let closed = super::super::endpoint_map(&mut workers, |_, worker| {
            let writer = if close_writers {
                self.close_owner_writer(worker, shutdown_deadline)
            } else {
                Ok(())
            };
            let control = worker
                .client
                .lock()
                .drain_pending_control(shutdown_deadline)
                .map_err(LocalDbError::component);
            Ok((writer, control))
        });
        // An error here is a close thread that did not run or panicked.
        let closed = closed.unwrap_or_else(|error| {
            drain_failed = true;
            self.begin_failure(&error);
            vec![(Err(error), Ok(()))]
        });
        let mut drained = Vec::with_capacity(closed.len());
        for (writer, control) in closed {
            if let Err(error) = writer {
                drain_failed = true;
                let previous = std::mem::replace(&mut result, Ok(()));
                result = Err(match previous {
                    Ok(()) => error,
                    Err(primary) => {
                        LocalDbError::new(format!("{primary}; live writer drain failed: {error}"))
                    }
                });
            }
            drained.push(control);
        }
        for control in drained {
            if let Err(error) = control {
                combine_error(&mut result, error);
            }
        }
        // A failed close or drain retains the poisoned clients' controllers in
        // the pool for recovery; a failed retirement stays owned by its queue's
        // fail-stop Drop, so the pool is not shut down underneath it.
        if let Some(pool) = &self.live_pool {
            let teardown = if drain_failed {
                pool.shutdown_idle_each(self.config.timeout)
            } else {
                pool.shutdown_each(self.config.timeout)
            };
            if let Err(error) = teardown {
                combine_error(&mut result, LocalDbError::component(error));
            }
        }
        // A fail-stopped database never seals: its exports stay for recovery
        // and a sealed marker from a file of unknown content would launder the
        // truncation that recovery must report. A failure can arrive after the
        // drain, from a thread the close does not join: a close that skips the
        // seals for it returns that failure.
        result = result.and_then(|()| self.shutdown_result());
        if result.is_ok() {
            let seals: Vec<_> = self
                .clients
                .iter()
                .map(|worker| worker.seal(self.epoch))
                .collect();
            for seal in seals {
                if let Err(error) = seal.and_then(receive) {
                    combine_error(&mut result, error);
                }
            }
        }
        if result.is_ok() {
            result = after_seal(self);
        }
        // Reported only now: the owners still seal, but the region on disk is
        // the previous one.
        if let Some(deferral) = deferred_store {
            combine_error(&mut result, deferral);
        }
        if let Err(error) = &result {
            self.fail(LocalDbError::new(error.message()));
        }
        for worker in &self.clients {
            if let Err(error) = worker.stop() {
                combine_error(&mut result, error);
            }
        }
        // Release publishes completed joins before another shutdown returns.
        self.stopped.store(true, Ordering::Release);
        self.admission.notify_lifecycle();
        result
    }

    /// Closes the live writer of one owner at shutdown, failing the database
    /// if that fails.
    fn close_owner_writer(
        &self,
        worker: &super::super::ClientWorker,
        deadline: Instant,
    ) -> Result<(), LocalDbError> {
        let (closed, failed_writer) = {
            let mut client = worker.client.lock();
            if self.concurrent_failure.load(Ordering::Acquire) {
                client.record_live_write_error();
            }
            let closed = client.close_live_writer_until(&mut Vec::new(), None, deadline);
            let failed_writer = if closed.is_err() {
                client.take_failed_live_writer()
            } else {
                None
            };
            (closed.map_err(LocalDbError::component), failed_writer)
        };
        // Publish poison before the potentially slow DMA retirement.
        if let Err(error) = &closed {
            self.begin_failure(error);
        }
        // Ownership is detached under the client mutex; DMA retirement runs
        // outside it, exactly as in the existing fail-stop path.
        let closed = match failed_writer.map(|mut writer| writer.drain_failed()) {
            Some(Err(error)) => Err(match closed {
                Ok(()) => LocalDbError::component(error),
                Err(primary) => LocalDbError::new(format!(
                    "{primary}; detached live writer drain failed: {error}"
                )),
            }),
            _ => closed,
        };
        if let Err(error) = &closed {
            self.begin_failure(error);
        }
        closed
    }
}

fn combine_error(result: &mut Result<(), LocalDbError>, error: LocalDbError) {
    let previous = std::mem::replace(result, Ok(()));
    *result = Err(match previous {
        Ok(()) => error,
        Err(primary) => LocalDbError::new(format!("{primary}; shutdown also failed: {error}")),
    });
}
