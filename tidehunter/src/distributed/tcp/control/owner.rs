//! The control owner: its workers, flusher, lease watchdog, log syncers and file
//! preparers, their start and their shutdown.

use super::*;

// Fixed worker set. Stream requests overlap up to this many at a time; the
// partition's state lock orders their state changes, not this pool.
const CONTROL_WORKERS: usize = 4;

/// A control request whose queue wait plus handling passed this many
/// milliseconds logs one timestamped line: the diagnostic evidence a stalled
/// owner FIFO is measured with. Slow events are rare, so the line volume
/// stays bounded by the completions themselves.
const SLOW_REQUEST_LOG_MS: u64 = 250;

/// Pacing of the resume-probe lines. Ordinary adoptions share the probe's
/// wire kind (`AdoptLiveExtent { close: false }`), so at most one probe line
/// per second keeps a healthy run's log bounded. A probe that is slow never
/// relies on this slot: the slow clause logs it unconditionally.
const PROBE_LOG_INTERVAL_MS: u64 = 1_000;

pub(super) struct Shared {
    pub(super) queue: Mutex<Queue>,
    pub(super) ready: Condvar,
    pub(super) context: Arc<ControlContext>,
    // Owner: the flusher thread (sole receiver). Capacity: `FLUSH_QUEUE`
    // barriers. A worker uses `try_send` under the queue lock; shutdown sets
    // `stopped` there, releases it, then sends, so no enqueue blocks under the
    // mutex. Full-queue policy: reject only that control with a typed
    // `WouldBlock`, touch no metadata and poison nothing; the worker continues.
    // An abandoned barrier stays queued until the flusher serves it. Shutdown:
    // `Stop` after the workers joined; queued items are served first.
    pub(super) flush: mpsc::SyncSender<FlushCommand>,
    // Lock order: `durability` before `syncers`. Both are cold on the append
    // path (first append of each log, configuration and live fencing). A live
    // extent request (lease or adoption) reads the tier under `durability`
    // once per request; no lock here is taken per put.
    pub(super) durability: Mutex<DurabilityState>,
    // One syncer thread per log that received appends. Live fencing retires the
    // old log's worker before recovery; shutdown joins any remaining workers.
    pub(super) syncers: Mutex<Vec<SyncerSlot>>,
    // Leaf lock: never hold with `durability` or `syncers`; join off-lock.
    pub(super) preparers: Mutex<Vec<PreparerSlot>>,
    // Parked durable-progress polls. Log syncers notify it after each sync.
    pub(super) progress: HubSender,
    // Parked archive-retirement status waits. Retirement handlers notify it
    // after each status revision change.
    pub(super) archive_retirement_wait: archive_retirement_wait::HubSender,
    /// A control request logs one line when its queue wait plus handling
    /// passed this many milliseconds. Default `SLOW_REQUEST_LOG_MS`; a test
    /// may lower it.
    pub(super) slow_log_threshold_ms: std::sync::atomic::AtomicU64,
    /// Epoch-ms of the last rate-limited resume-probe line. Relaxed: pacing
    /// of one diagnostic line per second, never a coordination value.
    pub(super) probe_log_last_ms: std::sync::atomic::AtomicU64,
    pub(super) hooks: OwnerHooks,
}

pub(super) struct DurabilityState {
    pub(super) config: DurabilityConfig,
    // Remains fixed even after a live fence retires the last syncer slot.
    pub(super) started: bool,
}

pub(super) struct SyncerSlot {
    pub(super) log: Arc<PartitionLog>,
    // Dropping stops the syncer after one final sync of everything appended.
    pub(super) syncer: Syncer,
}

pub(super) struct PreparerSlot {
    pub(super) log: Arc<PartitionLog>,
    pub(super) trigger: mpsc::SyncSender<()>,
    pub(super) stopping: Arc<AtomicBool>,
    pub(super) waiting_for_gate: GateWait,
    pub(super) worker: JoinHandle<()>,
}

impl Shared {
    /// Stop admitting work and wake every parked worker.
    ///
    /// The queue mutex is held across the notify. `next_work` checks `stopped`
    /// under it and then parks; parking_lot's `Condvar` registers a waiter only
    /// inside `wait`, so a notify issued between that check and the registration
    /// finds no waiter and is dropped. Holding the same lock makes this store
    /// visible to the check or finds the worker already parked.
    pub(super) fn stop_workers(&self) {
        let mut queue = self.queue.lock();
        queue.stopped = true;
        self.ready.notify_all();
    }

    /// Claim the once-per-second slot for a resume-probe line. Relaxed: a
    /// lost race only drops or duplicates one diagnostic line.
    pub(super) fn claim_probe_log_slot(&self) -> bool {
        let now = super::wall_clock_ms();
        let last = self.probe_log_last_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < PROBE_LOG_INTERVAL_MS {
            return false;
        }
        self.probe_log_last_ms.store(now, Ordering::Relaxed);
        true
    }

    /// Prepare the first live file of a fenced epoch in the background, as the
    /// native mapper pre-allocates at open: allocation, file and directory
    /// durability, then the permanent export. The epoch's first lease then takes
    /// the ready (memory-only) grant path instead of syncing under its deadline.
    ///
    /// Skipped on a sealing, poisoned or closed owner: the preparer would only
    /// fail, and `lease_live_extent_impl` keeps the inline path as the fallback.
    pub(super) fn prepare_fenced_epoch(&self, epoch: u64) {
        if self.context.terminal.load(Ordering::Acquire)
            || self.context.poison_pending.load(Ordering::Acquire)
        {
            return;
        }
        // `active_log` rejects a stale or sealed authority and an unhealthy
        // inventory, so a poisoned or closing owner is skipped cleanly. The
        // log handle is taken first: `trigger_file_preparation` takes the
        // preparer registry (a leaf lock) and must not run under the inventory.
        if let Ok(log) = self.context.active_log(epoch) {
            self.trigger_file_preparation(&log);
        }
    }

    /// One worker owns each log's preparation triggers. Capacity one: a full
    /// queue coalesces triggers because the worker recomputes the target.
    /// Shutdown sets stopping, wakes publication retries, drops the sender and joins.
    pub(super) fn trigger_file_preparation(&self, log: &Arc<PartitionLog>) {
        let mut slots = self.preparers.lock();
        let slot = if let Some(index) = slots.iter().position(|slot| Arc::ptr_eq(&slot.log, log)) {
            &slots[index]
        } else {
            let (trigger, receiver) = mpsc::sync_channel::<()>(1);
            let owner = log.clone();
            let context = self.context.clone();
            let stopping = Arc::new(AtomicBool::new(false));
            let worker_stopping = stopping.clone();
            let waiting_for_gate = GateWait::default();
            let worker_waiting = waiting_for_gate.clone();
            let worker = match thread::Builder::new()
                .name("value-wal-file-prep".into())
                .spawn(move || {
                    // Intended receive loop: sender closure terminates it.
                    while receiver.recv().is_ok() {
                        // Acquire observes shutdown before any new preparation.
                        if worker_stopping.load(Ordering::Acquire) {
                            break;
                        }
                        // Fatal I/O errors poison the log in this method.
                        // Allocation errors leave the grant path as the retry.
                        if let Ok(Some(file)) = owner.prepare_next_live_file() {
                            context.publish_prepared_file(
                                &owner,
                                file,
                                &worker_stopping,
                                &worker_waiting,
                            );
                        }
                        // Maintenance after preparation: the prepared
                        // successor always goes first. A seal is bounded,
                        // takes no lifecycle gate and changes no namespace.
                        if !worker_stopping.load(Ordering::Acquire) {
                            context.seal_ready_files(&owner);
                        }
                    }
                }) {
                Ok(worker) => worker,
                // Preparation is optional; the grant still performs the work.
                Err(_) => return,
            };
            slots.push(PreparerSlot {
                log: log.clone(),
                trigger,
                stopping,
                waiting_for_gate,
                worker,
            });
            &slots[slots.len() - 1]
        };
        let _ = slot.trigger.try_send(());
    }

    pub(super) fn join_preparer(&self, slot: PreparerSlot) -> Result<(), TcpError> {
        let PreparerSlot {
            log,
            trigger,
            stopping,
            waiting_for_gate,
            worker,
        } = slot;
        waiting_for_gate.retire();
        // Release hands shutdown to the worker; unpark interrupts its retry wait.
        stopping.store(true, Ordering::Release);
        worker.thread().unpark();
        drop(trigger);
        let result = worker.join();
        drop(log);
        result.map_err(|_| {
            self.context.poison_readers();
            TcpError::new("log file preparer panicked; restart required")
        })
    }

    /// The log's frontier, creating it and its syncer on the first append.
    pub(super) fn frontier_for(
        &self,
        log: &Arc<PartitionLog>,
    ) -> Result<Arc<Frontier>, TcpError> {
        if let Some(frontier) = log.frontier() {
            return Ok(frontier.clone());
        }
        let mut durability = self.durability.lock();
        let mut slots = self.syncers.lock();
        if let Some(frontier) = log.frontier() {
            return Ok(frontier.clone());
        }
        let frontier = log
            .attach_frontier(&durability.config)
            .map_err(TcpError::component)?;
        let worker = log.clone();
        let progress = self.progress.clone();
        let syncer = Syncer::spawn("value-wal-syncer", frontier.clone(), move |_end| {
            let result = worker.sync_for_frontier();
            // After the publication, so a woken poll sees this sync. A WAL I/O failure
            // has already failed the frontier (`PartitionLog::persist_scope`); any other
            // failure fails it after this call and a parked nudge sees it at its deadline.
            progress.advanced();
            result
        })?;
        slots.push(SyncerSlot {
            log: log.clone(),
            syncer,
        });
        durability.started = true;
        drop(slots);
        drop(durability);
        Ok(frontier)
    }

    /// Wait until every log's synced frontier covers what it had appended when
    /// this began. The cold flush behind every non-append control.
    pub(super) fn flush_logs(&self) -> Result<(), TcpError> {
        let logs: Vec<_> = self
            .syncers
            .lock()
            .iter()
            .map(|slot| slot.log.clone())
            .collect();
        // Adopt before asking for a sync: request_sync only wakes the syncer when
        // appended_end > synced_end, so idle live bytes must be adopted first.
        for log in &logs {
            log.self_adopt_live_extent().map_err(TcpError::component)?;
        }
        let frontiers: Vec<_> = logs
            .iter()
            .filter_map(|log| log.frontier().cloned())
            .collect();
        // Start every flush before waiting for any: logs sync in parallel.
        let report = flush_all(&frontiers, None);
        report
            .into_synced()
            .map(|_| ())
            .map_err(|error| TcpError::new(format!("log frontier flush failed: {error}")))
    }

    /// Called only by an exclusive, validated live fence after target revocation.
    /// Release the registry lock before joining: the worker owns the WAL I/O.
    pub(super) fn retire_syncer(
        &self,
        log: &Arc<PartitionLog>,
    ) -> Result<(), TcpError> {
        {
            let slot = {
                let mut slots = self.preparers.lock();
                slots
                    .iter()
                    .position(|slot| Arc::ptr_eq(&slot.log, log))
                    .map(|index| slots.swap_remove(index))
            };
            if let Some(slot) = slot {
                self.join_preparer(slot)?;
            }
        }
        let slot = {
            let mut slots = self.syncers.lock();
            slots
                .iter()
                .position(|slot| Arc::ptr_eq(&slot.log, log))
                .map(|index| slots.swap_remove(index))
        };
        if let Some(SyncerSlot { log, syncer }) = slot {
            // The log marks its retirement transition before the frontier stops.
            let result = log.retire_syncer(syncer).map_err(|error| error.to_string());
            drop(log);
            result.map_err(|error| {
                self.context.poison_readers();
                TcpError::new(format!(
                    "log syncer drain failed; restart required: {error}"
                ))
            })?;
        }
        Ok(())
    }
}

pub(in crate::distributed::tcp) struct ControlOwner {
    pub(super) shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
    flush_thread: Option<JoinHandle<()>>,
    // Joined before the workers: a lapse protection may be waiting for the
    // inventory or the lifecycle gate a worker holds.
    lease_thread: Option<JoinHandle<()>>,
    // Declared last: drops after `Drop::drop` joined the workers, then answers every
    // parked poll and joins the hub thread.
    _progress: durable_progress::Hub,
    _archive_retirement_wait: archive_retirement_wait::Hub,
}

impl ControlOwner {
    pub(in crate::distributed::tcp) fn start(context: Arc<ControlContext>) -> Result<Self, TcpError> {
        let progress = durable_progress::Hub::start()?;
        let archive_retirement_wait = archive_retirement_wait::Hub::start()?;
        let (flush, receiver) = mpsc::sync_channel(FLUSH_QUEUE);
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                work: VecDeque::new(),
                requests: 0,
                bytes: 0,
                stopped: false,
                flush_failed: false,
                active_appends: 0,
                active_exports: 0,
                active_retirements: 0,
                active_sealed_retirements: 0,
                active_gated: 0,
                gated: VecDeque::new(),
                control_active: false,
                active_control: None,
                last_blocker: None,
            }),
            ready: Condvar::new(),
            context,
            flush,
            progress: progress.sender(),
            archive_retirement_wait: archive_retirement_wait.sender(),
            durability: Mutex::new(DurabilityState {
                config: DurabilityConfig::default(),
                started: false,
            }),
            syncers: Mutex::new(Vec::new()),
            preparers: Mutex::new(Vec::new()),
            slow_log_threshold_ms: std::sync::atomic::AtomicU64::new(SLOW_REQUEST_LOG_MS),
            probe_log_last_ms: std::sync::atomic::AtomicU64::new(0),
            hooks: OwnerHooks::default(),
        });
        let flush_shared = shared.clone();
        let flush_thread = thread::Builder::new()
            .name("value-wal-flusher".into())
            .spawn(move || {
                let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    flush_run(&flush_shared, &receiver)
                }))
                .is_err();
                if panicked {
                    flush_shared.context.poison_readers();
                    {
                        let mut queue = flush_shared.queue.lock();
                        queue.flush_failed = true;
                        queue.stopped = true;
                    }
                    fail_queued_flush(&receiver);
                }
            })?;
        let mut threads = Vec::with_capacity(CONTROL_WORKERS);
        for index in 0..CONTROL_WORKERS {
            let owner = shared.clone();
            match thread::Builder::new()
                .name(format!("value-wal-control-{index}"))
                .spawn(move || run(&owner))
            {
                Ok(thread) => threads.push(thread),
                Err(error) => {
                    shared.stop_workers();
                    for thread in threads {
                        let _ = thread.join();
                    }
                    let _ = shared.flush.send(FlushCommand::Stop);
                    let _ = flush_thread.join();
                    return Err(TcpError::from(error));
                }
            }
        }
        // One watchdog per database: it write-protects the epoch whose lease
        // lapsed. It takes no control slot, so a renewal can never wait for it.
        let lease_thread = {
            let watchdog = shared.clone();
            match thread::Builder::new()
                .name("coordinator-lease-watch".into())
                .spawn(move || coordinator_lease::lease_watch(&watchdog.context))
            {
                Ok(thread) => thread,
                Err(error) => {
                    shared.stop_workers();
                    for thread in threads {
                        let _ = thread.join();
                    }
                    shared.context.coordinator_lease.stop_waiting();
                    let _ = shared.flush.send(FlushCommand::Stop);
                    let _ = flush_thread.join();
                    return Err(TcpError::from(error));
                }
            }
        };
        Ok(Self {
            shared,
            threads,
            flush_thread: Some(flush_thread),
            lease_thread: Some(lease_thread),
            _progress: progress,
            _archive_retirement_wait: archive_retirement_wait,
        })
    }

    /// Select policy before the first append or lease starts a stream frontier.
    /// A frontier and syncer freeze the policy so queued writes cannot mix two
    /// acknowledgement contracts.
    pub(in crate::distributed::tcp) fn set_durability(&self, config: DurabilityConfig) -> Result<(), TcpError> {
        let mut current = self.shared.durability.lock();
        if current.started {
            return if current.config == config {
                Ok(())
            } else {
                Err(TcpError::new(
                    "durability configuration cannot change after a stream frontier starts",
                ))
            };
        }
        current.config = config;
        Ok(())
    }

    pub(in crate::distributed::tcp) fn durability(&self) -> DurabilityConfig {
        self.shared.durability.lock().config
    }

    pub(in crate::distributed::tcp) fn hooks(&self) -> &OwnerHooks {
        &self.shared.hooks
    }

    /// Full admission returns ownership unchanged; the session retains its
    /// original deadline and credits and retries without blocking progress.
    /// A stopped owner returns `Stopped` instead: its workers already exited
    /// (a failed persistence or shutdown), so a retry could only wait out the
    /// request deadline on a lane that will never answer.
    pub(in crate::distributed::tcp) fn try_submit(&self, mut work: ControlWork) -> Submit {
        let mut queue = self.shared.queue.lock();
        if queue.stopped {
            return Submit::Stopped;
        }
        if queue.requests == MAX_COMMANDS
            || work.charge > MAX_COMMAND_BYTES.saturating_sub(queue.bytes)
        {
            return Submit::Full(work);
        }
        // Stamp the enqueue of every admitted request: the queue wait is
        // diagnostic evidence.
        if work.queued.is_none() {
            work.queued = Some(Instant::now());
        }
        queue.requests += 1;
        queue.bytes += work.charge;
        queue.work.push_back(work);
        queue.wake_for_front(&self.shared.ready);
        Submit::Accepted
    }
    /// Final process teardown: prevent new controls only after the session
    /// owner and all admitted work have quiesced.
    pub(in crate::distributed::tcp) fn finish_live_target_shutdown(
        &self,
    ) -> Result<crate::distributed::nvmeof::LiveTargetStats, TcpError> {
        let context = &self.shared.context;
        let _gate = context.live_control_gate.lock();
        // Teardown owns the lifecycle gate from here on, so the preparer cannot
        // expose a capability after teardown starts. The inventory is taken
        // only to check and, at the end, to install the shutdown state.
        let mut lifecycle = context.lifecycle.lock();
        // Final process teardown releases every pin: no retirement follows it,
        // so a zombie coordinator's pins must not block shutdown.
        context.inventory.lock().release_all_pins();
        let (done, completed) = mpsc::sync_channel(0);
        {
            let mut queue = self.shared.queue.lock();
            if queue.requests != 0 || queue.stopped || queue.flush_failed {
                return Err(TcpError::new("log control owner is not quiescent"));
            }
            queue.stopped = true;
            self.shared.ready.notify_all();
        }
        // Released first: the channel can hold abandoned barriers and the
        // flusher's failure path needs this lock. `requests == 0` + `stopped`
        // keep workers out in between, so the barrier keeps its FIFO position.
        self.shared
            .flush
            .send(FlushCommand::Barrier(done))
            .map_err(|_| TcpError::new("log flusher stopped before shutdown"))?;
        completed
            .recv()
            .map_err(|_| TcpError::new("log flusher stopped before shutdown"))?;
        self.shared.hooks.before_target_shutdown();
        let slots = std::mem::take(&mut *self.shared.preparers.lock());
        let mut join_error = None;
        for slot in slots {
            if let Err(error) = self.shared.join_preparer(slot) {
                join_error.get_or_insert(error);
            }
        }
        if let Some(error) = join_error {
            return Err(error);
        }
        NodeInventory::finish_live_target_shutdown(&mut context.inventory.lock(), &mut lifecycle)
    }
}

impl Drop for ControlOwner {
    fn drop(&mut self) {
        // The watchdog may be protecting exports under the gates the workers
        // take, so stop and join it before them.
        self.shared.context.coordinator_lease.stop_waiting();
        if let Some(thread) = self.lease_thread.take()
            && thread.join().is_err()
        {
            self.shared.context.poison_readers();
        }
        self.shared.stop_workers();
        for thread in self.threads.drain(..) {
            if thread.join().is_err() {
                self.shared.context.poison_readers();
            }
        }
        let _ = self.shared.context.join_archive_revoker();
        self.shared.context.join_archive_stager();
        {
            let slots = std::mem::take(&mut *self.shared.preparers.lock());
            for slot in slots {
                let _ = self.shared.join_preparer(slot);
            }
        }
        let _ = self.shared.flush.send(FlushCommand::Stop);
        if let Some(thread) = self.flush_thread.take()
            && thread.join().is_err()
        {
            self.shared.context.poison_readers();
        }
        // Shutdown drains each syncer. The registry lock is released before any
        // join or file sync.
        let syncers = std::mem::take(&mut *self.shared.syncers.lock());
        for SyncerSlot { log, syncer } in syncers {
            // Retirement marks its transition before the frontier stops, so
            // its drain may adopt and cover a written frame.
            if log.retire_syncer(syncer).is_err() {
                self.shared.context.poison_readers();
            }
        }
    }
}
