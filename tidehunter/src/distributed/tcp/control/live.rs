//! Live extent leases and adoptions, and the background preparation and sealing
//! of live files.

use super::*;

impl ControlContext {
    /// One bounded seal kick on the log's seal thread, beside file preparation.
    /// A storage-detected corruption below the durable position has already
    /// poisoned the log; readers follow it. An I/O error only leaves the file
    /// unsealed until a later kick. Takes neither the inventory nor the gate.
    pub(super) fn seal_ready_files(&self, log: &Arc<PartitionLog>) {
        if let Err(error) = log.seal_ready_files()
            && !matches!(error, StorageError::Io(_))
        {
            self.poison_readers();
        }
    }
    /// The preparer never waits for the lifecycle gate: fence, seal and final
    /// shutdown hold it while joining us. Retry at most 30,000 times, parking
    /// 1 ms between attempts. Once it holds the gate it may wait for the
    /// inventory, whose holders never wait for the gate or for this worker.
    pub(super) fn publish_prepared_file(
        &self,
        log: &Arc<PartitionLog>,
        file: u64,
        stopping: &AtomicBool,
        waiting_for_gate: &GateWait,
    ) {
        let segment = match log.live_segment(file) {
            Ok(segment) => segment,
            Err(_) => {
                log.poison_writer();
                self.poison_readers();
                return;
            }
        };
        for attempt in 0..30_000 {
            // Acquire observes retirement before trying the lifecycle gate.
            if stopping.load(Ordering::Acquire) {
                return;
            }
            let Some(mut lifecycle) = self.lifecycle.try_lock() else {
                waiting_for_gate.blocked();
                thread::park_timeout(Duration::from_millis(1));
                continue;
            };
            let Some(target) = lifecycle.as_mut() else {
                return;
            };
            let mut inventory = self.inventory.lock();
            // Acquire observes authority loss during unlocked file preparation.
            if self.poison_pending.load(Ordering::Acquire)
                || self.terminal.load(Ordering::Acquire)
                || !inventory
                    .active(segment.epoch)
                    .is_ok_and(|current| Arc::ptr_eq(&current, log))
            {
                return;
            }
            let timer = ExportTimer::start();
            let result =
                NodeInventory::publish_permanent_segment(&mut inventory, target, &segment, false);
            timer.record(log, file, attempt + 1, result.is_ok());
            drop(inventory);
            drop(lifecycle);
            match result {
                Ok((_, true)) => log.live_file_published(),
                Ok((_, false)) => {}
                Err(_) => {
                    log.poison_writer();
                    self.poison_readers();
                }
            }
            return;
        }
        // Optional preparation timed out; a later grant publishes the file.
    }
    /// Ends the authority after a stream request on `log` failed with an unknown
    /// outcome or met a poisoned log. Requests of one stream overlap: one that
    /// meets the incomplete frame another one found keeps it recoverable.
    fn poison_after(&self, log: &PartitionLog, error: &StorageError) {
        if matches!(error, StorageError::Poisoned) && log.poisoned_by_incomplete_frame() {
            self.poison_incomplete_live();
        } else if matches!(error, StorageError::Unknown(_) | StorageError::Poisoned) {
            self.poison_readers();
        }
    }
    fn map_lease_error(&self, log: &PartitionLog, error: StorageError) -> TcpError {
        self.poison_after(log, &error);
        match error {
            StorageError::CurrentFileCapExhausted(cap) => TcpError::current_file_cap(cap),
            error => TcpError::component(error),
        }
    }
    pub(in crate::distributed::tcp) fn lease_live_published(
        &self,
        epoch: u64,
        grant: LiveGrant,
    ) -> Result<LiveLeased, TcpError> {
        let mut timing = LeaseTiming::start();
        let log = self.active_log(epoch)?;
        timing.log_found();
        // A prelease or plain lease whose reply was lost is answered with the
        // reservation it already made: the same grant and no second allocation.
        // The repeat check and the grant share the owner's state lock, so two
        // sessions cannot both pass the check before one grants.
        let authority = RequestAuthority { epoch };
        let extent = match grant {
            LiveGrant::Lease { request } => log.lease_live_extent_or_repeated(authority, request),
            LiveGrant::Prelease { after } => log.prelease_live_extent_or_repeated(authority, after),
        }
        .map_err(|error| self.map_lease_error(&log, error))?;
        timing.granted();
        // Prepared file: answer from its published binding with only the
        // inventory mutex. No reap, no target work, no lifecycle gate, so a
        // seal, retirement revoke or tombstone removal never delays it.
        {
            let inventory = self.inventory.lock();
            let ready = (|| {
                // Acquire observes terminal authority published during unlocked I/O.
                if self.poison_pending.load(Ordering::Acquire)
                    || self.terminal.load(Ordering::Acquire)
                {
                    return Err(TcpError::new(
                        "live lease authority poisoned during pregrant",
                    ));
                }
                inventory.ready_permanent_binding(epoch, &log, &extent.segment)
            })();
            match ready {
                Ok(Some(binding)) => {
                    drop(inventory);
                    timing.record(&log);
                    return Ok(LiveLeased { extent, binding });
                }
                Ok(None) => {}
                Err(error) => {
                    // Same contract as the gated path: the granted extent
                    // has no usable binding, so its outcome is unknown.
                    drop(inventory);
                    log.poison_writer();
                    self.poison_readers();
                    return Err(TcpError::new(format!(
                        "live target publication failed; outcome unknown: {error}"
                    )));
                }
            }
        };
        // Missing binding: the only grant path that consults the lifecycle
        // gate. Lock order: lifecycle gate, then inventory. The reap and the
        // export release the inventory across their syncs, so appends and live
        // completions on the other workers never wait for them.
        let mut lifecycle = self.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        timing.gate_acquired();
        let binding = (|| {
            let current = inventory.active(epoch)?;
            // Acquire observes terminal authority published during unlocked I/O.
            if self.poison_pending.load(Ordering::Acquire) || self.terminal.load(Ordering::Acquire)
            {
                return Err(TcpError::new(
                    "live lease authority poisoned during pregrant",
                ));
            }
            if !Arc::ptr_eq(&current, &log) {
                return Err(TcpError::new("live lease authority changed"));
            }
            drop(current);
            let target = lifecycle
                .as_mut()
                .ok_or_else(|| TcpError::new("live target not configured"))?;
            let (binding, _) = NodeInventory::publish_permanent_segment(
                &mut inventory,
                target,
                &extent.segment,
                false,
            )?;
            Ok(binding)
        })();
        timing.published();
        drop(inventory);
        drop(lifecycle);
        timing.record(&log);
        let binding = binding.map_err(|error| {
            log.poison_writer();
            self.poison_readers();
            TcpError::new(format!(
                "live target publication failed; outcome unknown: {error}"
            ))
        })?;
        Ok(LiveLeased { extent, binding })
    }
    pub(super) fn handle_live_extent(&self, request: Request) -> Result<Response, TcpError> {
        // Acquire observes a terminal authority published after queue admission.
        if self.poison_pending.load(Ordering::Acquire) || self.terminal.load(Ordering::Acquire) {
            return Err(TcpError::new(
                "log control authority is poisoned; reopen required",
            ));
        }
        match request {
            Request::LeaseLiveExtent { epoch, request } => self
                .lease_live_published(epoch, LiveGrant::Lease { request })
                .map(Response::LiveLeased),
            Request::PreleaseLiveExtent { epoch, after } => self
                .lease_live_published(epoch, LiveGrant::Prelease { after })
                .map(Response::LiveLeased),
            Request::AdoptLiveExtent {
                epoch,
                token,
                through,
                close,
            } => {
                let log = self.active_log(epoch)?;
                let adoption = log
                    .adopt_live_extent(RequestAuthority { epoch }, token, through, close)
                    .map_err(|error| {
                        // A close is executing for this extent and its reply is
                        // not readable yet. It changed nothing, so the caller
                        // retries after the close completes: `WouldBlock` is
                        // the wire's retry-later class.
                        if matches!(error, StorageError::LiveCloseInProgress) {
                            return TcpError::with_kind(
                                io::ErrorKind::WouldBlock,
                                "live extent close is in progress",
                            );
                        }
                        if matches!(error, StorageError::IncompleteLiveFrame) {
                            self.poison_incomplete_live();
                        } else {
                            self.poison_after(&log, &error);
                        }
                        TcpError::component(error)
                    })?;
                Ok(Response::LiveAdopted(LiveAdopted { adoption }))
            }
            _ => Err(TcpError::new("not a live extent control request")),
        }
    }
}
