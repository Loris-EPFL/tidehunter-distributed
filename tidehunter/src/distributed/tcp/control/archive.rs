//! Deferred teardown of superseded archive shards and background staging of the
//! next one.

use super::*;

/// Namespaces the deferred teardown removes per hold of the lifecycle gate. A
/// resolve of an exported file, a pin release and a grant take that gate, so
/// each waits for one step. A removal takes milliseconds: a larger step would
/// let reads miss their deadline right after a reopen.
const ARCHIVE_TEARDOWN_STEP: usize = 1;

impl ControlContext {
    /// Join the teardowns that ended and keep what failed for a retry. Returns
    /// whether one panicked, which poisons the owner.
    fn reap_finished_revokers(&self) -> bool {
        let mut handles = self.archive_revoker.lock();
        let mut panicked = false;
        let mut index = 0;
        while index < handles.len() {
            if handles[index].is_finished() {
                let handle = handles.remove(index);
                match handle.join() {
                    Ok(Ok(())) => {}
                    Ok(Err((pending, error))) => {
                        eprintln!("warning: deferred archive teardown failed: {error}");
                        self.failed_archive_revoke.lock().extend(pending);
                    }
                    Err(_) => {
                        self.poison_readers();
                        panicked = true;
                    }
                }
            } else {
                index += 1;
            }
        }
        panicked
    }
    fn reap_finished_stagers(&self) {
        let mut handles = self.archive_stager.lock();
        let mut index = 0;
        while index < handles.len() {
            if handles[index].is_finished() {
                let handle = handles.remove(index);
                match handle.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => *self.failed_archive_stage.lock() = Some(error.to_string()),
                    Err(_) => {
                        self.poison_readers();
                        *self.failed_archive_stage.lock() =
                            Some("archive stager panicked".to_string());
                    }
                }
            } else {
                index += 1;
            }
        }
        *self.archive_stager_epoch.lock() = None;
    }
    /// Queue the deferred teardown of superseded archive shards. Does not
    /// join earlier workers, so ArchiveReady is never delayed by a previous
    /// teardown. A spawn failure keeps the NQNs for the next retirement retry.
    /// Behind a teardown in flight they are deferred.
    pub(super) fn spawn_archive_revoke(&self, pending: Vec<String>) {
        self.reap_finished_revokers();
        // At most one revoker in flight; a later batch waits for the next
        // retirement step instead of spawning another worker.
        if !self.archive_revoker.lock().is_empty() {
            self.deferred_archive_revoke.lock().extend(pending);
            return;
        }
        let inventory = self.inventory.clone();
        let lifecycle = self.lifecycle.clone();
        let worker_pending = pending.clone();
        let mut after_first_step = self.hooks.after_first_teardown_step();
        match thread::Builder::new()
            .name("archive-revoker".into())
            // The gates are released after each step, so a grant or a
            // publication of the new epoch waits for one step at most.
            .spawn(move || {
                let mut teardown = Teardown::new(&worker_pending);
                loop {
                    let mut lifecycle = lifecycle.lock();
                    let mut inventory = inventory.lock();
                    let Some(target) = lifecycle.as_mut() else {
                        return Ok(());
                    };
                    let step = inventory
                        .released(|| target.teardown_step(&mut teardown, ARCHIVE_TEARDOWN_STEP));
                    match step {
                        Ok(true) => return Ok(()),
                        Ok(false) => {}
                        Err(error) => return Err((worker_pending, TcpError::component(error))),
                    }
                    drop(inventory);
                    parking_lot::MutexGuard::unlock_fair(lifecycle);
                    after_first_step.run();
                }
            }) {
            Ok(handle) => self.archive_revoker.lock().push(handle),
            Err(_) => self.failed_archive_revoke.lock().extend(pending),
        }
    }
    /// Stage the next epoch's archive shard in the background after Seal so
    /// the Seal reply keeps its latency. The next OpenLiveArchive takes the
    /// lifecycle gate and waits for the stager if it is still running.
    pub(super) fn spawn_archive_stage(&self, epoch: u64) {
        self.reap_finished_stagers();
        {
            let mut in_flight = self.archive_stager_epoch.lock();
            if in_flight.is_some() {
                // At most one stager in flight; the next open falls back to
                // the full build if this epoch was not staged.
                return;
            }
            *in_flight = Some(epoch);
        }
        let inventory = self.inventory.clone();
        let lifecycle = self.lifecycle.clone();
        let stager_epoch = self.archive_stager_epoch.clone();
        let mut before_stage = self.hooks.before_stage_shard();
        if let Ok(handle) = thread::Builder::new()
            .name("archive-stager".into())
            .spawn(move || {
                before_stage.run();
                let result = (|| -> Result<(), TcpError> {
                    let segments = {
                        let mut lifecycle = lifecycle.lock();
                        let mut inventory = inventory.lock();
                        NodeInventory::staging_segments(&mut inventory, &mut lifecycle, epoch)?
                    };
                    let files_per_shard = usize::try_from(
                        crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM,
                    )
                    .unwrap_or(usize::MAX);
                    for (shard, chunk) in segments.chunks(files_per_shard).enumerate() {
                        let shard = u32::try_from(shard)
                            .map_err(|_| TcpError::new("archive shard index exceeds u32"))?;
                        let mut lifecycle = lifecycle.lock();
                        let mut inventory = inventory.lock();
                        NodeInventory::stage_next_archive_chunk(
                            &mut inventory,
                            &mut lifecycle,
                            epoch,
                            shard,
                            chunk,
                        )?;
                    }
                    Ok(())
                })();
                let mut in_flight = stager_epoch.lock();
                if *in_flight == Some(epoch) {
                    *in_flight = None;
                }
                result
            })
        {
            self.archive_stager.lock().push(handle);
        } else {
            // Staging only saves time: without it the next open builds the
            // shard itself.
            let mut in_flight = self.archive_stager_epoch.lock();
            if *in_flight == Some(epoch) {
                *in_flight = None;
            }
        }
    }
    /// Wait for every background archive stager at shutdown.
    pub(in crate::distributed::tcp) fn join_archive_stager(&self) {
        let handles = std::mem::take(&mut *self.archive_stager.lock());
        for handle in handles {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => *self.failed_archive_stage.lock() = Some(error.to_string()),
                Err(_) => {
                    self.poison_readers();
                    *self.failed_archive_stage.lock() = Some("archive stager panicked".to_string());
                }
            }
        }
        *self.archive_stager_epoch.lock() = None;
    }
    /// The deferred teardown, as a retirement step meets it. The step never
    /// waits for one, which takes one removal per superseded namespace while
    /// everything behind the step waits: it removes the superseded exports of
    /// its own files before it unlinks them (`revoke_unpublished_file`). Once
    /// none is in flight, the step starts the failed and the deferred ones
    /// beside itself.
    pub(super) fn settle_archive_revoker(&self) -> Result<(), TcpError> {
        if self.reap_finished_revokers() {
            return Err(TcpError::new("archive revoker panicked; restart required"));
        }
        if !self.archive_revoker.lock().is_empty() {
            return Ok(());
        }
        let mut pending = std::mem::take(&mut *self.failed_archive_revoke.lock());
        pending.append(&mut self.deferred_archive_revoke.lock());
        if !pending.is_empty() {
            self.spawn_archive_revoke(pending);
        }
        Ok(())
    }
    /// Wait for every deferred archive teardown, and run the failed and the
    /// deferred ones. Returns a typed error until they succeed.
    pub(in crate::distributed::tcp) fn join_archive_revoker(&self) -> Result<(), TcpError> {
        let handles = std::mem::take(&mut *self.archive_revoker.lock());
        let mut first_error = None;
        let mut panicked = false;
        for handle in handles {
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err((pending, error))) => {
                    self.failed_archive_revoke.lock().extend(pending);
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
                Err(_) => panicked = true,
            }
        }
        if panicked {
            self.poison_readers();
            return Err(TcpError::new("archive revoker panicked; restart required"));
        }
        let mut failed = std::mem::take(&mut *self.failed_archive_revoke.lock());
        failed.append(&mut self.deferred_archive_revoke.lock());
        if !failed.is_empty() {
            let mut lifecycle = self.lifecycle.lock();
            let mut inventory = self.inventory.lock();
            let Some(target) = lifecycle.as_mut() else {
                return Ok(());
            };
            if let Err(error) = inventory.released(|| target.revoke_subsystems(&failed)) {
                self.failed_archive_revoke.lock().extend(failed);
                return Err(TcpError::component(error));
            }
            // The retry succeeded: the teardown invariant holds now.
            return Ok(());
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}
