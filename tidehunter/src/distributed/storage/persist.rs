//! Durability: the frontier, the persist barrier and the progress it reports.

use super::*;

impl PartitionLog {
    /// End of the contiguous appended (acknowledged-in-memory) WAL prefix.
    pub fn appended_frontier(&self) -> u64 {
        self.state.lock().appended_end
    }

    /// End of the adopted-receipt prefix published by its covering barrier.
    /// The WAL root's synced end, raised by file seals, can be ahead.
    pub fn synced_frontier(&self) -> u64 {
        self.durable_frontier.load(Ordering::Acquire)
    }

    /// The recovery that opened this handle left a hole below its recovered tail: it
    /// ended early at a lost, torn or invalid frame and a valid frame followed. Always
    /// false for a handle created empty.
    pub fn recovery_found_hole(&self) -> bool {
        self.recovery_hole
    }

    /// Appended and synced tails with their byte frontiers, from one lock hold. On a
    /// live stream the synced tail covers only the prefix of the installed strict root.
    pub fn durable_progress(&self) -> LogDurableProgress {
        let state = self.state.lock();
        state.progress.snapshot(state.appended_end)
    }

    /// The durable-progress nudge's work signal, from one state lock and no
    /// file I/O: the durable progress snapshot, plus whether the open live
    /// extent still holds leased bytes the owner has not adopted. Unadopted
    /// bytes are invisible to `appended_end` until the syncer's adoption
    /// publishes them, so the snapshot alone cannot tell a nudge whether the
    /// syncer has work. The adoption scan reads the WAL file and belongs to
    /// the syncer thread: a control worker that ran the scan inline was held
    /// for minutes behind a stalled disk. The second element over-approximates
    /// (extent capacity alone sets it): a nudge that raises on it costs the
    /// syncer one round that adopts nothing new, and the round's scan
    /// resolves written versus unwritten bytes.
    pub fn nudge_progress(&self) -> (LogDurableProgress, bool) {
        let state = self.state.lock();
        let unadopted = state
            .open_live_extent
            .as_ref()
            .is_some_and(|open| open.adoption.adopted_end < open.extent.end);
        (state.progress.snapshot(state.appended_end), unadopted)
    }

    /// The durability layer's frontier, once the node attached it.
    pub(crate) fn frontier(&self) -> Option<&Arc<durability::frontier::Frontier>> {
        self.frontier.get()
    }

    /// Upper bound of the bytes not yet durable: from the durable end to the
    /// end of the granted extents, which hold whatever the target wrote.
    pub(crate) fn unsynced_bytes_bound(&self) -> u64 {
        let state = self.state.lock();
        state
            .open_live_extent
            .iter()
            .chain(&state.next_live_extent)
            .map(|open| open.extent.end)
            .fold(state.appended_end, u64::max)
            .saturating_sub(state.durable_end)
    }

    /// The same bound for a stream the owner has not recovered since it
    /// restarted: its WAL files above the durable end its root records, as the
    /// pages the previous process left may still be dirty.
    pub(crate) fn stored_unsynced_bytes_bound(
        path: &Path,
        config: &PartitionConfig,
    ) -> Result<u64, StorageError> {
        let synced_end = Self::live_synced_end(path, config)?.unwrap_or(0);
        let mut end = synced_end;
        for entry in fs::read_dir(path)? {
            if let Some((id, len)) = wal_file_entry(&entry?, config)? {
                end = end.max(id * config.wal_file_bytes + len);
            }
        }
        Ok(end - synced_end)
    }

    /// Create (once) this log's frontier, starting at its durable end and already
    /// covering anything appended before the call. Appends publish into it under
    /// the state lock, so attaching can neither miss nor duplicate a group.
    pub(crate) fn attach_frontier(
        &self,
    ) -> Result<Arc<durability::frontier::Frontier>, StorageError> {
        let state = self.state.lock();
        if let Some(existing) = self.frontier.get() {
            return Ok(existing.clone());
        }
        let frontier =
            durability::frontier::Frontier::new(state.durable_end, self.config().fragment_bytes)
                .map_err(|_| StorageError::Invalid("invalid durability frontier configuration"))?;
        if state.appended_end > state.durable_end {
            frontier
                .publish_appended(state.appended_end, 0)
                .map_err(|_| StorageError::Invalid("durability frontier rejected backlog"))?;
        }
        let _ = self.frontier.set(frontier.clone());
        Ok(frontier)
    }

    /// Syncer body: make everything appended durable and keep its stage timings
    /// for the waiter that triggered it. Runs on the single syncer thread.
    pub fn sync_for_frontier(&self) -> io::Result<u64> {
        // The barrier demand is taken before the adoption scan: a round that
        // serves a nudge's demand must adopt after the demand was raised, so
        // its scan covers every byte written before that raise. A parked nudge
        // waits for the served epoch its own raise produced; an adoption that
        // ran before the raise would answer it with a report missing those
        // bytes.
        let barrier_epoch = self
            .frontier
            .get()
            .and_then(|frontier| frontier.take_barrier_demand());
        let adopted = self.self_adopt_live_extent();
        let result = adopted.and_then(|()| {
            self.hooks.syncer_before_persist();
            self.persist_scope()
        });
        if result.is_ok()
            && let Some(epoch) = barrier_epoch
            && let Some(frontier) = self.frontier.get()
        {
            // The round persisted: publish it as having served every demand
            // raised up to its take, before the sync callback announces the
            // advance and the hub re-checks the parked nudges.
            frontier.note_barrier_served(epoch);
        }
        result.map_err(io::Error::other)?;
        Ok(self.durable_frontier.load(Ordering::Acquire))
    }

    /// Make everything appended when the barrier captures the frontier durable.
    pub(super) fn persist_scope(&self) -> Result<(), StorageError> {
        let result = self.persist_scope_inner();
        if let Err(error) = &result
            && matches!(error, StorageError::Unknown(_) | StorageError::Poisoned)
        {
            self.fail_frontier(&format!("persistence failed: {error}"));
        }
        result
    }

    fn persist_scope_inner(&self) -> Result<(), StorageError> {
        if pending_appended(&self.state.lock())?.is_none() {
            return Ok(());
        }

        let _persistence = self.persistence.lock();
        self.hooks.appended_persistence_locked();
        let (start, end, namespace_synced_file, captured, wal_root) = {
            let mut state = self.state.lock();
            if pending_appended(&state)?.is_none() {
                return Ok(());
            }
            if self.hooks.persist_fails() {
                state.poison = Some(WriterPoison::Fatal);
                return Err(StorageError::Unknown(WalError::Io(io::Error::other(
                    "injected persistence failure after append",
                ))));
            }
            (
                state.durable_end,
                state.appended_end,
                state.namespace_synced_file,
                // The version of the last batch below `end`, read under the same lock.
                state.progress.capture(),
                // The retirement record at capture time: a file it names was
                // durable when it retired and is unlinked, so it is not synced.
                state.wal_root.clone(),
            )
        };
        self.hooks.before_persist(end);

        let first_file = self.layout.locate_file(start).as_u64();
        let last_file = self.layout.locate_file(end.saturating_sub(1)).as_u64();
        let namespace_sync = namespace_synced_file.is_none_or(|file| last_file > file.as_u64());
        #[cfg(test)]
        let mut wal_file_syncs = 0u64;
        let result = (|| -> io::Result<()> {
            for file_id in first_file..=last_file {
                let offset = file_id
                    .checked_mul(self.config().wal_file_bytes)
                    .ok_or_else(|| io::Error::other("WAL file offset overflow"))?;
                // Skip a file the WAL root names as retired.
                // (a) `state.durable_end` (the `start` of this loop) is assigned
                // only in this function and in recovery (`wal_replay.rs`). The
                // file-seal install moves only the root's `synced_end`. So a
                // sealed file of the RUNNING generation can retire while
                // `durable_end` is still below it.
                // (b) A retired file was durable when it retired: its exact
                // seal is installed after `sync_sealed_file`, with
                // `synced_end >= seal.end`. Skipping its sync is correct, and
                // its path is gone, so a sync would fail and poison the log.
                // (c) Lock order: `persistence`, then `state`. Retirement holds
                // `persistence` across root, unlink and directory sync, so the
                // retired set captured here cannot change during the loop.
                if wal_root
                    .as_deref()
                    .is_some_and(|root| root.retired.contains(offset))
                {
                    continue;
                }
                self.hooks.boundary("file_sync_before");
                self.wal.persist_frame_file(WalPosition::new(offset, 1))?;
                #[cfg(test)]
                {
                    wal_file_syncs += 1;
                }
                self.hooks.boundary("file_sync_after");
            }
            if namespace_sync {
                if self.hooks.namespace_persist_fails() {
                    return Err(io::Error::other(
                        "injected namespace persistence failure after file sync",
                    ));
                }
                self.hooks.boundary("namespace_sync_before");
                self.wal.persist_namespace()?;
                self.hooks.boundary("namespace_sync_after");
            }
            Ok(())
        })();

        let mut state = self.state.lock();
        #[cfg(test)]
        {
            if result.is_ok() {
                state.stats.wal_file_syncs += wal_file_syncs;
            }
        }
        result.map_err(|error| {
            state.poison = Some(WriterPoison::Fatal);
            StorageError::Unknown(WalError::Io(error))
        })?;
        if matches!(state.poison, Some(WriterPoison::Fatal)) {
            return Err(StorageError::Poisoned);
        }
        debug_assert!(state.durable_end <= end);
        debug_assert!(end <= state.appended_end);
        #[cfg(test)]
        {
            state.stats.persistence_barriers += 1;
            state.stats.namespace_syncs += u64::from(namespace_sync);
        }
        state.durable_end = end;
        state.progress.synced(captured, end);
        self.durable_frontier.store(end, Ordering::Release);
        if namespace_sync {
            state.namespace_synced_file =
                Some(crate::wal::position::WalFileId::from_u64(last_file));
        }
        Ok(())
    }

    /// A stopped worker may have emitted an unreported group. Preserve it for
    /// sealed recovery instead of allowing another writer to guess its outcome.
    pub(crate) fn poison_writer(&self) {
        self.state.lock().poison = Some(WriterPoison::Fatal);
        self.fail_frontier("writer poisoned");
    }

    /// An incomplete live frame poisoned this log: a higher fence can still
    /// recover it, unlike every other poison.
    pub(crate) fn poisoned_by_incomplete_frame(&self) -> bool {
        self.state.lock().poison == Some(WriterPoison::IncompleteLiveFrame)
    }

    /// A failed or uncertain persistence fails the frontier, so no waiter and no
    /// native-tier acknowledgement can succeed after it.
    fn fail_frontier(&self, reason: &str) {
        if let Some(frontier) = self.frontier.get() {
            frontier.fail(reason);
        }
    }
}

/// The end a barrier must make durable, or `None` when it already is. An
/// incomplete live frame does not block it.
fn pending_appended(state: &State) -> Result<Option<u64>, StorageError> {
    if matches!(state.poison, Some(WriterPoison::Fatal)) {
        return Err(StorageError::Poisoned);
    }
    Ok((state.appended_end > state.durable_end).then_some(state.appended_end))
}
