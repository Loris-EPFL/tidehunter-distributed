//! Releasing pins and retiring grants and file slots. A slot with an active
//! reader stays in `pending_retire` until its last release.

use super::*;

impl LiveReadCache {
    /// Retire every slot attached under a pin session that was lost: the
    /// owner released its pin, so the next read pins and opens it again.
    pub(super) fn retire_after_lost_pins(&mut self, client: &mut Client) {
        let lost = self.owner_pins.lost_sessions();
        if lost == self.lost_pins {
            return;
        }
        self.lost_pins = lost;
        for index in 0..self.grants.len() {
            self.fail_grant(index);
            self.retire_grant_files(index);
        }
        self.retire_broken(client);
        if self.finish_pending_retire() {
            self.release_pins(client);
        }
    }

    /// `OwnerPins::lost_sessions` that the attached slots are current with.
    pub(crate) fn lost_pins(&self) -> u64 {
        self.lost_pins
    }

    fn retire_broken(&mut self, client: &mut Client) {
        for index in (0..self.grants.len()).rev() {
            if self.grants[index].broken {
                // A grant with an active read stays until a later pass.
                let _ = self.retire(client, index);
            }
        }
    }

    /// Whether a cached grant can be retired or evicted: no reader holds or is
    /// retiring one of its file slots.
    pub(super) fn grant_evictable(&self, index: usize) -> bool {
        let Some(grant) = self.grants.get(index) else {
            return false;
        };
        !self.files.iter().any(|((grant_id, _), slot)| {
            *grant_id == grant.id && (slot.active() > 0 || slot.is_retiring())
        })
    }

    pub(super) fn retire(&mut self, client: &mut Client, index: usize) -> Result<(), TcpError> {
        if !self.grant_evictable(index) {
            return Err(TcpError::new("live read grant has I/O in flight"));
        }
        self.retire_grant_files(index);
        self.grants.remove(index);
        self.rebuild_grant_lookup();
        self.owner_pins.flush_unreleased(client);
        Ok(())
    }

    /// Retire every file attached to the grant at `index`.
    fn retire_grant_files(&mut self, index: usize) {
        let grant = &self.grants[index];
        let (id, slots) = (grant.id, grant.scope.files_per_subsystem);
        for slot_index in 0..slots as usize {
            if let Some(file) = self.files.remove(&(id, slot_index)) {
                self.retire_detached(file);
            }
        }
    }

    /// Start the retirement of a file slot taken out of `files`. Its pin
    /// reference is dropped now when no read holds the file, else by
    /// `finish_pending_retire` after the last release. `None` when deferred;
    /// otherwise whether the pin has no reference left.
    fn retire_detached(&mut self, file: Arc<FileSlot>) -> Option<bool> {
        if file.begin_retire() {
            Some(self.owner_pins.detach(file.pin_key()))
        } else {
            self.pending_retire.push(file);
            None
        }
    }

    /// Detach exactly one idle namespace slot, leaving its grant and the other
    /// slots intact. A full owner pin set is relieved this way, one slot with
    /// no read in flight at a time, never by retiring a whole subsystem grant.
    /// A file read since the last pass is passed over once (second chance).
    /// Whether that freed a pin.
    pub(crate) fn release_one_idle_slot(&mut self, keep: Option<PinKey>) -> bool {
        // The first pass clears the flags it passes over. The second takes any
        // idle slot, so files that are all in use cannot block a new one.
        let Some(key) = self
            .idle_slot(keep, true)
            .or_else(|| self.idle_slot(keep, false))
        else {
            return false;
        };
        self.release_hand = Some(key);
        self.files
            .remove(&key)
            .and_then(|file| self.retire_detached(file))
            == Some(true)
    }

    /// The first attached slot after `release_hand`, once around, with no read
    /// in flight and other than `keep`. With `spare_used`, a file read since an
    /// earlier pass is passed over and its flag cleared.
    fn idle_slot(&self, keep: Option<PinKey>, spare_used: bool) -> Option<(u64, usize)> {
        let grants = self.grants.len();
        if grants == 0 {
            return None;
        }
        let (first, from) = self
            .release_hand
            .and_then(|(id, slot)| {
                let index = self.grants.iter().position(|grant| grant.id == id)?;
                Some((index, slot + 1))
            })
            .unwrap_or((0, 0));
        // The grant of the hand is searched twice: after it first, up to it last.
        for step in 0..=grants {
            let grant = &self.grants[(first + step) % grants];
            let slots = grant.scope.files_per_subsystem as usize;
            let range = if step == 0 {
                from.min(slots)..slots
            } else if step == grants {
                0..from.min(slots)
            } else {
                0..slots
            };
            for slot_index in range {
                let Some(file) = self.files.get(&(grant.id, slot_index)) else {
                    continue;
                };
                if file.active() > 0 || file.is_retiring() || keep == Some(file.pin_key()) {
                    continue;
                }
                // Relaxed: see `FileSlot::try_acquire`.
                if spare_used && file.used.swap(false, Ordering::Relaxed) {
                    continue;
                }
                return Some((grant.id, slot_index));
            }
        }
        None
    }

    /// Retire the file slots of one generation's victim WAL files. True when
    /// every victim slot is gone and no unreleased pin reference remains; a
    /// deferred slot stays in `pending_retire` and its last reader (or the
    /// reaper) sends the retire notice. The control actor never blocks for an
    /// active reader here.
    pub(crate) fn evict_direct_retirement(
        &mut self,
        client: &mut Client,
        generation: u64,
        files: &WalFileOffsets,
    ) -> Result<bool, TcpError> {
        self.sync_client_session(client);
        let file_bytes = client.expected.wal_file_bytes;
        let victims: Vec<u64> = files
            .as_slice()
            .iter()
            .map(|offset| offset / file_bytes)
            .collect();
        let matched: Vec<(u64, usize)> = self
            .files
            .iter()
            .filter(|(_, slot)| {
                let (_, _, slot_generation, file) = slot.pin_key();
                slot_generation == generation && victims.contains(&file)
            })
            .map(|(&key, _)| key)
            .collect();
        let mut deferred = false;
        for key in matched {
            if let Some(file) = self.files.remove(&key) {
                deferred |= self.retire_detached(file).is_none();
            }
        }
        // A grant holds its controller, and with it a share of the budget that
        // the writer's later subsystems take. One with no file left attached,
        // of a subsystem at or below a retired file, is dropped: a read of a
        // file that stays connects it again.
        if let Some(&last) = victims.iter().max() {
            for index in (0..self.grants.len()).rev() {
                let grant = &self.grants[index];
                let scope = &grant.scope;
                if scope.generation == generation
                    && scope.archive_slots.is_none()
                    && scope.subsystem * scope.files_per_subsystem <= last
                    && !self.files.keys().any(|&(id, _)| id == grant.id)
                {
                    self.retire(client, index)?;
                }
            }
        }
        let pins_released = self.owner_pins.release_retired_files(
            client,
            generation,
            file_bytes,
            files.as_slice(),
        )?;
        self.owner_pins.flush_unreleased(client);
        Ok(!deferred && pins_released)
    }

    /// Complete pending retirements whose last active reader has released.
    /// Returns whether any pin was released (the caller publishes/wakes).
    pub(crate) fn finish_pending_retire(&mut self) -> bool {
        let before = self.pending_retire.len();
        let pins = &self.owner_pins;
        self.pending_retire.retain(|file| {
            let retired = file.begin_retire();
            if retired {
                pins.detach(file.pin_key());
            }
            !retired
        });
        self.pending_retire.len() != before
    }

    pub(crate) fn has_pending_retire(&self) -> bool {
        !self.pending_retire.is_empty()
    }

    /// Retire what a failed read used, so that the next read opens it again.
    /// Nothing records the failure. A device error on a live controller
    /// retires the failed files alone and drops their cached handles. With
    /// `lost`, the controller is evicted and every grant on it is retired, so
    /// that the next grant reconnects. The caller has already released its
    /// active references; a slot with a concurrent reader stays in
    /// `pending_retire` until its last release notifies the control actor.
    pub(crate) fn retire_failed_files(
        &mut self,
        client: &mut Client,
        files: &[Arc<FileSlot>],
        lost: bool,
    ) -> Result<(), TcpError> {
        self.sync_client_session(client);
        if !lost {
            for file_slot in files {
                self.retire_file_slot(file_slot);
            }
            if self.finish_pending_retire() {
                self.release_pins(client);
            }
            return Ok(());
        }
        let mut target_grant_ids = Vec::<u64>::new();
        let mut target_leases = Vec::<Arc<LiveControllerLease>>::new();
        for file_slot in files {
            let Some(grant_id) = self.files.iter().find_map(|((grant_id, _), slot)| {
                Arc::ptr_eq(slot, file_slot).then_some(*grant_id)
            }) else {
                continue;
            };
            let Some(grant) = self.grants.iter().find(|grant| grant.id == grant_id) else {
                continue;
            };
            if !target_grant_ids.contains(&grant_id) {
                target_grant_ids.push(grant_id);
            }
            if let Some(lease) = &grant.lease
                && !target_leases.iter().any(|known| Arc::ptr_eq(known, lease))
            {
                target_leases.push(Arc::clone(lease));
            }
        }
        for lease in &target_leases {
            if let Some(pool) = client.live_pool.as_ref() {
                let teardown = super::controller_teardown_deadline(self.connect_timeout_ms);
                if let Err(error) = pool.evict_lost(&lease.binding().nqn, teardown) {
                    return Err(TcpError::with_kind(
                        error.kind(),
                        format!("live read cannot evict the lost controller: {error}"),
                    ));
                }
            }
        }
        if !target_leases.is_empty()
            && let Some(counters) = self.read_counters.as_ref()
        {
            counters.record_read_controller_resume();
        }
        let on_target = |lease: Option<&Arc<LiveControllerLease>>| {
            lease.is_some_and(|lease| {
                target_leases
                    .iter()
                    .any(|target| Arc::ptr_eq(lease, target))
            })
        };
        let failed: Vec<usize> = (0..self.grants.len())
            .filter(|&index| {
                let grant = &self.grants[index];
                on_target(grant.lease.as_ref()) || target_grant_ids.contains(&grant.id)
            })
            .collect();
        for &index in &failed {
            self.fail_grant(index);
        }
        for ((grant_id, _), slot) in &self.files {
            if failed
                .iter()
                .any(|&index| self.grants[index].id == *grant_id)
                || on_target(slot.lease())
            {
                slot.mark_controller_lost();
            }
        }
        for index in failed {
            self.retire_grant_files(index);
        }
        self.retire_broken(client);
        if self.finish_pending_retire() {
            self.release_pins(client);
        }
        Ok(())
    }

    /// Retire one attached slot and forget its open namespace handle, so that
    /// the next read of the file opens a new one.
    fn retire_file_slot(&mut self, failed: &Arc<FileSlot>) {
        let Some(key) = self
            .files
            .iter()
            .find_map(|(key, slot)| Arc::ptr_eq(slot, failed).then_some(*key))
        else {
            return;
        };
        let Some(file_slot) = self.files.remove(&key) else {
            return;
        };
        if let Some(lease) = file_slot.lease() {
            lease.forget_namespace(&file_slot.namespace);
        }
        self.retire_detached(file_slot);
    }

    /// Close every control-cache grant and release its owner pins. Used when
    /// the read service pauses for a controller switch or stops.
    pub(crate) fn shutdown_control(&mut self, client: &mut Client) -> Result<(), TcpError> {
        let mut index = 0;
        while index < self.grants.len() {
            if self.grant_evictable(index) {
                self.retire(client, index)?;
            } else {
                index += 1;
            }
        }
        self.finish_pending_retire();
        self.release_pins(client);
        if self.pending_retire.is_empty() {
            Ok(())
        } else {
            Err(TcpError::new(
                "live read pending retire still has active readers",
            ))
        }
    }
}
