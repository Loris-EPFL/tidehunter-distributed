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
        let mut ids = Vec::with_capacity(self.grants.len());
        for grant in &mut self.grants {
            grant.broken = true;
            ids.push(grant.id);
        }
        for id in ids {
            self.retire_direct_grant_slots(id);
        }
        self.retire_broken(client);
        if self.finish_pending_retire() {
            let _ = self.release_pins(client);
        }
    }

    /// `OwnerPins::lost_sessions` that the attached slots are current with.
    pub(crate) fn lost_pins(&self) -> u64 {
        self.lost_pins
    }

    pub(super) fn retire_broken(&mut self, client: &mut Client) {
        for index in (0..self.grants.len()).rev() {
            if self.grants[index].broken && self.grants[index].outstanding() == 0 {
                let _ = self.retire(client, index);
            }
        }
    }

    /// Whether this grant holds no I/O, so it can be retired or made room for.
    /// Whether any direct reader holds or is retiring a file slot of this
    /// grant. A grant with an active direct read cannot be retired or evicted.
    fn direct_grant_busy(&self, index: usize) -> bool {
        let Some(grant) = self.grants.get(index) else {
            return true;
        };
        self.files.iter().any(|((grant_id, _), slot)| {
            *grant_id == grant.id && (slot.active() > 0 || slot.is_retiring())
        })
    }

    /// Whether a cached grant can be evicted for capacity: no legacy request
    /// outstanding and no active direct file slot. A broken idle grant is a
    /// preferred eviction candidate.
    pub(super) fn grant_evictable(&self, index: usize) -> bool {
        let Some(grant) = self.grants.get(index) else {
            return false;
        };
        grant.outstanding() == 0 && !self.direct_grant_busy(index)
    }

    fn grant_idle(&self, index: usize) -> bool {
        let grant = &self.grants[index];
        grant.outstanding() == 0 && !self.direct_grant_busy(index)
    }

    pub(super) fn retire(&mut self, client: &mut Client, index: usize) -> Result<(), TcpError> {
        if !self.grant_idle(index) {
            return Err(TcpError::new("live read grant has I/O in flight"));
        }
        let grant = self.grants.remove(index);
        self.release_grant_pin_refs(&grant);
        drop(grant);
        self.rebuild_grant_lookup();
        self.release_pending(client)
    }

    pub(super) fn release_pending(&mut self, client: &mut Client) -> Result<(), TcpError> {
        self.owner_pins.flush_unreleased(client);
        Ok(())
    }

    /// Release the shared pin references for every namespace slot attached to
    /// a grant, removing direct file slots first. Called before a grant is
    /// dropped or its slots are cleared.
    fn release_grant_pin_refs(&mut self, grant: &Grant) {
        let scope = &grant.scope;
        for slot_index in 0..scope.slots.len() {
            let file_slot = self.files.remove(&(grant.id, slot_index));
            let attached =
                file_slot.is_some() || scope.slots.get(slot_index).is_some_and(Option::is_some);
            if !attached {
                continue;
            }
            let Some((generation, file)) = scope.slot_identity(slot_index) else {
                continue;
            };
            if let Some(file_slot) = file_slot {
                if file_slot.begin_retire() {
                    self.owner_pins.detach(file_slot.pin_key());
                } else {
                    self.pending_retire.push(file_slot);
                }
            } else {
                self.owner_pins
                    .detach((grant.authority, scope.partition, generation, file));
            }
        }
    }

    /// Ensure the owner-wide shared pin exists for `generation`'s WAL
    /// `file`. A hit updates its LRU stamp with no owner exchange; a miss
    /// resolves one token through the owner pin set.
    ///
    /// Safety invariant: a shared pin entry is evicted only with zero lane
    /// slot references, so no read can be admitted against a released pin.
    #[allow(
        clippy::too_many_arguments,
        reason = "the shared pin lookup carries the owner, file identity and request deadline"
    )]
    pub(super) fn ensure_pin(
        &mut self,
        client: &mut Client,
        authority: u64,
        partition: u32,
        address: crate::distributed::types::PhysicalValueAddress,
        generation: u64,
        file: u64,
        deadline: Instant,
    ) -> Result<PinReady, TcpError> {
        let key = (authority, partition, generation, file);
        match self.owner_pins.resolve(
            client, authority, partition, generation, file, address, deadline,
        )? {
            PinAcquire::Ready { location, lease } => Ok(PinReady::Ready { location, lease }),
            PinAcquire::Wait => {
                if Instant::now() >= deadline {
                    return Err(TcpError::with_kind(
                        std::io::ErrorKind::TimedOut,
                        "live owner pin set is full at the read deadline",
                    ));
                }
                // The caller cannot process a release command while blocked
                // in admission: release the least-recently used idle slot
                // locally first. A local release consumes the current episode
                // so the next loop pass does not detach a second slot.
                if self.release_one_idle_slot(Some(key)) {
                    let _ = self.owner_pins.take_release_request();
                }
                Ok(PinReady::Wait)
            }
        }
    }

    /// Detach exactly one idle namespace slot, leaving its grant and the other
    /// slots intact. This is the lane-local half of owner pin-set fullness: a
    /// full set wakes every lane to release one slot with zero in-flight
    /// operations, never retiring a whole subsystem grant. A file read since
    /// the last pass is passed over once (second chance).
    pub(crate) fn release_one_idle_slot(&mut self, keep: Option<PinKey>) -> bool {
        // The first pass clears the flags it passes over. The second takes any
        // idle slot, so files that are all in use cannot block a new one.
        let Some((index, slot_index)) = self
            .idle_slot(keep, true)
            .or_else(|| self.idle_slot(keep, false))
        else {
            return false;
        };
        let grant = &self.grants[index];
        let grant_id = grant.id;
        let Some((generation, file)) = grant.scope.slot_identity(slot_index) else {
            return false;
        };
        let key = (grant.authority, grant.scope.partition, generation, file);
        self.release_hand = Some((grant_id, slot_index));
        if let Some(file_slot) = self.files.remove(&(grant_id, slot_index)) {
            if file_slot.begin_retire() {
                self.owner_pins.detach(key)
            } else {
                self.pending_retire.push(file_slot);
                false
            }
        } else {
            self.owner_pins.detach(key)
        }
    }

    /// The first attached slot after `release_hand`, once around, with no read
    /// in flight and other than `keep`. With `spare_used`, a file read since an
    /// earlier pass is passed over and its flag cleared.
    fn idle_slot(&self, keep: Option<PinKey>, spare_used: bool) -> Option<(usize, usize)> {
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
            let index = (first + step) % grants;
            let grant = &self.grants[index];
            if grant.outstanding() != 0 {
                continue;
            }
            let slots = grant.scope.slots.len();
            let range = if step == 0 {
                from.min(slots)..slots
            } else if step == grants {
                0..from.min(slots)
            } else {
                0..slots
            };
            for slot_index in range {
                if !self.slot_attached(index, slot_index) {
                    continue;
                }
                let file_slot = self.files.get(&(grant.id, slot_index));
                if file_slot.is_some_and(|slot| slot.active() > 0 || slot.is_retiring()) {
                    continue;
                }
                let Some((generation, file)) = grant.scope.slot_identity(slot_index) else {
                    continue;
                };
                if keep == Some((grant.authority, grant.scope.partition, generation, file)) {
                    continue;
                }
                // Relaxed: see `FileSlot::try_acquire`.
                if spare_used
                    && file_slot.is_some_and(|slot| slot.used.swap(false, Ordering::Relaxed))
                {
                    continue;
                }
                return Some((index, slot_index));
            }
        }
        None
    }

    /// Retire the direct file slots of one generation's victim WAL files.
    /// Returns true when every victim slot is gone from the grant cache and no
    /// unrepired pin reference remains; a deferred slot stays in
    /// `pending_retire` and its last reader (or the reaper) sends the retire
    /// notice. The control actor never blocks for an active reader here.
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
        let mut deferred = false;
        let mut matched = Vec::<(u64, usize, u64, u64)>::new();
        for (index, grant) in self.grants.iter().enumerate() {
            for slot_index in 0..grant.scope.slots.len() {
                let Some(file_slot) = self.direct_file_at(index, slot_index) else {
                    continue;
                };
                let Some((slot_generation, slot_file)) = grant.scope.slot_identity(slot_index)
                else {
                    continue;
                };
                if slot_generation == generation && victims.contains(&slot_file) {
                    matched.push((grant.id, slot_index, slot_generation, slot_file));
                    let _ = file_slot;
                }
            }
        }
        for (grant_id, slot_index, _, _) in matched {
            let Some(file_slot) = self.files.remove(&(grant_id, slot_index)) else {
                continue;
            };
            if file_slot.begin_retire() {
                self.owner_pins.detach(file_slot.pin_key());
            } else {
                self.pending_retire.push(file_slot);
                deferred = true;
            }
        }
        let pins_released = self.owner_pins.release_retired_files(
            client,
            generation,
            file_bytes,
            files.as_slice(),
        )?;
        self.release_pending(client)?;
        Ok(!deferred && pins_released)
    }

    /// Complete pending retirements whose last active reader has released.
    /// Returns whether any pin was released (the caller publishes/wakes).
    pub(crate) fn finish_pending_retire(&mut self) -> bool {
        let mut released = false;
        let mut keep = Vec::new();
        for file_slot in self.pending_retire.drain(..) {
            if file_slot.begin_retire() {
                self.owner_pins.detach(file_slot.pin_key());
                released = true;
            } else {
                keep.push(file_slot);
            }
        }
        self.pending_retire = keep;
        released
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
                let _ = self.release_pins(client);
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
            if let Some(lease) = grant.lease.clone()
                && !target_leases.iter().any(|known| Arc::ptr_eq(known, &lease))
            {
                target_leases.push(lease);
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
        let mut ids = Vec::new();
        for grant in &mut self.grants {
            let shares_lease = grant.lease.as_ref().is_some_and(|lease| {
                target_leases
                    .iter()
                    .any(|target| Arc::ptr_eq(lease, target))
            });
            if shares_lease || target_grant_ids.contains(&grant.id) {
                grant.broken = true;
                ids.push(grant.id);
            }
        }
        for ((grant_id, _), slot) in &self.files {
            if ids.contains(grant_id)
                || slot.lease().is_some_and(|lease| {
                    target_leases
                        .iter()
                        .any(|target| Arc::ptr_eq(lease, target))
                })
            {
                slot.mark_controller_lost();
            }
        }
        for grant_id in ids {
            self.retire_direct_grant_slots(grant_id);
        }
        self.retire_broken(client);
        if self.finish_pending_retire() {
            let _ = self.release_pins(client);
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
        if file_slot.begin_retire() {
            self.owner_pins.detach(file_slot.pin_key());
        } else {
            self.pending_retire.push(file_slot);
        }
    }

    /// Start retirement of every direct file slot of one grant and wake a
    /// retirement waiter once a deferred slot may have released.
    fn retire_direct_grant_slots(&mut self, grant_id: u64) {
        let Some(index) = self.grants.iter().position(|grant| grant.id == grant_id) else {
            return;
        };
        let slot_count = self.grants[index].scope.slots.len();
        for slot_index in 0..slot_count {
            if let Some(file_slot) = self.files.remove(&(grant_id, slot_index)) {
                if file_slot.begin_retire() {
                    self.owner_pins.detach(file_slot.pin_key());
                } else {
                    self.pending_retire.push(file_slot);
                }
            }
        }
    }

    /// Close every control-cache grant and release its owner pins. Used when
    /// the read service pauses for a controller switch or stops.
    pub(crate) fn shutdown_control(&mut self, client: &mut Client) -> Result<(), TcpError> {
        let mut index = 0;
        while index < self.grants.len() {
            if self.grant_idle(index) {
                self.retire(client, index)?;
            } else {
                index += 1;
            }
        }
        let pending = std::mem::take(&mut self.pending_retire);
        let mut remain = Vec::new();
        for slot in pending {
            if slot.begin_retire() {
                self.owner_pins.detach(slot.pin_key());
            } else {
                remain.push(slot);
            }
        }
        self.pending_retire = remain;
        self.release_pins(client)?;
        if self.pending_retire.is_empty() {
            Ok(())
        } else {
            Err(TcpError::new(
                "live read pending retire still has active readers",
            ))
        }
    }
}
