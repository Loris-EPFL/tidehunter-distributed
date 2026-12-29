//! Read grants: pinning the file of one member for a reader.

use super::*;

impl PartitionLog {
    /// Cold leased authority is scoped to this exact member. The captured inode
    /// outlives unlocked I/O; neither adoption's round gate nor the
    /// durable-metadata gate participates in this read barrier.
    ///
    /// `address` names the member frame itself (offset including its native
    /// 8-byte header, length the header plus entry), so no descriptor is needed:
    /// the coordinator index holds the position and the payload CRC.
    ///
    /// `group_end` is the receipt group end of the batch that owns the member,
    /// passed only by reference callers: their sparse sync proof requires the
    /// whole group to be released. A hybrid address caller has no group, so the
    /// member's own end is the only bound and `None` states that explicitly.
    pub(super) fn resolve_leased_member(
        self: &Arc<Self>,
        address: PhysicalValueAddress,
    ) -> Result<Option<super::nvmeof::live_storage::LiveRecordLease>, StorageError> {
        let captured = {
            let state = self.state.lock();
            self.check_cold_read_state(&state, address)?;
            let Some(open) = Self::record_extent(&state, address) else {
                return Ok(None);
            };
            (open.extent.clone(), Arc::clone(&open.allocation.file))
        };
        let (extent, file) = captured;
        {
            let state = self.state.lock();
            if !self.check_cold_read_extent(&state, address, &extent)? {
                return Ok(None);
            }
        }
        let plan = RecordReadPlan {
            member: crate::wal::WalMemberReadPlan {
                file,
                // One source of geometry: the WAL layout owns the file-offset
                // arithmetic, so a config/layout disagreement cannot make this
                // path read a different offset than `Wal::plan_frame`.
                offset: self
                    .wal
                    .offset_in_file(WalPosition::new(address.offset, address.len)),
                len: address.len as usize,
            },
            _log: self.clone(),
        };
        self.hooks.cold_read_before_pin();
        let lease = {
            let _admission = self.read_admission()?;
            self.live_lease(plan, address.offset)?
        };
        self.hooks.cold_read_after_pin();
        // Do not take state while holding read_admission: retirement takes them
        // in the reverse order. The installed live pin now excludes retirement.
        let state = self.state.lock();
        if !self.check_cold_read_extent(&state, address, &extent)? {
            return Ok(None);
        }
        Ok(Some(lease))
    }

    pub(super) fn live_lease(
        &self,
        plan: RecordReadPlan,
        global_offset: u64,
    ) -> Result<super::nvmeof::live_storage::LiveRecordLease, StorageError> {
        use super::nvmeof::live_storage::LiveRecordLease;
        let config = self.config();
        let file_index = global_offset / config.wal_file_bytes;
        let metadata = plan.member.file.metadata()?;
        let offset = plan.member.offset;
        let len = u32::try_from(plan.member.len).map_err(|_| StorageError::Capacity)?;
        let segment = self.live_segment(file_index)?;
        if metadata.dev() != segment.device
            || metadata.ino() != segment.inode
            || metadata.len() != segment.bytes
        {
            return Err(StorageError::Invalid(
                "WAL pathname no longer names pinned inode",
            ));
        }
        let file_pin = self
            .wal
            .read_pin_counter(global_offset, &metadata)?
            .ok_or_else(|| {
                StorageError::Io(io::Error::new(io::ErrorKind::NotFound, "WAL file retired"))
            })?;
        self.hooks.read_pin_before_increment();
        // Admission excludes closure until the lease owns this count.
        file_pin
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |pins| {
                (pins < Wal::READ_PIN_CLOSED - 1).then(|| pins + 1)
            })
            .map_err(|pins| {
                if pins & Wal::READ_PIN_CLOSED != 0 {
                    StorageError::Io(io::Error::new(io::ErrorKind::NotFound, "WAL file retired"))
                } else {
                    StorageError::Capacity
                }
            })?;
        if self
            .live_read_pins
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |pins| {
                pins.checked_add(1)
            })
            .is_err()
        {
            file_pin.fetch_sub(1, Ordering::Release);
            return Err(StorageError::Capacity);
        }
        Ok(LiveRecordLease {
            segment,
            offset,
            len,
            _plan: plan,
            _file_pin: file_pin,
            moved: false,
        })
    }

    pub(crate) fn release_live_read_pin(&self) {
        self.live_read_pins.fetch_sub(1, Ordering::AcqRel);
    }

    /// The log's total record-pin counter. An owner pin keeps this handle so
    /// it can release the count without holding the log.
    pub(crate) fn live_read_pins_handle(&self) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
        std::sync::Arc::clone(&self.live_read_pins)
    }

    pub(super) fn read_admission(
        &self,
    ) -> Result<parking_lot::RwLockReadGuard<'_, bool>, StorageError> {
        let admission = self.read_admission.read();
        if !*admission {
            return Err(StorageError::Poisoned);
        }
        Ok(admission)
    }

}
