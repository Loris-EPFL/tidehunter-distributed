//! Geometry and budget checks of a configuration, run before an open touches
//! the filesystem or the network.

use super::*;

impl RemoteDatabaseConfig {
    pub(in crate::distributed::remote_db) fn validate_archive_geometry(
        &self,
    ) -> Result<(), LocalDbError> {
        let base = self.live_nvme.queue_geometry;
        let requested = self.live_nvme.archive_io_queues.unwrap_or(base.io_queues);
        let io_queues = self
            .live_nvme
            .archive_read_io_cap
            .map_or(requested, |cap| cap.min(requested));
        if !(1..=MAX_ARCHIVE_IO_QUEUES).contains(&io_queues) {
            return Err(LocalDbError::new(format!(
                "archive I/O queues {io_queues} outside 1..={MAX_ARCHIVE_IO_QUEUES} \
                 (base io_queues={})",
                base.io_queues
            )));
        }
        let queue_size = self
            .live_nvme
            .archive_queue_size
            .unwrap_or(DEFAULT_ARCHIVE_QUEUE_SIZE);
        if !(2..=MAX_ARCHIVE_QUEUE_SIZE).contains(&queue_size) {
            return Err(LocalDbError::new(format!(
                "archive queue size {queue_size} outside 2..={MAX_ARCHIVE_QUEUE_SIZE}"
            )));
        }
        Ok(())
    }

    /// This configuration with at least `grants` read grants per owner. An
    /// allowance sized for the configured grants must not stop a database from
    /// opening, so the value cache gives up what the added grant tables need.
    pub(in crate::distributed::remote_db) fn with_read_grants(
        mut self,
        grants: usize,
    ) -> Result<Self, LocalDbError> {
        if grants > self.read_grants_per_owner {
            self.read_grants_per_owner = grants;
            let short = self
                .read_memory_needed()?
                .saturating_sub(self.read_memory_allowance_bytes);
            if short != 0 && short <= self.read_cache_bytes {
                self.read_cache_bytes -= short;
                eprintln!(
                    "{grants} read grants per owner do not fit the read memory allowance: the value cache is {short} bytes smaller"
                );
            }
            self.validate_read_memory()?;
        }
        Ok(self)
    }

    /// Kernel ring state plus the idle block cache and return channel, both
    /// bounded by `READ_RING_RETAIN_BYTES`, per ring.
    pub(in crate::distributed::remote_db) const READ_RING_CHARGE_BYTES: usize =
        32 * 1024 + 2 * crate::distributed::nvmeof::live_io::READ_RING_RETAIN_BYTES;

    /// The coordinator read memory this configuration can use.
    pub(in crate::distributed::remote_db) fn read_memory_needed(
        &self,
    ) -> Result<usize, LocalDbError> {
        let grant_bytes = self
            .read_grants_per_owner
            .saturating_mul(crate::distributed::tcp::live_read::LIVE_READ_GRANT_METADATA_BYTES);
        let owner_pin_bytes = self
            .owner_live_pin_capacity()
            .saturating_mul(crate::distributed::tcp::live_read::LIVE_READ_PIN_METADATA_BYTES);
        let owner_bytes = grant_bytes
            .checked_add(owner_pin_bytes)
            .and_then(|bytes| bytes.checked_mul(self.endpoints.len()))
            .ok_or_else(|| LocalDbError::new("read memory charge overflows"))?;
        self.max_pending_reads
            .checked_mul(Self::READ_RING_CHARGE_BYTES)
            .and_then(|bytes| bytes.checked_add(owner_bytes))
            .and_then(|bytes| bytes.checked_add(self.read_cache_bytes))
            .and_then(|bytes| bytes.checked_add(self.max_pending_read_bytes))
            .ok_or_else(|| LocalDbError::new("read memory charge overflows"))
    }

    /// Refuse a ring pool whose read memory does not fit the coordinator read
    /// memory allowance, so a high concurrency bound fails at open instead of
    /// over-committing read memory.
    pub(in crate::distributed::remote_db) fn validate_read_memory(
        &self,
    ) -> Result<(), LocalDbError> {
        let needed = self.read_memory_needed()?;
        if needed > self.read_memory_allowance_bytes {
            let owners = self.endpoints.len();
            let rings = self.max_pending_reads;
            let ring_bytes = Self::READ_RING_CHARGE_BYTES;
            return Err(LocalDbError::new(format!(
                "read rings exceed the coordinator read memory allowance: {rings} rings x {ring_bytes} bytes, plus {} read_grants_per_owner x {} bytes and {} owner pins x {} bytes metadata per owner over {owners} owners, {} cache and {} pending bytes, need {needed} bytes; the allowance is {} bytes; raise read_memory_allowance_bytes to at least {needed}",
                self.read_grants_per_owner,
                crate::distributed::tcp::live_read::LIVE_READ_GRANT_METADATA_BYTES,
                self.owner_live_pin_capacity(),
                crate::distributed::tcp::live_read::LIVE_READ_PIN_METADATA_BYTES,
                self.read_cache_bytes,
                self.max_pending_read_bytes,
                self.read_memory_allowance_bytes
            )));
        }
        Ok(())
    }

    /// Validate bounded execution and recovery geometry without filesystem or
    /// network access, so a caller can reject a configuration before it opens.
    ///
    /// # Errors
    /// Rejects unsupported live mode, incompatible limits, a lane count whose
    /// read buffers exceed `read_memory_allowance_bytes`, or invalid
    /// inventories.
    pub fn validate(&self) -> Result<(), LocalDbError> {
        self.index.validate()?;
        if !(1_000..=30_000).contains(&self.coordinator_lease_ms) {
            return Err(LocalDbError::new(format!(
                "coordinator_lease_ms {} outside 1000..=30000",
                self.coordinator_lease_ms
            )));
        }
        {
            let live = &self.live_nvme;
            live.validate().map_err(LocalDbError::new)?;
            if let Some(target) = self.target_inflight {
                let in_flight_bound = self.leased_in_flight_bound();
                if !(1..=in_flight_bound).contains(&target) {
                    return Err(LocalDbError::new(format!(
                        "target_inflight {target} outside 1..={in_flight_bound}"
                    )));
                }
            }
            if self.max_wait_us > 1_000_000 {
                return Err(LocalDbError::new(format!(
                    "max_wait_us {} exceeds 1000000",
                    self.max_wait_us
                )));
            }
            if !self.leased_min_batches_per_frame.is_finite()
                || self.leased_min_batches_per_frame < 0.0
                || self.leased_min_batches_per_frame > 1024.0
            {
                return Err(LocalDbError::new(format!(
                    "leased_min_batches_per_frame {} outside 0.0..=1024.0",
                    self.leased_min_batches_per_frame
                )));
            }
            self.validate_archive_geometry()?;
            if !live.owner_identities.is_empty()
                && (live.owner_identities.len() != self.storage.partitions.len()
                    || self
                        .storage
                        .partitions
                        .iter()
                        .any(|p| !live.owner_identities.contains_key(p)))
            {
                return Err(LocalDbError::new(
                    "live owner identities must cover every partition",
                ));
            }
            {
                if self.storage.fragment_bytes >= 1 << 30 {
                    return Err(LocalDbError::new(
                        "storage.fragment_bytes must be below 1 GiB: leased live extents are smaller",
                    ));
                }
                let write_frame = self
                    .storage
                    .group_limits
                    .max_encoded_bytes
                    .checked_add(8 + 4095)
                    .map(|bytes| bytes & !4095)
                    .ok_or_else(|| LocalDbError::new("live frame size overflow"))?;
                // An unaligned recovered member needs an aligned I/O buffer
                // plus its owned result. Neither logical batch limit is reduced.
                let recovery_bytes = self
                    .storage
                    .batch_limits
                    .max_encoded_bytes
                    .checked_add(8)
                    .and_then(|bytes| bytes.checked_mul(2))
                    .and_then(|bytes| bytes.checked_add(3 * 4095))
                    .ok_or_else(|| LocalDbError::new("live recovery size overflow"))?;
                // A packed page write reproduces its first page's prefix and
                // pads its last page, so it can exceed the largest frame by two
                // pages, up to the page write size; a larger frame spans
                // several writes.
                let max_write = write_frame
                    .checked_add(2 * 4096)
                    .ok_or_else(|| LocalDbError::new("live packed write size overflow"))?
                    .min(crate::distributed::tcp::LiveClientConfig::MAX_PAGE_WRITE_BYTES);
                let refuse = |reason: String| {
                    Err(LocalDbError::new(format!(
                        "live queue or fragment cannot admit the configured write and recovery limits: {reason}"
                    )))
                };
                let needed = (max_write + 4095).max(recovery_bytes);
                if live.max_inflight_bytes < needed {
                    return refuse(format!(
                        "live_nvme.max_inflight_bytes {} is below the {needed} bytes one write or \
                         recovery read of the group and batch max_encoded_bytes takes",
                        live.max_inflight_bytes
                    ));
                }
                if !self.storage.fragment_bytes.is_multiple_of(4096)
                    || !self.storage.wal_file_bytes.is_multiple_of(4096)
                {
                    return refuse(
                        "storage.fragment_bytes and storage.wal_file_bytes must be multiples of 4096"
                            .to_owned(),
                    );
                }
                if write_frame as u64 > self.storage.fragment_bytes {
                    return refuse(format!(
                        "storage.fragment_bytes {} is below one frame of \
                         storage.group_limits.max_encoded_bytes ({write_frame} bytes)",
                        self.storage.fragment_bytes
                    ));
                }
                // The page writes in flight at their largest size fit the
                // writer's page write budget. Its page flush waits for queue
                // credit under `max_inflight_bytes`.
                let page_writes = self.target_inflight.unwrap_or(PACKED_PAGE_WRITES_ROOM);
                let budget = crate::distributed::tcp::LiveClientConfig::page_write_budget_for(
                    live.max_inflight_bytes,
                );
                let admitted = max_write.checked_mul(page_writes);
                if admitted.is_none_or(|bytes| bytes > budget) {
                    return Err(LocalDbError::new(format!(
                        "{page_writes} x {max_write} page write bytes exceed the {budget}-byte page write budget"
                    )));
                }
            }
        }
        validate_owner_occupancy(self.owner_append_occupancy).map_err(LocalDbError::new)?;
        if self
            .live_nvme
            .leased_write_window
            .is_some_and(|window| window > self.owner_append_occupancy)
        {
            return Err(LocalDbError::new(
                "leased write window exceeds owner append occupancy",
            ));
        }
        self.inventory(1)
            .validate()
            .map_err(LocalDbError::component)?;
        if self
            .endpoints
            .iter()
            .map(|e| e.partition)
            .collect::<Vec<_>>()
            != self.storage.partitions
            || self
                .endpoints
                .iter()
                .any(|e| e.address.is_empty() || e.server_name.is_empty())
            || self.max_pending_batches == 0
            || self.max_pending_batches > 4096
            || self.max_pending_bytes == 0
            || self.max_pending_bytes > Self::MAX_PENDING_BYTES
            || self.read_memory_allowance_bytes == 0
            // Cache bytes include all fixed arrays and charged live entries.
            || self
                .read_cache_bytes
                .checked_add(self.max_pending_read_bytes)
                .is_none_or(|bytes| bytes > self.read_memory_allowance_bytes)
            || self.max_pending_reads == 0
            || !(pending_read::MIN_FLIGHT_BYTES..=256 * 1024 * 1024)
                .contains(&self.max_pending_read_bytes)
            || self.timeout.is_zero()
            || self.timeout > Duration::from_secs(120)
            // The linger window bounds staleness; a value above one second is
            // a misconfiguration, not a tuning choice. Zero disables it.
            || self.tracker_linger_us > 1_000_000
            || self
                .admission_timeout
                .is_some_and(|timeout| timeout.is_zero() || timeout > Duration::from_secs(120))
        {
            return Err(LocalDbError::new(
                "invalid static TCP authority configuration",
            ));
        }
        if !(1..=256).contains(&self.read_grants_per_owner) {
            return Err(LocalDbError::new(format!(
                "read_grants_per_owner {} outside 1..=256",
                self.read_grants_per_owner
            )));
        }
        for endpoint in &self.endpoints {
            self.partition_config(1, endpoint.partition)
                .validate()
                .map_err(LocalDbError::component)?;
        }
        self.validate_read_memory()?;
        Ok(())
    }

    /// Batches one recovery page may carry: the pending byte budget spread over
    /// one page per owner, at most 32 and at least one. Replay reads one
    /// generation at a time, so it holds at most two pages per owner, and the
    /// owner bounds the bytes of a page. A small budget slows recovery, it
    /// never refuses it.
    pub(in crate::distributed::remote_db) fn recovery_page_limit(&self) -> usize {
        let metadata = (self.storage.batch_limits.max_operations as usize).saturating_mul(
            std::mem::size_of::<Mutation>()
                + std::mem::size_of::<crate::distributed::types::RecordDescriptor>(),
        );
        let per_batch = self
            .storage
            .batch_limits
            .max_encoded_bytes
            .saturating_add(metadata)
            .saturating_add(512);
        let one_per_node = per_batch.saturating_mul(self.endpoints.len().max(1));
        (self.max_pending_bytes / one_per_node).clamp(1, 32)
    }
}
