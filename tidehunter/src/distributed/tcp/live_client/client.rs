use super::*;

impl super::Client {
    pub(crate) fn set_live_pool(
        &mut self,
        pool: std::sync::Arc<crate::distributed::nvmeof::live_pool::LiveControllerPool>,
    ) {
        self.live_pool = Some(pool);
    }

    pub(crate) fn set_live_metrics(
        &mut self,
        metrics: std::sync::Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeMetrics>,
    ) -> Result<(), super::TcpError> {
        self.live_counters = Some(metrics.register().map_err(super::TcpError::component)?);
        self.live_metrics = Some(metrics);
        Ok(())
    }

    /// Drain accepted DMA before dropping the cached queue and controller lease.
    /// An error retains the queue so its buffers and namespace remain owned.
    pub(super) fn drain_live_writer(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
    ) -> Result<(), super::TcpError> {
        let closed = if self.live_write_failed {
            Ok(())
        } else {
            self.close_leased_extent(released)
        };
        // The helper holds a controller lease, which the pool shutdown needs.
        // Joined after the close, which can start one.
        self.live_leased.attacher.join();
        closed?;
        self.drain_live_queue()
    }

    pub(super) fn drain_live_queue(&mut self) -> Result<(), super::TcpError> {
        if self
            .live_writer
            .as_ref()
            .is_some_and(|writer| writer.io.outstanding() != 0)
        {
            return Err(super::TcpError::new(
                "live DMA remains owned; detach failed queue for drain",
            ));
        }
        let Some(writer) = self.live_writer.as_mut() else {
            return Ok(());
        };
        let completions = writer.io.shutdown().map_err(super::TcpError::component)?;
        self.live_writer.take();
        if !completions.is_empty() {
            return Err(super::TcpError::new(
                "unexpected outstanding live write during drain",
            ));
        }
        Ok(())
    }

    /// Transfer failed DMA ownership without waiting under the client mutex.
    pub(crate) fn take_failed_live_writer(&mut self) -> Option<LiveWriteQueue> {
        // A queue a resume detached but could not hand over comes first: only
        // the shutdown drain may wait for its DMA.
        if let Some(queue) = self.live_leased.undrained.take() {
            return Some(queue);
        }
        if !self.live_write_failed {
            return None;
        }
        let mut writer = self.live_writer.take()?;
        self.live_leased.hooks.move_drain_pause(&mut writer.hooks);
        Some(writer)
    }

    /// Close the writer with an explicit shutdown deadline for any unavoidable
    /// queue rebind during the close.
    pub(crate) fn close_live_writer_until(
        &mut self,
        released: &mut Vec<(u64, Receipts)>,
        deadline: Instant,
    ) -> Result<(), super::TcpError> {
        self.live_writer_closing = true;
        let previous = self.live_leased.close_deadline.replace(deadline);
        let result = self.drain_live_writer(released);
        self.live_leased.close_deadline = previous;
        result
    }

    pub(crate) fn configure_live_nvme(
        &mut self,
        config: &LiveClientConfig,
        owner_append_occupancy: usize,
    ) -> Result<(), super::TcpError> {
        config.validate().map_err(super::TcpError::new)?;
        let selected = config
            .for_owner(self.expected.partition)
            .map_err(super::TcpError::new)?;
        let config = selected.as_ref();
        if self.live_writer_closing {
            return Err(super::TcpError::new("live writer admission is closed"));
        }
        if !self.connected_status().live_nvmeof || self.has_pending_io() {
            return Err(super::TcpError::new(
                "live NVMe client is not ready for configuration",
            ));
        }
        let capacity = config.max_inflight_requests.min(owner_append_occupancy);
        self.live_leased.flight_bound = capacity;
        self.live_leased.completions.reserve(capacity);
        for buffer in &mut self.live_leased.prefix_buffers {
            if buffer.capacity() == 0 {
                buffer
                    .try_reserve_exact(PREFIX_HISTORY_LIMIT)
                    .map_err(super::TcpError::component)?;
            }
        }
        if self.live_config.as_ref() != Some(config) {
            if !self.live_leased.slots.is_empty() {
                return Err(super::TcpError::new(
                    "queue change has waiting leased replies",
                ));
            }
            self.drain_live_writer(&mut Vec::new())?;
            self.live_config = Some(selected.into_owned());
            self.select_model_fixture();
        }
        Ok(())
    }

    pub(crate) fn live_nvme_configured(&self) -> bool {
        self.live_config.is_some()
    }

    /// This client's live counters, when a benchmark or service registered them.
    pub(crate) fn live_counters(
        &self,
    ) -> Option<&std::sync::Arc<crate::distributed::nvmeof::live_metrics::LiveNvmeCounters>> {
        self.live_counters.as_ref()
    }

    pub(crate) fn record_live_write_error(&mut self) {
        self.live_write_failed = true;
        if let Some(counters) = &self.live_counters {
            counters.record_error();
        }
    }
}
