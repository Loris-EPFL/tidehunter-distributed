//! Live reads: exports, record resolution and its pins, replay pages and the
//! target's statistics.

use super::*;

impl ControlContext {
    /// `response` if it fits a frame; otherwise its pin is released again.
    fn bounded_live_response(
        &self,
        epoch: u64,
        token: [u8; 16],
        response: Response,
        limit: usize,
    ) -> Result<Response, TcpError> {
        let size = wire_codec(limit).serialized_size(&reactor::Envelope {
            protocol: PROTOCOL,
            id: u64::MAX,
            body: &response,
        });
        if size.is_ok_and(|size| size <= limit as u64) {
            return Ok(response);
        }
        let released = NodeInventory::release_live_pin(&mut self.inventory.lock(), epoch, token);
        if let Err(error) = released {
            self.poison_readers();
            return Err(error);
        }
        Err(TcpError::new(
            "live metadata response exceeds negotiated frame",
        ))
    }

    /// No lifecycle gate, as for a lease of exported files: a release only
    /// removes a pin, and the pin checks it could pass by either hold the
    /// live-control gate or closed the file's counter. It stays answerable on
    /// a poisoned owner.
    pub(super) fn release_live_epoch_pin(
        &self,
        epoch: u64,
        token: [u8; 16],
    ) -> Result<Response, TcpError> {
        let (result, failed) = {
            let _gate = self.live_control_gate.lock();
            let mut inventory = self.inventory.lock();
            let result = if inventory.live_pins.contains_key(&token) {
                NodeInventory::release_live_pin(&mut inventory, epoch, token)
            } else {
                Err(TcpError::new(
                    "unknown live epoch pin; outcome may be unknown",
                ))
            };
            (result, !inventory.healthy())
        };
        if failed {
            self.poison_readers();
        }
        result?;
        self.finish_poison_if_quiescent();
        Ok(Response::NvmeofEpochReleased)
    }

    /// Export every WAL file of the serving stream that has no binding yet. The
    /// first file is exported before anything is written to it: a coordinator
    /// connects its write controller from that export when it opens.
    pub(super) fn open_live_exports(&self, authority_epoch: u64) -> Result<Response, TcpError> {
        self.hooks.open_live_exports()?;
        // The first file of a generation is prepared behind the fence and may
        // not exist yet. No lock is held: preparation waits for the mapper.
        let log = self.inventory.lock().active(authority_epoch)?;
        if log.live_file_count().map_err(TcpError::component)? == 0 {
            // A file that cannot be prepared is left to the grant that needs it.
            let _ = log.prepare_next_live_file();
        }
        let mut lifecycle = self.lifecycle.lock();
        let mut inventory = self.inventory.lock();
        let log = inventory.active(authority_epoch)?;
        let target = lifecycle
            .as_mut()
            .ok_or_else(|| TcpError::new("live target not configured"))?;
        let (address, service, transport) = target.endpoint();
        let count = log.live_file_count().map_err(TcpError::component)?;
        // A retirement root is durable but its unlinks may not be:
        // never export a file whose inode this owner is retiring or
        // still has to unlink. The scheduler keeps a live retirement
        // and an export apart; this covers the restart case. Read in
        // place, once per file: no list is materialized.
        let file_bytes = log.config().wal_file_bytes;
        for file in 0..count.max(1) {
            // An exported file needs no new export and no file stat.
            if inventory
                .live_bindings
                .contains_key(&(authority_epoch, file))
                || log.is_pending_file_retirement(file * file_bytes)
            {
                continue;
            }
            let segment = match log.live_segment(file) {
                Ok(segment) => segment,
                Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                    continue;
                }
                Err(error) => return Err(TcpError::component(error)),
            };
            if let Err(error) =
                NodeInventory::publish_permanent_segment(&mut inventory, target, &segment, false)
            {
                drop(inventory);
                drop(lifecycle);
                log.poison_writer();
                self.poison_readers();
                return Err(TcpError::new(format!(
                    "live target publication failed; outcome unknown: {error}"
                )));
            }
        }
        let first = u64::from(inventory.live_bindings.contains_key(&(authority_epoch, 0)));
        Ok(Response::LiveExports(LiveExportInfo {
            address,
            service,
            transport,
            wal_file_bytes: log.config().wal_file_bytes,
            block_size: 4096,
            exported_files: count.max(first),
        }))
    }

    /// Resolve `members` to file ranges and pin their files for the session.
    pub(super) fn resolve_live_records(
        &self,
        session: u64,
        authority_epoch: u64,
        members: Vec<PhysicalValueAddress>,
        limits: TcpLimits,
    ) -> Result<Response, TcpError> {
        // A serving-generation member resolves like any other: the
        // grant pins it, so a sealed file of that generation cannot be
        // retired under the read. The permanent export is the transport,
        // never a pin-free bypass.
        if members.is_empty() || members.len() > limits.max_reads.min(256) {
            return Err(TcpError::new("live record count exceeds negotiated bound"));
        }
        let snapshot = self
            .readers
            .read()
            .snapshot(authority_epoch, &members, &self.terminal)?;
        let mut plans = Vec::with_capacity(snapshot.members.len());
        for (log, member) in &snapshot.members {
            // The storage error's kind is the wire kind: flattening a
            // retired member's `NotFound` would disable the retry.
            plans.push(
                log.resolve_live_member(*member)
                    .map_err(|error| TcpError::with_kind(error.wire_kind(), error.to_string()))?,
            );
        }
        self.hooks.before_publish_live_leases();
        let (token, locations) = self.publish_live_leases(authority_epoch, session, plans)?;
        let entries = members
            .into_iter()
            .zip(locations)
            .map(
                |(member, (segment, binding, offset, len))| LiveRecordLocation {
                    member,
                    segment,
                    binding,
                    offset,
                    len,
                },
            )
            .collect();
        self.bounded_live_response(
            authority_epoch,
            token,
            Response::LiveRecords(LiveRecordLocations {
                entries,
                epoch_pin_token: token,
            }),
            limits.max_frame_bytes,
        )
    }
    /// One replay page of stream `source_epoch` for its recovery.
    pub(super) fn replay_live_wal(
        &self,
        authority_epoch: u64,
        source_epoch: u64,
        from: live_wire::ReplayCursor,
        limit: usize,
        require_end: u64,
        limits: TcpLimits,
    ) -> Result<Response, TcpError> {
        self.hooks.before_replay_live_wal();
        let log = self
            .inventory
            .lock()
            .live_recovery_log(authority_epoch, source_epoch)?;
        if limit == 0 || limit > limits.recovery_page_batches || limit > 256 {
            return Err(TcpError::new("live recovery page count exceeds bound"));
        }
        let reply = if let Some(log) = log {
            // The coordinator replays from a stored stream front (a
            // member offset or a batch end) that can lie inside a
            // group frame: start at the group boundary at or below it
            // instead of flooring the whole fragment.
            let page = log
                .replay_page_from_front(
                    from.offset,
                    limit,
                    limits.max_frame_bytes.saturating_sub(32),
                    require_end,
                )
                .map_err(TcpError::component)?;
            live_wire::LiveRecoveryWire::fill(page.groups, from, page.next, limits.max_frame_bytes)?
        } else {
            if from != live_wire::ReplayCursor::at(0) {
                return Err(TcpError::new("invalid abandoned epoch cursor"));
            }
            live_wire::LiveRecoveryWire {
                batches: Vec::new(),
                next: None,
            }
        };
        Ok(Response::LiveRecovery(reply))
    }
    pub(super) fn live_target_stats(&self) -> Result<Response, TcpError> {
        // Stats verify configfs objects: file I/O, gate only.
        let mut lifecycle = self.lifecycle.lock();
        let target = lifecycle
            .as_mut()
            .ok_or_else(|| TcpError::new("live target not configured"))?;
        Ok(Response::LiveTargetStats(
            target.stats().map_err(TcpError::component)?,
        ))
    }
    pub(super) fn shutdown_live_target(&self, epoch: u64) -> Result<Response, TcpError> {
        let _gate = self.live_control_gate.lock();
        let mut lifecycle = self.lifecycle.lock();
        let target = lifecycle
            .as_mut()
            .ok_or_else(|| TcpError::new("live target not configured"))?;
        NodeInventory::shutdown_live_target(&mut self.inventory.lock(), target, epoch)
            .map(Response::LiveTargetStats)
    }
}
