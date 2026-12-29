//! The handlers of the queued control requests.

use super::*;

impl ControlContext {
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
    pub(super) fn handle_draining(
        &self,
        session: u64,
        request: Request,
        limits: TcpLimits,
        _drain_log: impl FnOnce(&Arc<PartitionLog>) -> Result<(), TcpError>,
    ) -> Result<Response, TcpError> {
        if let Request::ReleaseLiveEpochPin { epoch, token } = &request {
            // No lifecycle gate, as for a lease of exported files: a release
            // only removes a pin, and the pin checks it could pass by either
            // hold the live-control gate or closed the file's counter.
            let (result, failed) = {
                let _gate = self.live_control_gate.lock();
                let mut inventory = self.inventory.lock();
                let result = if inventory.live_pins.contains_key(token) {
                    NodeInventory::release_live_pin(&mut inventory, *epoch, *token)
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
            return Ok(Response::NvmeofEpochReleased);
        }
        // Admission can precede an earlier command's panic or uncertain I/O.
        // Queued work must recheck terminal health before decoding or mutation.
        if (self.poison_pending.load(Ordering::Acquire) || self.terminal.load(Ordering::Acquire))
            && !self.permits_recovery_control(&request)
        {
            return Err(TcpError::new(
                "log control authority is poisoned; reopen required",
            ));
        }
        match request {
            Request::OpenLiveArchive {
                epoch,
                geometry,
                archive_shards,
                write_geometry,
            } => {
                self.hooks.before_open_live_archive();
                let _gate = self.live_control_gate.lock();
                self.join_archive_stager();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                let ready = match NodeInventory::open_live_archive(
                    &mut inventory,
                    &mut lifecycle,
                    epoch,
                    geometry,
                    archive_shards,
                    write_geometry,
                ) {
                    Ok(ready) => {
                        *self.failed_archive_stage.lock() = None;
                        ready
                    }
                    Err(error) => {
                        let staging = self.failed_archive_stage.lock().take();
                        return Err(match staging {
                            Some(staging) => TcpError::new(format!(
                                "{error}; prior archive staging failed: {staging}"
                            )),
                            None => error,
                        });
                    }
                };
                let pending = std::mem::take(&mut inventory.pending_archive_revoke);
                if !pending.is_empty() {
                    self.spawn_archive_revoke(pending);
                }
                self.hooks.after_open_live_archive();
                Ok(Response::LiveArchiveReady(ready))
            }
            Request::LiveArchiveMapPage {
                epoch,
                map_revision,
                after,
                limit,
            } => {
                let inventory = self.inventory.lock();
                let page = inventory.live_archive_page(
                    epoch,
                    map_revision,
                    after,
                    limit,
                    limits.max_frame_bytes,
                )?;
                Ok(Response::LiveArchiveMap(page))
            }
            Request::RetireArchiveFiles {
                epoch,
                request_id,
                victims,
                proofs,
            } => {
                self.settle_archive_revoker()?;
                let _gate = self.live_control_gate.lock();
                self.join_archive_stager();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                NodeInventory::invalidate_staged_archive(&mut inventory, &mut lifecycle)?;
                let accepted = NodeInventory::retire_archive_files(
                    &mut inventory,
                    epoch,
                    request_id,
                    &victims,
                    &proofs,
                )?;
                Ok(Response::RetireArchiveFilesAccepted(accepted))
            }
            Request::LiveArchiveRetirementStatus {
                epoch,
                include_carryover,
                after_status_revision,
                after_retired,
                limit,
            } => {
                let inventory = self.inventory.lock();
                let reply = inventory.live_archive_retirement_status(
                    epoch,
                    include_carryover,
                    after_status_revision,
                    after_retired,
                    limit,
                    limits.max_frame_bytes,
                )?;
                Ok(Response::LiveArchiveRetirementStatus(reply))
            }
            Request::AckArchiveRetirement {
                epoch,
                request_id,
                identities,
                map_revision,
            } => {
                self.settle_archive_revoker()?;
                let _gate = self.live_control_gate.lock();
                self.join_archive_stager();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                NodeInventory::invalidate_staged_archive(&mut inventory, &mut lifecycle)?;
                let acked = NodeInventory::ack_archive_retirement(
                    &mut inventory,
                    &mut lifecycle,
                    epoch,
                    request_id,
                    &identities,
                    map_revision,
                )?;
                Ok(Response::ArchiveRetirementAcked(acked))
            }
            Request::DeleteArchiveShard {
                epoch,
                shard,
                request_id,
            } => {
                let _gate = self.live_control_gate.lock();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                let deleted = NodeInventory::delete_archive_shard(
                    &mut inventory,
                    &mut lifecycle,
                    epoch,
                    shard,
                    request_id,
                )?;
                Ok(Response::ArchiveShardDeleted(deleted))
            }
            Request::OpenLiveExports { authority_epoch } => {
                self.hooks.open_live_exports()?;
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
                for file in 0..count {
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
                    if let Err(error) = NodeInventory::publish_permanent_segment(
                        &mut inventory,
                        target,
                        &segment,
                        false,
                    ) {
                        drop(inventory);
                        drop(lifecycle);
                        log.poison_writer();
                        self.poison_readers();
                        return Err(TcpError::new(format!(
                            "live target publication failed; outcome unknown: {error}"
                        )));
                    }
                }
                Ok(Response::LiveExports(LiveExportInfo {
                    address,
                    service,
                    transport,
                    wal_file_bytes: log.config().wal_file_bytes,
                    block_size: 4096,
                    exported_files: count,
                }))
            }
            Request::LeaseLiveExtent { .. }
            | Request::PreleaseLiveExtent { .. }
            | Request::AdoptLiveExtent { .. } => Err(TcpError::new(
                "live extent requires the stream durability dispatch",
            )),
            Request::ResolveLiveRecords {
                authority_epoch,
                members,
            } => {
                // A serving-generation member resolves like any other: the
                // grant pins it, so a sealed file of that generation cannot be
                // retired under the read. The permanent export is the transport,
                // never a pin-free bypass.
                if members.is_empty() || members.len() > limits.max_reads.min(256) {
                    return Err(TcpError::new("live record count exceeds negotiated bound"));
                }
                let snapshot =
                    self.readers
                        .read()
                        .snapshot(authority_epoch, &members, &self.terminal)?;
                let mut plans = Vec::with_capacity(snapshot.members.len());
                for (log, member) in &snapshot.members {
                    // The storage error's kind is the wire kind: flattening a
                    // retired member's `NotFound` would disable the retry.
                    plans.push(log.resolve_live_member(*member).map_err(|error| {
                        TcpError::with_kind(error.wire_kind(), error.to_string())
                    })?);
                }
                self.hooks.before_publish_live_leases();
                let (token, locations) = self.publish_live_leases(
                    authority_epoch,
                    session,
                    plans,
                    super::inventory::InlineExport::Resolve,
                )?;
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
            Request::ReplayLiveWal {
                authority_epoch,
                source_epoch,
                from,
                limit,
                require_end,
            } => {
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
                    live_wire::LiveRecoveryWire::fill(
                        page.groups,
                        from,
                        page.next,
                        limits.max_frame_bytes,
                    )?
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
            Request::LiveTargetStats => {
                // Stats verify configfs objects: file I/O, gate only.
                let mut lifecycle = self.lifecycle.lock();
                let target = lifecycle
                    .as_mut()
                    .ok_or_else(|| TcpError::new("live target not configured"))?;
                Ok(Response::LiveTargetStats(
                    target.stats().map_err(TcpError::component)?,
                ))
            }
            Request::ShutdownLiveTarget { epoch } => {
                let _gate = self.live_control_gate.lock();
                let mut lifecycle = self.lifecycle.lock();
                let target = lifecycle
                    .as_mut()
                    .ok_or_else(|| TcpError::new("live target not configured"))?;
                NodeInventory::shutdown_live_target(&mut self.inventory.lock(), target, epoch)
                    .map(Response::LiveTargetStats)
            }
            Request::ReleaseLiveEpochPin { .. } => {
                unreachable!("release handled before health check")
            }
            Request::FileInventoryPage {
                authority_generation,
                source_generation,
                after,
                limit,
            } => NodeInventory::file_inventory_page(
                &self.inventory,
                authority_generation,
                source_generation,
                after,
                limit,
            )
            .map(|reply| Response::FileInventoryPage(Box::new(reply))),
            Request::RelocationPage {
                authority_generation,
                source_generation,
                from,
                end,
                cut,
                limit,
            } => NodeInventory::relocation_page(
                &self.inventory,
                authority_generation,
                source_generation,
                from,
                end,
                cut,
                limit,
                limits,
            )
            .map(|page| Response::RelocationPage(Box::new(page))),
            Request::RetirementFiles {
                authority_epoch,
                epoch,
                after,
                limit,
            } => {
                // List the sealed stream outside the inventory lock: stream
                // requests overlap this page.
                let log = self
                    .inventory
                    .lock()
                    .retirement_log(authority_epoch, epoch)?;
                log.wal_file_page(after, limit)
                    .map(Response::RetirementFiles)
                    .map_err(TcpError::component)
            }
            Request::RetireWalFiles {
                authority_epoch,
                epoch,
                files,
                witness,
            } => {
                if epoch > authority_epoch {
                    return Err(TcpError::new("retirement of a future stream"));
                }
                if epoch == authority_epoch {
                    // The scheduler counts a retirement as active stream
                    // work. Fence, Seal and target shutdown wait for that work
                    // to finish. Do not block live read publication here: the
                    // coordinator has drained the victims, whose pins are
                    // rechecked in retire_active_files.
                    let witness = witness.ok_or_else(|| {
                        TcpError::new("serving stream retirement requires an Exact witness")
                    })?;
                    return NodeInventory::retire_active_files(
                        &self.inventory,
                        &self.lifecycle,
                        authority_epoch,
                        &files,
                        &witness,
                    )
                    .map(Response::Retired);
                }
                if witness.is_some() {
                    return Err(TcpError::new(
                        "older sealed stream retirement takes no Exact witness",
                    ));
                }
                self.settle_archive_revoker()?;
                let _gate = self.live_control_gate.lock();
                self.join_archive_stager();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                NodeInventory::invalidate_staged_archive(&mut inventory, &mut lifecycle)?;
                NodeInventory::retire_wal_files(
                    &mut inventory,
                    &mut lifecycle,
                    authority_epoch,
                    epoch,
                    &files,
                )
                .map(Response::Retired)
            }
            Request::Status { protocol, database } => Ok(Response::Status(StatusReply::Database(
                self.session_status(protocol, database, limits)?,
            ))),
            Request::Fence { epoch, starts, .. } => {
                self.hooks.before_fence();
                let _gate = self.live_control_gate.lock();
                // Lock order: live-control gate, lifecycle gate, inventory. The
                // fence releases the inventory across every revocation and sync.
                let mut lifecycle = self.lifecycle.lock();
                if self.closed.load(Ordering::Acquire) {
                    return Err(TcpError::new("database closed for drop"));
                }
                let mut status = if self.recoverable_live_failure.load(Ordering::Acquire) {
                    let mut status = NodeInventory::fence_recoverable_live(
                        &mut self.inventory.lock(),
                        &mut lifecycle,
                        epoch,
                        &starts,
                        _drain_log,
                    )?;
                    status.fence_prepare = Some(Box::new(
                        self.inventory
                            .lock()
                            .fence_prepare_report(&mut lifecycle, epoch)?,
                    ));
                    drop(lifecycle);
                    let _gate = self.poison_gate.lock();
                    if !self.recoverable_live_failure.swap(false, Ordering::AcqRel) {
                        return Err(TcpError::new(
                            "owner failed during live fence; restart required",
                        ));
                    }
                    self.poison_pending.store(false, Ordering::Release);
                    status
                } else {
                    let mut status = NodeInventory::fence(
                        &mut self.inventory.lock(),
                        &mut lifecycle,
                        epoch,
                        &starts,
                        false,
                        _drain_log,
                    )?;
                    status.fence_prepare = Some(Box::new(
                        self.inventory
                            .lock()
                            .fence_prepare_report(&mut lifecycle, epoch)?,
                    ));
                    status
                };
                // The epoch is active and installed: from here its coordinator
                // may renew. A new epoch starts with no holder and not lapsed.
                self.coordinator_lease.activate(epoch);
                status.max_frame_bytes = limits.max_frame_bytes;
                status.max_reads = limits.max_reads;
                status.recovery_page_batches = limits.recovery_page_batches;
                Ok(Response::Status(StatusReply::Database(status)))
            }
            // The long-poll needs the control owner's progress hub.
            Request::DurableProgress { .. } => Err(TcpError::new(
                "durable progress poll bypassed the log control owner",
            )),
            // The revision wait needs the control owner's archive retirement hub.
            Request::WaitLiveArchiveRetirementStatus { .. } => Err(TcpError::new(
                "archive retirement status wait bypassed the control owner",
            )),
            Request::Seal { epoch } => {
                let _gate = self.live_control_gate.lock();
                let mut lifecycle = self.lifecycle.lock();
                let mut inventory = self.inventory.lock();
                let already_sealed = inventory.epoch_is_sealed(epoch);
                NodeInventory::seal_epoch(&mut inventory, &mut lifecycle, epoch, _drain_log)?;
                drop(inventory);
                drop(lifecycle);
                // A sealed epoch grants no lease; the watchdog parks.
                self.coordinator_lease.deactivate(epoch);
                // Stage the next epoch's archive shard after the reply so the
                // Seal latency is unchanged. An idempotent Seal retry must not
                // spawn a duplicate stager.
                if !already_sealed {
                    self.spawn_archive_stage(epoch + 1);
                }
                Ok(Response::Sealed)
            }
            Request::PartitionStats => {
                let partition = {
                    let inventory = self.inventory.lock();
                    let mut stats = inventory.stats()?;
                    stats.deferred_retirements = inventory.file_maintenance.deferred_retirements;
                    stats
                };
                Ok(Response::PartitionStats(Box::new(PartitionStatsReply {
                    partition,
                    control: self.control_stats(),
                })))
            }
            Request::InventoryPage(page) => self
                .inventory
                .lock()
                .inventory_page(&page, limits.max_frame_bytes)
                .map(Response::InventoryPage),
            Request::CheckTrimGeneration(check) => {
                let _gate = self.live_control_gate.lock();
                let _lifecycle = self.lifecycle.lock();
                let (result, _) = NodeInventory::trim_readiness(
                    &mut self.inventory.lock(),
                    check.authority_generation,
                    check.generation,
                )?;
                Ok(Response::CheckTrimGeneration(
                    super::generation_control::CheckTrimReply {
                        generation: check.generation,
                        result,
                    },
                ))
            }
            Request::TrimGeneration(trim) => {
                NodeInventory::trim_generation_online(
                    &self.inventory,
                    &self.lifecycle,
                    &self.live_control_gate,
                    trim.authority_generation,
                    trim.generation,
                )?;
                Ok(Response::TrimGeneration(
                    super::generation_control::TrimReply {
                        generation: trim.generation,
                    },
                ))
            }
            Request::ProvisionDatabase { .. } | Request::DropDatabase { .. } => {
                Err(TcpError::with_kind(
                    std::io::ErrorKind::InvalidInput,
                    "provision and drop require a host-scope session",
                ))
            }
            // The reactor answers a renewal and a session probe inline, ahead
            // of this queue, so an exclusive control or a flush barrier can
            // never delay the resume's handshake.
            Request::RenewCoordinatorLease { .. } => {
                Err(TcpError::new("lease renewal requires the session reactor"))
            }
            Request::SessionProbe { .. } => {
                Err(TcpError::new("session probe requires the session reactor"))
            }
        }
    }
}
