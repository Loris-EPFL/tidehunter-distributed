//! Opening what one position needs: the archive or current export, the owner
//! pin, the controller and the namespace.

use super::*;

impl LiveReadCache {
    /// The cached `(grant index, slot index)` of a member while its grant is
    /// still the same usable grant and its namespace slot is still attached.
    pub(super) fn open_grant(
        &mut self,
        client: &mut Client,
        epoch: u64,
        state: &mut InFlightRequest,
        position: usize,
        connect_timeout: Duration,
    ) -> Result<Opened, TcpError> {
        let authority = self.ensure_authority(epoch);
        // A member whose address names the generation the write core currently
        // serves is read through the permanent per-owner export; every other
        // generation resolves its pinned subsystem. Selection is by the
        // address and the current authority, never the batch epoch nor a lane
        // epoch fixed when the read service was built.
        if client.live_config.is_some() && state.positions[position].segment_generation == authority
        {
            return self.open_permanent(client, authority, state, position, connect_timeout);
        }
        let address = state.positions[position];
        let files = FILES_PER_SUBSYSTEM;
        let file_bytes = client.expected.wal_file_bytes;
        let file = address.offset / file_bytes;
        let generation = address.segment_generation;
        let partition = address.partition;
        let archive_binding = if client.live_config.is_some() {
            let archive = client
                .live_archive(authority)
                .ok_or_else(|| TcpError::new("live archive snapshot is not open"))?;
            Some(archive.resolve(generation, file).ok_or_else(|| {
                TcpError::with_kind(
                    std::io::ErrorKind::NotFound,
                    "live WAL file is not in the archive snapshot",
                )
            })?)
        } else {
            None
        };
        let archive_slots = archive_binding.as_ref().map(|binding| {
            client
                .live_archive(authority)
                .map(|archive| archive.slot_map(binding.shard))
                .unwrap_or_default()
        });
        let grant_generation = if archive_binding.is_some() {
            ARCHIVE_GENERATION
        } else {
            generation
        };
        let subsystem = archive_binding
            .as_ref()
            .map_or(file / files, |binding| u64::from(binding.shard));
        let name = if let Some(binding) = &archive_binding {
            crate::distributed::nvmeof::live_storage::WalExportName {
                subsystem: u64::from(binding.shard),
                subsystem_id: [0; 16],
                nqn: binding.nqn.clone(),
                nsid: binding.nsid,
                uuid: binding.uuid,
            }
        } else {
            wal_export_name(
                files,
                client.expected.inventory.database,
                client.expected.partition,
                generation,
                file,
            )
        };
        // An older generation's files share the subsystem of their
        // `(generation, partition, subsystem)`; attach a new namespace to the
        // cached grant instead of opening a second grant for the same NQN.
        // `ensure_pin` may retire an idle grant to make room for the pin, so
        // the grant is looked up again after the pin is held and the slot is
        // attached only if that grant survived.
        if let Some(index) = self.find_grant_key(grant_generation, partition, subsystem) {
            if self.has_grant_slot(index, generation, file) {
                return Ok(Opened::Grant(index));
            }
            let key = (authority, partition, generation, file);
            let synthetic = self
                .hooks
                .synthetic_pin(client, &self.owner_pins, key, file_bytes);
            let ready = match synthetic {
                Some(ready) => ready,
                None => self.ensure_pin(
                    client,
                    authority,
                    partition,
                    address,
                    generation,
                    file,
                    state.deadline,
                )?,
            };
            let (location, mut lease) = match ready {
                PinReady::Ready { location, lease } => (location, lease),
                PinReady::Wait => {
                    state.waiting_pins = true;
                    return Ok(Opened::Retry);
                }
            };
            let since = *state.connect_since.get_or_insert_with(Instant::now);
            let deadline = connect_budget(state.deadline, since, connect_timeout);
            if let Some(index) = self.find_grant_key(grant_generation, partition, subsystem) {
                if self.has_grant_slot(index, generation, file) {
                    return Ok(Opened::Grant(index));
                }
                local_fixture::register(client, &name.nqn, name.nsid, &location.path)?;
                match self.attach_grant_namespace(client, index, &name, generation, file, deadline)
                {
                    Ok(()) => {
                        lease.disarm();
                        if let Some(counters) = &client.live_counters {
                            counters.record_grant_miss();
                        }
                        state.connect_since = None;
                        return Ok(Opened::Grant(index));
                    }
                    Err(error) => {
                        if error.kind() == std::io::ErrorKind::ConnectionAborted {
                            if let Some(pool) = client.live_pool.as_ref() {
                                let teardown = super::controller_teardown_deadline(
                                    client
                                        .live_config
                                        .as_ref()
                                        .map_or(0, |config| config.connect_timeout_ms),
                                );
                                let _ = pool.evict_lost(&name.nqn, teardown);
                            }
                            let grant = &mut self.grants[index];
                            grant.broken = true;
                        } else if error.kind() != std::io::ErrorKind::TimedOut {
                            self.fail_grant(index);
                        }
                        let _ = self.release_pending(client);
                        return Err(error);
                    }
                }
            }
            // The grant was retired while its pin was being ensured: the lease
            // drops and the fresh grant path below re-resolves the same hit.
        }
        self.make_grant_room(client)?;
        if let Some(counters) = &client.live_counters {
            counters.record_grant_miss();
            counters.record_metadata_request();
        }
        let synthetic = self.hooks.synthetic_pin(
            client,
            &self.owner_pins,
            (authority, partition, generation, file),
            file_bytes,
        );
        let ready = match synthetic {
            Some(ready) => ready,
            None => self.ensure_pin(
                client,
                authority,
                partition,
                address,
                generation,
                file,
                state.deadline,
            )?,
        };
        let (location, mut lease) = match ready {
            PinReady::Ready { location, lease } => (location, lease),
            PinReady::Wait => {
                state.waiting_pins = true;
                return Ok(Opened::Retry);
            }
        };
        let fixture_path = location.path.clone();
        let since = *state.connect_since.get_or_insert_with(Instant::now);
        let connect_deadline = connect_budget(state.deadline, since, connect_timeout);
        let id = self.next_grant;
        let (geometry, address, service, transport) = if let Some(binding) = &archive_binding {
            (
                binding.geometry,
                binding.address.clone(),
                binding.service,
                binding.transport,
            )
        } else {
            let geometry = match &client.live_config {
                Some(config) => config.queue_geometry,
                None => {
                    return Err(TcpError::new("live controller pool unavailable"));
                }
            };
            (
                geometry,
                location.address.clone(),
                location.service,
                location.transport,
            )
        };
        let bytes = archive_binding
            .as_ref()
            .map_or(location.bytes, |binding| binding.bytes);
        let target = LiveConnectTarget {
            nqn: name.nqn.clone(),
            uuid: name.uuid,
            nsid: name.nsid,
            bytes,
            block_size: location.block_size,
            address,
            service,
            transport,
            geometry,
        };
        local_fixture::register(client, &target.nqn, target.nsid, &fixture_path)?;
        let scope = GrantScope {
            generation: grant_generation,
            partition,
            subsystem,
            files_per_subsystem: files,
            file_bytes,
            slots: vec![None; files as usize],
            archive_slots: archive_slots.clone(),
        };
        match self.connect_scope(
            client,
            authority,
            target,
            scope,
            id,
            LiveNamespaceAccess::ReadShared,
            connect_deadline,
            true,
            true,
            false,
        ) {
            Ok(mut grant) => {
                lease.disarm();
                self.next_grant += 1;
                self.clock += 1;
                grant.last_used = self.clock;
                state.connect_since = None;
                let index = self.push_grant(grant);
                Ok(Opened::Grant(index))
            }
            Err(error) => {
                // The armed lease drops here; the shared pin stays cached for
                // the next attempt instead of resolving a fresh one.
                match error {
                    ConnectError::PoolFull(_) if Instant::now() < connect_deadline => {
                        // Wait on the pool capacity wake, not a retry timer.
                        state.waiting_pool = true;
                        Ok(Opened::Retry)
                    }
                    ConnectError::PoolFull(error) => Err(pool_deadline(error)),
                    // The pool's RDMA resource bound is a capacity condition:
                    // the read fails with its kind.
                    ConnectError::BudgetExhausted(error) => {
                        Err(TcpError::with_kind(error.kind(), error.to_string()))
                    }
                    ConnectError::Failed(error) => Err(error),
                }
            }
        }
    }

    /// Resolve one position to an attached direct file slot, opening or
    /// pinning its grant when needed. `Ok(None)` means the open needs a pin or
    /// pool wake before it can make progress.
    pub(crate) fn resolve_direct(
        &mut self,
        client: &mut Client,
        epoch: u64,
        position: PhysicalValueAddress,
        deadline: Instant,
        connect_timeout: Duration,
    ) -> Result<Option<Arc<FileSlot>>, TcpError> {
        // A broken control session answers every request with an error until
        // it is replaced; do that before the first one of this resolve.
        client.replace_read_session(deadline)?;
        self.sync_client_session(client);
        self.owner_pins.ensure_session(deadline)?;
        self.retire_after_lost_pins(client);
        if let Some(error) = self.hooks.resolve_fault() {
            return Err(error);
        }
        if let Some(slot) = self.direct_file(&position) {
            return Ok(Some(slot));
        }
        let mut state = InFlightRequest::new_single(position, deadline);
        match self.open_grant(client, epoch, &mut state, 0, connect_timeout)? {
            Opened::Grant(_index) => self.direct_file(&position).map(Some).ok_or_else(|| {
                TcpError::with_kind(
                    std::io::ErrorKind::NotFound,
                    "live namespace slot was not attached",
                )
            }),
            Opened::Retry => Ok(None),
        }
    }

    /// Attach one resolved namespace handle to a cached grant and create its
    /// direct file slot. The lane path also attaches the handle to its shared
    /// ring; the owner control cache has no ring and skips that step.
    fn attach_handle_to_grant(
        &mut self,
        index: usize,
        handle: Arc<LiveNamespace>,
        generation: u64,
        file: u64,
    ) -> Result<(), TcpError> {
        let grant = self
            .grants
            .get(index)
            .ok_or_else(|| TcpError::new("live grant missing"))?;
        let slot_index = grant
            .scope
            .slot_index(generation, file)
            .ok_or_else(|| TcpError::new("live namespace slot mapping missing"))?;
        let key = (grant.authority, grant.scope.partition, generation, file);
        let grant_id = grant.id;
        let file_slot = Arc::new(FileSlot::new(handle, key, self.grants[index].lease.clone()));
        self.files.insert((grant_id, slot_index), file_slot);
        Ok(())
    }

    /// Attach one WAL namespace of an already cached subsystem grant. The
    /// caller has already pinned the file (`ensure_pin`), so the grant may
    /// serve reads of this namespace without exposing the file to retirement.
    fn attach_grant_namespace(
        &mut self,
        client: &Client,
        index: usize,
        name: &crate::distributed::nvmeof::live_storage::WalExportName,
        generation: u64,
        file: u64,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        let lease = self.grants[index]
            .lease
            .clone()
            .ok_or_else(|| TcpError::new("live controller lease unavailable"))?;
        let _setup = LiveReadTiming::start(&client.live_counters, LiveTimingStage::NamespaceSetup);
        let (handle, _) = lease
            .namespace(
                name.nsid,
                name.uuid,
                LiveNamespaceAccess::ReadShared,
                deadline,
            )
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::TimedOut {
                    TcpError::with_kind(error.kind(), error.to_string())
                } else {
                    super::namespace_open_error(error)
                }
            })?;
        self.attach_handle_to_grant(index, handle, generation, file)
    }

    fn open_permanent(
        &mut self,
        client: &mut Client,
        authority: u64,
        state: &mut InFlightRequest,
        position: usize,
        connect_timeout: Duration,
    ) -> Result<Opened, TcpError> {
        let address = state.positions[position];
        let file_bytes = client.expected.wal_file_bytes;
        let file = address.offset / file_bytes;
        let files = FILES_PER_SUBSYSTEM;
        let covered = client
            .live_exports
            .as_ref()
            .is_some_and(|(current, _, count)| *current == authority && file < *count);
        // A failed answer is not cached: the next read asks the owner again.
        if !covered {
            client.open_live_exports(authority)?;
        }
        let (live_address, service, transport, exported, geometry) = {
            let (_, info, count) = client
                .live_exports
                .as_ref()
                .ok_or_else(|| TcpError::new("live exports unavailable"))?;
            let config = client
                .live_config
                .as_ref()
                .ok_or_else(|| TcpError::new("live NVMe is not configured"))?;
            (
                info.address.clone(),
                info.service,
                info.transport,
                *count,
                config.queue_geometry,
            )
        };
        if file >= exported {
            return Err(TcpError::new("live WAL file is not exported"));
        }
        let name = wal_export_name(
            files,
            client.expected.inventory.database,
            client.expected.partition,
            authority,
            file,
        );
        let since = *state.connect_since.get_or_insert_with(Instant::now);
        let deadline = connect_budget(state.deadline, since, connect_timeout);
        let partition = client.expected.partition;
        let pin_key = (authority, partition, address.segment_generation, file);
        // A grant's lease can be verified dead after the write path evicted it:
        // never attach a member to that controller. Mark it lost (not a
        // subsystem failure) and fall through to a fresh connect below.
        let session = client.read_session();
        let mut reusable = self.grants.iter().position(|grant| {
            !grant.broken
                && grant.authority == authority
                && grant.session == session
                && grant.scope.covers(&state.positions[position])
        });
        if let Some(index) = reusable {
            let lease = self.grants[index].lease.clone();
            let dead = grant_controller_lost(&self.grants[index]);
            if dead {
                // Retire the dead controller before the connect below: without
                // this, `pool.acquire_shared` returns the same cached dead
                // lease and the fresh grant cannot resolve its namespace.
                if let (Some(pool), Some(lease)) = (client.live_pool.as_ref(), lease.as_ref()) {
                    let teardown = super::controller_teardown_deadline(
                        u64::try_from(connect_timeout.as_millis()).unwrap_or(u64::MAX),
                    );
                    let _ = pool.evict_lost(&lease.binding().nqn, teardown);
                }
                self.grants[index].broken = true;
                reusable = None;
            }
        }
        if let Some(index) = reusable
            && self.has_grant_slot(index, authority, file)
        {
            return Ok(Opened::Grant(index));
        }
        // Pin the file before any member of it can be admitted. The atomic
        // resolve lease carries this call's namespace-slot reference.
        let synthetic = self
            .hooks
            .synthetic_pin(client, &self.owner_pins, pin_key, file_bytes);
        let ready = match synthetic {
            Some(ready) => ready,
            None => self.ensure_pin(
                client,
                authority,
                partition,
                address,
                address.segment_generation,
                file,
                state.deadline,
            )?,
        };
        let mut lease = match ready {
            PinReady::Ready { lease, .. } => lease,
            PinReady::Wait => {
                state.waiting_pins = true;
                return Ok(Opened::Retry);
            }
        };
        if let Some(index) = reusable {
            if self.has_grant_slot(index, authority, file) {
                return Ok(Opened::Grant(index));
            }
            let _setup =
                LiveReadTiming::start(&client.live_counters, LiveTimingStage::NamespaceSetup);
            let result = (|| {
                let lease = self.grants[index]
                    .lease
                    .clone()
                    .ok_or_else(|| TcpError::new("live controller lease unavailable"))?;
                let (handle, _) = lease
                    .namespace(
                        name.nsid,
                        name.uuid,
                        LiveNamespaceAccess::ReadShared,
                        deadline,
                    )
                    .map_err(|error| {
                        if error.kind() == std::io::ErrorKind::TimedOut {
                            TcpError::with_kind(error.kind(), error.to_string())
                        } else {
                            super::namespace_open_error(error)
                        }
                    })?;
                self.attach_handle_to_grant(index, handle, authority, file)?;
                Ok::<(), TcpError>(())
            })();
            if let Err(error) = result {
                // The armed lease drops on return. A namespace setup that hit
                // its deadline is transient: the grant keeps its other
                // namespaces, so a retry may attach again.
                if error.kind() == std::io::ErrorKind::ConnectionAborted {
                    // The pinned controller is verifiably gone. Retire it and
                    // stop using the grant: the request retries and the next
                    // admission reconnects.
                    if let Some(pool) = client.live_pool.as_ref() {
                        let teardown = super::controller_teardown_deadline(
                            client
                                .live_config
                                .as_ref()
                                .map_or(0, |config| config.connect_timeout_ms),
                        );
                        let _ = pool.evict_lost(&name.nqn, teardown);
                    }
                    let grant = &mut self.grants[index];
                    grant.broken = true;
                } else if error.kind() != std::io::ErrorKind::TimedOut {
                    self.fail_grant(index);
                }
                let _ = self.release_pending(client);
                return Err(error);
            }
            lease.disarm();
            if let Some(counters) = &client.live_counters {
                counters.record_grant_miss();
            }
            state.connect_since = None;
            return Ok(Opened::Grant(index));
        }
        // The member is pinned above, before this grant connects: the permanent
        // export is a transport optimization, never an unpinned read.
        let target = LiveConnectTarget {
            nqn: name.nqn,
            uuid: name.uuid,
            nsid: name.nsid,
            bytes: file_bytes,
            block_size: 4096,
            address: live_address,
            service,
            transport,
            geometry,
        };
        self.make_grant_room(client)?;
        let scope = GrantScope {
            // Entering this path means the member's address names the
            // generation the write core currently serves.
            generation: authority,
            partition: client.expected.partition,
            subsystem: name.subsystem,
            files_per_subsystem: files,
            file_bytes,
            slots: vec![None; files as usize],
            archive_slots: None,
        };
        match self.connect_scope(
            client,
            authority,
            target,
            scope,
            self.next_grant,
            LiveNamespaceAccess::ReadShared,
            deadline,
            true,
            true,
            false,
        ) {
            Ok(mut grant) => {
                lease.disarm();
                self.next_grant += 1;
                self.clock += 1;
                grant.last_used = self.clock;
                state.connect_since = None;
                if let Some(counters) = &client.live_counters {
                    counters.record_grant_miss();
                }
                let index = self.push_grant(grant);
                Ok(Opened::Grant(index))
            }
            Err(error) => {
                // The armed lease drops on return; the shared pin stays cached
                // for a later attempt.
                match error {
                    ConnectError::PoolFull(_) if Instant::now() < deadline => {
                        state.waiting_pool = true;
                        Ok(Opened::Retry)
                    }
                    // The connect budget is spent with the pool still full: a
                    // deadline, not a broken subsystem.
                    ConnectError::PoolFull(error) => Err(pool_deadline(error)),
                    // The pool's RDMA resource bound is a capacity condition:
                    // the read fails with its kind.
                    ConnectError::BudgetExhausted(error) => {
                        Err(TcpError::with_kind(error.kind(), error.to_string()))
                    }
                    ConnectError::Failed(error) => Err(error),
                }
            }
        }
    }

    // One setup path for every subsystem grant. Each argument is a distinct
    // input of its caller; a parameter struct would only rename them.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn connect_scope(
        &mut self,
        client: &Client,
        authority_epoch: u64,
        target: LiveConnectTarget,
        scope: GrantScope,
        id: u64,
        access: LiveNamespaceAccess,
        connect_deadline: Instant,
        attach: bool,
        evict_lost_on_namespace_error: bool,
        // Only for the connects of the open: it sleeps on this thread, which
        // during operation is the owner's resolver.
        retry_refused: bool,
    ) -> Result<Grant, ConnectError> {
        let (Some(config), Some(pool)) = (&client.live_config, &client.live_pool) else {
            return Err(failed("live controller pool unavailable"));
        };
        let setup = LiveReadTiming::start(&client.live_counters, LiveTimingStage::NamespaceSetup);
        let owner_incarnation = Some(client.connected_status().incarnation);
        let acquire = || {
            if scope.generation == authority_epoch || scope.archive_slots.is_some() {
                // The serving generation uses the permanent per-owner export
                // and an archive shard is a read-only shared controller;
                // neither is a per-generation retirement-eviction target here.
                pool.acquire_shared(
                    &target,
                    &config.host_nqn,
                    config.host_id,
                    access,
                    owner_incarnation,
                    connect_deadline,
                )
            } else {
                // Older generations are tagged with their WAL subsystem so the
                // owner's retirement eviction (`evict_files`) disconnects them.
                pool.acquire_file(
                    &target,
                    &config.host_nqn,
                    config.host_id,
                    access,
                    owner_incarnation,
                    connect_deadline,
                    (
                        scope.partition,
                        scope.generation,
                        scope.subsystem * scope.files_per_subsystem,
                    ),
                )
            }
        };
        let acquisition = crate::distributed::nvmeof::live_connect::retry_refused_connect(
            &target.nqn,
            || retry_refused.then_some(connect_deadline),
            acquire,
        );
        let (lease, acquisition, timings) = acquisition.map_err(|error| {
            if error.kind() == std::io::ErrorKind::WouldBlock {
                ConnectError::PoolFull(error)
            } else if crate::distributed::nvmeof::live_namespace::controller_lost(&error)
                || pool.entry_lost(&target.nqn)
            {
                // A first connect that failed its verify, or a cached dead
                // lease: the read requeues and reconnects.
                ConnectError::Failed(TcpError::with_kind(
                    std::io::ErrorKind::ConnectionAborted,
                    format!("live controller pool lost the controller: {error}"),
                ))
            } else {
                failed_io(error)
            }
        })?;
        let (namespace, opened) = lease
            .namespace(target.nsid, target.uuid, access, connect_deadline)
            .map_err(|error| {
                if evict_lost_on_namespace_error
                    && crate::distributed::nvmeof::live_namespace::controller_lost(&error)
                {
                    // Retire the dead controller before the retry, so the next
                    // admission connects a new one instead of this lease. The
                    // teardown keeps its own connect window. Prefetch must never
                    // evict a live controller.
                    let teardown = super::controller_teardown_deadline(config.connect_timeout_ms);
                    let _ = pool.evict_lost(&target.nqn, teardown);
                }
                ConnectError::Failed(super::namespace_open_error(error))
            })?;
        drop(setup);
        if let Some(counters) = &client.live_counters {
            let ns = |d: Duration| d.as_nanos().min(u128::from(u64::MAX)) as u64;
            if let Some(connect) = timings.connect {
                counters.record_timing(LiveTimingStage::ControllerConnect, ns(connect), 1);
            }
            if let Some(disconnect) = timings.disconnect {
                counters.record_timing(LiveTimingStage::ControllerDisconnect, ns(disconnect), 1);
            }
            if matches!(acquisition, LivePoolAcquisition::Connected) {
                counters.record_namespace_connect();
            }
        }
        if let Some(metrics) = &client.live_metrics {
            // A shared controller serves every member of its subsystem: name
            // the member this grant opened, not the one used to connect.
            let observed = &opened;
            metrics.record_route(LiveRouteEvidence {
                transport: observed.transport,
                address: target.address.clone(),
                service: target.service,
                host_nqn: config.host_nqn.clone(),
                host_id: config.host_id,
                writer: None,
                namespace_identity: LiveNamespaceIdentity {
                    namespace_path: observed.namespace_path.clone(),
                    controller_instance: lease.controller_instance(),
                    nqn: observed.nqn.clone(),
                    uuid: observed.uuid,
                    nsid: observed.nsid,
                    bytes: observed.bytes,
                    block_size: observed.block_size,
                    controller: lease.evidence(),
                },
            });
        }
        if attach {
            let slot_index = (target.nsid - 1) as usize;
            let key = scope
                .slot_identity(slot_index)
                .map(|(generation, file)| (authority_epoch, scope.partition, generation, file))
                .ok_or_else(|| failed("live namespace slot mapping missing"))?;
            let lease = lease.clone();
            self.files.insert(
                (id, slot_index),
                Arc::new(FileSlot::new(namespace, key, Some(lease))),
            );
        }
        Ok(Grant {
            id,
            scope,
            authority: authority_epoch,
            session: client.read_session(),
            active: 0,
            last_used: 0,
            broken: false,
            hooks: Default::default(),
            lease: Some(lease),
        })
    }
}
