//! Opening what one position needs: the archive or current export, the owner
//! pin, the controller and the namespace.

use super::*;

impl LiveReadCache {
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
        match self.open_grant(client, epoch, position, deadline, connect_timeout)? {
            Opened::Attached => self.direct_file(&position).map(Some).ok_or_else(|| {
                TcpError::with_kind(
                    std::io::ErrorKind::NotFound,
                    "live namespace slot was not attached",
                )
            }),
            Opened::Retry => Ok(None),
        }
    }

    /// Attach the file of `address` to a cached grant, or connect a new one.
    fn open_grant(
        &mut self,
        client: &mut Client,
        epoch: u64,
        address: PhysicalValueAddress,
        deadline: Instant,
        connect_timeout: Duration,
    ) -> Result<Opened, TcpError> {
        let authority = self.ensure_authority(epoch);
        // A member whose address names the generation the write core currently
        // serves is read through the permanent per-owner export; every other
        // generation resolves its pinned subsystem. Selection is by the
        // address and the current authority, never the batch epoch nor an epoch
        // fixed when the read service was built.
        if client.live_config.is_some() && address.segment_generation == authority {
            return self.open_permanent(client, authority, address, deadline, connect_timeout);
        }
        let file_bytes = client.expected.wal_file_bytes;
        let file = address.offset / file_bytes;
        let generation = address.segment_generation;
        let partition = address.partition;
        let binding = if client.live_config.is_some() {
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
        let (grant_generation, subsystem, name) = match &binding {
            Some(binding) => (
                ARCHIVE_GENERATION,
                u64::from(binding.shard),
                WalExportName {
                    subsystem: u64::from(binding.shard),
                    subsystem_id: [0; 16],
                    nqn: binding.nqn.clone(),
                    nsid: binding.nsid,
                    uuid: binding.uuid,
                },
            ),
            None => (
                generation,
                file / FILES_PER_SUBSYSTEM,
                wal_export_name(
                    FILES_PER_SUBSYSTEM,
                    client.expected.inventory.database,
                    client.expected.partition,
                    generation,
                    file,
                ),
            ),
        };
        // An older generation's files share the subsystem of their
        // `(generation, partition, subsystem)`; attach a new namespace to the
        // cached grant instead of opening a second grant for the same NQN.
        // Taking the pin may retire an idle grant to make room, so the grant
        // is looked up again after the pin is held and the file is attached
        // only if that grant survived.
        let mut since = None;
        if let Some(index) = self.find_grant_key(grant_generation, partition, subsystem) {
            if self.has_grant_slot(index, generation, file) {
                return Ok(Opened::Attached);
            }
            let Some((location, mut lease)) =
                self.pin_file(client, authority, partition, address, file, deadline)?
            else {
                return Ok(Opened::Retry);
            };
            let connect_deadline = connect_budget(
                deadline,
                *since.get_or_insert_with(Instant::now),
                connect_timeout,
            );
            if let Some(index) = self.find_grant_key(grant_generation, partition, subsystem) {
                if self.has_grant_slot(index, generation, file) {
                    return Ok(Opened::Attached);
                }
                local_fixture::register(client, &name.nqn, name.nsid, &location.path)?;
                self.attach_to_grant(client, index, &name, generation, file, connect_deadline)?;
                lease.disarm();
                return Ok(Opened::Attached);
            }
            // The grant was retired while its pin was taken: the lease drops
            // and the new grant below takes the pin again.
        }
        self.make_grant_room(client)?;
        if let Some(counters) = &client.live_counters {
            counters.record_grant_miss();
            counters.record_metadata_request();
        }
        let Some((location, lease)) =
            self.pin_file(client, authority, partition, address, file, deadline)?
        else {
            return Ok(Opened::Retry);
        };
        let connect_deadline = connect_budget(
            deadline,
            *since.get_or_insert_with(Instant::now),
            connect_timeout,
        );
        let (geometry, target_address, service, transport, bytes) = match &binding {
            Some(binding) => (
                binding.geometry,
                binding.address.clone(),
                binding.service,
                binding.transport,
                binding.bytes,
            ),
            None => {
                let geometry = client
                    .live_config
                    .as_ref()
                    .ok_or_else(|| TcpError::new("live controller pool unavailable"))?
                    .queue_geometry;
                (
                    geometry,
                    location.address.clone(),
                    location.service,
                    location.transport,
                    location.bytes,
                )
            }
        };
        let target = LiveConnectTarget {
            nqn: name.nqn,
            uuid: name.uuid,
            nsid: name.nsid,
            bytes,
            block_size: location.block_size,
            address: target_address,
            service,
            transport,
            geometry,
        };
        local_fixture::register(client, &target.nqn, target.nsid, &location.path)?;
        // The slot map of an archive shard reads the whole archive: build it
        // only for a new grant.
        let archive_slots = binding.as_ref().map(|binding| {
            client
                .live_archive(authority)
                .map(|archive| archive.slot_map(binding.shard))
                .unwrap_or_default()
        });
        let scope = GrantScope::new(
            grant_generation,
            partition,
            subsystem,
            file_bytes,
            archive_slots,
        );
        self.connect_grant(client, authority, target, scope, lease, connect_deadline)
    }

    /// Attach the file of `address` in the generation being written, through
    /// the permanent export of the owner.
    fn open_permanent(
        &mut self,
        client: &mut Client,
        authority: u64,
        address: PhysicalValueAddress,
        deadline: Instant,
        connect_timeout: Duration,
    ) -> Result<Opened, TcpError> {
        let file_bytes = client.expected.wal_file_bytes;
        let file = address.offset / file_bytes;
        let covered = client
            .live_exports
            .as_ref()
            .is_some_and(|(current, _, count)| *current == authority && file < *count);
        // A failed answer is not cached: the next read asks the owner again.
        if !covered {
            client.open_live_exports(authority)?;
        }
        let (service, transport, exported, geometry) = {
            let (_, info, count) = client
                .live_exports
                .as_ref()
                .ok_or_else(|| TcpError::new("live exports unavailable"))?;
            let config = client
                .live_config
                .as_ref()
                .ok_or_else(|| TcpError::new("live NVMe is not configured"))?;
            (info.service, info.transport, *count, config.queue_geometry)
        };
        if file >= exported {
            return Err(TcpError::new("live WAL file is not exported"));
        }
        let partition = client.expected.partition;
        let name = wal_export_name(
            FILES_PER_SUBSYSTEM,
            client.expected.inventory.database,
            partition,
            authority,
            file,
        );
        let connect_deadline = connect_budget(deadline, Instant::now(), connect_timeout);
        // A grant's lease can be verified dead after the write path evicted it:
        // never attach a member to that controller. Stop using the grant and
        // fall through to a new connect below.
        let session = client.read_session();
        let mut reusable = self.grants.iter().position(|grant| {
            !grant.broken
                && grant.authority == authority
                && grant.session == session
                && grant.scope.covers(&address)
        });
        if let Some(index) = reusable
            && grant_controller_lost(&self.grants[index])
        {
            // Retire the dead controller before the connect below: without
            // this, `pool.acquire_shared` returns the same cached dead lease
            // and the new grant cannot resolve its namespace.
            if let (Some(pool), Some(lease)) =
                (client.live_pool.as_ref(), self.grants[index].lease.as_ref())
            {
                let teardown = super::controller_teardown_deadline(
                    u64::try_from(connect_timeout.as_millis()).unwrap_or(u64::MAX),
                );
                let _ = pool.evict_lost(&lease.binding().nqn, teardown);
            }
            self.fail_grant(index);
            reusable = None;
        }
        if let Some(index) = reusable
            && self.has_grant_slot(index, authority, file)
        {
            return Ok(Opened::Attached);
        }
        // The file is pinned before any member of it can be admitted: the
        // permanent export is a transport optimization, never an unpinned read.
        let Some((_, mut lease)) =
            self.pin_file(client, authority, partition, address, file, deadline)?
        else {
            return Ok(Opened::Retry);
        };
        if let Some(index) = reusable {
            if !self.has_grant_slot(index, authority, file) {
                self.attach_to_grant(client, index, &name, authority, file, connect_deadline)?;
                lease.disarm();
            }
            return Ok(Opened::Attached);
        }
        let target_address = client
            .live_exports
            .as_ref()
            .ok_or_else(|| TcpError::new("live exports unavailable"))?
            .1
            .address
            .clone();
        let target = LiveConnectTarget {
            nqn: name.nqn,
            uuid: name.uuid,
            nsid: name.nsid,
            bytes: file_bytes,
            block_size: 4096,
            address: target_address,
            service,
            transport,
            geometry,
        };
        self.make_grant_room(client)?;
        // Entering this path means the member's address names the generation
        // being written.
        let scope = GrantScope::new(authority, partition, name.subsystem, file_bytes, None);
        let opened =
            self.connect_grant(client, authority, target, scope, lease, connect_deadline)?;
        if matches!(opened, Opened::Attached)
            && let Some(counters) = &client.live_counters
        {
            counters.record_grant_miss();
        }
        Ok(opened)
    }

    /// The shared pin of one file and a reference to it, or `None` while the
    /// owner's pin set is full; then one idle slot of this cache is released.
    fn pin_file(
        &mut self,
        client: &mut Client,
        authority: u64,
        partition: u32,
        address: PhysicalValueAddress,
        file: u64,
        deadline: Instant,
    ) -> Result<Option<Pinned>, TcpError> {
        let key = (authority, partition, address.segment_generation, file);
        let file_bytes = client.expected.wal_file_bytes;
        if let Some(pinned) = self
            .hooks
            .synthetic_pin(client, &self.owner_pins, key, file_bytes)
        {
            return Ok(Some(pinned));
        }
        match self.owner_pins.resolve(client, key, address, deadline)? {
            PinAcquire::Ready { location, lease } => Ok(Some((location, lease))),
            PinAcquire::Wait => {
                if Instant::now() >= deadline {
                    return Err(TcpError::with_kind(
                        std::io::ErrorKind::TimedOut,
                        "live owner pin set is full at the read deadline",
                    ));
                }
                // The caller cannot process a release command while blocked in
                // admission: release the least recently used idle slot here. A
                // release consumes the current episode, so that the next pass
                // does not detach a second slot.
                if self.release_one_idle_slot(Some(key)) {
                    let _ = self.owner_pins.take_release_request();
                }
                Ok(None)
            }
        }
    }

    /// Attach one WAL namespace to the cached grant `index`. A failure other
    /// than a deadline ends the use of the grant; a lost controller is evicted,
    /// so that the next admission connects a new one.
    fn attach_to_grant(
        &mut self,
        client: &mut Client,
        index: usize,
        name: &WalExportName,
        generation: u64,
        file: u64,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        let Err(error) =
            self.attach_grant_namespace(client, index, name, generation, file, deadline)
        else {
            if let Some(counters) = &client.live_counters {
                counters.record_grant_miss();
            }
            return Ok(());
        };
        if error.kind() == std::io::ErrorKind::ConnectionAborted
            && let Some(pool) = client.live_pool.as_ref()
        {
            let teardown = super::controller_teardown_deadline(
                client
                    .live_config
                    .as_ref()
                    .map_or(0, |config| config.connect_timeout_ms),
            );
            let _ = pool.evict_lost(&name.nqn, teardown);
        }
        if error.kind() != std::io::ErrorKind::TimedOut {
            self.fail_grant(index);
        }
        self.owner_pins.flush_unreleased(client);
        Err(error)
    }

    /// Open the namespace on the grant's controller and create its file slot.
    /// The caller has pinned the file, so the grant may serve it.
    fn attach_grant_namespace(
        &mut self,
        client: &Client,
        index: usize,
        name: &WalExportName,
        generation: u64,
        file: u64,
        deadline: Instant,
    ) -> Result<(), TcpError> {
        let grant = self
            .grants
            .get(index)
            .ok_or_else(|| TcpError::new("live grant missing"))?;
        let lease = grant
            .lease
            .clone()
            .ok_or_else(|| TcpError::new("live controller lease unavailable"))?;
        let slot_index = grant
            .scope
            .slot_index(generation, file)
            .ok_or_else(|| TcpError::new("live namespace slot mapping missing"))?;
        let key = (grant.authority, grant.scope.partition, generation, file);
        let grant_id = grant.id;
        let _setup = LiveReadTiming::start(&client.live_counters, LiveTimingStage::NamespaceSetup);
        let (handle, _) = lease
            .namespace(
                name.nsid,
                name.uuid,
                LiveNamespaceAccess::ReadShared,
                deadline,
            )
            .map_err(namespace_error)?;
        let file_slot = Arc::new(FileSlot::new(handle, key, Some(lease)));
        self.files.insert((grant_id, slot_index), file_slot);
        Ok(())
    }

    /// Connect a new grant for a pinned file and attach the file. The pin
    /// reference moves to the file slot.
    fn connect_grant(
        &mut self,
        client: &Client,
        authority: u64,
        target: LiveConnectTarget,
        scope: GrantScope,
        mut lease: PinLease,
        deadline: Instant,
    ) -> Result<Opened, TcpError> {
        match self.connect_scope(client, authority, target, scope, ConnectFor::Read, deadline) {
            Ok(mut grant) => {
                lease.disarm();
                self.clock += 1;
                grant.last_used = self.clock;
                self.push_grant(grant);
                Ok(Opened::Attached)
            }
            // The armed lease drops here; the shared pin stays cached for the
            // next attempt instead of resolving a fresh one.
            Err(error) => connect_failure(error, deadline),
        }
    }

    /// Connect the controller of a subsystem and make its grant; for a read,
    /// also attach the target's file. A prefetch attaches none.
    pub(super) fn connect_scope(
        &mut self,
        client: &Client,
        authority_epoch: u64,
        target: LiveConnectTarget,
        scope: GrantScope,
        purpose: ConnectFor,
        connect_deadline: Instant,
    ) -> Result<Grant, ConnectError> {
        let (Some(config), Some(pool)) = (&client.live_config, &client.live_pool) else {
            return Err(failed("live controller pool unavailable"));
        };
        let setup = LiveReadTiming::start(&client.live_counters, LiveTimingStage::NamespaceSetup);
        let owner_incarnation = Some(client.connected_status().incarnation);
        let access = LiveNamespaceAccess::ReadShared;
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
        // Only the connects of the open retry: the retry sleeps on this thread,
        // which during operation is the owner's resolver.
        let retry_refused = matches!(purpose, ConnectFor::ArchivePrefetch);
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
        let for_read = matches!(purpose, ConnectFor::Read);
        let (namespace, opened) = lease
            .namespace(target.nsid, target.uuid, access, connect_deadline)
            .map_err(|error| {
                if for_read && crate::distributed::nvmeof::live_namespace::controller_lost(&error) {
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
            metrics.record_route(LiveRouteEvidence {
                transport: opened.transport,
                address: target.address.clone(),
                service: target.service,
                host_nqn: config.host_nqn.clone(),
                host_id: config.host_id,
                writer: None,
                namespace_identity: LiveNamespaceIdentity {
                    namespace_path: opened.namespace_path.clone(),
                    controller_instance: lease.controller_instance(),
                    nqn: opened.nqn.clone(),
                    uuid: opened.uuid,
                    nsid: opened.nsid,
                    bytes: opened.bytes,
                    block_size: opened.block_size,
                    controller: lease.evidence(),
                },
            });
        }
        let id = self.next_grant;
        if for_read {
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
        self.next_grant += 1;
        Ok(Grant {
            id,
            scope,
            authority: authority_epoch,
            session: client.read_session(),
            last_used: 0,
            broken: false,
            hooks: Default::default(),
            lease: Some(lease),
        })
    }
}
