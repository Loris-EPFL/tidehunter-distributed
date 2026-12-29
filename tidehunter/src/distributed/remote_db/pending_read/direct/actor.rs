//! The control actor of one owner: it opens and retires grants and publishes
//! their snapshot.

use super::*;

/// Control actors of a construction in progress. A failed construction drops
/// this, which stops and joins them.
#[derive(Default)]
pub(super) struct StartingActors {
    pub(super) mailboxes: Vec<Arc<Mailbox>>,
    pub(super) threads: Vec<JoinHandle<()>>,
}

impl Drop for StartingActors {
    fn drop(&mut self) {
        if self.threads.is_empty() {
            return;
        }
        for mailbox in &self.mailboxes {
            mailbox.close();
        }
        for handle in self.threads.drain(..) {
            // A panic of the actor already poisoned the state.
            let _ = handle.join();
        }
    }
}

/// Grant and retirement service of one owner: the only writer of its grant
/// cache and of its published snapshot.
pub(super) struct OwnerActor {
    pub(super) cache: LiveReadCache,
    pub(super) client: Arc<Mutex<Client>>,
    pub(super) epoch: u64,
    pub(super) connect_timeout: Duration,
    pub(super) control: OwnerControl,
    pub(super) state: Arc<State>,
}

impl OwnerActor {
    /// Serve commands until a shutdown or until the mailbox closes.
    pub(super) fn run(&mut self) {
        // Resolves handled since the snapshot was last published.
        let mut unpublished = 0;
        loop {
            self.service_retire();
            let Some(command) = self
                .control
                .mailbox
                .next_or_park(&self.control.retire_pending)
            else {
                if self.control.mailbox.is_closed()
                    && !self.control.retire_pending.load(Ordering::SeqCst)
                {
                    break;
                }
                continue;
            };
            match command {
                ControlCommand::Resolve {
                    position,
                    deadline,
                    reply,
                } => {
                    let response = self.resolve(position, deadline, &mut unpublished);
                    let _ = reply.try_send(response);
                }
                ControlCommand::EvictRetirement {
                    generation,
                    files,
                    reply,
                } => {
                    let result = self.change(|cache, client| {
                        cache.evict_direct_retirement(client, generation, &files)
                    });
                    let _ = reply.try_send(result);
                }
                ControlCommand::RetireFailed { files, lost, reply } => {
                    let result = self
                        .change(|cache, client| cache.retire_failed_files(client, &files, lost));
                    let _ = reply.try_send(result);
                }
                ControlCommand::Quiesce { reply } => {
                    let result = self.change(LiveReadCache::shutdown_control);
                    let _ = reply.try_send(result);
                }
                ControlCommand::Shutdown { reply } => {
                    let _ = self.change(LiveReadCache::shutdown_control);
                    let _ = reply.try_send(());
                    self.control.mailbox.close();
                    break;
                }
                ControlCommand::Hook(command) => command.run(self),
            }
        }
    }

    /// Change the grant cache under the owner's client lock, publish the result
    /// and wake the waiters.
    pub(super) fn change<R>(
        &mut self,
        change: impl FnOnce(&mut LiveReadCache, &mut Client) -> R,
    ) -> R {
        let mut client = self.client.lock();
        let result = change(&mut self.cache, &mut client);
        publish_snapshot(&self.cache, &client, self.epoch_now(), &self.control);
        self.control.wait.notify_all();
        result
    }

    /// The authority generation this database serves now.
    fn epoch_now(&self) -> u64 {
        self.state.serving_generation.load(Ordering::Acquire)
    }

    /// The answer to a resolve. Makes room and tries again while the pins or
    /// grants are full and something can be released.
    fn resolve(
        &mut self,
        position: PhysicalValueAddress,
        deadline: Instant,
        unpublished: &mut u32,
    ) -> ResolveReply {
        if self.state.failed.load(Ordering::Acquire) || self.state.stopped.load(Ordering::Acquire) {
            return Err(TcpError::with_kind(
                io::ErrorKind::Other,
                "read authority is poisoned or closed",
            ));
        }
        let mut client = self.client.lock();
        let cache = &mut self.cache;
        let mut response = Ok(None);
        // Whether this command freed pins or slots for other readers.
        let mut freed = false;
        for round in 0..MAX_RESOLVE_ROUNDS {
            let result = cache.resolve_direct(
                &mut client,
                self.epoch,
                position,
                deadline,
                self.connect_timeout,
            );
            match result {
                Ok(Some(slot)) => {
                    response = Ok(Some(slot));
                    break;
                }
                Ok(None) => {
                    let mut progressed = cache.finish_pending_retire();
                    if progressed {
                        cache.release_pins(&mut client);
                    }
                    if cache.release_one_idle_slot(None) {
                        cache.release_pins(&mut client);
                        progressed = true;
                    }
                    freed |= progressed;
                    if !progressed || round + 1 == MAX_RESOLVE_ROUNDS {
                        break;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    freed |= cache.finish_pending_retire();
                    break;
                }
                Err(error) => {
                    response = Err(error);
                    break;
                }
            }
        }
        // A publication copies every attached file, so a run of queued resolves
        // shares one. The caller takes its slot from the reply.
        *unpublished += 1;
        if *unpublished >= RESOLVE_PUBLISH_BATCH
            || client.read_session() != self.control.session.load(Ordering::Acquire)
            || !self.control.mailbox.next_is_resolve()
        {
            publish_snapshot(&self.cache, &client, self.epoch_now(), &self.control);
            *unpublished = 0;
        }
        // A "full" answer that freed nothing wakes nobody: blocked readers
        // would otherwise wake each other and ask without pause.
        if freed || !matches!(response, Ok(None)) {
            self.control.wait.notify_all();
        }
        drop(client);
        response.map(|slot| match slot {
            Some(slot) => Resolved::Slot(slot),
            None => Resolved::Full {
                seen: self.control.wait.generation(),
            },
        })
    }

    /// Release the pins of deferred retirements whose last reader has gone.
    fn service_retire(&mut self) {
        if !self.control.retire_pending.swap(false, Ordering::SeqCst) {
            return;
        }
        if self.cache.has_pending_retire() && self.cache.finish_pending_retire() {
            let mut client = self.client.lock();
            self.cache.release_pins(&mut client);
            publish_snapshot(&self.cache, &client, self.epoch_now(), &self.control);
            self.control.wait.notify_all();
        }
    }
}

/// Opens the exports and connects the controllers and namespaces that one
/// owner has at open, so that no read pays for them.
pub(super) fn prefetch_owner(
    state: &State,
    epoch: u64,
    client: &Mutex<Client>,
    cache: &mut LiveReadCache,
) -> Result<(), LocalDbError> {
    let mut client_guard = client.lock();
    if !client_guard.live_nvme_configured() {
        return Ok(());
    }
    let exports = client_guard.open_live_exports(epoch);
    if exports.is_err() {
        state
            .diagnostics
            .live_exports_prefetch_failures
            .fetch_add(1, Ordering::Relaxed);
    }
    // The open shares the map its write session paged; only an owner without it
    // is asked.
    if client_guard.has_archive_plan() && client_guard.live_archive(epoch).is_none() {
        client_guard
            .open_live_archive(epoch)
            .map_err(transport_error)?;
    }
    let connect_timeout = Duration::from_millis(cache.connect_timeout_ms());
    if exports.is_ok() {
        cache.prefetch_current_grants(&client_guard, epoch, connect_timeout);
    }
    if client_guard.has_archive_plan() {
        cache
            .prefetch_archive_grants(&client_guard, epoch, connect_timeout)
            .map_err(transport_error)?;
    }
    if exports.is_ok() {
        state
            .diagnostics
            .live_exports_prefetched
            .fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}
