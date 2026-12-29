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

/// Grant and retirement service of one owner control actor.
#[allow(
    clippy::too_many_arguments,
    reason = "the actor owns one owner's cache, client, snapshot and wake handles"
)]
pub(super) fn run_owner_control(
    mut cache: LiveReadCache,
    client: Arc<Mutex<Client>>,
    epoch: u64,
    authority: Arc<AtomicU64>,
    snapshot: Arc<ArcSwap<GrantSnapshot>>,
    session: Arc<AtomicU64>,
    retire_pending: Arc<AtomicBool>,
    mailbox: Arc<Mailbox>,
    wait: Arc<WaitNotify>,
    connect_timeout_ms: u64,
    state: &State,
) {
    // Resolves handled since the snapshot was last published.
    let mut unpublished = 0;
    loop {
        service_retire(
            &mut cache,
            &client,
            &snapshot,
            &session,
            &retire_pending,
            authority.load(Ordering::Acquire),
            &wait,
        );
        let command = {
            let mut mailbox_state = mailbox.state.lock();
            if let Some(command) = mailbox_state.queue.pop_front() {
                Some(command)
            } else {
                if !mailbox_state.closed && !retire_pending.load(Ordering::SeqCst) {
                    drop(mailbox_state);
                    thread::park();
                }
                None
            }
        };
        let Some(command) = command else {
            if mailbox.state.lock().closed && !retire_pending.load(Ordering::SeqCst) {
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
                if state.failed.load(Ordering::Acquire) || state.stopped.load(Ordering::Acquire) {
                    let _ = reply.try_send(Err(TcpError::with_kind(
                        io::ErrorKind::Other,
                        "read authority is poisoned or closed",
                    )));
                    continue;
                }
                let mut client_guard = client.lock();
                let mut response = Ok(None);
                // Whether this command freed pins or slots for other readers.
                let mut freed = false;
                for round in 0..MAX_RESOLVE_ROUNDS {
                    let result = cache.resolve_direct(
                        &mut client_guard,
                        epoch,
                        position,
                        deadline,
                        Duration::from_millis(connect_timeout_ms.max(1)),
                    );
                    match result {
                        Ok(Some(slot)) => {
                            response = Ok(Some(slot));
                            break;
                        }
                        Ok(None) => {
                            let mut progressed = cache.finish_pending_retire();
                            if progressed {
                                let _ = cache.release_pins(&mut client_guard);
                            }
                            if cache.release_one_idle_slot(None) {
                                let _ = cache.release_pins(&mut client_guard);
                                progressed = true;
                            }
                            freed |= progressed;
                            if !progressed || round + 1 == MAX_RESOLVE_ROUNDS {
                                response = Ok(None);
                                break;
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            freed |= cache.finish_pending_retire();
                            response = Ok(None);
                            break;
                        }
                        Err(error) => {
                            response = Err(error);
                            break;
                        }
                    }
                }
                // A publication copies every attached file, so a run of queued
                // resolves shares one. The caller takes its slot from the reply.
                unpublished += 1;
                if unpublished >= RESOLVE_PUBLISH_BATCH
                    || client_guard.read_session() != session.load(Ordering::Acquire)
                    || !mailbox.next_is_resolve()
                {
                    publish_snapshot(
                        &cache,
                        &client_guard,
                        authority.load(Ordering::Acquire),
                        &snapshot,
                        &session,
                    );
                    unpublished = 0;
                }
                // A "full" answer that freed nothing wakes nobody: blocked
                // readers would otherwise wake each other and ask without pause.
                if freed || !matches!(response, Ok(None)) {
                    wait.notify_all();
                }
                drop(client_guard);
                let _ = reply.try_send(response.map(|slot| match slot {
                    Some(slot) => Resolved::Slot(slot),
                    None => Resolved::Full {
                        seen: wait.generation(),
                    },
                }));
            }
            ControlCommand::EvictRetirement {
                generation,
                files,
                reply,
            } => {
                let mut client_guard = client.lock();
                let result = cache.evict_direct_retirement(&mut client_guard, generation, &files);
                publish_snapshot(
                    &cache,
                    &client_guard,
                    authority.load(Ordering::Acquire),
                    &snapshot,
                    &session,
                );
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(result);
            }
            ControlCommand::RetireFailed { files, lost, reply } => {
                let mut client_guard = client.lock();
                let result = cache.retire_failed_files(&mut client_guard, &files, lost);
                publish_snapshot(
                    &cache,
                    &client_guard,
                    authority.load(Ordering::Acquire),
                    &snapshot,
                    &session,
                );
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(result);
            }
            ControlCommand::Quiesce { reply } => {
                let mut client_guard = client.lock();
                let result = cache.shutdown_control(&mut client_guard);
                publish_snapshot(
                    &cache,
                    &client_guard,
                    authority.load(Ordering::Acquire),
                    &snapshot,
                    &session,
                );
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(result);
            }
            ControlCommand::Shutdown { reply } => {
                let mut client_guard = client.lock();
                let _ = cache.shutdown_control(&mut client_guard);
                publish_snapshot(
                    &cache,
                    &client_guard,
                    authority.load(Ordering::Acquire),
                    &snapshot,
                    &session,
                );
                wait.notify_all();
                drop(client_guard);
                let _ = reply.try_send(());
                mailbox.close();
                break;
            }
            ControlCommand::Hook(command) => {
                command.run(&mut cache, &client, &wait, |cache, client| {
                    let authority = authority.load(Ordering::Acquire);
                    publish_snapshot(cache, client, authority, &snapshot, &session);
                });
            }
        }
    }
}

fn service_retire(
    cache: &mut LiveReadCache,
    client: &Arc<Mutex<Client>>,
    snapshot: &ArcSwap<GrantSnapshot>,
    session: &AtomicU64,
    retire_pending: &AtomicBool,
    authority: u64,
    wait: &WaitNotify,
) {
    if !retire_pending.swap(false, Ordering::SeqCst) {
        return;
    }
    if cache.has_pending_retire() && cache.finish_pending_retire() {
        let mut client_guard = client.lock();
        let _ = cache.release_pins(&mut client_guard);
        publish_snapshot(cache, &client_guard, authority, snapshot, session);
        wait.notify_all();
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
    // The open shares the map its write session paged; only a lane without it
    // asks the owner.
    if client_guard.has_archive_plan() && client_guard.live_archive(epoch).is_none() {
        client_guard
            .open_live_archive(epoch)
            .map_err(transport_error)?;
    }
    let connect_timeout = Duration::from_millis(cache.connect_timeout_ms());
    if exports.is_ok() {
        cache.prefetch_current_grants(&mut client_guard, epoch, connect_timeout);
    }
    if client_guard.has_archive_plan() {
        cache
            .prefetch_archive_grants(&mut client_guard, epoch, connect_timeout)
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
