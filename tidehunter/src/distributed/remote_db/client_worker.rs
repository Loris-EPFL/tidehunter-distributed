//! One write worker per owner stream and the handles that reach it.

use super::*;

pub(super) type Reply<T> = mpsc::SyncSender<Result<T, LocalDbError>>;
pub(super) type Pending<T> = mpsc::Receiver<Result<T, LocalDbError>>;
/// The owner drain lanes of one database: one control handle per owner worker,
/// in dense stream order. The snapshot pass drains through it, once per real
/// store, so it never competes with the append path for a lock.
#[derive(Clone)]
pub(crate) struct StreamControls {
    pub(super) handles: Vec<(u32, ControlHandle)>,
}

impl StreamControls {
    pub(super) fn new(handles: Vec<(u32, ControlHandle)>) -> Self {
        Self { handles }
    }

    /// Drains every owner stream to `target`: asks all owners, then waits for
    /// each acknowledgement, so a store waits for the slowest owner and not for
    /// the sum of all of them.
    pub(crate) fn drain_to(&self, target: BatchVersion) -> Result<(), LocalDbError> {
        let failed = |partition: u32, error: LocalDbError| {
            LocalDbError::with_kind(
                error.kind(),
                format!("drain owner {partition} to {target:?}: {error}"),
            )
        };
        let mut pending = Vec::with_capacity(self.handles.len());
        for (partition, handle) in &self.handles {
            let ack = handle
                .drain_to(target)
                .map_err(|error| failed(*partition, error))?;
            pending.push((*partition, ack));
        }
        for (partition, ack) in pending {
            receive(ack).map_err(|error| failed(partition, error))?;
        }
        Ok(())
    }
}

pub(super) enum Command {
    QueueReady,
    Seal(u64, Reply<()>),
    Control(Box<dyn FnOnce(&mut Client) + Send>),
    DrainTo(BatchVersion, Reply<()>),
}

/// Append groups exist only inside their owner worker. The control channel
/// carries Command, which cannot carry a batch or a per-write reply channel.
/// A group is nonempty and all its batches share one fencing generation.
pub(super) enum WorkerItem {
    Append(FrameBatches, GroupCompletion),
    Control(Command),
}
#[derive(Clone)]
pub(super) struct ControlHandle {
    pub(super) sender: std::sync::Weak<OwnerSender>,
    pub(super) worker_wake: std::sync::Weak<std::os::fd::OwnedFd>,
}
impl ControlHandle {
    pub(super) fn wake_worker(&self) -> Result<(), LocalDbError> {
        let fd = self
            .worker_wake
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?;
        signal_worker_wake(&fd)
    }

    /// Asks this owner worker to freeze its allocation view at `target` and
    /// returns the acknowledgement to wait on. A worker that already failed
    /// drops it, which surfaces as an error instead of covering a queue that
    /// never drained.
    pub(super) fn drain_to(&self, target: BatchVersion) -> Result<Pending<()>, LocalDbError> {
        let (reply, pending) = mpsc::sync_channel(1);
        self.sender
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
            .send(Command::DrainTo(target, reply))?;
        self.wake_worker()?;
        Ok(pending)
    }

    /// Queues the control; the caller receives its reply later.
    pub(super) fn start_control<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Client) -> Result<T, crate::distributed::tcp::TcpError>
        + Send
        + 'static,
    ) -> Result<Pending<T>, LocalDbError> {
        let (reply, pending) = mpsc::sync_channel(1);
        let command = Command::Control(Box::new(move |client| {
            let _ = reply.send(operation(client).map_err(super::pending_read::transport_error));
        }));
        self.sender
            .upgrade()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
            .send(command)?;
        self.wake_worker()?;
        Ok(pending)
    }
}
/// One caller group of a sealed frame. The type is the one the slot ring
/// stores; the alias keeps the worker's signatures readable.
pub(super) type LeasedMembers = crate::distributed::tcp::LeasedMembers;
/// Releases leased receipts to their callers by frame id. Each released frame
/// is one harvested completion: its receipts leave this function for
/// `WriteCore::on_durable`, which runs on this worker inside
/// `reply.send`, so the handoff never needs a hint.
pub(super) fn release_leased_replies(
    released: &mut Vec<(u64, Receipts)>,
    members: impl IntoIterator<Item = (u64, LeasedMembers)>,
) -> Result<(), crate::distributed::tcp::TcpError> {
    // One release walk fills both lists, so their frame ids are in the same
    // order; `members` may also name frames whose receipts went elsewhere.
    let mut members = members.into_iter();
    for (id, receipts) in released.drain(..) {
        let Some((_, mut frame_members)) = members.find(|(member, _)| *member == id) else {
            return Err(std::io::Error::other(
                "leased release exported no caller groups for a frame",
            )
            .into());
        };
        if frame_members.iter().map(|(_, len, _)| len).sum::<usize>() != receipts.len() {
            return Err(std::io::Error::other(
                "leased release exported the wrong caller groups for a frame",
            )
            .into());
        }
        if frame_members.len() == 1 {
            if let Some((_, _, reply)) = frame_members.pop() {
                hand_off(reply, receipts)?;
            }
        } else {
            let mut receipts = receipts.into_iter();
            for (_, len, reply) in frame_members {
                hand_off(reply, receipts.by_ref().take(len).collect())?;
            }
        }
    }
    // Exported groups not in this walk belong to direct-client warmup frames or
    // the shutdown drain, and are intentionally left untouched here.
    Ok(())
}

/// Hands one group's receipts to publication.
pub(super) fn hand_off(
    reply: GroupCompletion,
    receipts: Receipts,
) -> Result<(), crate::distributed::tcp::TcpError> {
    match reply.send(Ok(receipts)) {
        Ok(
            write_core::publisher_actor::Offered::Accepted
            | write_core::publisher_actor::Offered::Discarded,
        ) => Ok(()),
        Err(error) => Err(std::io::Error::other(error.message()).into()),
    }
}

/// The first unresolved leased version of one owner: the oldest frame in
/// flight, else the frame deferred before submission. A transport failure
/// leaves the outcome of every such frame unknown, so a failure record names
/// this version as its uncertain version.
pub(super) fn first_unresolved_leased(
    client: &Client,
    deferred: Option<&LeasedMembers>,
) -> Option<BatchVersion> {
    client
        .leased_first_unresolved()
        .or_else(|| deferred.and_then(|members| members.first().map(|(version, _, _)| *version)))
}

pub(super) fn signal_worker_wake(fd: &std::os::fd::OwnedFd) -> Result<(), LocalDbError> {
    use std::os::fd::AsRawFd;
    let value = 1u64;
    // SAFETY: value has eight readable bytes. The borrowed OwnedFd stays open.
    let result = unsafe { libc::write(fd.as_raw_fd(), (&value as *const u64).cast(), 8) };
    if result < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::WouldBlock {
            return Err(LocalDbError::new(format!(
                "worker wake failed after command admission: {error}"
            )));
        }
    }
    Ok(())
}

pub(super) struct ClientWorker {
    pub(super) client: Arc<Mutex<Client>>,
    /// End of the highest extent granted to this owner's writer.
    pub(super) granted_end: Arc<std::sync::atomic::AtomicU64>,
    pub(super) sender: Option<Arc<OwnerSender>>,
    /// The worker owns this fd. Command senders and CQEs add to its counter.
    /// The worker reads it after poll; drop closes it after the queue stops.
    pub(super) worker_wake: Arc<std::os::fd::OwnedFd>,
    pub(super) thread: Mutex<Option<JoinHandle<()>>>,
    pub(super) queue: Arc<OwnerQueue>,
    pub(super) accounting: Arc<WorkerAccounting>,
    #[cfg_attr(not(test), expect(dead_code, reason = "read by tests"))]
    pub(super) hooks: WorkerHooks,
}

pub(super) struct WorkerDiagnostics {
    pub(super) timeout: Duration,
    pub(super) first_failure: Arc<std::sync::OnceLock<FirstFailure>>,
    pub(super) partition: u32,
    pub(super) policy: WorkerPolicy,
    pub(super) submit_hook: SubmitHook,
}
impl ClientWorker {
    pub(super) fn control_handle(&self) -> ControlHandle {
        ControlHandle {
            sender: self.sender.as_ref().map(Arc::downgrade).unwrap_or_default(),
            worker_wake: Arc::downgrade(&self.worker_wake),
        }
    }

    pub(super) fn send(&self, command: Command) -> Result<(), LocalDbError> {
        self.sender
            .as_ref()
            .ok_or_else(|| LocalDbError::new("TCP worker stopped"))?
            .send(command)?;
        signal_worker_wake(&self.worker_wake)?;
        Ok(())
    }
    pub(super) fn seal(&self, epoch: u64) -> Result<Pending<()>, LocalDbError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.send(Command::Seal(epoch, tx))?;
        Ok(rx)
    }
}
impl ClientWorker {
    pub(super) fn stop(&self) -> Result<(), LocalDbError> {
        if let Some(sender) = &self.sender {
            sender.close();
        }
        let worker = self.thread.lock().take();
        if let Some(worker) = worker {
            // The join handle is owned locally; no mutex or allocation-order
            // guard may remain held while the worker drains and exits.
            let result = worker
                .join()
                .map_err(|_| LocalDbError::new("TCP worker panicked during shutdown"));
            self.client.lock().clear_worker_wake();
            result?;
        }
        Ok(())
    }
}
impl Drop for ClientWorker {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
pub(super) fn receive<T>(pending: Pending<T>) -> Result<T, LocalDbError> {
    pending
        .recv()
        .map_err(|_| LocalDbError::new("TCP worker lost request outcome"))?
}
