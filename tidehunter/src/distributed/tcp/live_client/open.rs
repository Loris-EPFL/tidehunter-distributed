use super::*;
use crate::distributed::nvmeof::live_connect::LiveConnectTarget;
use crate::distributed::nvmeof::live_pool::LiveControllerPool;

/// The class of a failed controller acquisition. A first connect can fail while
/// it verifies the controller it created, before any entry is cached; a cached
/// Ready lease can also be the dead one a later lane installed. Both are the
/// resumable lost-controller cause. Any other failure keeps its class.
fn acquisition_error(
    pool: &LiveControllerPool,
    nqn: &str,
    error: std::io::Error,
) -> super::TcpError {
    let lost =
        crate::distributed::nvmeof::live_namespace::controller_lost(&error) || pool.entry_lost(nqn);
    if lost {
        super::TcpError::with_kind(
            std::io::ErrorKind::ConnectionAborted,
            format!("live controller pool lost the controller: {error}"),
        )
    } else if crate::distributed::nvmeof::live_pool::controller_budget_exhausted(&error) {
        // The pool's RDMA resource bound is a capacity condition, not a
        // transient transport break: keep its class.
        super::TcpError::with_kind(
            error.kind(),
            format!("live controller resource bound exhausted: {error}"),
        )
    } else if crate::distributed::nvmeof::live_connect::is_transient_fabrics_rejection(&error) {
        // A definitive target rejection with no controller present: the typed
        // transient class takes the transient-break resume path.
        super::TcpError::connect_rejected(format!("live controller connect rejected: {error}"))
    } else {
        super::TcpError::component(error)
    }
}

impl super::Client {
    /// Open the next extent's file in the background once its binding is known
    /// and it is not the file of the queue, so that the switch to it and its
    /// first read find its namespace open. A failure only leaves the switch to
    /// open the namespace itself.
    pub(super) fn attach_next_file(&mut self) {
        use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
        // The local fixture has no kernel controller to connect ahead, and a
        // failed connect would remove the controller its writer cached.
        #[cfg(any(test, feature = "test-utils"))]
        if self.live_write_local_fixture {
            return;
        }
        let Some(next) = &self.live_leased.next else {
            return;
        };
        let binding = &next.binding;
        if self
            .live_writer
            .as_ref()
            .is_none_or(|writer| writer.matches(binding))
        {
            return;
        }
        let (Some(pool), Some(config)) = (&self.live_pool, &self.live_config) else {
            return;
        };
        let pool = Arc::clone(pool);
        let target = connect_target(binding, config.queue_geometry);
        let (host_nqn, host_id) = (config.host_nqn.clone(), config.host_id);
        let timeout = std::time::Duration::from_millis(config.connect_timeout_ms);
        let owner_incarnation = Some(self.connected_status().incarnation);
        self.live_leased.attacher.start(binding.uuid, move || {
            let deadline = std::time::Instant::now() + timeout;
            let Ok((lease, _)) = pool.acquire_shared(
                &target,
                &host_nqn,
                host_id,
                LiveNamespaceAccess::ReadWrite,
                owner_incarnation,
                deadline,
            ) else {
                return;
            };
            // The write queue opens read-write, the read path read-shared.
            for access in [
                LiveNamespaceAccess::ReadWrite,
                LiveNamespaceAccess::ReadShared,
            ] {
                let _ = lease.namespace(target.nsid, target.uuid, access, deadline);
            }
        });
    }

    /// Connects the write controller of generation `epoch` and opens its first
    /// namespace. An open does this for every owner before it returns. A
    /// controller connect takes seconds on RDMA and the kernel runs one at a
    /// time: an owner connected at its first write would hold its batch while
    /// the others confirm batches above it, and a process crash in that time
    /// would lose them. No extent is leased and nothing is written.
    pub(crate) fn connect_write_queue(&mut self, epoch: u64) -> Result<(), super::TcpError> {
        use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
        use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
        if self.live_config.is_none() {
            return Ok(());
        }
        // The owner exports the generation's first file on this request.
        self.open_live_exports(epoch)?;
        #[cfg(any(test, feature = "test-utils"))]
        if self.live_write_local_fixture {
            return Ok(());
        }
        let (Some(config), Some((_, info, exported))) = (&self.live_config, &self.live_exports)
        else {
            return Err(super::TcpError::new("live exports unavailable"));
        };
        // An owner that could not prepare the file leaves the connect to the
        // first write.
        if *exported == 0 {
            return Ok(());
        }
        let name = wal_export_name(
            FILES_PER_SUBSYSTEM,
            self.expected.inventory.database,
            self.expected.partition,
            epoch,
            0,
        );
        let target = LiveConnectTarget {
            nqn: name.nqn,
            uuid: name.uuid,
            nsid: name.nsid,
            bytes: self.expected.wal_file_bytes,
            block_size: info.block_size,
            address: info.address.clone(),
            service: info.service,
            transport: info.transport,
            geometry: config.queue_geometry,
        };
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_millis(config.connect_timeout_ms);
        let lease = self.acquire_write_controller(&target, deadline, deadline)?;
        lease
            .namespace(
                target.nsid,
                target.uuid,
                LiveNamespaceAccess::ReadWrite,
                deadline,
            )
            .map_err(super::namespace_open_error)?;
        Ok(())
    }

    /// The pooled controller of `target`, opened read-write. A refused connect
    /// sent nothing: it is retried until `retry_end`, while this open still
    /// holds the database.
    fn acquire_write_controller(
        &self,
        target: &LiveConnectTarget,
        deadline: std::time::Instant,
        retry_end: std::time::Instant,
    ) -> Result<Arc<crate::distributed::nvmeof::live_pool::LiveControllerLease>, super::TcpError>
    {
        use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
        let config = self
            .live_config
            .as_ref()
            .ok_or_else(|| super::TcpError::new("live NVMe is not configured"))?;
        let pool = self
            .live_pool
            .as_ref()
            .ok_or_else(|| super::TcpError::new("live controller pool unavailable"))?;
        let incarnation = self.connected_status().incarnation;
        let acquired = crate::distributed::nvmeof::live_connect::retry_refused_connect(
            &target.nqn,
            || self.ensure_held().ok().map(|()| retry_end),
            || {
                pool.acquire_shared(
                    target,
                    &config.host_nqn,
                    config.host_id,
                    LiveNamespaceAccess::ReadWrite,
                    Some(incarnation),
                    deadline,
                )
            },
        );
        match acquired {
            Ok((lease, _)) => Ok(lease),
            Err(error) => Err(acquisition_error(pool, &target.nqn, error)),
        }
    }

    pub(super) fn ensure_leased_queue(&mut self) -> Result<(), super::TcpError> {
        let result = self.ensure_leased_queue_inner();
        if result.is_ok()
            && let Some(current) = self.live_leased.current.as_mut()
        {
            current.queue_bound = true;
        }
        result
    }

    pub(super) fn ensure_leased_queue_inner(&mut self) -> Result<(), super::TcpError> {
        let bound = match self.live_leased.current.as_ref() {
            Some(current) => self
                .live_writer
                .as_ref()
                .is_some_and(|w| w.matches(&current.lease.binding)),
            None => return Err(super::TcpError::new("live leased extent missing")),
        };
        if bound {
            return Ok(());
        }
        let mut previous = None;
        if self.live_writer.is_some() {
            // Replacing a queue that still owns DMA is safe only when nothing
            // waits on it. After a resume detached that queue, no flight is
            // owed a CQE by the one now bound, so the check does not apply.
            if !self.live_leased.queue_detached {
                debug_assert!(self.live_leased.slots.is_empty());
                if !self.live_leased.slots.is_empty() {
                    return Err(super::TcpError::new(
                        "leased queue rebind with writes in flight",
                    ));
                }
            }
            if self
                .live_writer
                .as_ref()
                .is_some_and(|writer| writer.io.outstanding() != 0)
            {
                return Err(super::TcpError::new(
                    "live DMA remains owned; detach failed queue for drain",
                ));
            }
            // A ring whose enter failed takes no more writes: build a new one.
            previous = self.live_writer.take().filter(|writer| !writer.io.fatal());
        }
        // Move the grant out for the open: the helper needs `&mut self` and a
        // reference to the grant, which the borrow checker cannot split across
        // a call. The move is free and a rebind is not the per-frame path.
        let leased = self
            .live_leased
            .current
            .take()
            .ok_or_else(|| super::TcpError::new("live leased extent missing"))?;
        let opened = self.open_leased_queue_with(&leased.lease, previous);
        self.live_leased.current = Some(leased);
        opened
    }

    /// The queue of `namespace`: the previous queue with the file swapped into
    /// its ring, keeping the ring and write buffers, or a new queue.
    pub(super) fn queue_for(
        &self,
        previous: Option<LiveWriteQueue>,
        target: crate::distributed::nvmeof::live_connect::LiveConnectTarget,
        namespace: Arc<crate::distributed::nvmeof::live_namespace::LiveNamespace>,
        lease: Option<Arc<crate::distributed::nvmeof::live_pool::LiveControllerLease>>,
    ) -> Result<LiveWriteQueue, super::TcpError> {
        if let Some(mut queue) = previous {
            queue
                .io
                .replace_namespace(namespace)
                .map_err(super::TcpError::component)?;
            queue.target = target;
            queue.lease = lease;
            queue.hooks = Default::default();
            return Ok(queue);
        }
        let config = self
            .live_config
            .as_ref()
            .ok_or_else(|| super::TcpError::new("live NVMe is not configured"))?;
        let mut io = crate::distributed::nvmeof::live_io::LiveIo::new(
            namespace,
            config.max_inflight_requests,
            config.max_inflight_bytes,
        )
        .map_err(super::TcpError::component)?;
        io.configure_write_pool(self.leased_write_window(), self.leased_write_frame_bytes()?)
            .map_err(super::TcpError::component)?;
        Ok(LiveWriteQueue {
            retimed: std::time::Duration::ZERO,
            target,
            io,
            lease,
            failed_accounting: None,
            write_eio_published: (0, 0),
            hooks: Default::default(),
        })
    }

    /// Bind the queue for a close whose released queue must be recreated,
    /// retrying a definitive connect rejection until `deadline`. The wait uses
    /// the namespace/controller event watch when available and otherwise
    /// the degraded exponential backoff; no fixed sleep ignores the deadline.
    pub(super) fn ensure_leased_queue_until(
        &mut self,
        deadline: Instant,
    ) -> Result<(), super::TcpError> {
        let mut retry: Option<crate::distributed::nvmeof::live_connect::ConnectRetryWatch> = None;
        let mut backoff = std::time::Duration::from_millis(1);
        loop {
            // A superseded open connects no more.
            self.ensure_held()?;
            if Instant::now() >= deadline {
                return Err(super::TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "live close connect retry deadline expired",
                ));
            }
            match self.ensure_leased_queue() {
                Ok(()) => return Ok(()),
                Err(error) if error.is_connect_rejected() => {
                    let watch = retry.get_or_insert_with(
                        crate::distributed::nvmeof::live_connect::ConnectRetryWatch::new,
                    );
                    if let Err(deadline_error) = watch.wait(deadline, &mut backoff) {
                        return Err(super::TcpError::with_kind(
                            deadline_error.kind(),
                            format!("live close connect retry deadline expired: {error}"),
                        ));
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Resume one leased queue open that reported a transient break. The queue
    /// is not bound, no frame of this call is on the device yet and every
    /// earlier write has completed, so the resume writes nothing again.
    pub(super) fn resume_leased_queue_open(
        &mut self,
        error: super::TcpError,
        request: &'static str,
    ) -> Result<(), super::TcpError> {
        let mut error = error;
        let mut attempt = 1u32;
        loop {
            if attempt < resume::MAX_RESUME_ATTEMPTS && self.break_kind(&error).is_some() {
                attempt += 1;
                self.live_leased.probe_unhealed = false;
                self.record_original_break(BreakKind::Data, request, &error);
                self.resume_after_open_break()?;
                match self.ensure_leased_queue() {
                    Ok(()) => return Ok(()),
                    Err(next) => {
                        error = next;
                        continue;
                    }
                }
            }
            return Err(error);
        }
    }

    /// Open a write queue on `leased`'s binding. No flight deque precondition:
    /// the caller owns the decision that no live DMA remains on an older queue.
    pub(super) fn open_leased_queue_with(
        &mut self,
        leased: &super::LiveLeased,
        previous: Option<LiveWriteQueue>,
    ) -> Result<(), super::TcpError> {
        use crate::distributed::nvmeof::live_namespace::LiveNamespaceAccess;
        use std::time::{Duration, Instant};
        let reused = previous.is_some();
        self.live_leased.hooks.fail_queue_open()?;
        let binding = &leased.binding;
        let config = self
            .live_config
            .as_ref()
            .ok_or_else(|| super::TcpError::new("live NVMe is not configured"))?;
        let target = connect_target(binding, config.queue_geometry);
        #[cfg(any(test, feature = "test-utils"))]
        if self.live_write_local_fixture {
            if let Some(pool) = &self.live_pool {
                pool.cache_local_shared_namespace(
                    &target,
                    &config.host_nqn,
                    config.host_id,
                    &leased.extent.segment.path,
                )
                .map_err(super::TcpError::component)?;
            }
            let namespace = bench_open_local_file(
                &leased.extent.segment.path,
                binding.bytes,
                binding.block_size,
                LiveNamespaceAccess::ReadWrite,
            )
            .map_err(super::TcpError::component)?;
            self.live_writer = Some(self.queue_for(previous, target, Arc::new(namespace), None)?);
            if !reused {
                self.register_leased_worker_wake();
            }
            return Ok(());
        }
        let deadline = Instant::now() + Duration::from_millis(config.connect_timeout_ms);
        // A close retries no longer than its own deadline.
        let retry_end = self
            .live_leased
            .close_deadline
            .map_or(deadline, |close| deadline.min(close));
        let lease = self.acquire_write_controller(&target, deadline, retry_end)?;
        // The field is the client's, so the hook cannot take it while the pool
        // and the configuration are borrowed.
        #[cfg(test)]
        if let Some(wait) = self.late_namespace_wait.take() {
            wait(deadline)?;
        }
        let (namespace, _) = lease
            .namespace(
                binding.nsid,
                binding.uuid,
                LiveNamespaceAccess::ReadWrite,
                deadline,
            )
            // A controller the kernel stopped while this queue was being bound
            // is the same data break as a cancelled command: the resume
            // evicts the dead lease and reconnects. A live identity mismatch
            // keeps its fatal class.
            .map_err(super::namespace_open_error)?;
        // A controller connected ahead, at open or for the next file, can be
        // lost before its queue opens, and its cached namespace still opens.
        // Nothing was written through it, so this is the resumable break. It
        // reads sysfs once per queue.
        if lease.controller_lost() {
            return Err(super::TcpError::with_kind(
                std::io::ErrorKind::ConnectionAborted,
                "live controller lost before its write queue opened",
            ));
        }
        // A bind can take as long as its retries: an open that lost the
        // database during it writes nothing.
        self.ensure_held()?;
        self.live_writer = Some(self.queue_for(previous, target, namespace, Some(lease))?);
        if !reused {
            self.register_leased_worker_wake();
        }
        Ok(())
    }

    /// The gauge this writer raises to the end of each granted extent.
    pub(crate) fn granted_end(&self) -> std::sync::Arc<std::sync::atomic::AtomicU64> {
        std::sync::Arc::clone(&self.live_leased.granted_end)
    }

    pub(crate) fn set_worker_wake(&mut self, fd: std::os::fd::RawFd) {
        self.live_leased.worker_wake = Some(fd);
        self.register_leased_worker_wake();
    }

    pub(crate) fn clear_worker_wake(&mut self) {
        self.live_leased.worker_wake = None;
        self.live_leased.hooks.wake_registered(false);
        if let Some(writer) = self.live_writer.as_mut() {
            writer.io.clear_worker_wake();
        }
    }

    pub(super) fn register_leased_worker_wake(&mut self) {
        self.live_leased.hooks.wake_registered(false);
        if let (Some(fd), Some(writer)) = (self.live_leased.worker_wake, &mut self.live_writer) {
            if writer.io.register_worker_wake(fd).is_ok() {
                self.live_leased.hooks.wake_registered(true);
            } else if let Some(counters) = &self.live_counters {
                counters.record_leased_eventfd_unavailable();
            }
        }
    }
}
