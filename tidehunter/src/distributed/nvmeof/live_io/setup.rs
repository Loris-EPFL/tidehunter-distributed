use super::*;

impl LiveIo {
    pub fn new(
        namespace: impl Into<Arc<LiveNamespace>>,
        max_inflight_slots: usize,
        max_inflight_bytes: usize,
    ) -> Result<Self, LiveIoError> {
        let namespace = namespace.into();
        let block_size = namespace.block_size;
        Self::create(
            Some(namespace),
            block_size,
            max_inflight_slots,
            max_inflight_bytes,
            true,
        )
    }

    /// A private read ring with no own namespace and no fixed-file table.
    /// Every read names its namespace descriptor in the SQE. The ring keeps a
    /// small idle block cache so one reading thread does not allocate on every
    /// call; the pending-read byte budget bounds the blocks of active calls.
    pub(crate) fn new_read_ring(
        block_size: u32,
        entries: usize,
        max_bytes: usize,
    ) -> Result<Self, LiveIoError> {
        let mut io = Self::create(None, block_size, entries, max_bytes, false)?;
        io.max_retain_bytes = READ_RING_RETAIN_BYTES;
        // Returned blocks wait in this channel while the ring sits idle in the
        // pool. Bound that idle memory by the same retain cap as the block
        // cache; blocks above it are freed by their last dropper.
        let (sender, returns) = mpsc::sync_channel(entries.max(1));
        io.returns = returns;
        io.lane = Arc::new(ReturnLane {
            sender,
            queued_bytes: std::sync::atomic::AtomicUsize::new(0),
            max_bytes: READ_RING_RETAIN_BYTES,
        });
        Ok(io)
    }

    pub(super) fn create(
        namespace: Option<Arc<LiveNamespace>>,
        block_size: u32,
        max_inflight_slots: usize,
        max_inflight_bytes: usize,
        sparse_table: bool,
    ) -> Result<Self, LiveIoError> {
        if max_inflight_slots == 0 || max_inflight_slots > 32768 || max_inflight_bytes == 0 {
            return Err(LiveIoError::Invalid("invalid queue limits"));
        }
        let ring = Ring::new(max_inflight_slots.next_power_of_two() as u32)?;
        // At most one returned block per slot is queued, and no more than
        // `max_inflight_bytes` of them (see `ReturnLane`).
        let (sender, returns) = mpsc::sync_channel(max_inflight_slots);
        let lane = Arc::new(ReturnLane {
            sender,
            queued_bytes: AtomicUsize::new(0),
            max_bytes: max_inflight_bytes,
        });
        let alignment = (block_size as usize).max(4096);
        let write_pool = Arc::new(WritePool::new(
            max_inflight_slots,
            alignment,
            max_inflight_bytes,
        ));
        let mut io = Self {
            ring,
            namespace,
            block_size,
            attached: Vec::new(),
            slot_registered: Vec::new(),
            own_registered: false,
            fixed_table: false,
            slots: max_inflight_slots,
            max_bytes: max_inflight_bytes,
            allocated_bytes: 0,
            retained_bytes: 0,
            max_retain_bytes: max_inflight_bytes,
            pool: Vec::new(),
            write_pool,
            returns,
            lane,
            operations: HashMap::with_capacity_and_hasher(max_inflight_slots, PositionHashBuilder),
            requests: HashMap::with_capacity_and_hasher(max_inflight_slots, PositionHashBuilder),
            queued: VecDeque::with_capacity(max_inflight_slots),
            next_token: 1,
            closed: false,
            abandoned: false,
            shutdown_at: None,
            fatal_at: None,
            submit_failure: None,
            stats: LiveIoStats {
                ring_ext_arg: timed_wait_supported(),
                ..LiveIoStats::default()
            },
            used_bytes: 0,
            last_submit_at: None,
            enter_returned: None,
            wake_fd: None,
            wake_poll_enabled: false,
            wake_poll_armed: false,
            last_write_errno: None,
            hooks: Default::default(),
        };
        io.init_fixed_files(sparse_table);
        Ok(io)
    }

    /// Register the fixed-file table once and fill the own-namespace slot if
    /// this queue has one. Attach-capable rings use the sparse table while a
    /// single-namespace production ring registers only its own dense slot.
    ///
    /// `io_uring_register_files_sparse` (`IORING_REGISTER_FILES2` with
    /// `IORING_RSRC_REGISTER_SPARSE`) is available since Linux 5.19. A kernel
    /// without it still accepts `IORING_REGISTER_FILES` with `-1` entries,
    /// which produces the same empty table and the same slot updates; that
    /// fallback keeps an older backport kernel (RHEL 9's 5.14) working
    /// without ever re-registering the whole table.
    fn init_fixed_files(&mut self, sparse_table: bool) {
        if sparse_table {
            if self.ring.register_files_sparse(FIXED_FILE_TABLE).is_err() {
                let empty = vec![-1 as RawFd; FIXED_FILE_TABLE as usize];
                if self.ring.register_files(&empty).is_err() {
                    // Plain descriptor submits remain valid, just without the
                    // per-I/O fixed-file saving.
                    return;
                }
            }
            self.fixed_table = true;
            if let Some(namespace) = &self.namespace {
                let fd = namespace.file.as_raw_fd();
                if self
                    .ring
                    .register_files_update(0, &[fd])
                    .is_ok_and(|updated| updated == 1)
                {
                    self.own_registered = true;
                }
            }
            self.stats.file_ring_registered = true;
            return;
        }
        let Some(namespace) = &self.namespace else {
            return;
        };
        let fd = namespace.file.as_raw_fd();
        if self.ring.register_files(&[fd]).is_ok() {
            self.fixed_table = true;
            self.own_registered = true;
            self.stats.file_ring_registered = true;
        }
    }

    /// Submission target of the namespace at `index`: `0` is this queue's own
    /// namespace, `i + 1` is `attached[i]`.
    pub(super) fn target_for(&self, index: usize) -> Result<FileTarget, LiveIoError> {
        if index == 0 {
            let namespace = self
                .namespace
                .as_ref()
                .ok_or(LiveIoError::Invalid("queue has no own namespace"))?;
            return Ok(self.target(self.own_registered.then_some(0usize), &namespace.file));
        }
        let slot = index - 1;
        let namespace = self
            .attached
            .get(slot)
            .and_then(Option::as_ref)
            .ok_or(LiveIoError::Invalid("invalid namespace slot"))?;
        let fixed = self
            .slot_registered
            .get(slot)
            .copied()
            .unwrap_or(false)
            .then_some(index);
        Ok(self.target(fixed, &namespace.file))
    }

    pub(super) fn target(&self, fixed: Option<usize>, file: &std::fs::File) -> FileTarget {
        if let Some(index) = fixed {
            FileTarget {
                file: index as RawFd,
                fixed_file: true,
            }
        } else {
            FileTarget {
                file: file.as_raw_fd(),
                fixed_file: false,
            }
        }
    }

    /// Point this queue's own namespace at `namespace`, keeping the ring and
    /// its buffers. Refused while an operation is queued or in flight, so no
    /// write planned for the old namespace can reach a device afterwards. A
    /// queued wake poll names no file and stays.
    pub(crate) fn replace_namespace(
        &mut self,
        namespace: Arc<LiveNamespace>,
    ) -> Result<(), LiveIoError> {
        if self.closed || !self.operations.is_empty() {
            return Err(LiveIoError::Invalid("queue is closed or busy"));
        }
        if self.namespace.is_none() {
            return Err(LiveIoError::Invalid("queue has no own namespace"));
        }
        if namespace.block_size != self.block_size {
            return Err(LiveIoError::Invalid("namespace block size differs"));
        }
        if self.own_registered
            && !self
                .ring
                .register_files_update(0, &[namespace.file.as_raw_fd()])
                .is_ok_and(|updated| updated == 1)
        {
            return Err(LiveIoError::Invalid("cannot replace the fixed file"));
        }
        self.namespace = Some(namespace);
        Ok(())
    }

    pub fn namespace(&self) -> Option<&Arc<LiveNamespace>> {
        self.namespace.as_ref()
    }

    pub(super) fn own_namespace(&self) -> Result<&Arc<LiveNamespace>, LiveIoError> {
        self.namespace
            .as_ref()
            .ok_or(LiveIoError::Invalid("queue has no own namespace"))
    }

    /// Sizes the owned DMA write pool at open: `slots` buffers of `frame_bytes`
    /// usable bytes, which is one buffer per slot of the leased write window.
    ///
    /// The capacity is fixed here and never grows. A buffer is allocated on
    /// first use up to that capacity, so the pool holds at most
    /// `slots * (frame_bytes + alignment - 1)` bytes and the steady-state frame
    /// path allocates nothing. Call this once, while the queue is idle and
    /// before the first write buffer exists. A queue that never configures one
    /// keeps the dynamic exact-length write budget of `max_inflight_bytes`.
    pub fn configure_write_pool(
        &mut self,
        slots: usize,
        frame_bytes: usize,
    ) -> Result<(), LiveIoError> {
        if self.closed || self.fatal_at.is_some() {
            return Err(LiveIoError::Invalid("queue closed"));
        }
        if slots == 0 || slots > self.slots {
            return Err(LiveIoError::Invalid(
                "write pool exceeds the queue slot count",
            ));
        }
        let pool = Arc::get_mut(&mut self.write_pool)
            .ok_or(LiveIoError::Invalid("write pool already in use"))?;
        pool.configure(slots, frame_bytes)
    }
}
