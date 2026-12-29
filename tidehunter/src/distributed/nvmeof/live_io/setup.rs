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
        )
    }

    /// A private read ring with no own namespace.
    /// Every read names its namespace descriptor in the SQE. The ring keeps a
    /// small idle block cache so one reading thread does not allocate on every
    /// call; the pending-read byte budget bounds the blocks of active calls.
    pub(crate) fn new_read_ring(
        block_size: u32,
        entries: usize,
        max_bytes: usize,
    ) -> Result<Self, LiveIoError> {
        let mut io = Self::create(None, block_size, entries, max_bytes)?;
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
            own_registered: false,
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
        io.register_own_namespace();
        Ok(io)
    }

    /// Register the queue's own namespace, if it has one, as slot 0 of the
    /// ring's file table. A refusal leaves plain descriptor submissions.
    fn register_own_namespace(&mut self) {
        let Some(namespace) = &self.namespace else {
            return;
        };
        let fd = namespace.file.as_raw_fd();
        if self.ring.register_files(&[fd]).is_ok() {
            self.own_registered = true;
            self.stats.file_ring_registered = true;
        }
    }

    /// Submission target of the queue's own namespace.
    pub(super) fn own_target(&self) -> Result<FileTarget, LiveIoError> {
        let namespace = self.own_namespace()?;
        Ok(if self.own_registered {
            FileTarget {
                file: 0,
                fixed_file: true,
            }
        } else {
            FileTarget {
                file: namespace.file.as_raw_fd(),
                fixed_file: false,
            }
        })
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
