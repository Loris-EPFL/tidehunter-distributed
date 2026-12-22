use super::*;

pub(super) struct Buffer {
    pub(super) data: Vec<u8>,
    pub(super) start: usize,
    pub(super) len: usize,
}
impl Buffer {
    pub(super) fn new(len: usize, alignment: usize) -> Self {
        let data = vec![0; len + alignment - 1];
        let start = (alignment - data.as_ptr() as usize % alignment) % alignment;
        Self { data, start, len }
    }
    pub(super) fn ptr(&mut self) -> *mut u8 {
        self.data.as_mut_ptr().wrapping_add(self.start)
    }
    pub(super) fn slice(&self) -> &[u8] {
        &self.data[self.start..self.start + self.len]
    }
    pub(super) fn slice_mut(&mut self) -> &mut [u8] {
        &mut self.data[self.start..self.start + self.len]
    }
}

pub(super) enum WriteData<'a> {
    Borrowed(&'a [u8]),
    Owned(&'a mut Option<Buffer>),
}

/// Bounded source of owned, aligned DMA write buffers, one per slot of the
/// leased write window.
///
/// A buffer is in exactly one of four states. Only the owner of the state can
/// reach its bytes:
///
/// - **free**: in the pool's free list. No thread and no SQE names it.
/// - **filling**: owned by a [`LiveWriteBuffer`]. Exactly one thread reaches it
///   through the buffer's `DerefMut`. The value is `Send`, so it may move to
///   another thread; the exclusive borrow moves with it.
/// - **submitted**: in the queue's operation table and named by one SQE's
///   `buf`/`len`. The device may DMA from it. Nothing else writes or frees it.
/// - **completed**: still in the operation table until the harvest pass reads
///   its CQE. The device is done, but the bytes return to the free list only in
///   that harvest, so a late-completing write never sees a refilled buffer.
///
/// A buffer returns to **free** on exactly one of three paths, each of which
/// takes the `Option<Buffer>` out of its current owner: the CQE harvest, a
/// submission error before any SQE names it, or `Drop` while **filling**. No
/// path runs twice, so no buffer is returned twice and none is reused while the
/// device may still read it.
///
/// Drain and shutdown: the queue's `shutdown` harvests every accepted
/// operation, so each submitted buffer passes through **completed** and back to
/// **free** before it returns. A buffer still **filling** when the queue drops
/// is owned by its loan; the pool is shared with that loan, so the allocation
/// outlives the queue and returns when the loan drops. The drain is bounded by
/// the queue's `DRAIN_TIMEOUT`; a write whose CQE never arrives aborts the
/// process instead of freeing a buffer the device may still hold, so no
/// shutdown path leaks or frees a claimed buffer.
///
/// A queue without a configured pool allocates exact-length buffers under the
/// queue's byte budget, as before; a configured pool fixes the capacity at open
/// and every buffer holds one maximum frame.
///
/// Lock order: `state` is a leaf lock. No other lock is held with it, and no I/O
/// or allocation runs inside it: a configured acquire reserves its capacity
/// slot, drops the guard, then allocates.
pub(super) struct WritePool {
    state: parking_lot::Mutex<PoolState>,
    /// Fixed capacity in buffers.
    slots: usize,
    /// Usable bytes of every buffer; `None` keeps the dynamic exact-length mode.
    frame_bytes: Option<usize>,
    alignment: usize,
    /// Byte budget of the dynamic mode, the queue's `max_inflight_bytes`.
    max_bytes: usize,
}

struct PoolState {
    free: Vec<Buffer>,
    /// Buffers created. A configured pool creates at most `slots`, dynamically
    /// at first use, and never frees one, so `created` is also its high-water
    /// mark.
    created: usize,
    /// Bytes of allocated buffers; dynamic mode only.
    allocated: usize,
}

impl WritePool {
    pub(super) fn new(slots: usize, alignment: usize, max_bytes: usize) -> Self {
        Self {
            state: parking_lot::Mutex::new(PoolState {
                free: Vec::new(),
                created: 0,
                allocated: 0,
            }),
            slots,
            frame_bytes: None,
            alignment,
            max_bytes,
        }
    }

    /// Fixes the capacity to `slots` buffers of `frame_bytes` usable bytes.
    /// Called once at open, before any buffer exists.
    pub(super) fn configure(
        &mut self,
        slots: usize,
        frame_bytes: usize,
    ) -> Result<(), LiveIoError> {
        if slots == 0 || !frame_bytes.is_multiple_of(self.alignment) {
            return Err(LiveIoError::Invalid("invalid write pool geometry"));
        }
        let state = self.state.get_mut();
        if self.frame_bytes.is_some() || state.created != 0 || !state.free.is_empty() {
            return Err(LiveIoError::Invalid("write pool already in use"));
        }
        self.slots = slots;
        self.frame_bytes = Some(frame_bytes);
        Ok(())
    }

    /// Takes one buffer for a frame of `len` bytes, or reports `Full` without
    /// waiting. `len` must not exceed the configured frame; the caller checked
    /// the namespace geometry.
    pub(super) fn acquire(&self, len: usize) -> Result<Buffer, LiveIoError> {
        if len == 0 {
            return Err(LiveIoError::Invalid("empty write buffer"));
        }
        let mut state = self.state.lock();
        let Some(frame_bytes) = self.frame_bytes else {
            // Dynamic mode: exact-length buffers under the queue's byte budget.
            let charge = len
                .checked_add(self.alignment - 1)
                .ok_or(LiveIoError::Invalid("write buffer overflow"))?;
            if let Some(index) = state.free.iter().position(|b| b.data.len() == charge) {
                let mut buffer = state.free.swap_remove(index);
                buffer.len = len;
                return Ok(buffer);
            }
            while state
                .allocated
                .checked_add(charge)
                .is_none_or(|bytes| bytes > self.max_bytes)
            {
                let Some(buffer) = state.free.pop() else {
                    return Err(LiveIoError::Invalid("buffer capacity exhausted"));
                };
                state.allocated -= buffer.data.len();
            }
            state.allocated += charge;
            state.created += 1;
            // Charge the budget under the lock, then allocate without it.
            drop(state);
            let mut buffer = Buffer::new(len, self.alignment);
            buffer.len = len;
            return Ok(buffer);
        };
        if len > frame_bytes {
            return Err(LiveIoError::Invalid(
                "write exceeds the configured frame size",
            ));
        }
        if let Some(mut buffer) = state.free.pop() {
            buffer.len = len;
            return Ok(buffer);
        }
        if state.created >= self.slots {
            return Err(LiveIoError::Full);
        }
        state.created += 1;
        // Reserve the capacity slot under the lock, then allocate without it.
        drop(state);
        let mut buffer = Buffer::new(frame_bytes, self.alignment);
        buffer.len = len;
        Ok(buffer)
    }

    /// Returns a buffer whose device reference, if any, already retired.
    pub(super) fn release(&self, buffer: Buffer) {
        let mut state = self.state.lock();
        if let Some(frame_bytes) = self.frame_bytes {
            // A buffer of another size would let a later SQE read past its
            // allocation. Only `acquire` adds one, so this guards a bug.
            if buffer.data.len() != frame_bytes + self.alignment - 1
                || state.free.len() >= self.slots
            {
                return;
            }
        }
        state.free.push(buffer);
    }

    #[cfg(test)]
    pub(super) fn free_buffers(&self) -> usize {
        self.state.lock().free.len()
    }

    #[cfg(test)]
    pub(super) fn created_buffers(&self) -> usize {
        self.state.lock().created
    }
}

/// Owned, aligned DMA write buffer for one frame.
///
/// Taken from the queue's write pool by [`LiveIo::write_buffer`] and consumed by
/// [`Self::submit_write_buffer`]. The value owns its allocation and does not
/// borrow the queue, so one thread can fill it and the thread that owns the
/// queue can submit it. `DerefMut` exposes exactly the frame length that was
/// reserved, never the alignment slack.
pub struct LiveWriteBuffer {
    pub(super) buffer: Option<Buffer>,
    pub(super) pool: Arc<WritePool>,
}
impl std::ops::Deref for LiveWriteBuffer {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match &self.buffer {
            Some(buffer) => buffer.slice(),
            None => &[],
        }
    }
}
impl std::ops::DerefMut for LiveWriteBuffer {
    fn deref_mut(&mut self) -> &mut [u8] {
        match &mut self.buffer {
            Some(buffer) => buffer.slice_mut(),
            None => &mut [],
        }
    }
}
impl LiveWriteBuffer {
    /// Moves the aligned allocation into the queue until its terminal CQE. On
    /// every error path the queue returns it to the pool before returning.
    ///
    /// The queue must be the one that issued the buffer. A buffer submitted to
    /// another queue would be recycled into that queue's pool: the owner would
    /// lose its slot, and the receiver would hand out an allocation it never
    /// accounted for. The check runs before the buffer leaves this value, so a
    /// refused submission drops it back into its own pool.
    pub fn submit_write_buffer(
        mut self,
        io: &mut LiveIo,
        id: u64,
        offset: u64,
        sync: LiveWriteSync,
        deadline: Instant,
    ) -> Result<LiveSubmitOutcome, LiveIoError> {
        if !Arc::ptr_eq(&self.pool, &io.write_pool) {
            return Err(LiveIoError::Invalid(
                "write buffer belongs to another queue",
            ));
        }
        let Some(buffer) = self.buffer.take() else {
            return Err(LiveIoError::Invalid("write buffer missing"));
        };
        io.submit_write_buffer(buffer, id, offset, sync, deadline)
    }
}
impl Drop for LiveWriteBuffer {
    fn drop(&mut self) {
        if let Some(buffer) = self.buffer.take() {
            self.pool.release(buffer);
        }
    }
}

/// Where dropped member blocks go back to their queue. Owner of the receiving
/// end: the `LiveIo`. Capacity: one block per slot, and at most `max_bytes` of
/// block memory queued at once. Full policy: a block that exceeds either bound,
/// or arrives after the queue dropped, is freed by its dropper, so a drop never
/// blocks and the queue never holds more than its byte budget in returns.
pub(super) struct ReturnLane {
    pub(super) sender: mpsc::SyncSender<Buffer>,
    /// Bytes of blocks sent and not yet received. Relaxed: an independent
    /// counter; the blocks themselves are handed over by the channel, which
    /// orders a block's `fetch_add` before the receiver's `fetch_sub`.
    pub(super) queued_bytes: AtomicUsize,
    pub(super) max_bytes: usize,
}
impl ReturnLane {
    pub(super) fn give_back(&self, buffer: Buffer) {
        let len = buffer.data.len();
        let mut queued = self.queued_bytes.load(Ordering::Relaxed);
        for _ in 0..16 {
            let Some(next) = queued.checked_add(len).filter(|&n| n <= self.max_bytes) else {
                return;
            };
            match self.queued_bytes.compare_exchange_weak(
                queued,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    if self.sender.try_send(buffer).is_err() {
                        self.queued_bytes.fetch_sub(len, Ordering::Relaxed);
                    }
                    return;
                }
                Err(current) => queued = current,
            }
        }
        // Contended past the retry bound: freeing the block is always safe.
    }
}

/// Shared owner of one aligned read block. Every member is a slice of this
/// owner. The last slice returns the block, only after its terminal CQE.
pub(super) struct MemberBuffer {
    pub(super) buffer: Option<Buffer>,
    pub(super) lane: Arc<ReturnLane>,
}
impl AsRef<[u8]> for MemberBuffer {
    fn as_ref(&self) -> &[u8] {
        match &self.buffer {
            Some(buffer) => buffer.slice(),
            None => &[],
        }
    }
}
impl minibytes::BytesOwner for MemberBuffer {}
impl Drop for MemberBuffer {
    fn drop(&mut self) {
        if let Some(buffer) = self.buffer.take() {
            self.lane.give_back(buffer);
        }
    }
}
#[derive(Clone, Copy)]
pub(super) struct MemberSlice {
    pub(super) index: usize,
    pub(super) start: usize,
    pub(super) len: usize,
}
