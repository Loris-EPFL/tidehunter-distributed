//! What the tests of the read service reach inside [`DirectReads`].

use super::*;

impl DirectReads {
    pub(in super::super) fn live_archive_for_test(
        &self,
        epoch: u64,
    ) -> Option<crate::distributed::tcp::ClientLiveArchive> {
        let client = self.slab.hooks.client(0)?.lock();
        client.live_archive(epoch).cloned()
    }

    pub(in super::super) fn set_max_bytes_for_test(&self, bytes: usize) {
        self.slab.hooks.set_max_bytes(bytes);
    }

    /// Make the next resolve skip the snapshot and get `kind` from the owner
    /// control actor.
    pub(in super::super) fn arm_resolve_error_for_test(&self, node: usize, kind: io::ErrorKind) {
        self.owners[node]
            .send(
                ControlCommand::Hook(HookCommand::FailNextResolve { kind }),
                Instant::now() + Duration::from_secs(10),
            )
            .expect("read control actor takes the test command");
        self.slab
            .hooks
            .next_resolve_cold
            .store(true, Ordering::SeqCst);
    }

    /// Fill the mailbox of `node`'s stalled control actor: it holds one command
    /// waiting for the client lock and takes no more.
    pub(in super::super) fn fill_mailbox_for_test(&self, node: usize) {
        let owner = &self.owners[node];
        let far = Instant::now() + Duration::from_secs(10);
        let noop = || ControlCommand::Hook(HookCommand::Noop);
        owner
            .send(noop(), far)
            .expect("read control actor takes the test command");
        while !owner.mailbox.state.lock().queue.is_empty() {
            assert!(Instant::now() < far, "the actor takes the command");
            thread::yield_now();
        }
        while owner.send(noop(), Instant::now()).is_ok() {}
    }

    /// Make the next blocked answer of an owner meet a wake before it waits.
    pub(in super::super) fn wake_before_next_blocked_wait_for_test(&self) {
        self.slab
            .hooks
            .wake_before_blocked_wait
            .store(true, Ordering::SeqCst);
    }

    pub(in super::super) fn slept_blocked_waits_for_test(&self) -> usize {
        self.slab.hooks.slept_blocked_waits.load(Ordering::Relaxed)
    }

    pub(in super::super) fn wake_generation_for_test(&self, node: usize) -> u64 {
        self.owners[node].wait.generation()
    }

    pub(in super::super) fn resolves_sent_for_test(&self) -> usize {
        self.slab.hooks.resolves_sent.load(Ordering::Relaxed)
    }

    fn client_for_test(&self, node: usize) -> &Mutex<Client> {
        self.slab.hooks.client(node).expect("owner client")
    }

    /// Stall `node`'s control actor while the guard lives.
    pub(in super::super) fn stall_control_for_test(
        &self,
        node: usize,
    ) -> parking_lot::MutexGuard<'_, Client> {
        self.client_for_test(node).lock()
    }

    pub(in super::super) fn break_control_session_for_test(&self, node: usize) {
        self.client_for_test(node).lock().break_session_for_test();
        self.slab
            .hooks
            .next_resolve_cold
            .store(true, Ordering::SeqCst);
    }

    pub(in super::super) fn control_session_broken_for_test(&self, node: usize) -> bool {
        self.client_for_test(node).lock().is_broken()
    }

    /// Run `hook` on the ring of the next read before it submits.
    pub(in super::super) fn arm_next_ring_for_test(
        &self,
        hook: impl FnOnce(&mut LiveIo) + Send + 'static,
    ) {
        *self.slab.hooks.next_ring.lock() = Some(Box::new(hook));
    }

    /// Keep the reaper from progressing the rings it holds while `held`.
    pub(in super::super) fn hold_reaper_for_test(&self, held: bool) {
        self.slab.hooks.reaper_held.store(held, Ordering::SeqCst);
        let _ = crate::distributed::sys::signal_eventfd(self.reaper.wake.as_raw_fd());
    }

    pub(in super::super) fn arm_next_read_eio_exhausted_for_test(&self) {
        self.slab
            .hooks
            .next_eio_exhausted
            .store(true, Ordering::SeqCst);
    }

    /// Pause the next submitted read. It reports on the receiver and resumes on
    /// the sender: `true` abandons it to the reaper as timed out.
    pub(in super::super) fn pause_next_submitted_read_for_test(
        &self,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<bool>) {
        let (entered, paused) = mpsc::sync_channel(1);
        let (resume, resumed) = mpsc::sync_channel(1);
        *self.slab.hooks.submitted_pause.lock() = Some((entered, resumed));
        (paused, resume)
    }

    /// Most block bytes admitted calls held at once.
    pub(in super::super) fn peak_blocks_for_test(&self) -> usize {
        self.slab.hooks.peak_blocks.load(Ordering::Relaxed)
    }

    pub(in super::super) fn stop_polls_for_test(&self) -> usize {
        self.slab.hooks.stop_polls.load(Ordering::Acquire)
    }

    /// Parks the next read once it is counted and before it takes a ring.
    pub(in super::super) fn pause_next_read_entry(
        &self,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, parked) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.slab.hooks.entry_pause.lock() = Some((entered, released));
        (parked, resume)
    }

    pub(in super::super) fn checked_out_rings_for_test(&self) -> usize {
        let slots = self.slab.pool.slots();
        let mut free = Vec::with_capacity(slots);
        while let Some(slot) = self.slab.pool.try_checkout() {
            free.push(slot);
        }
        let held = slots - free.len();
        for slot in free {
            self.slab.pool.release(slot);
        }
        held
    }

    /// Rings of the pools.
    pub(in super::super) fn rings_for_test(&self) -> usize {
        self.slab.pool.slots()
    }

    /// Take every ring a read of `owner` may claim, as reads that do not end
    /// would, until the returned guard drops.
    pub(in super::super) fn hold_rings_for_test(&self, owner: Option<usize>) -> impl Drop + '_ {
        struct Held<'a>(&'a RingPools, Vec<usize>);
        impl Drop for Held<'_> {
            fn drop(&mut self) {
                for &slot in &self.1 {
                    self.0.release(slot);
                }
            }
        }
        let mut held = Held(&self.slab.pool, Vec::new());
        while let Claim::Ring(slot) = self.slab.pool.checkout(0, owner, Instant::now(), || false) {
            held.1.push(slot);
        }
        held
    }

    pub(in super::super) fn rings_created_for_test(&self) -> usize {
        self.slab.hooks.rings_created.load(Ordering::Relaxed)
    }

    /// Arm one completion result override on the ring of the next read.
    pub(in super::super) fn arm_next_completion_result_for_test(&self, result: i32) {
        self.slab.hooks.arm_completion(result);
    }

    /// Arm one `io_uring_enter` errno on the ring of the next read.
    pub(in super::super) fn arm_next_enter_result_for_test(&self, errno: i32) {
        self.slab.hooks.arm_enter(errno);
    }

    /// Break the pin session, as a timed-out pin request does, and resolve
    /// the next read through the control actor.
    pub(in super::super) fn break_pin_session_for_test(&self, node: usize) {
        if let Some(owner) = self.owners.get(node) {
            owner.pins.break_session_for_test();
        }
        self.slab
            .hooks
            .next_resolve_cold
            .store(true, Ordering::SeqCst);
    }

    pub(in super::super) fn lost_pin_sessions_for_test(&self, node: usize) -> u64 {
        self.owners
            .get(node)
            .map_or(0, |owner| owner.pins.lost_sessions())
    }

    /// Make the next read fail as a lost controller on every owner and fail
    /// its ring completion with exhausted EIO, so the direct path must evict
    /// the dead leases, reopen fresh grants and resume the same read.
    pub(in super::super) fn force_next_controller_loss_for_test(&self) -> Result<(), LocalDbError> {
        for owner in self.owners.iter() {
            let (reply, responses) = mpsc::sync_channel(1);
            owner
                .send(
                    ControlCommand::Hook(HookCommand::ForceControllerLost { reply }),
                    Instant::now() + Duration::from_secs(10),
                )
                .map_err(|_| LocalDbError::new("read control actor stopped"))?;
            if responses.recv_timeout(Duration::from_secs(10)).is_err() {
                return Err(LocalDbError::new("read control actor did not answer"));
            }
        }
        self.slab.hooks.arm_completion(-libc::EBADF);
        Ok(())
    }
}
