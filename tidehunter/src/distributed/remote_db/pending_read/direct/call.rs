//! One in-flight read call and what it holds until its completion.

use super::*;

/// One in-flight read call: its private ring, distinct file-slot references
/// and the gate bytes. `Drop` returns them or hands the ring to the
/// reaper if an operation is still outstanding, covering a panic or a thread
/// exit with leaked I/O.
pub(super) struct ActiveCall<'a, 'f> {
    direct: &'a DirectReads,
    slot: usize,
    ring: Option<Box<ReadRing>>,
    files: SmallVec<[(&'f Arc<FileSlot>, usize); 4]>,
    /// The call's gate bytes: kept across its retries, moved to the reaper
    /// with a ring that still writes its blocks.
    bytes: &'f mut Option<GateHold>,
    pub(super) blocks: BlockCount,
}

impl<'a, 'f> ActiveCall<'a, 'f> {
    pub(super) fn new(
        direct: &'a DirectReads,
        slot: usize,
        ring: Box<ReadRing>,
        bytes: &'f mut Option<GateHold>,
    ) -> Self {
        Self {
            direct,
            slot,
            ring: Some(ring),
            files: SmallVec::new(),
            bytes,
            blocks: Default::default(),
        }
    }

    fn record_stats(&mut self) {
        if let Some(ring) = self.ring.as_mut() {
            ring.record_stats(self.direct.slab.counters(self.slot));
        }
    }

    #[allow(
        clippy::expect_used,
        reason = "the ring stays Some from ActiveCall::new until finish or quarantine"
    )]
    pub(super) fn ring(&self) -> &LiveIo {
        &self.ring.as_ref().expect("active call ring").io
    }

    #[allow(
        clippy::expect_used,
        reason = "the ring stays Some from ActiveCall::new until finish or quarantine"
    )]
    pub(super) fn ring_mut(&mut self) -> &mut LiveIo {
        &mut self.ring.as_mut().expect("active call ring").io
    }

    /// Acquire one active reference per distinct file slot after admission.
    /// Returns `false` when a slot won retirement; every acquired reference
    /// is released with the same SeqCst notification rule before returning.
    pub(super) fn acquire_files(
        &mut self,
        distinct: &[(&'f Arc<FileSlot>, usize)],
    ) -> Result<bool, LocalDbError> {
        for &(slot, node) in distinct {
            match slot.try_acquire() {
                Ok(()) => self.files.push((slot, node)),
                Err(notify) => {
                    if notify && let Some(owner) = self.direct.owners.get(node) {
                        owner.mark_retire_pending();
                    }
                    self.release_files()?;
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Release every active file-slot reference. A `true` notification means
    /// this was the last reader of a deferred retirement; its owner control
    /// actor is unparked to finish the pin release.
    fn release_files(&mut self) -> Result<(), LocalDbError> {
        let mut failure = None;
        while let Some((slot, node)) = self.files.pop() {
            match slot.release() {
                Ok(true) => {
                    if let Some(owner) = self.direct.owners.get(node) {
                        owner.mark_retire_pending();
                    }
                }
                Ok(false) => {}
                Err(()) => {
                    let message = "file slot active reference underflow";
                    super::super::record_first_failure(
                        &self.direct.state.first_failure,
                        None,
                        None,
                        "read_credit",
                        &message,
                    );
                    self.direct.state.poison();
                    if failure.is_none() {
                        failure = Some(LocalDbError::new(message));
                    }
                }
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Return the ring and release every reference after a terminal CQE.
    ///
    /// A ring with an outstanding operation moves to the reaper with its
    /// file-slot references and admission charge intact: the kernel may still
    /// write those buffers and name those descriptors until the terminal CQE.
    pub(super) fn finish(mut self) -> Result<(), LocalDbError> {
        if let Some(ring) = self.ring.as_ref()
            && ring.io.outstanding() != 0
        {
            if let Some(ring) = self.ring.take() {
                self.quarantine_ring(ring);
            }
            return Ok(());
        }
        let release = self.release_files();
        self.blocks.release(&self.direct.slab.hooks);
        self.record_stats();
        if let Some(ring) = self.ring.take() {
            if ring.io.fatal() {
                self.direct.slab.discard(self.slot, ring);
            } else {
                debug_assert_eq!(ring.io.outstanding(), 0);
                self.direct.slab.put(self.slot, ring);
            }
        }
        release
    }

    /// End a call whose enter failed. With nothing in flight the ring is
    /// dropped here; otherwise the reaper takes it, submits what is still
    /// queued and waits for the completions. The failure belongs to this read.
    pub(super) fn fail_after_enter(mut self, error: &io::Error) -> LocalDbError {
        self.direct.state.note_read_error();
        let kind = error.kind();
        let message = format!("live read ring enter: {error}");
        if self.ring_mut().abandon_unsubmitted() {
            let _ = self.finish();
        } else {
            self.quarantine();
        }
        LocalDbError::with_kind(kind, message)
    }

    /// Move the ring, file-slot references and gate bytes to the
    /// reaper. The terminal CQE releases them later.
    pub(super) fn quarantine(&mut self) {
        let Some(ring) = self.ring.take() else {
            return;
        };
        self.quarantine_ring(ring);
    }

    fn quarantine_ring(&mut self, mut ring: Box<ReadRing>) {
        ring.record_stats(self.direct.slab.counters(self.slot));
        // The reaper outlives the call, so it takes its own references.
        let stalled_before = ring.io.stalled();
        let job = QuarantineJob {
            slot: self.slot,
            ring,
            files: self
                .files
                .drain(..)
                .map(|(slot, node)| (Arc::clone(slot), node))
                .collect(),
            bytes: self.bytes.take(),
            drain_deadline: Instant::now() + DRAIN_TIMEOUT,
            stalled_before,
        };
        self.direct.reaper.push(job);
    }
}

impl Drop for ActiveCall<'_, '_> {
    fn drop(&mut self) {
        self.record_stats();
        if let Some(ring) = self.ring.take() {
            if ring.io.outstanding() > 0 {
                self.quarantine_ring(ring);
            } else {
                let _ = self.release_files();
                self.blocks.release(&self.direct.slab.hooks);
                if ring.io.fatal() {
                    self.direct.slab.discard(self.slot, ring);
                } else {
                    self.direct.slab.put(self.slot, ring);
                }
            }
        } else {
            let _ = self.release_files();
            self.blocks.release(&self.direct.slab.hooks);
        }
    }
}
