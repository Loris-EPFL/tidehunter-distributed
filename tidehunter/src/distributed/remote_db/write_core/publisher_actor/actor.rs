//! The tracker thread: waits, serves the cold control requests and runs one
//! pass per wake.

use super::super::super::{AuthorityManifest, LocalDbError};
use super::super::core::{PublisherState, WriteCore};
use super::super::hooks;
use super::tracker::{TrackerOutcome, advance_cursor, tracker_pass};
use super::{
    CONTROL_CAPACITY, CallbackStartSet, CaptureView, ControlMsg, FencingSnapshot,
    PARK_STATE_INDEFINITELY, PARK_STATE_LINGERING, PublisherShared,
};
use crate::distributed::types::BatchVersion;
use smallvec::SmallVec;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak, mpsc};
use std::thread;
use std::time::{Duration, Instant};

/// Marks the actor as exited, on the normal return and on unwinding out of
/// `run`. Declared in `run`, so it drops before the channels do: a caller that
/// sees the channel disconnect also sees `exited`.
struct ExitGuard(Arc<PublisherShared>);

impl Drop for ExitGuard {
    fn drop(&mut self) {
        // Release confirms the exit to a caller that may install outcomes
        // locally.
        self.0.exited.store(true, Ordering::Release);
    }
}

/// What the actor's wait returned.
enum ControlWait {
    /// A control message, or the synthetic wake of a publication that landed
    /// while the actor committed to its park.
    Message(ControlMsg),
    /// Every control sender dropped.
    Closed,
}

pub(super) struct PublisherActor {
    /// The database the actor publishes into. Weak, so the actor never keeps its
    /// own owner alive: an owner that drops stops and joins this thread.
    pub(super) core: Weak<WriteCore>,
    pub(super) shared: Arc<PublisherShared>,
}

impl PublisherActor {
    /// The service loop. Every wait is a bounded spin followed by the blocking
    /// receive of the control channel (a coalescing wake), so it is bounded by
    /// the configured timeout and exits on the shutdown flag.
    pub(super) fn run(self, control: mpsc::Receiver<ControlMsg>, mut state: PublisherState) {
        // Every way out of this function, panic included, confirms the exit.
        let _exit = ExitGuard(Arc::clone(&self.shared));
        loop {
            if self.shared.shut.load(Ordering::Acquire) {
                // A stop that reached the flag: drain what is left, then exit.
                self.drain_and_stop(None, &mut state);
                break;
            }
            let mut drained: SmallVec<[ControlMsg; 8]> = SmallVec::new();
            match self.wait_control(&control) {
                ControlWait::Message(message) => drained.push(message),
                // Every control sender dropped: the owner is gone.
                ControlWait::Closed => break,
            }
            hooks::actor_woke(&self.core);
            while drained.len() < CONTROL_CAPACITY {
                match control.try_recv() {
                    Ok(message) => drained.push(message),
                    Err(_) => break,
                }
            }
            let mut stop = None;
            let mut failed = None;
            let mut capture_replies = Vec::new();
            // `drain` leaves the inline array where it is; iterating by value
            // would move all of it.
            for message in drained.drain(..) {
                match message {
                    ControlMsg::Wake => {}
                    ControlMsg::Capture { reply } => {
                        // Answered after this turn's tracker pass (see
                        // capture_replies below), so the checkpoint sees the
                        // cut it advanced.
                        capture_replies.push(reply);
                    }
                    ControlMsg::Manifest { reply } => {
                        let _ = reply.send(state.manifest.clone());
                    }
                    ControlMsg::PrepareCallbackStarts { proposed, reply } => {
                        let _ = reply.send(prepare_callback_starts(&self.core, &state, &proposed));
                    }
                    ControlMsg::InstallCallbackStarts {
                        merged,
                        manifest,
                        reply,
                    } => {
                        let _ = reply.send(install_callback_starts(&mut state, merged, *manifest));
                    }
                    ControlMsg::TrimCommit { generation, reply } => {
                        let trimmed = trim_commit(&mut state, generation);
                        // The harvesters admit against the ArcSwap snapshot;
                        // a trim changes the retained generations and the
                        // position bound, so swap it in (cold path).
                        self.shared.epochs.store(Arc::new(FencingSnapshot {
                            retained_epochs: state.retained_epochs.clone(),
                            positions: state.positions.clone(),
                        }));
                        let _ = reply.send(trimmed);
                    }
                    ControlMsg::ClearTrimIntent { generation, reply } => {
                        let _ = reply.send(clear_trim_intent(&mut state, generation));
                    }
                    ControlMsg::Fail { reply } => {
                        failed = Some(reply);
                    }
                    ControlMsg::Stop { reply } => {
                        stop = Some(reply);
                    }
                    ControlMsg::Test(request) => request.serve(&mut state),
                }
            }
            if let Some(reply) = failed {
                self.finish_failure();
                let _ = reply.send(());
            }
            if let Some(reply) = stop {
                self.drain_and_stop(Some(reply), &mut state);
                break;
            }
            // A sticky failure is serviced here and nowhere else: between
            // passes, never inside one, so exactly one thread writes outcomes.
            if self.shared.fail_requested.swap(false, Ordering::AcqRel) {
                self.finish_failure();
                continue;
            }
            // The harvesters published on their own threads and woke this
            // tracker with a coalescing `Wake`; this pass only advances the
            // global state.
            if let Some(core) = self.core.upgrade() {
                let from = state.published_next;
                // Baseline the publication counter for the linger park before
                // the pass scans: any publish landing during or after the pass
                // leaves published_seq above this, so the park wakes for it
                // instead of a backlog snapshot absorbing it.
                self.shared.seq_at_pass_start.store(
                    self.shared.published_seq.load(Ordering::SeqCst),
                    Ordering::SeqCst,
                );
                let TrackerOutcome { result, credits } =
                    tracker_pass(&self.shared, &core, &mut state);
                // The end-of-pass order: the durable cut, the applied cut,
                // then the floor. Release: a caller that observes the floor
                // with `Acquire` returns without any lock, so the state writes
                // above are visible to it.
                if result.is_ok() {
                    if let Some(cut) = core.durable_cut.get() {
                        cut.published(state.published_next);
                    }
                    core.table.advance_applied(BatchVersion {
                        epoch: core.epoch,
                        sequence: state.published_next,
                    });
                    self.shared.floor.advance(from, state.published_next);
                }
                // Slot credits leave the admission budget after the pass body;
                // a release error fail-stops.
                if let Err(error) = core.admission.return_slots(credits) {
                    core.begin_failure(&error);
                    core.finish_failure();
                }
                if let Err(error) = result {
                    core.begin_failure(&error);
                    core.finish_failure();
                }
                // Evidence: tracker lag (the sequencer window above the
                // cursor).
                if let Some(counters) = &self.shared.counters {
                    counters.record_tracker_lag(
                        core.sequencer.next().saturating_sub(state.published_next),
                    );
                }
            }
            // The Capture replies deferred in the drain loop are answered here,
            // after this turn's tracker pass, so a checkpoint records the cut
            // the pass advanced.
            for reply in capture_replies {
                let _ = reply.send(capture(&state));
            }
        }
        // The owner is gone or stopped: nothing else can be published.
        self.shared.floor.fail();
    }

    /// Waits for one control message: a timed linger park first, then a
    /// blocking park. After a pass that left the backlog empty the tracker parks with the
    /// linger timeout rather than blocking immediately, so a lone write on an
    /// idle database is crossed within about the window with no waiter
    /// registered. Only a linger window with no new publication commits to the
    /// indefinite park, which the harvester's CAS then wakes exactly once. Zero
    /// linger keeps the single blocking receive, which is counted as a park.
    fn wait_control(&self, control: &mpsc::Receiver<ControlMsg>) -> ControlWait {
        // A timed park bounds floor/cut/checkpoint staleness without a
        // per-write wake. The park-state stores and loads below and the
        // harvester's published_seq-increment/CAS form a Dekker pair under one
        // SeqCst total order (see the `park_state` field comment).
        if !self.shared.linger.is_zero() {
            self.shared
                .park_state
                .store(PARK_STATE_LINGERING, Ordering::SeqCst);
            match control.recv_timeout(self.shared.linger) {
                Ok(message) => return ControlWait::Message(message),
                Err(mpsc::RecvTimeoutError::Disconnected) => return ControlWait::Closed,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    // Publish the park decision (SeqCst store) before the
                    // published_seq load: a harvester that publishes after
                    // this store always observes PARKED_INDEFINITELY and wakes
                    // the tracker (Rustonomicon, happens-before). Compare the
                    // monotonic publication counter against the value
                    // baselined before the last pass: any publish since then
                    // differs, so it is never absorbed. A hole no pass can
                    // cross stops the spinning once the re-baselined pass sets
                    // seq_at_pass_start to the current value; the CAS wake
                    // still fires on the next publish after an indefinite park.
                    self.shared
                        .park_state
                        .store(PARK_STATE_INDEFINITELY, Ordering::SeqCst);
                    if self.shared.published_seq.load(Ordering::SeqCst)
                        != self.shared.seq_at_pass_start.load(Ordering::SeqCst)
                    {
                        // New work since the last pass: process it instead of
                        // parking. The synthetic Wake is a no-op in the drain
                        // loop but drives the tracker pass below.
                        self.shared
                            .park_state
                            .store(PARK_STATE_LINGERING, Ordering::SeqCst);
                        return ControlWait::Message(ControlMsg::Wake);
                    }
                }
            }
        }
        if let Some(counters) = &self.shared.counters {
            counters.record_actor_park();
        }
        match control.recv() {
            Ok(message) => {
                // Woken from the indefinite park by anything: reset the state
                // so the "wake at most once per park" invariant holds and a
                // publish during the following pass does not needlessly
                // CAS-wake an already-running tracker.
                self.shared
                    .park_state
                    .store(PARK_STATE_LINGERING, Ordering::SeqCst);
                ControlWait::Message(message)
            }
            Err(_) => ControlWait::Closed,
        }
    }

    fn finish_failure(&self) {
        if let Some(core) = self.core.upgrade() {
            core.finish_failure();
        } else {
            // The owner is gone, so nothing waits on it any more; still wake a
            // leftover floor waiter so it cannot sit out its deadline.
            self.shared.floor.fail();
        }
    }

    /// The shutdown drain: publish everything still durable, then fail the
    /// floor so a leftover waiter cannot hang, reply and exit.
    fn drain_and_stop(&self, reply: Option<mpsc::SyncSender<()>>, state: &mut PublisherState) {
        // Bounded quiescence: wait (configured timeout) for every harvester
        // that entered `publish_one` to finish, then cross the resolved
        // prefix once so the stop reply owes a finalized state. A harvester
        // that outlives the bound is answered by the failed floor below, as
        // any unresolved caller is.
        if let Some(core) = self.core.upgrade() {
            let deadline = Instant::now() + core.stop_timeout();
            let expired = loop {
                // Harvesters first: a harvester raises the handoff count
                // before it releases its own, so this order never sees both
                // zero while a handoff is owed.
                if self.shared.harvesters_in_flight.load(Ordering::Acquire) == 0
                    && self.shared.handoff_in_flight.load(Ordering::Acquire) == 0
                {
                    break false;
                }
                if Instant::now() >= deadline {
                    break true;
                }
                thread::park_timeout(Duration::from_micros(100));
            };
            if expired {
                let error = LocalDbError::new("publication quiescence stop bound expired");
                core.begin_failure(&error);
                core.finish_failure();
            }
            let mut credits = 0usize;
            // Best-effort: the floor below releases any leftover waiter.
            let _ = advance_cursor(&core, state, &mut credits, &self.shared.crossed);
            let _ = core.admission.return_slots(credits);
        }
        if self.shared.fail_requested.swap(false, Ordering::AcqRel) {
            self.finish_failure();
        }
        // Batches that arrive after the shutdown checkpoint only make the
        // in-memory state newer than the stored region, which replay covers.
        self.shared.floor.fail();
        if let Some(reply) = reply {
            let _ = reply.send(());
        }
    }
}

fn capture(state: &PublisherState) -> CaptureView {
    CaptureView {
        positions: state.positions.clone(),
        callback_starts: state.callback_starts.clone(),
        manifest: state.manifest.clone(),
        retained_epochs: state.retained_epochs.clone(),
        published_next: state.published_next,
    }
}

fn prepare_callback_starts(
    core: &Weak<WriteCore>,
    state: &PublisherState,
    proposed: &CallbackStartSet,
) -> Result<Option<(AuthorityManifest, CallbackStartSet)>, LocalDbError> {
    let Some(core) = core.upgrade() else {
        return Err(LocalDbError::new("publication actor lost its owner"));
    };
    let merged = super::super::super::relocation::merge_callback_starts(
        &state.callback_starts,
        proposed,
        &state.retained_epochs,
        &core.partition_indexes,
        core.config.storage.wal_file_bytes,
    )?;
    if merged == state.callback_starts {
        return Ok(None);
    }
    let mut manifest = state.manifest.clone();
    manifest.callback_starts = super::super::super::callback_starts::to_manifest(&merged);
    Ok(Some((manifest, merged)))
}

fn install_callback_starts(
    state: &mut PublisherState,
    merged: BTreeMap<(u32, u64), u64>,
    manifest: AuthorityManifest,
) -> Result<(), LocalDbError> {
    // Monotone: a stream the state does not know yet is a first adoption and
    // may enter at any aligned offset; a stream it already knows may only
    // rise, because installing a smaller start would un-adopt a copied
    // prefix. `merged` is a superset of the starts the prepare observed, so
    // the only key that can be absent here is a new one.
    if let Some(((partition, generation), from, adopted)) =
        merged.iter().find_map(|(key, &from)| {
            let old = state.callback_starts.get(key)?;
            (from < *old).then_some((*key, from, *old))
        })
    {
        return Err(LocalDbError::new(format!(
            "callback-start install would lower an adopted start: stream \
             ({partition}, {generation}) from {from}, adopted {adopted}"
        )));
    }
    state.manifest.callback_starts = manifest.callback_starts;
    state.callback_starts = merged;
    Ok(())
}

fn trim_commit(
    state: &mut PublisherState,
    generation: u64,
) -> Result<AuthorityManifest, LocalDbError> {
    for streams in state.retained_epochs.iter_mut() {
        streams.retain(|stream| *stream != generation);
    }
    state
        .positions
        .retain(|(_, stream), _| *stream != generation);
    state
        .callback_starts
        .retain(|(_, stream), _| *stream != generation);
    state
        .manifest
        .generations
        .retain(|entry| entry.generation != generation);
    state.manifest.trim_pending = Some(generation);
    Ok(state.manifest.clone())
}

fn clear_trim_intent(
    state: &mut PublisherState,
    generation: u64,
) -> Result<AuthorityManifest, LocalDbError> {
    if state.manifest.trim_pending != Some(generation) {
        return Err(LocalDbError::new("authority trim intent changed"));
    }
    state.manifest.trim_pending = None;
    Ok(state.manifest.clone())
}
