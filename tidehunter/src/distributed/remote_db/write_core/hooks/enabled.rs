use super::super::core::{PublisherState, WriteCore};
use super::super::sequencer::{Slot, SlotData};
use crate::distributed::remote_db::concurrent::OwnerCharge;
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::Client;
use parking_lot::{Mutex, MutexGuard};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Weak, mpsc};
use std::time::{Duration, Instant};

/// Sends once, then waits for the resume.
type Rendezvous = (mpsc::SyncSender<()>, mpsc::Receiver<()>);

/// Sends the keyspace and first reduced key, then waits for the resume signal.
type RelocationCopyPause = (
    mpsc::SyncSender<(crate::key_shape::KeySpace, Option<minibytes::Bytes>)>,
    mpsc::Receiver<()>,
);

/// Parks at a taken one-shot rendezvous. A dropped resume sender also unblocks.
fn pause(hook: Option<Rendezvous>) {
    if let Some((entered, resume)) = hook {
        let _ = entered.try_send(());
        let _ = resume.recv();
    }
}

#[derive(Default)]
pub(crate) struct TestHooks {
    pub after_grant: Option<Rendezvous>,
    /// One-shot: between a segment's draws and its slot initialisation.
    pub before_initialise: Option<Rendezvous>,
    pub before_preparation: Option<Rendezvous>,
    /// One-shot: the encoding of this sequence fails.
    pub fail_prepared_sequence: Option<u64>,
    /// Sent once by the first drain, or acknowledged write, that is about to
    /// wait for the published prefix.
    pub drain_wait_entered: Option<mpsc::SyncSender<()>>,
    pub panic_after_concurrent_admissions: Option<u64>,
    pub skip_shutdown_checkpoint: bool,
    pub before_publish: Option<Rendezvous>,
    /// Published batches whose read-cache warm, or `DropCells` eviction, is done.
    pub warmed_batches: u64,
    /// Parks the publication actor at the top of its service loop, once.
    pub actor_pause: Option<Rendezvous>,
    pub before_release: Option<Rendezvous>,
    /// Pauses after a caller observes its handoff and before it consumes or
    /// claims the slot.
    pub before_handoff_claim: Option<Rendezvous>,
    /// Panics in the caller wait after the handoff is visible.
    pub panic_before_handoff_claim: bool,
    /// Pauses with the post-insert slot guard held, before publish.
    pub pause_before_published_check: Option<Rendezvous>,
    /// Pauses after terminal capture, before its charge token drops.
    pub before_terminal_drop: Option<Rendezvous>,
    /// Pauses after READY/enqueue and before the owning wait.
    pub before_wait: Option<Rendezvous>,
    /// Parks the write of the confirmed versions of a fail-stop.
    pub before_confirmed_mark: Option<Rendezvous>,
    /// Panics after the Published install, before dependent dispatch.
    pub panic_after_published: Option<u64>,
    /// Leaves this durable sequence unpublished until cleared.
    pub hold_publication: Option<u64>,
    /// Holds every sequence above this one back from publication.
    pub hold_publication_above: Option<u64>,
    pub fail_publication: Option<u64>,
    /// Panics while publishing this sequence, after its claim.
    pub panic_publication: Option<u64>,
    /// Panics under the slot guard immediately after the caller claim wins,
    /// before the payload is taken. The armed `ApplyGuard` must fail-stop
    /// after the slot guard drops.
    pub panic_after_claim: Option<u64>,
    /// Pauses after a caller won its claim and before it inserts.
    pub pause_after_claim: Option<Rendezvous>,
    /// Fails the cache warm after this sequence installed Published.
    pub fail_warm_published: Option<u64>,
    /// Panics after the Published CAS and before the outcome install.
    pub panic_after_published_transition: Option<u64>,
    /// Panics with the terminal charge in its token, before the drop.
    pub panic_before_terminal_drop: Option<u64>,
    /// Every terminal charge returned, as `(owner, batches)`.
    pub terminal_returns: Vec<(usize, usize)>,
    /// Panics once between a sequence's allocation and its slot metadata.
    pub panic_in_allocation: bool,
    /// The bound of a stop's waits, instead of `config.timeout`.
    pub stop_timeout: Option<Duration>,
    /// Outcome waits of owning callers, entered and woken.
    pub caller_parks: usize,
    pub caller_wakes: usize,
    /// Suppresses the backlog wakes of a publication so the tracker sleeps.
    /// The write path's ring-occupancy pre-wake and the cold-consumer wakes
    /// still fire: slot reuse must not deadlock on a sleeping tracker.
    pub suppress_backlog_wakes: bool,
    /// One-shot: the next caller's resolution deadline is already expired, so a
    /// held resolution times that caller out without a real delay.
    pub expire_next_write_deadline: bool,
    /// Sends the keyspace and key of the first copy of a chunk, then parks
    /// before its re-point.
    pub relocation_copy_pause: Option<RelocationCopyPause>,
    /// Damages the first value of the next relocation chunk after its source
    /// read verified it.
    pub relocation_damage_copy: bool,
    /// Bound of the survivors a stripe lists for log order; zero copies every
    /// stripe in key order.
    pub relocation_list_limit: Option<usize>,
    /// One-shot: a stripe's list loses one survivor, as if the walk had not met
    /// it.
    pub relocation_forget_survivor: bool,
    /// The most value bytes one relocation copy chunk held.
    pub relocation_largest_chunk: usize,
    /// Parks the shutdown snapshot: sends on the first, waits on the second.
    pub checkpoint_pause: Option<Rendezvous>,
    /// Fails the shutdown snapshot before it stores anything.
    pub checkpoint_interruption: Option<usize>,
    /// Parks a shutdown that stopped the publisher and the reads, before it
    /// closes the writers.
    pub writer_close_pause: Option<Rendezvous>,
    /// Fails a relocation pass after its covering store and its callback-start
    /// adoption, before any physical pruning: the crash boundary between the
    /// durable relocation capture and the owner-file retirement.
    pub relocation_prune_interruption: bool,
    /// Fails a relocation pass after a completed stripe's retirement and before
    /// the next stripe copies.
    pub relocation_stripe_interruption: bool,
    /// Makes retirement treat every serving-stream inventory page as unstable.
    pub retirement_unstable_inventory: bool,
    /// Fails one kind of exchange of the maintenance sessions, or a relocation
    /// copy write.
    pub owner_fault: Option<std::sync::Arc<crate::distributed::tcp::OwnerFault>>,
}

#[derive(Default)]
pub(crate) struct CoreHooks(Mutex<TestHooks>);

impl Deref for CoreHooks {
    type Target = Mutex<TestHooks>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl CoreHooks {
    pub(crate) fn expire_write_deadline(&self, deadline: Instant, submitted: Instant) -> Instant {
        // Already expired: the resolution wait fails at its first predicate
        // check, which is how a real deadline behaves once it passes.
        if std::mem::take(&mut self.lock().expire_next_write_deadline) {
            submitted
        } else {
            deadline
        }
    }

    pub(crate) fn before_wait(&self) {
        let hook = self.lock().before_wait.take();
        pause(hook);
    }

    pub(crate) fn before_release(&self) {
        let hook = self.lock().before_release.take();
        pause(hook);
    }

    pub(crate) fn pinned_owners(&self) -> Option<(usize, usize)> {
        super::super::write::owner_pin::next_pinned()
    }

    pub(crate) fn after_grant(&self, timeout: Duration) -> Result<(), LocalDbError> {
        let hook = self.lock().after_grant.take();
        if let Some((entered, resume)) = hook {
            let _ = entered.try_send(());
            resume
                .recv_timeout(timeout)
                .map_err(|_| LocalDbError::new("write allocation test pause disconnected"))?;
        }
        Ok(())
    }

    pub(crate) fn before_initialise(&self) {
        let hook = self.lock().before_initialise.take();
        pause(hook);
    }

    pub(crate) fn after_initialise(&self) {
        assert!(
            !std::mem::take(&mut self.lock().panic_in_allocation),
            "injected allocation panic"
        );
    }

    pub(crate) fn before_preparation(
        &self,
        timeout: Duration,
        admitted: impl FnOnce() -> u64,
    ) -> Result<(), LocalDbError> {
        let (hook, panic_after) = {
            let mut hooks = self.lock();
            (
                hooks.before_preparation.take(),
                hooks.panic_after_concurrent_admissions,
            )
        };
        if let Some((entered, resume)) = hook {
            let _ = entered.try_send(());
            resume
                .recv_timeout(timeout)
                .map_err(|_| LocalDbError::new("write encoding test pause disconnected"))?;
        }
        if panic_after.is_some_and(|limit| admitted() >= limit) {
            panic!("injected caller allocation panic");
        }
        Ok(())
    }

    pub(crate) fn encoding(&self, sequence: u64) -> Result<(), LocalDbError> {
        let failed = self
            .lock()
            .fail_prepared_sequence
            .take_if(|target| *target == sequence)
            .is_some();
        if failed {
            return Err(LocalDbError::new("injected caller encoding failure"));
        }
        Ok(())
    }

    pub(in crate::distributed::remote_db) fn drain_waits(&self, core: &WriteCore, next: u64) {
        if !core.floor.covers(next) {
            let entered = self.lock().drain_wait_entered.take();
            if let Some(entered) = entered {
                let _ = entered.try_send(());
            }
        }
    }

    pub(crate) fn stop_timeout(&self) -> Option<Duration> {
        self.lock().stop_timeout
    }

    pub(crate) fn skip_shutdown_checkpoint(&self) -> bool {
        std::mem::take(&mut self.lock().skip_shutdown_checkpoint)
    }

    /// Parks at the shutdown snapshot; an error stands in for the snapshot (a
    /// crash between the drain and the region).
    pub(crate) fn shutdown_checkpoint(&self) -> Option<LocalDbError> {
        let (hook, interruption) = {
            let mut hooks = self.lock();
            (
                hooks.checkpoint_pause.take(),
                hooks.checkpoint_interruption.take(),
            )
        };
        if let Some((entered, resume)) = hook {
            let _ = entered.send(());
            let _ = resume.recv();
        }
        interruption.map(|_| LocalDbError::new("injected shutdown snapshot interruption"))
    }

    pub(crate) fn before_writer_close(&self) {
        let hook = self.lock().writer_close_pause.take();
        if let Some((entered, resume)) = hook {
            let _ = entered.send(());
            let _ = resume.recv();
        }
    }

    pub(crate) fn before_publish(&self) {
        let hook = self.lock().before_publish.take();
        pause(hook);
    }

    /// Runs the hooks of a handed-off slot, without the slot lock.
    pub(in crate::distributed::remote_db::write_core) fn handoff_wait(&self, slot: &Slot) {
        if !slot.turn_ready.load(Ordering::Acquire) {
            return;
        }
        let (panic_here, hook) = {
            let mut hooks = self.lock();
            let panic_here = std::mem::take(&mut hooks.panic_before_handoff_claim);
            let hook = if panic_here {
                None
            } else {
                hooks.before_handoff_claim.take()
            };
            (panic_here, hook)
        };
        if panic_here {
            panic!("injected caller wait panic");
        }
        pause(hook);
    }

    pub(crate) fn publication_held(&self, sequence: u64) -> bool {
        let hooks = self.lock();
        hooks.hold_publication == Some(sequence)
            || hooks
                .hold_publication_above
                .is_some_and(|floor| sequence > floor)
    }

    pub(crate) fn terminal_return(&self, owner: &OwnerCharge) {
        self.lock()
            .terminal_returns
            .push((owner.owner, owner.batches));
    }

    pub(crate) fn before_confirmed_mark(&self) -> impl Fn() + Clone + Send + 'static {
        let hook = std::sync::Arc::new(Mutex::new(self.lock().before_confirmed_mark.take()));
        move || pause(hook.lock().take())
    }

    pub(crate) fn claim_won(&self, sequence: u64) {
        let panic_here = self
            .lock()
            .panic_after_claim
            .take_if(|target| *target == sequence)
            .is_some();
        assert!(!panic_here, "injected claim panic");
    }

    pub(crate) fn before_apply(&self) {
        let hook = self.lock().pause_after_claim.take();
        pause(hook);
    }

    pub(crate) fn publication_starts(&self, sequence: u64) -> Result<(), LocalDbError> {
        crate::failpoints::write_model::boundary("publication_before");
        if self.lock().fail_publication == Some(sequence) {
            return Err(LocalDbError::new("injected publication callback failure"));
        }
        let panic_here = self.lock().panic_publication == Some(sequence);
        if panic_here {
            panic!("injected publication callback panic");
        }
        Ok(())
    }

    pub(crate) fn publication_inserted(&self) {
        crate::failpoints::write_model::boundary("publication_after");
    }

    pub(crate) fn before_published_check(&self) {
        let hook = self.lock().pause_before_published_check.take();
        pause(hook);
    }

    pub(crate) fn published_transition(&self, sequence: u64) {
        let panic_here = {
            let mut hooks = self.lock();
            let panic_here = hooks.panic_after_published_transition == Some(sequence);
            if panic_here {
                hooks.panic_after_published_transition = None;
            }
            panic_here
        };
        if panic_here {
            panic!("injected post-Published transition panic");
        }
    }

    /// Between the outcome install and the drop of the terminal charge.
    pub(crate) fn terminal_captured(&self, sequence: u64) {
        let hook = self.lock().before_terminal_drop.take();
        pause(hook);
        let panic_here = self
            .lock()
            .panic_before_terminal_drop
            .take_if(|target| *target == sequence)
            .is_some();
        assert!(!panic_here, "injected panic before the charge drop");
        if self.lock().panic_after_published == Some(sequence) {
            panic!("injected post-publication panic");
        }
    }

    pub(crate) fn suppress_backlog_wakes(&self) -> bool {
        self.lock().suppress_backlog_wakes
    }

    pub(crate) fn caller_parks(&self) {
        self.lock().caller_parks += 1;
    }

    pub(in crate::distributed::remote_db::write_core) fn caller_woke(
        &self,
        data: &mut MutexGuard<'_, SlotData>,
        slot: &Slot,
    ) {
        self.lock().caller_wakes += 1;
        // The handoff hooks run without the slot lock.
        MutexGuard::unlocked(data, || self.handoff_wait(slot));
    }

    pub(crate) fn warm(&self, sequence: u64) -> Result<(), LocalDbError> {
        if self.lock().fail_warm_published == Some(sequence) {
            return Err(LocalDbError::new("injected cache warm failure"));
        }
        Ok(())
    }

    pub(crate) fn warmed(&self) {
        self.lock().warmed_batches += 1;
    }
}

/// The publication actor received a control message and has consumed nothing.
pub(in crate::distributed::remote_db) fn actor_woke(core: &Weak<WriteCore>) {
    let hook = core
        .upgrade()
        .and_then(|core| core.test_hooks.lock().actor_pause.take());
    pause(hook);
}

/// The worker is about to wait for an adoption reply.
pub(crate) fn adoption_wait(client: &mut Client) {
    if client.leased_flights_in_flight() != 0 {
        client.leased_test_note_flight_adoption_wait();
    }
}

/// Exact membership of every formed group, in formation order, and the most
/// that were outstanding at once.
#[derive(Default)]
pub(crate) struct FormedGroups(Mutex<Vec<Vec<u64>>>, AtomicUsize);

impl FormedGroups {
    pub(crate) fn record(&self, sequences: &[u64], outstanding: usize) {
        self.0.lock().push(sequences.to_vec());
        // Relaxed: a test reads it after the drain it observed.
        self.1.fetch_max(outstanding, Ordering::Relaxed);
    }

    pub(crate) fn peak(&self) -> usize {
        self.1.load(Ordering::Relaxed)
    }
}

/// Whether the worker's extent queue was full.
#[derive(Default)]
pub(crate) struct ExtentMerges(AtomicBool);

impl ExtentMerges {
    pub(crate) fn record(&self, span: u64) {
        if span > 1 {
            // Relaxed: a test reads it after the writes it observed.
            self.0.store(true, Ordering::Relaxed);
        }
    }

    pub(crate) fn seen(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

impl Deref for FormedGroups {
    type Target = Mutex<Vec<Vec<u64>>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Tells a test that a thread reached a wait.
#[derive(Default)]
pub(crate) struct Probe(Mutex<Option<mpsc::SyncSender<()>>>);

impl Probe {
    pub(crate) fn fire(&self) {
        if let Some(entered) = self.0.lock().take() {
            let _ = entered.try_send(());
        }
    }
}

impl Deref for Probe {
    type Target = Mutex<Option<mpsc::SyncSender<()>>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// A test's observation or edit of the publication state, served by the actor
/// like any other request.
pub(crate) struct TestRequest {
    pub(in crate::distributed::remote_db) apply: Box<dyn FnOnce(&mut PublisherState) + Send>,
    pub(in crate::distributed::remote_db) reply: mpsc::SyncSender<()>,
}

impl TestRequest {
    pub(in crate::distributed::remote_db) fn serve(self, state: &mut PublisherState) {
        (self.apply)(state);
        let _ = self.reply.send(());
    }
}
