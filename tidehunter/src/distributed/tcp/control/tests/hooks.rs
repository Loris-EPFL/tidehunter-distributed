//! Test form of the control owner's hooks: pauses, injected failures,
//! counters and records that the tests of this module arm and read.

use super::super::*;
use crate::distributed::storage::{LiveTestLeaseTiming, PartitionLog};
use std::sync::atomic::AtomicU64;

/// Pause on an admitted live-extent control, with its request kind code.
pub(in crate::distributed::tcp) type AdoptPause = Arc<dyn Fn(u8) + Send + Sync>;

/// Sink of the control request log lines, called once per logged line so a
/// test observes the lines without reading stderr.
pub(in crate::distributed::tcp) type ControlLogSink = Arc<dyn Fn(&str) + Send + Sync>;

type Once = Mutex<Option<Box<dyn FnOnce() + Send>>>;

fn run_once(hook: &Once) {
    // Take in its own statement: the hook runs off its lock.
    let hook = hook.lock().take();
    if let Some(hook) = hook {
        hook();
    }
}

/// Hooks of one database's control context.
#[derive(Default)]
pub(in crate::distributed::tcp) struct ContextHooks {
    /// Parks every admitted live-extent control (lease, prelease, adoption)
    /// before its handler reads the extent.
    pub(in crate::distributed::tcp) adopt_pause: Mutex<Option<AdoptPause>>,
    pub(in crate::distributed::tcp) before_fence: Once,
    /// Runs after a poison publication read the pending flag and before it
    /// takes its gates.
    pub(in crate::distributed::tcp) before_poison_publication: Once,
    /// Parks an admitted `OpenLiveExports` inside its handler.
    pub(in crate::distributed::tcp) before_open_live_exports: Once,
    /// The next `OpenLiveExports` fails.
    pub(in crate::distributed::tcp) fail_next_live_exports: AtomicBool,
    /// The next holder check is answered with a refusal.
    pub(in crate::distributed::tcp) refuse_next_holder_check: AtomicBool,
    /// Parks an admitted `OpenLiveArchive` inside its handler.
    pub(in crate::distributed::tcp) before_open_live_archive: Once,
    /// Runs after an `OpenLiveArchive` handler completes.
    pub(in crate::distributed::tcp) after_open_live_archive: Once,
    /// Runs at the top of a `ReplayLiveWal` handler.
    pub(in crate::distributed::tcp) before_replay_live_wal: Once,
    /// Runs in the background stager before its first shard.
    pub(in crate::distributed::tcp) before_stage_shard: Once,
    /// Runs in the next deferred teardown after its first removal, with no
    /// gate held.
    pub(in crate::distributed::tcp) after_first_teardown_step: Once,
    /// Runs in the next space sweep before its first generation, with no lock
    /// held.
    pub(in crate::distributed::tcp) before_sweep_generation: Once,
    /// Parks a `ResolveLiveRecords` after its file leases exist (counters
    /// incremented) and before the token is published.
    pub(in crate::distributed::tcp) before_publish_live_leases: Once,
    /// `OpenLiveExports` requests this owner began serving, so a test can
    /// prove a read sent its own export exchange instead of reusing a
    /// covering reply.
    pub(in crate::distributed::tcp) live_exports_served: AtomicUsize,
    /// `OpenLiveArchive` requests this owner began serving.
    pub(in crate::distributed::tcp) live_archives_served: AtomicUsize,
}

impl ContextHooks {
    pub(in crate::distributed::tcp) fn before_live_extent(&self, request: &Request) {
        // The pause hook names requests by number: 33 lease, 34 adoption, 36
        // prelease.
        let kind = match request {
            Request::LeaseLiveExtent { .. } => 33,
            Request::AdoptLiveExtent { .. } => 34,
            Request::PreleaseLiveExtent { .. } => 36,
            _ => 0,
        };
        let pause = self.adopt_pause.lock().clone();
        if let Some(pause) = pause {
            pause(kind);
        }
    }

    pub(in crate::distributed::tcp) fn before_fence(&self) {
        run_once(&self.before_fence);
    }

    pub(in crate::distributed::tcp) fn before_poison_publication(&self) {
        run_once(&self.before_poison_publication);
    }

    pub(in crate::distributed::tcp) fn open_live_exports(&self) -> Result<(), TcpError> {
        // Relaxed: a count of served exchanges, evidence only.
        self.live_exports_served.fetch_add(1, Ordering::Relaxed);
        run_once(&self.before_open_live_exports);
        // Relaxed: a test arms this before it starts the request.
        if self.fail_next_live_exports.swap(false, Ordering::Relaxed) {
            return Err(TcpError::new("injected live export failure"));
        }
        Ok(())
    }

    pub(in crate::distributed::tcp) fn before_open_live_archive(&self) {
        // Relaxed: a count of served exchanges, evidence only.
        self.live_archives_served.fetch_add(1, Ordering::Relaxed);
        run_once(&self.before_open_live_archive);
    }

    pub(in crate::distributed::tcp) fn after_open_live_archive(&self) {
        run_once(&self.after_open_live_archive);
    }

    pub(in crate::distributed::tcp) fn before_replay_live_wal(&self) {
        run_once(&self.before_replay_live_wal);
    }

    pub(in crate::distributed::tcp) fn before_stage_shard(&self) -> Deferred {
        Deferred(self.before_stage_shard.lock().take())
    }

    pub(in crate::distributed::tcp) fn after_first_teardown_step(&self) -> Deferred {
        Deferred(self.after_first_teardown_step.lock().take())
    }

    pub(in crate::distributed::tcp) fn before_sweep_generation(&self) -> Deferred {
        Deferred(self.before_sweep_generation.lock().take())
    }

    pub(in crate::distributed::tcp) fn before_publish_live_leases(&self) {
        run_once(&self.before_publish_live_leases);
    }

    pub(in crate::distributed::tcp) fn refuses_holder_check(&self) -> bool {
        // Relaxed: a test arms this before it starts the request.
        self.refuse_next_holder_check.swap(false, Ordering::Relaxed)
    }
}

/// The record of one live grant, for the live benchmark.
#[derive(Clone, serde::Serialize)]
struct GrantProfile {
    envelope_id: u64,
    file_index: u64,
    new_file: bool,
    prepared: u64,
    published: u64,
    timing: LiveTestLeaseTiming,
    prelog_inventory_ns: u64,
    prelog_frontier_ns: u64,
}

/// Hooks of one control owner and its workers.
pub(in crate::distributed::tcp) struct OwnerHooks {
    /// Cap of a poll's wait in milliseconds, default
    /// `DURABLE_PROGRESS_MAX_WAIT`. A long cap lets a test tell a wake from a
    /// deadline reply without a clock.
    pub(in crate::distributed::tcp) progress_cap_ms: AtomicU64,
    /// Cap of one flush barrier in milliseconds, default
    /// `FLUSH_BARRIER_TIMEOUT`. A short cap lets a test see the named barrier
    /// timeout.
    pub(in crate::distributed::tcp) barrier_cap_ms: AtomicU64,
    /// The next syncer spawn fails.
    pub(in crate::distributed::tcp) fail_syncer_spawn: AtomicBool,
    /// The next seal thread spawn fails.
    pub(in crate::distributed::tcp) fail_sealer_spawn: AtomicBool,
    /// Pause inside a stream request's worker, before it takes any storage
    /// lock. A test holds the append ticket without blocking the flusher.
    pub(in crate::distributed::tcp) before_stream_request: Once,
    /// Runs after a control enqueues its flush barrier and before it waits for
    /// the barrier reply.
    pub(in crate::distributed::tcp) barrier_enqueued: Once,
    /// Flush barriers this owner enqueued, so a test can see that a request
    /// took no flush instead of inferring it from a timing.
    pub(in crate::distributed::tcp) flush_barriers_sent: AtomicU64,
    /// Requests answered by the `Submit::Stopped` arm, so a test can prove a
    /// read-lane pin release reached a stopped owner.
    pub(in crate::distributed::tcp) owner_failed_answers: AtomicU64,
    /// Records of the first grants, and how many further ones were dropped.
    grant_profiles: Mutex<(Vec<GrantProfile>, u64)>,
    pub(in crate::distributed::tcp) before_target_shutdown:
        Mutex<Option<(mpsc::SyncSender<()>, mpsc::Receiver<()>)>>,
    pub(in crate::distributed::tcp) control_log_sink: Mutex<Option<ControlLogSink>>,
    /// Kind names of the requests the workers ran since a test armed this.
    pub(in crate::distributed::tcp) request_record: Mutex<Option<Vec<&'static str>>>,
}

impl Default for OwnerHooks {
    fn default() -> Self {
        Self {
            progress_cap_ms: AtomicU64::new(
                durable_progress::DURABLE_PROGRESS_MAX_WAIT.as_millis() as u64,
            ),
            barrier_cap_ms: AtomicU64::new(super::super::FLUSH_BARRIER_TIMEOUT.as_millis() as u64),
            fail_syncer_spawn: AtomicBool::new(false),
            fail_sealer_spawn: AtomicBool::new(false),
            before_stream_request: Mutex::new(None),
            barrier_enqueued: Mutex::new(None),
            flush_barriers_sent: AtomicU64::new(0),
            owner_failed_answers: AtomicU64::new(0),
            grant_profiles: Mutex::new((Vec::new(), 0)),
            before_target_shutdown: Mutex::new(None),
            control_log_sink: Mutex::new(None),
            request_record: Mutex::new(None),
        }
    }
}

impl OwnerHooks {
    pub(in crate::distributed::tcp) fn before_request(&self, request: &Request) {
        if let Some(record) = self.request_record.lock().as_mut() {
            record.push(request_kind_name(request));
        }
        if is_stream_request(request) {
            // The guard drops before the pause: the test resumes from another
            // thread.
            run_once(&self.before_stream_request);
        }
    }

    pub(in crate::distributed::tcp) fn progress_wait(&self, max_wait_ms: u32) -> Duration {
        Duration::from_millis(u64::from(max_wait_ms)).min(Duration::from_millis(
            // Relaxed: read by the next poll; tests order the store before the
            // submission.
            self.progress_cap_ms.load(Ordering::Relaxed),
        ))
    }

    pub(in crate::distributed::tcp) fn progress_nudge(
        &self,
        log: &PartitionLog,
    ) -> Result<(), TcpError> {
        log.progress_nudge_hooks().map_err(TcpError::component)
    }

    pub(in crate::distributed::tcp) fn barrier_timeout(&self) -> Duration {
        // Relaxed: read by the next barrier; tests order the store before the
        // request.
        Duration::from_millis(self.barrier_cap_ms.load(Ordering::Relaxed))
    }

    /// `Err` when the test armed a failed spawn of the next seal thread.
    pub(in crate::distributed::tcp) fn spawn_sealer(&self) -> std::io::Result<()> {
        // Relaxed: a test arms this before it calls.
        if self.fail_sealer_spawn.swap(false, Ordering::Relaxed) {
            return Err(std::io::Error::other("injected seal thread spawn failure"));
        }
        Ok(())
    }

    /// `Err` when the test armed a failed spawn of the next syncer.
    pub(in crate::distributed::tcp) fn spawn_syncer(&self) -> std::io::Result<()> {
        // Relaxed: a test arms this before it calls.
        if self.fail_syncer_spawn.swap(false, Ordering::Relaxed) {
            return Err(std::io::Error::other("injected syncer spawn failure"));
        }
        Ok(())
    }

    pub(in crate::distributed::tcp) fn barrier_enqueued(&self) {
        // Relaxed: test observation only, not a synchronization hand-off.
        self.flush_barriers_sent.fetch_add(1, Ordering::Relaxed);
        run_once(&self.barrier_enqueued);
    }

    pub(in crate::distributed::tcp) fn before_target_shutdown(&self) {
        let pause = self.before_target_shutdown.lock().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.recv_timeout(Duration::from_secs(5));
        }
    }

    pub(in crate::distributed::tcp) fn owner_failed_answer(&self) {
        self.owner_failed_answers.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::distributed::tcp) fn log_line(&self, line: &str) {
        // Clone the sink off its lock: a test closure runs off-lock, and a
        // cold path must not hold a mutex across user code.
        let sink = self.control_log_sink.lock().clone();
        if let Some(sink) = sink {
            sink(line);
        }
    }

    pub(in crate::distributed::tcp) fn granted(
        &self,
        probe: GrantProbe,
        id: u64,
        reply: &Response,
        log: &PartitionLog,
    ) {
        let Response::LiveLeased(leased) = reply else {
            return;
        };
        let stats = log.live_file_preparation_stats();
        let mut profiles = self.grant_profiles.lock();
        if profiles.0.len() < 64 {
            let file_index = leased.extent.segment.file_index;
            let new_file = profiles
                .0
                .last()
                .is_none_or(|last| last.file_index != file_index);
            profiles.0.push(GrantProfile {
                envelope_id: id,
                file_index,
                new_file,
                prepared: stats.live_files_prepared,
                published: stats.live_files_published,
                timing: log.live_test_lease_timing(),
                prelog_inventory_ns: probe.inventory_ns,
                prelog_frontier_ns: probe.frontier_ns,
            });
        } else {
            profiles.1 += 1;
        }
    }

    pub(in crate::distributed::tcp) fn grant_profiles(&self) -> serde_json::Value {
        let profiles = self.grant_profiles.lock();
        serde_json::json!({"records": profiles.0, "dropped": profiles.1})
    }
}

fn nanos_since(started: Instant) -> u64 {
    started.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

/// Reports that one file preparer waits for the lifecycle gate.
#[derive(Clone, Default)]
pub(in crate::distributed::tcp) struct GateWait(Arc<AtomicBool>);

impl GateWait {
    pub(in crate::distributed::tcp) fn blocked(&self) {
        // Release lets the test observe a real failed lock attempt.
        self.0.store(true, Ordering::Release);
    }

    pub(in crate::distributed::tcp) fn is_blocked(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    pub(in crate::distributed::tcp) fn retire(self) {}
}

/// A one-shot hook that a spawned thread runs.
pub(in crate::distributed::tcp) struct Deferred(Option<Box<dyn FnOnce() + Send>>);

impl Deferred {
    pub(in crate::distributed::tcp) fn run(&mut self) {
        if let Some(hook) = self.0.take() {
            hook();
        }
    }
}

/// Stages of one live extent request before its handler.
pub(in crate::distributed::tcp) struct GrantProbe {
    started: Instant,
    inventory_ns: u64,
    frontier_ns: u64,
}

impl GrantProbe {
    pub(in crate::distributed::tcp) fn start() -> Self {
        Self {
            started: Instant::now(),
            inventory_ns: 0,
            frontier_ns: 0,
        }
    }

    pub(in crate::distributed::tcp) fn log_found(&mut self) {
        self.inventory_ns = nanos_since(self.started);
        self.started = Instant::now();
    }

    pub(in crate::distributed::tcp) fn frontier_ready(&mut self) {
        self.frontier_ns = nanos_since(self.started);
    }
}

/// Stages of one live lease.
pub(in crate::distributed::tcp) struct LeaseTiming {
    started: Instant,
    lookup_ns: u64,
    inventory_wait_ns: u64,
    granted: Option<Instant>,
    publishing: Option<Instant>,
    publication_ns: u64,
}

impl LeaseTiming {
    pub(in crate::distributed::tcp) fn start() -> Self {
        Self {
            started: Instant::now(),
            lookup_ns: 0,
            inventory_wait_ns: 0,
            granted: None,
            publishing: None,
            publication_ns: 0,
        }
    }

    pub(in crate::distributed::tcp) fn log_found(&mut self) {
        self.lookup_ns = nanos_since(self.started);
    }

    /// The extent is granted: its publication starts.
    pub(in crate::distributed::tcp) fn granted(&mut self) {
        self.granted = Some(Instant::now());
    }

    /// The lifecycle gate and the inventory are held.
    pub(in crate::distributed::tcp) fn gate_acquired(&mut self) {
        self.inventory_wait_ns = self.granted.map_or(0, nanos_since);
        self.publishing = Some(Instant::now());
    }

    pub(in crate::distributed::tcp) fn published(&mut self) {
        self.publication_ns = self.publishing.map_or(0, nanos_since);
    }

    pub(in crate::distributed::tcp) fn record(self, log: &PartitionLog) {
        log.record_test_lease_publication(
            self.inventory_wait_ns,
            self.publication_ns,
            self.lookup_ns,
        );
    }
}

/// Duration of one background file export.
pub(in crate::distributed::tcp) struct ExportTimer(Instant);

impl ExportTimer {
    pub(in crate::distributed::tcp) fn start() -> Self {
        Self(Instant::now())
    }

    pub(in crate::distributed::tcp) fn record(
        self,
        log: &PartitionLog,
        file: u64,
        attempt: u64,
        exported: bool,
    ) {
        log.record_test_file_export(file, attempt, nanos_since(self.0), exported);
    }
}
