#[cfg(feature = "experimental-distributed")]
use super::external::ExternalPreparation;
use super::layout::WalLayout;
use super::position::{MapId, WalFileId};
use super::tracking_mmap::TrackingMMapMut;
use super::{Map, Wal, WalFiles};
#[cfg(feature = "experimental-distributed")]
use crate::background_health::{BackgroundHealth, BackgroundThread};
use crate::metrics::{MetricIntCounter, MetricIntGauge, Metrics, TimerExt};
use crate::wal::syncer::WalSyncer;
use arc_swap::ArcSwap;
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::path::PathBuf;
#[cfg(feature = "experimental-distributed")]
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};
use std::thread;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Handles of retired files removed by `DetachRetiredFiles`, or the refusal.
#[cfg(feature = "experimental-distributed")]
pub(crate) type DetachReply = std::io::Result<Vec<(WalFileId, Arc<File>)>>;

pub(crate) enum WalMapperMessage {
    MapFinalized(MapId),
    MinWalPositionUpdated(u64, mpsc::SyncSender<()>),
    DeleteFiles(Vec<WalFileId>, mpsc::SyncSender<()>),
    #[cfg(feature = "experimental-distributed")]
    EnsureExternalFile(WalFileId, mpsc::SyncSender<std::io::Result<()>>),
    /// Materialize one lease fragment of a synchronous-tier owner. `u64` is the
    /// absolute fragment start; the mapper allocates its file first.
    #[cfg(feature = "experimental-distributed")]
    EnsureLiveFragment(u64, mpsc::SyncSender<std::io::Result<()>>),
    /// Synchronous-tier owner: the deferred prefault trigger. Sent once from
    /// `attach_frontier` when the tier is synchronous; the mapper prefaults the
    /// maps that already exist and populates the maps it creates from now on. A
    /// native-tier owner never sends it, so its mapper never prefaults.
    #[cfg(feature = "experimental-distributed")]
    PrefaultOwnerMaps,
    #[cfg(all(test, feature = "experimental-distributed"))]
    PauseMap(
        MapId,
        mpsc::SyncSender<()>,
        mpsc::Receiver<()>,
        mpsc::SyncSender<()>,
    ),
    /// Remove retired distributed files from the maps and the file registry
    /// and return their handles; no I/O. The caller unlinks and syncs.
    #[cfg(feature = "experimental-distributed")]
    DetachRetiredFiles(Vec<WalFileId>, WalFileId, mpsc::SyncSender<DetachReply>),
}

pub(crate) struct WalMapper {
    jh: Option<JoinHandle<()>>,
    sender: Option<mpsc::SyncSender<WalMapperMessage>>,
    /// Owner streams join before releasing the directory lock; native keeps
    /// upstream's timed join and warning.
    #[cfg_attr(not(feature = "experimental-distributed"), allow(dead_code))]
    pub(super) strict_join: bool,
    #[cfg(feature = "experimental-distributed")]
    external_preparation: Arc<ExternalPreparation>,
    #[cfg(feature = "experimental-distributed")]
    files: Arc<ArcSwap<WalFiles>>,
}

/// Cold external-file requests share the mapper's bounded five-message queue.
/// Sending waits for capacity; dropping this handle releases its sender.
#[cfg(feature = "experimental-distributed")]
#[derive(Clone)]
pub(crate) struct ExternalFilePreparer {
    sender: mpsc::SyncSender<WalMapperMessage>,
    external_preparation: Arc<ExternalPreparation>,
    files: Arc<ArcSwap<WalFiles>>,
}

#[cfg(feature = "experimental-distributed")]
impl ExternalFilePreparer {
    /// Check allocation coverage and current registration without a mapper request.
    pub(crate) fn is_ready(&self, id: WalFileId) -> bool {
        // Acquire pairs with the mapper's Release after allocation. An existing
        // id is never replaced (with_file rejects collisions), and
        // extend_to_map_id only grows files. Deleted ids must use the fallback.
        self.external_preparation.ready.load(Ordering::Acquire) > id.0
            && self.files.load().get_checked(id).is_some()
    }

    pub(crate) fn ensure(&self, id: WalFileId) -> std::io::Result<()> {
        if self.is_ready(id) {
            return Ok(());
        }
        let (tx, rx) = mpsc::sync_channel(1);
        self.sender
            .send(WalMapperMessage::EnsureExternalFile(id, tx))
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?;
        rx.recv()
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?
    }

    /// Whether a grant may expose `fragment` (absolute start) without a fill.
    pub(crate) fn is_fragment_ready(&self, fragment: u64) -> bool {
        self.external_preparation.fragment_ready(fragment)
    }

    /// Ask the sole preparer to zero-fill and sync exactly one lease fragment.
    /// A ready fragment, or a tier that needs no fill, returns without work.
    pub(crate) fn ensure_fragment(&self, fragment: u64) -> std::io::Result<()> {
        if self.external_preparation.fragment_ready(fragment) {
            return Ok(());
        }
        let (tx, rx) = mpsc::sync_channel(1);
        self.sender
            .send(WalMapperMessage::EnsureLiveFragment(fragment, tx))
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?;
        rx.recv()
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?
    }

    /// Publish the exclusive end of a reserved grant to the fragment fillers.
    pub(crate) fn note_granted_through(&self, end: u64) {
        self.external_preparation.note_granted_through(end);
    }

    /// Queue the mapper's deferred owner prefault. A synchronous-tier owner
    /// calls this once from `attach_frontier`; the mapper prefaults the maps
    /// that already exist and populates the maps it creates from now on. A
    /// native-tier owner never calls it. Fire-and-forget: the prefault is a
    /// background optimization, and a stopped mapper simply skips it.
    pub(crate) fn prefault_owner_maps(&self) {
        let _ = self.sender.send(WalMapperMessage::PrefaultOwnerMaps);
    }

    /// Detach durably retired files (sorted, at most 256, all below the
    /// current file) from this live mapper. The mapper is the only publisher
    /// of maps and files, so detaching here cannot lose a concurrently created
    /// successor or restore a stale handle. `passed` is the allocator file:
    /// files below it may drop their stale writable maps; a file at or above
    /// it, or a passed victim that is still the current file, is refused with
    /// `WouldBlock`, and nothing is detached then.
    pub(crate) fn detach_retired_files(
        &self,
        ids: Vec<WalFileId>,
        passed: WalFileId,
    ) -> std::io::Result<Vec<(WalFileId, Arc<File>)>> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.sender
            .send(WalMapperMessage::DetachRetiredFiles(ids, passed, tx))
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?;
        rx.recv()
            .map_err(|_| std::io::Error::other("WAL mapper stopped"))?
    }

    #[cfg(test)]
    pub(super) fn pause_map(&self, map: MapId) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, entry) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        let (ack, ready) = mpsc::sync_channel(1);
        self.sender
            .send(WalMapperMessage::PauseMap(map, entered, resume, ack))
            .unwrap();
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        (entry, release)
    }
}

struct WalMapperThread {
    receiver: mpsc::Receiver<WalMapperMessage>,
    maps_arc: Arc<ArcSwap<WalMaps>>,
    maps: WalMaps,
    files: Arc<ArcSwap<WalFiles>>,
    layout: WalLayout,
    syncer: WalSyncer,
    metrics: Arc<Metrics>,
    /// Whether maps this thread creates pre-fault their pages. See
    /// `Wal::populate_maps`.
    populate: bool,
    unlinker: Option<UnlinkWorker>,
    #[cfg(feature = "experimental-distributed")]
    external_preparation: Arc<ExternalPreparation>,
    #[cfg(feature = "experimental-distributed")]
    prewrite_buffer: Vec<u8>,
    #[cfg(all(test, feature = "experimental-distributed"))]
    map_pause: Option<(MapId, mpsc::SyncSender<()>, mpsc::Receiver<()>)>,
}
/// Number of fragments past the writer's current one that the mapper keeps
/// mmapped ahead of time so the writer never waits for a map to appear.
pub(super) const INITIAL_MAPS_BUFFER: usize = 2;

/// The fewest maps a WAL with a writer can be configured with: the writer's
/// fragment and the [`INITIAL_MAPS_BUFFER`] lookahead.
pub(crate) const MIN_MAX_MAPS: usize = INITIAL_MAPS_BUFFER + 1;

/// Background worker that performs `remove_file` calls and closes the
/// underlying `File` off the mapper thread. Sparse GC can produce large
/// delete batches; running the syscalls (or `File::drop`, which closes the
/// fd) inline would block `MapFinalized` processing long enough for the
/// writer to time out in `get_writeable_map`.
struct UnlinkWorker {
    sender: Option<mpsc::Sender<UnlinkMessage>>,
    jh: Option<JoinHandle<()>>,
}

struct UnlinkMessage {
    path: PathBuf,
    file: Arc<File>,
}

impl UnlinkWorker {
    fn start(
        metrics: Arc<Metrics>,
        label: String,
        #[cfg(feature = "experimental-distributed")] health: Arc<BackgroundHealth>,
    ) -> Self {
        let (sender, receiver) = mpsc::channel::<UnlinkMessage>();
        let time_mcs = metrics
            .wal_unlinker_time_mcs
            .with_label_values(&[label.as_str()]);
        let retry_count = metrics
            .wal_unlinker_close_retry_count
            .with_label_values(&[label.as_str()]);
        let run = move || {
            for msg in receiver {
                let _timer = time_mcs.clone().mcs_timer();
                drop_arc_file(msg.file, &msg.path, &retry_count);
                if msg.path.exists() {
                    std::fs::remove_file(&msg.path).expect("Failed to remove wal file");
                }
            }
        };
        #[cfg(feature = "experimental-distributed")]
        let run = move || health.run(BackgroundThread::WalUnlinker, run);
        let jh = thread::Builder::new()
            .name(format!("{label}-unlinker"))
            .spawn(run)
            .expect("failed to start wal-unlinker thread");
        Self {
            sender: Some(sender),
            jh: Some(jh),
        }
    }

    fn unlink(&self, path: PathBuf, file: Arc<File>) {
        // The receiver is only dropped when the worker thread exits, which
        // only happens after this struct is dropped. `send` cannot fail in
        // normal operation.
        let _: Result<(), mpsc::SendError<UnlinkMessage>> = self
            .sender
            .as_ref()
            .expect("UnlinkWorker dropped")
            .send(UnlinkMessage { path, file });
    }
}

/// Spin on `Arc::try_unwrap` until we are the sole owner, then drop the
/// `File` here so the `close(2)` syscall runs on the unlink worker rather
/// than whatever thread happens to release the last reader-side clone.
fn drop_arc_file(mut file: Arc<File>, path: &std::path::Path, retry_count: &MetricIntCounter) {
    const RETRY_SLEEP: Duration = Duration::from_millis(10);
    const LOG_EVERY: Duration = Duration::from_secs(10);
    let start = Instant::now();
    let mut next_log_at = LOG_EVERY;
    loop {
        match Arc::try_unwrap(file) {
            Ok(f) => {
                drop(f);
                return;
            }
            Err(arc) => {
                retry_count.inc();
                file = arc;
            }
        }
        thread::sleep(RETRY_SLEEP);
        let elapsed = start.elapsed();
        if elapsed >= next_log_at {
            // In debug builds we treat a 10s wait as a bug — a lingering
            // `Arc<File>` clone means something is holding the file beyond
            // its expected lifetime.
            debug_assert!(
                false,
                "wal-unlinker stuck closing {} after {:?}: Arc::try_unwrap still failing",
                path.display(),
                elapsed,
            );
            eprintln!(
                "WARNING: wal-unlinker still waiting to close {} after {:?}",
                path.display(),
                elapsed,
            );
            next_log_at += LOG_EVERY;
        }
    }
}

impl Drop for UnlinkWorker {
    fn drop(&mut self) {
        // Closing the sender lets the worker drain its queue and exit.
        self.sender.take();
        if let Some(jh) = self.jh.take() {
            crate::thread_util::join_thread_with_timeout(jh, "wal-unlinker", 10);
        }
    }
}

#[derive(Clone, Default)]
pub struct WalMaps {
    // todo make it vec + min map id
    maps: BTreeMap<MapId, Map>,
}

impl WalMapper {
    pub(super) fn start(wal: &Wal, syncer: WalSyncer) -> Self {
        let maps = wal.maps.load();
        assert!(
            !maps.maps.is_empty(),
            "Should not pass empty maps to WalMapper::start"
        );
        if wal.layout.max_maps < MIN_MAX_MAPS {
            panic!(
                "Provided layout with max_maps {}, minimum allowed {MIN_MAX_MAPS}",
                wal.layout.max_maps
            );
        }
        let maps = WalMaps::clone(&maps);
        #[cfg(feature = "experimental-distributed")]
        let this_files = wal.files.clone();
        let (sender, receiver) = mpsc::sync_channel(5);
        #[cfg(feature = "experimental-distributed")]
        let unlinker = if wal.external_preparation.is_live_owner() {
            None
        } else {
            Some(UnlinkWorker::start(
                wal.metrics.clone(),
                wal.layout.label.clone(),
                wal.background_health.clone(),
            ))
        };
        #[cfg(not(feature = "experimental-distributed"))]
        let unlinker = Some(UnlinkWorker::start(
            wal.metrics.clone(),
            wal.layout.label.clone(),
        ));
        let mapper_thread_name = format!("{}-mapper", wal.layout.label);
        let this = WalMapperThread {
            maps,
            maps_arc: wal.maps.clone(),
            files: wal.files.clone(),
            layout: wal.layout.clone(),
            receiver,
            metrics: wal.metrics.clone(),
            syncer,
            populate: wal.populate_maps,
            unlinker,
            #[cfg(feature = "experimental-distributed")]
            external_preparation: wal.external_preparation.clone(),
            #[cfg(feature = "experimental-distributed")]
            prewrite_buffer: Vec::new(),
            #[cfg(all(test, feature = "experimental-distributed"))]
            map_pause: None,
        };
        #[cfg(not(feature = "experimental-distributed"))]
        let run = move || {
            // `make_map` panics on failure in this build, as upstream does.
            this.run();
        };
        #[cfg(feature = "experimental-distributed")]
        let run = {
            let health = wal.background_health.clone();
            move || {
                health.run(BackgroundThread::WalMapper, || {
                    if let Err(error) = this.run() {
                        health.record_error(
                            BackgroundThread::WalMapper,
                            &crate::db::DbError::Io(error),
                        );
                    }
                });
            }
        };
        let jh = thread::Builder::new()
            .name(mapper_thread_name)
            .spawn(run)
            .expect("failed to start wal-mapper thread");
        let sender = Some(sender);
        let jh = Some(jh);
        Self {
            jh,
            sender,
            strict_join: wal.first_file_created.is_some(),
            #[cfg(feature = "experimental-distributed")]
            external_preparation: wal.external_preparation.clone(),
            #[cfg(feature = "experimental-distributed")]
            files: this_files,
        }
    }

    /// Returns `true` while the mapper thread is still running. Flips
    /// to `false` once the thread exits — cleanly via channel close
    /// *or* via panic. The writer's spin loop polls this so a mapper
    /// crash surfaces as a panic on the writer thread instead of an
    /// indefinite wait. The `Drop` impl below `take()`s `jh` to join,
    /// so callers post-drop see `false`.
    pub(crate) fn is_alive(&self) -> bool {
        self.jh.as_ref().is_some_and(|h| !h.is_finished())
    }

    #[cfg(test)]
    pub fn new_unstarted() -> (Self, mpsc::Receiver<WalMapperMessage>) {
        let (sender, receiver) = mpsc::sync_channel(1024);
        (
            Self {
                jh: None,
                sender: Some(sender),
                strict_join: false,
                #[cfg(feature = "experimental-distributed")]
                // Message-loop fixtures never grant or fill: the dummy
                // geometry only keeps the fragment-to-file division total.
                external_preparation: Arc::new(ExternalPreparation::new(false, false, 1, 0)),
                #[cfg(feature = "experimental-distributed")]
                files: Arc::new(ArcSwap::from_pointee(WalFiles {
                    base_path: PathBuf::new(),
                    files: BTreeMap::new(),
                    created: false,
                    read_pins: None,
                    deletions: Default::default(),
                })),
            },
            receiver,
        )
    }

    pub fn map_finalized(&self, map_id: MapId) {
        self.sender
            .as_ref()
            .expect("Wal mapper dropped")
            .send(WalMapperMessage::MapFinalized(map_id))
            .ok();
    }

    pub fn min_wal_position_updated(&self, watermark: u64) {
        let (tx, rx) = mpsc::sync_channel(1);
        self.sender
            .as_ref()
            .expect("Wal mapper dropped")
            .send(WalMapperMessage::MinWalPositionUpdated(watermark, tx))
            .ok();
        // Block until the mapper thread finishes deleting files and updating
        // the file set. This prevents a race where a subsequent operation
        // (e.g. the next relocation run, or another `delete_files` call)
        // iterates or rewrites WAL files that are concurrently being deleted.
        rx.recv().ok();
    }

    /// Delete a specific set of WAL files. Non-writeable maps over those
    /// files are dropped along the way; files that still have a writeable
    /// map (the writer's current file and its lookahead) are skipped by the
    /// mapper thread and will be reconsidered by the next snapshot once
    /// their maps have been evicted. Blocks until the mapper has removed the
    /// deletable entries from the file map; the actual `remove_file`
    /// syscalls run on a background unlink worker, so subsequent
    /// `file_ids()` calls see the deletion immediately even though the
    /// dirents may not be gone yet.
    pub fn delete_files(&self, files: Vec<WalFileId>) {
        let (tx, rx) = mpsc::sync_channel(1);
        self.sender
            .as_ref()
            .expect("Wal mapper dropped")
            .send(WalMapperMessage::DeleteFiles(files, tx))
            .ok();
        rx.recv().ok();
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn external_file_preparer(&self) -> ExternalFilePreparer {
        ExternalFilePreparer {
            sender: self.sender.as_ref().expect("WAL mapper dropped").clone(),
            external_preparation: self.external_preparation.clone(),
            files: self.files.clone(),
        }
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn ensure_external_file(&self, id: WalFileId) -> std::io::Result<()> {
        self.external_file_preparer().ensure(id)
    }
}

impl Drop for WalMapper {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(jh) = self.jh.take() {
            #[cfg(feature = "experimental-distributed")]
            if self.strict_join {
                crate::thread_util::join_thread_strict(jh, "wal-mapper");
            } else {
                crate::thread_util::join_thread_with_timeout(jh, "wal-mapper", 10);
            }
            #[cfg(not(feature = "experimental-distributed"))]
            crate::thread_util::join_thread_with_timeout(jh, "wal-mapper", 10);
        }
    }
}

impl WalMapperThread {
    #[cfg(feature = "experimental-distributed")]
    pub fn run(self) -> std::io::Result<()> {
        self.run_loop()
    }

    /// Upstream `make_map` panics on a failed file create or extend, so a
    /// native build has no error to return.
    #[cfg(not(feature = "experimental-distributed"))]
    #[allow(
        clippy::expect_used,
        reason = "the native loop cannot fail: make_map panics on create or extend"
    )]
    pub fn run(self) {
        self.run_loop()
            .expect("the native WAL mapper loop has no fallible step");
    }

    fn run_loop(mut self) -> std::io::Result<()> {
        let mut map_id = *self
            .maps
            .maps
            .last_key_value()
            .expect("Can't start wal mapper with empty maps")
            .0;
        for _ in 0..INITIAL_MAPS_BUFFER {
            map_id = map_id.next_map();
            self.make_map(map_id)?;
        }
        while let Ok(message) = self.receiver.recv() {
            let _timer = self.metrics.wal_mapper_time_mcs.clone().mcs_timer();
            match message {
                WalMapperMessage::MapFinalized(map_to_sync_id) => {
                    let map_to_sync = self.maps.maps.get_mut(&map_to_sync_id);
                    let Some(map_to_sync) = map_to_sync else {
                        // It is possible (mostly in tests) that map is removed
                        // via min_wal_position_updated before it is finalized.
                        // In this case we simply drop the map since underlining file
                        // is already deleted.
                        continue;
                    };
                    if !map_to_sync.writeable {
                        // A read-only map restored by
                        // `WalIterator::premap_live_fragments` for the
                        // fragment right below a writer that started exactly
                        // on a fragment boundary. Nothing was written through
                        // it, so there is nothing to sync, and it did not
                        // come out of the lookahead budget, so there is no
                        // slot to refill.
                        continue;
                    }
                    map_to_sync.writeable = false;
                    self.syncer.send(
                        map_to_sync.clone(),
                        self.layout.map_range(map_to_sync_id).end,
                    );
                    map_id = map_id.next_map();
                    self.make_map(map_id)?;
                }
                WalMapperMessage::MinWalPositionUpdated(watermark, _cb) => {
                    self.min_wal_position_updated(watermark);
                    // dropping _cb to release receiver
                }
                WalMapperMessage::DeleteFiles(to_delete, _cb) => {
                    self.delete_files(&to_delete);
                    // dropping _cb to release receiver
                }
                #[cfg(feature = "experimental-distributed")]
                WalMapperMessage::EnsureExternalFile(id, reply) => {
                    let result = self.ensure_external_file(id);
                    let _ = reply.send(result);
                }
                #[cfg(feature = "experimental-distributed")]
                WalMapperMessage::EnsureLiveFragment(fragment, reply) => {
                    let result = self.ensure_live_fragment(fragment);
                    let _ = reply.send(result);
                }
                #[cfg(feature = "experimental-distributed")]
                WalMapperMessage::PrefaultOwnerMaps => {
                    // A synchronous-tier owner just attached its frontier. Raise
                    // the populate flag for the maps this mapper creates from now
                    // on, and prefault the maps that already exist (the writer
                    // fragment and the lookahead created before the tier was
                    // known). A native-tier owner never sends this message.
                    self.populate = true;
                    self.prefault_open_path_maps();
                    // Publish: the prefault set `populated` on this thread's
                    // private `self.maps` clone; storing it makes the flag
                    // visible on the published maps that readers and the
                    // mapper tests observe through `wal.maps`.
                    self.publish_maps();
                }
                #[cfg(all(test, feature = "experimental-distributed"))]
                WalMapperMessage::PauseMap(map, entered, resume, ack) => {
                    self.map_pause = Some((map, entered, resume));
                    let _ = ack.send(());
                }
                #[cfg(feature = "experimental-distributed")]
                WalMapperMessage::DetachRetiredFiles(ids, passed, reply) => {
                    let (result, dropped_writable) = self.detach_retired_files(&ids, passed);
                    for _ in 0..dropped_writable {
                        if result.is_err() {
                            break;
                        }
                        let next = map_id.next_map();
                        let files = self.files.load();
                        let current = files.current_file_id();
                        map_id = if self.layout.file_for_map(next) < current {
                            // The trailing map id is inside a victim or an
                            // earlier retired file. Start the replacement in
                            // the current file; no historical map is recreated.
                            let maps_per_file = self.layout.wal_file_size / self.layout.frag_size;
                            MapId::new(current.0 * maps_per_file)
                        } else {
                            next
                        };
                        drop(files);
                        if let Err(error) = self.make_map(map_id) {
                            let _ = reply.send(Err(error));
                            return Err(std::io::Error::other(
                                "WAL mapper failed to replace a detached lookahead map",
                            ));
                        }
                    }
                    let _ = reply.send(result);
                }
            }
        }
        Ok(())
    }

    #[cfg(feature = "experimental-distributed")]
    fn ensure_external_file(&mut self, id: WalFileId) -> std::io::Result<()> {
        // Relaxed is sufficient on the sole writer; readers use Acquire below.
        if self.external_preparation.ready.load(Ordering::Relaxed) > id.0
            && self.files.load().get_checked(id).is_some()
        {
            return Ok(());
        }
        let mut files = self.files.load();
        if files.get_checked(id).is_none() && id == WalFileId(files.current_file_id().0 + 1) {
            let path = self.layout.wal_file_name(&files.base_path, id);
            let file = Wal::open_file(&path, &self.layout)?;
            self.files
                .store(Arc::new(files.with_file(id, Arc::new(file))));
            files = self.files.load();
        }
        let file = files
            .get_checked(id)
            .ok_or_else(|| std::io::Error::other("WAL file missing"))?;
        self.external_preparation.prepare(
            file,
            id,
            self.layout.wal_file_size,
            &mut self.prewrite_buffer,
        )
    }

    /// Materialize one fragment: allocate its file through the same path that
    /// publishes allocation readiness, then let the preparation write and sync
    /// that fragment alone. The mapper is the sole filler, so a grant's ensure
    /// and a lookahead ensure serialize here.
    #[cfg(feature = "experimental-distributed")]
    fn ensure_live_fragment(&mut self, fragment: u64) -> std::io::Result<()> {
        if self.external_preparation.fragment_ready(fragment) {
            return Ok(());
        }
        let id = self.layout.locate_file(fragment);
        self.ensure_external_file(id)?;
        let files = self.files.load();
        let file = files
            .get_checked(id)
            .ok_or_else(|| std::io::Error::other("WAL file missing"))?;
        let offset = fragment % self.layout.wal_file_size;
        self.external_preparation.materialize_fragment(
            file,
            fragment,
            offset,
            self.layout.frag_size,
            &mut self.prewrite_buffer,
        )
    }

    /// See `ExternalFilePreparer::detach_retired_files`. Read-only maps over a
    /// victim are dropped (in-flight readers keep their own clones); a victim
    /// below `passed` also drops its stale writable map. The run loop replaces
    /// one lookahead map per dropped writable map. The removed file handles go
    /// back to the caller, never to the unlink worker.
    #[cfg(feature = "experimental-distributed")]
    fn detach_retired_files(
        &mut self,
        ids: &[WalFileId],
        passed: WalFileId,
    ) -> (DetachReply, usize) {
        let files = self.files.load_full();
        let current = files.current_file_id();
        if ids.is_empty() || ids.len() > 256 || ids.windows(2).any(|pair| pair[0] >= pair[1]) {
            return (
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "invalid retired WAL detach request",
                )),
                0,
            );
        }
        if ids.iter().any(|id| *id >= passed) {
            return (
                Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "retired WAL file is not past the allocator",
                )),
                0,
            );
        }
        if ids.iter().any(|id| *id > current) {
            return (
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "invalid retired WAL detach request",
                )),
                0,
            );
        }
        if ids.contains(&current) {
            return (
                Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "retired WAL file is still the current mapper file",
                )),
                0,
            );
        }
        let layout = &self.layout;
        let victim = |map_id: &MapId| ids.binary_search(&layout.file_for_map(*map_id)).is_ok();
        let dropped_writable = self
            .maps
            .maps
            .iter()
            .filter(|(map_id, map)| map.writeable && victim(map_id))
            .count();
        let before = self.maps.maps.len();
        self.maps.maps.retain(|map_id, _| !victim(map_id));
        if self.maps.maps.len() != before {
            self.publish_maps();
        }
        let (remaining, removed) = files.without_files(ids);
        self.files.store(Arc::new(remaining));
        (Ok(removed), dropped_writable)
    }

    /// Delete files forming a prefix below `watermark`.
    fn min_wal_position_updated(&mut self, watermark: u64) {
        let wal_files = self.files.load();
        let mut to_delete = Vec::new();
        for &file_id in wal_files.files.keys() {
            if self.layout.wal_file_range(file_id).end > watermark {
                break;
            }
            to_delete.push(file_id);
        }
        drop(wal_files);
        if !to_delete.is_empty() {
            self.delete_files(&to_delete);
        }
    }

    /// Delete the specific set of files (gaps allowed).
    ///
    /// Non-writeable maps over those files — read-only maps restored by
    /// `WalIterator::premap_live_fragments` and finalized writer fragments
    /// still in the LRU — are dropped first. Nothing writes through them,
    /// in-flight readers hold their own `Map` clones (the mmap outlives the
    /// unlink), and new readers resolve the position to a missing file, so
    /// keeping a dead file around until such a map ages out of the LRU would
    /// only delay GC. Premapped fragments can sit in old, sparse files that
    /// are exactly the ones relocation empties, so this matters after a
    /// restart.
    ///
    /// Files that still have a writeable map — the writer's current file
    /// and its lookahead — are skipped. That is safe: the snapshot path
    /// recomputes the deletable set each time it runs, so such a file is
    /// picked up by a later snapshot once its maps have been evicted by
    /// `WalMaps::pop_first`.
    fn delete_files(&mut self, to_delete: &[WalFileId]) {
        let wal_files = self.files.load();
        let layout = &self.layout;
        let deleting: HashSet<WalFileId> = to_delete.iter().copied().collect();
        let maps_before = self.maps.maps.len();
        self.maps.maps.retain(|map_id, map| {
            map.writeable || !deleting.contains(&layout.file_for_map(*map_id))
        });
        if self.maps.maps.len() != maps_before {
            self.publish_maps();
        }
        let mapped_files: HashSet<WalFileId> = self
            .maps
            .maps
            .keys()
            .map(|map_id| layout.file_for_map(*map_id))
            .collect();
        let mut actual: Vec<WalFileId> = to_delete
            .iter()
            .copied()
            .filter(|id| !mapped_files.contains(id) && wal_files.files.contains_key(id))
            .collect();
        if actual.is_empty() {
            return;
        }
        actual.sort();
        actual.dedup();
        // Drop the entries from the file map first — subsequent `file_ids()`
        // and `get_checked()` see the deletion immediately. The actual
        // `remove_file` syscalls (and the `close(2)` from dropping `File`)
        // are dispatched to the unlink worker so a large batch doesn't keep
        // this thread out of `MapFinalized` for long. In-flight readers
        // retain their `Arc<File>` clones, and Unix unlink keeps the inode
        // alive until the last reference drops.
        let (new_files, removed_files) = wal_files.without_files(&actual);
        let to_unlink: Vec<(PathBuf, Arc<File>)> = removed_files
            .into_iter()
            .map(|(id, file)| (self.layout.wal_file_name(&wal_files.base_path, id), file))
            .collect();
        self.files.store(Arc::new(new_files));
        drop(wal_files);
        for (path, file) in to_unlink {
            if let Some(unlinker) = &self.unlinker {
                unlinker.unlink(path, file);
            } else {
                drop(file);
                if path.exists() {
                    std::fs::remove_file(&path).expect("Failed to remove wal file");
                }
            }
        }
        // Every remaining map belongs to a file outside `actual`: the
        // non-writeable maps over deleted files were dropped above, and files
        // with writeable maps were filtered out.
    }

    fn make_map(&mut self, map_id: MapId) -> std::io::Result<()> {
        #[cfg(all(test, feature = "experimental-distributed"))]
        if self
            .map_pause
            .as_ref()
            .is_some_and(|pause| pause.0 == map_id)
        {
            let (_, entered, resume) = self.map_pause.take().unwrap();
            entered.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        let file_id = self.layout.file_for_map(map_id);
        let mut files = self.files.load();
        if file_id > files.current_file_id() {
            assert_eq!(file_id, WalFileId(files.current_file_id().0 + 1));
            let new_file_path = self.layout.wal_file_name(&files.base_path, file_id);
            let opened = Wal::open_file(&new_file_path, &self.layout);
            #[cfg(not(feature = "experimental-distributed"))]
            #[allow(
                clippy::expect_used,
                reason = "upstream make_map panics when the WAL file cannot be created"
            )]
            let new_file = opened.expect("Failed to create new wal file");
            #[cfg(feature = "experimental-distributed")]
            let new_file = opened?;
            let new_wal_files = files.with_file(file_id, Arc::new(new_file));
            self.files.store(Arc::new(new_wal_files));
            files = self.files.load();
        }
        #[cfg(feature = "experimental-distributed")]
        if self.external_preparation.prewrite {
            // Lookahead must prepare before publishing a writable map, too:
            // mixing owner writes and later leases cannot erase earlier bytes.
            drop(files);
            self.ensure_external_file(file_id)?;
            files = self.files.load();
        }
        let file = files.get(file_id);
        let extended = Wal::extend_to_map_id(&self.layout, file, map_id);
        #[cfg(not(feature = "experimental-distributed"))]
        #[allow(
            clippy::expect_used,
            reason = "upstream make_map panics when the WAL file cannot be extended"
        )]
        extended.expect("Failed to extend wal file");
        #[cfg(feature = "experimental-distributed")]
        extended?;
        self.maps.map(
            file,
            &self.layout,
            map_id,
            self.metrics.wal_mmap_bytes.clone(),
            self.populate,
        );

        self.publish_maps();
        Ok(())
    }

    /// Prefault the writable maps that are not yet resident — for a
    /// synchronous-tier distributed owner, the writer fragment map handed over
    /// by `into_writer` and the lookahead maps. The mapper runs this only in
    /// response to `PrefaultOwnerMaps` (sent once from `attach_frontier`), so a
    /// native-tier owner never prefaults. The mapper thread is background work:
    /// this never blocks open, and it holds no lock the write, grant, or
    /// validation paths need (`self.maps` is this thread's private clone; those
    /// paths read the published `ArcSwap` maps without a lock the prefault
    /// touches). Read-only historical maps stay lazily faulted. `populated`
    /// records the prefault for `Wal::frame_source` and the mapper tests.
    ///
    /// Crash consistency: prefaulting changes only page residency and page
    /// tables, never on-disk state. A crash at any point leaves the same
    /// recoverable on-disk state as without the prefault.
    #[cfg(all(feature = "experimental-distributed", target_os = "linux"))]
    fn prefault_open_path_maps(&mut self) {
        for map in self.maps.maps.values_mut() {
            if !map.writeable || map.populated {
                continue;
            }
            // SAFETY: `Map` owns the complete, page-aligned `MAP_SHARED`
            // mapping of its fragment (see `WalMaps::create_map_impl`), and
            // `&mut self` keeps it mapped for the call. `MADV_POPULATE_READ`
            // faults the fragment's pages into the page cache and this
            // process's page tables for read access; file contents are
            // unchanged, and concurrent writers fault through the same page
            // cache without interfering.
            let status = unsafe {
                libc::madvise(
                    map.data.as_ptr().cast_mut().cast(),
                    map.data.len(),
                    libc::MADV_POPULATE_READ,
                )
            };
            if status != 0 {
                // The prefault is an optimization: a kernel without
                // `MADV_POPULATE_READ` (before 5.14) or a transient failure
                // leaves the pages to fault on first use, as before.
                let error = std::io::Error::last_os_error();
                eprintln!("wal mapper: owner prefault skipped: {error}");
                return;
            }
            map.populated = true;
        }
    }

    #[cfg(all(feature = "experimental-distributed", not(target_os = "linux")))]
    fn prefault_open_path_maps(&mut self) {}

    fn publish_maps(&self) {
        let new_maps = self.maps.clone();
        self.maps_arc.store(Arc::new(new_maps));
    }
}

impl WalMaps {
    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    pub(super) fn discard_resident_pages_for_benchmark(&self) -> std::io::Result<()> {
        for map in self.maps.values() {
            // SAFETY: Map owns the complete, page-aligned MAP_SHARED mapping.
            // Holding &self keeps it mapped. MADV_DONTNEED drops PTEs, not the
            // shared file contents; callers sync files before advising eviction.
            let status = unsafe {
                libc::madvise(
                    map.data.as_ptr().cast_mut().cast(),
                    map.data.len(),
                    libc::MADV_DONTNEED,
                )
            };
            if status != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(())
    }
    pub fn get(&self, map_id: MapId) -> Option<&Map> {
        self.maps.get(&map_id)
    }

    pub fn len(&self) -> usize {
        self.maps.len()
    }

    pub fn contains(&self, map_id: MapId) -> bool {
        self.maps.contains_key(&map_id)
    }

    /// Remove future lookup admission; existing `Map`/`Bytes` read owners keep
    /// their mappings alive until outstanding reads and completions retire.
    #[cfg(feature = "experimental-distributed")]
    pub(super) fn without_files(&self, layout: &WalLayout, files: &[WalFileId]) -> Self {
        Self {
            maps: self
                .maps
                .iter()
                .filter(|(id, _)| files.binary_search(&layout.file_for_map(**id)).is_err())
                .map(|(id, map)| (*id, map.clone()))
                .collect(),
        }
    }

    /// Marks every map below `map_id` non-writeable, as finalization does.
    pub fn mark_readonly_below(&mut self, map_id: MapId) {
        for (_, map) in self.maps.range_mut(..map_id) {
            map.writeable = false;
        }
    }

    /// mmap a fragment and insert it into the cache, evicting the oldest map
    /// when the cache exceeds `max_maps`. `populate = true` pre-faults the
    /// fragment with `MAP_POPULATE`; the single-host engine passes true, owner
    /// WALs pass false (see `Wal::populate_maps`).
    pub fn map(
        &mut self,
        file: &File,
        layout: &WalLayout,
        map_id: MapId,
        wal_mmap_bytes: MetricIntGauge,
        populate: bool,
    ) -> &Map {
        let map = Self::create_map(file, layout, map_id, wal_mmap_bytes, populate);
        assert!(self.maps.insert(map_id, map).is_none());
        if self.maps.len() > layout.max_maps {
            self.maps.pop_first();
        }
        self.maps.get(&map_id).unwrap()
    }

    /// mmap an already-written fragment for reading only and insert it into
    /// the cache. These pages are never pre-faulted, even when the WAL's other
    /// maps populate: the caller is restoring a read window over historical
    /// data, so paying for every page up front (possibly from disk) would only
    /// delay open, while partial reads (index lookups) touch a handful of
    /// pages per blob. Whole-frame copies bypass such maps and use `pread`
    /// instead, see `Wal::frame_source`. The map is marked non-writeable; the
    /// writer never allocates below its start position, so nothing can write
    /// through it.
    ///
    /// Never evicts. The caller sizes the set so that the writer's map plus
    /// [`INITIAL_MAPS_BUFFER`] lookahead still fit under `max_maps`.
    pub fn map_readonly(
        &mut self,
        file: &File,
        layout: &WalLayout,
        map_id: MapId,
        wal_mmap_bytes: MetricIntGauge,
    ) {
        assert!(
            self.maps.len() < layout.max_maps,
            "map_readonly would exceed max_maps {}",
            layout.max_maps
        );
        let map = Self::create_map_impl(file, layout, map_id, wal_mmap_bytes, false, false);
        assert!(self.maps.insert(map_id, map).is_none());
    }

    /// mmap a single WAL fragment without inserting it into the cache.
    /// Used by the scan-mode iterator that doesn't need the map handoff
    /// to a writer. `populate` selects `MAP_POPULATE`; owner WALs pass false.
    pub fn create_map(
        file: &File,
        layout: &WalLayout,
        map_id: MapId,
        wal_mmap_bytes: MetricIntGauge,
        populate: bool,
    ) -> Map {
        Self::create_map_impl(file, layout, map_id, wal_mmap_bytes, populate, true)
    }

    /// Map only existing bytes in a sealed fragment, including a short crash tail.
    pub(super) fn create_retained_map(
        file: &File,
        layout: &WalLayout,
        map_id: MapId,
        wal_mmap_bytes: MetricIntGauge,
    ) -> std::io::Result<Option<Map>> {
        let start = layout.offset_in_wal_file(layout.map_range(map_id).start);
        let available = file.metadata()?.len().saturating_sub(start);
        let length = available.min(layout.frag_size);
        if length == 0 {
            return Ok(None);
        }
        // SAFETY: the sealed WAL owner forbids writers, truncation and address
        // reuse. The mapping covers only existing bytes; unlink retains the inode.
        let mmap = unsafe {
            memmap2::MmapOptions::new()
                .offset(start)
                .len(usize::try_from(length).map_err(|_| {
                    std::io::Error::other("retained WAL mapping length exceeds address space")
                })?)
                .map_mut(file)?
        };
        Ok(Some(Map {
            id: map_id,
            writeable: false,
            populated: false,
            data: TrackingMMapMut::new(mmap, wal_mmap_bytes).into(),
        }))
    }

    fn create_map_impl(
        file: &File,
        layout: &WalLayout,
        map_id: MapId,
        wal_mmap_bytes: MetricIntGauge,
        populate: bool,
        writeable: bool,
    ) -> Map {
        let range = layout.map_range(map_id);
        let data = unsafe {
            let mut options = memmap2::MmapOptions::new();
            options
                .offset(layout.offset_in_wal_file(range.start))
                .len(layout.frag_size as usize);
            if populate {
                options.populate();
            }
            let mmap = options.map_mut(file).expect("Failed to mmap on wal file");
            TrackingMMapMut::new(mmap, wal_mmap_bytes).into()
        };
        Map {
            id: map_id,
            writeable,
            populated: populate,
            data,
        }
    }
}

#[cfg(test)]
#[path = "mapper_tests.rs"]
mod tests;
