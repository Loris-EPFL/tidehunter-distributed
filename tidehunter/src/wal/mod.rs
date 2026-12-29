// Submodules
pub(crate) mod allocator;
#[cfg(feature = "experimental-distributed")]
mod external;
#[cfg(all(test, feature = "experimental-distributed", target_os = "linux"))]
pub(crate) use external::fiemap;
pub(crate) mod files;
pub mod layout;
mod mapper;
pub mod position;
mod syncer;
#[cfg(test)]
pub(crate) mod test_position;
pub(crate) mod tracker;
pub(crate) mod tracking_mmap;

#[cfg(feature = "experimental-distributed")]
use crate::background_health::BackgroundHealth;
use crate::context::ReadType;
use crate::crc::{CrcFrame, CrcReadError, IntoBytesFixed};
use crate::file_reader::FileReader;
use crate::file_reader::set_direct_options;
use crate::index_blob_cache::IndexBlobFill;
use crate::lookup::{FileRange, RandomRead};
use crate::metrics::{MetricIntGauge, Metrics};
use arc_swap::ArcSwap;
use minibytes::Bytes;
use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io;
use std::ops::Range;
#[cfg(all(test, feature = "experimental-distributed"))]
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use crate::wal::mapper::WalMaps;
use crate::wal_allocator::WalAllocator;
use files::WalFiles;
use layout::WalLayout;
#[cfg(feature = "experimental-distributed")]
pub(crate) use mapper::ExternalFilePreparer;
pub(crate) use mapper::MIN_MAX_MAPS;
use mapper::{INITIAL_MAPS_BUFFER, WalMapper};
use position::{LastProcessed, MapId, WalPosition};
use syncer::WalSyncer;
use tracker::{SharedLastProcessed, WalGuard, WalTracker, WalTrackerLatch};

pub struct WalWriter {
    wal: Arc<Wal>,
    allocator: WalAllocator,
    wal_tracker: WalTracker,
    pub(crate) fp: WalFailPoints,
}

// The first file `persist_registered_files_from` synced on this thread, so a
// test can check the floor its caller passed.
#[cfg(all(test, feature = "experimental-distributed"))]
thread_local! {
    pub(crate) static FIRST_SYNCED: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

pub struct Wal {
    files: Arc<ArcSwap<WalFiles>>,
    /// `WalFiles::deletions` of `files`, held here so a reader loads it
    /// without loading the file map.
    deletions: Arc<AtomicU64>,
    layout: WalLayout,
    maps: Arc<ArcSwap<WalMaps>>,
    metrics: Arc<Metrics>,
    #[cfg(feature = "experimental-distributed")]
    background_health: Arc<BackgroundHealth>,
    #[cfg(feature = "experimental-distributed")]
    retained: bool,
    #[cfg(feature = "experimental-distributed")]
    external_preparation: Arc<external::ExternalPreparation>,
    /// Files below this id hold only finished writes and are synced; see
    /// `sync_files_through`. Read only when the distributed feature is on: the
    /// coordinator's index snapshot persists the index WAL files it names; a
    /// single-node `Db` syncs each WAL's current file instead.
    #[cfg_attr(not(feature = "experimental-distributed"), allow(dead_code))]
    synced_below: AtomicU64,
    /// One-shot: this open created the stream's first file, which still holds
    /// no byte any writer could find stale. Only an owner stream sets it;
    /// native opens leave it unset and run upstream's clear unconditionally.
    first_file_created: Option<std::sync::atomic::AtomicBool>,
    /// Whether maps created for this WAL pre-fault their pages
    /// (`MAP_POPULATE`). The single-host engine writes through its writer map
    /// and keeps the lookahead resident, so it populates. A distributed owner
    /// does not populate at mmap time: live frames are written to the target
    /// file by the coordinator (the owner writes only skip markers through the
    /// map), and populating a freshly allocated WAL would read holes at open for
    /// no benefit.
    populate_maps: bool,
}

/// Sampled native benchmark barrier work, not isolated device latency.
/// Counts include failed attempts; nanoseconds cover the same attempts.
#[cfg(feature = "experimental-distributed")]
#[derive(Clone, Copy, Debug, Default)]
pub struct ValueWalPersistenceProfile {
    /// Number of files in the registry snapshot used by this profiled barrier.
    pub registered_files: u64,
    pub file_calls: u64,
    pub file_successes: u64,
    pub file_ns: u64,
    pub namespace_calls: u64,
    pub namespace_successes: u64,
    pub namespace_ns: u64,
}

pub struct WalIterator {
    wal: Arc<Wal>,
    maps: WalMaps,
    map: Map,
    position: u64,
    skip_crc: bool,
    /// When false, the iterator does not populate `maps` (each fragment
    /// it mmaps is dropped as soon as the cursor advances past it) and
    /// `into_writer` panics — the writer needs the accumulated mmaps as
    /// its initial `WalMaps`. Set by `new_for_scan` vs `new_for_writer`.
    for_writer: bool,
}

#[derive(Clone)]
// todo only pub between wal.rs and wal_syncer.rs
pub(crate) struct Map {
    id: MapId,
    pub data: Bytes,
    writeable: bool,
    /// Whether the pages were pre-faulted with `MAP_POPULATE` at mmap time.
    /// False for the read-only historical maps restored by
    /// `WalIterator::premap_live_fragments` and for distributed owner maps.
    populated: bool,
}

pub enum WalRandomRead {
    Mapped(Bytes),
    File(FileRange),
    /// A whole index blob resident in the index blob cache; reads are
    /// slices of it (see `index_blob_cache`).
    Cached(Bytes),
    /// A syscall-path index blob admitted to the index blob cache. Built
    /// under the row lock from the `File` reader; the first read, after the
    /// lock is released, fills the cache or joins an in-flight fill, and
    /// every read is then a slice of the cached blob.
    CachedFill(IndexBlobFill),
}

/// Native allocation pin for an externally written final frame. The tracker
/// cannot advance over it until validated adoption explicitly releases it.
#[cfg(feature = "experimental-distributed")]
pub(crate) struct ExternalWalAllocation {
    /// Allocated frame position; only tests inspect it after allocation.
    #[cfg(test)]
    pub(crate) position: WalPosition,
    pub(crate) file: Arc<File>,
    pub(crate) path: std::path::PathBuf,
    pub(crate) guard: tracker::ExternalWalGuard,
}

impl WalWriter {
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn external_file_preparer(&self) -> ExternalFilePreparer {
        self.wal_tracker.external_file_preparer()
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn reserve_external(&self, frame_len: u32) -> io::Result<ExternalWalAllocation> {
        let len = u64::from(frame_len);
        if len == 0
            || len >= (1 << 30)
            || len > self.wal.layout.frag_size
            || !len.is_multiple_of(4096)
            || !self.position().is_multiple_of(4096)
            || !self.wal.layout.frag_size.is_multiple_of(4096)
            || !self.wal.layout.wal_file_size.is_multiple_of(4096)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid external WAL geometry",
            ));
        }
        let allocation = self.allocator.allocate(len);
        if let Some(skip) = allocation.need_skip_marker() {
            self.write_skip_marker(skip);
        }
        let position = allocation.allocated_position();
        let file_id = self.wal.layout.locate_file(position);
        // The mapper owns all file growth. Preallocate there before enqueueing
        // the tracker hold, so no stale fragment extension can shrink the file.
        self.wal_tracker.ensure_external_file(file_id)?;
        let files = self.wal.files.load_full();
        let file = files
            .get_checked(file_id)
            .cloned()
            .ok_or_else(|| io::Error::other("allocated WAL file missing"))?;
        let path = self.wal.layout.wal_file_name(&files.base_path, file_id);
        let guard = self.wal_tracker.allocated_external(allocation)?;
        Ok(ExternalWalAllocation {
            #[cfg(test)]
            position: WalPosition::new(position, frame_len),
            file,
            path,
            guard,
        })
    }

    pub fn write(&self, w: &PreparedWalWrite) -> Result<WalGuard, WalError> {
        Ok(self
            .multi_write(std::iter::once(w))?
            .into_iter()
            .next()
            .unwrap())
    }

    pub fn multi_write<'a>(
        &self,
        writes: impl IntoIterator<Item = &'a PreparedWalWrite> + Clone,
    ) -> Result<Vec<WalGuard>, WalError> {
        let len_aligned = writes
            .clone()
            .into_iter()
            .map(|w| self.wal.layout.align(w.len() as u64))
            .sum();
        let allocation_result = self.allocator.allocate(len_aligned);
        self.fp.fp_multi_write_after_allocate();
        if let Some(skip_marker_pos) = allocation_result.need_skip_marker() {
            self.write_skip_marker(skip_marker_pos);
        }

        let (map, mut offset) = self.get_writeable_map(allocation_result.allocated_position());

        // Calculate the end position after all writes
        let mut pos = allocation_result.allocated_position();
        let wal_batch = self.wal_tracker.allocated(allocation_result);

        let mut guards = vec![];
        for w in writes {
            let frame_size = w.len();
            // The in-memory flat index packs the entry kind into the top 2 bits of the
            // 4-byte WAL frame-length field, so frame sizes must fit in 30 bits (< 1 GiB).
            assert!(
                frame_size < (1 << 30),
                "WAL frame size {frame_size} exceeds 1 GiB limit"
            );
            let aligned_frame_size = self.wal.layout.align(frame_size as u64);
            self.fp.fp_multi_write_before_write_buf();
            let buf = write_buf_at(&map.data, offset, frame_size);
            buf.copy_from_slice(w.frame.as_ref());
            // conversion to u32 is safe - pos is less than self.frag_size,
            // and self.frag_size is asserted less than u32::MAX
            let wal_position = WalPosition::new(pos, frame_size as u32);
            guards.push(wal_batch.guard(wal_position));
            pos += aligned_frame_size;
            offset += aligned_frame_size as usize;
        }
        Ok(guards)
    }

    fn write_skip_marker(&self, position: u64) {
        let (map, offset) = self.get_writeable_map(position);
        let skip_marker = CrcFrame::skip_marker();
        let buf = write_buf_at(&map.data, offset, skip_marker.as_ref().len());
        buf.copy_from_slice(skip_marker.as_ref());
    }

    fn get_writeable_map(&self, position: u64) -> (Map, usize) {
        let (map, offset) = self.wal.layout.locate(position);
        let mut attempts: usize = 0;
        loop {
            if let Some(map) = self.wal.get_map(map) {
                assert!(map.writeable, "Map is not writable");
                return (map, offset as usize);
            }
            self.wal.metrics.wal_write_wait.inc();
            thread::sleep(Duration::from_millis(1));
            attempts += 1;
            // ~Once a second, sanity-check that the mapper thread is
            // still alive. If it died (panic, OOM, anything), no one
            // will ever create this map and the writer would otherwise
            // spin forever; surface that as a loud panic instead.
            if attempts.is_multiple_of(1000) && !self.wal_tracker.is_mapper_alive() {
                panic!(
                    "wal-mapper thread is no longer running; \
                     writer cannot make progress on map {map:?}"
                );
            }
            if attempts.is_multiple_of(10 * 1000) {
                println!(
                    "Still waiting for writable map {map:?} after {} seconds",
                    attempts / 1000
                );
            }
        }
    }

    /// Current un-initialized position,
    /// not to be used as WalPosition, only as a metric to see how many bytes were written
    pub fn position(&self) -> u64 {
        self.allocator.position()
    }

    /// Test hook: move the allocator position without creating files.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn set_position_for_test(&self, position: u64) {
        self.allocator.set_position_for_test(position);
    }

    /// Returns the last processed position from the WalTracker
    pub fn last_processed(&self) -> LastProcessed {
        self.wal_tracker.last_processed()
    }

    /// See [`WalTracker::unlatched_last_processed`].
    pub fn unlatched_last_processed(&self) -> LastProcessed {
        self.wal_tracker.unlatched_last_processed()
    }

    /// Acquires a latch that pins the externally observed `last_processed`
    /// position (see [`WalTrackerLatch`]). Blocks until every position below the
    /// latch's [`WalTrackerLatch::position`] (the received frontier captured
    /// when the latch was acquired) has been processed into the in-memory index.
    /// While the returned latch is held, [`Self::last_processed`] will not
    /// advance past that position.
    pub fn latch(&self) -> WalTrackerLatch {
        self.wal_tracker.latch()
    }

    /// Test hook: see [`WalTracker::latch_requests_sent`].
    #[cfg(any(test, feature = "test-utils"))]
    pub fn latch_requests_sent(&self) -> u64 {
        self.wal_tracker.latch_requests_sent()
    }

    /// Releases a latch acquired via [`Self::latch`] (see
    /// [`WalTracker::release_latch`]).
    pub fn release_latch(&self, latch: WalTrackerLatch) {
        self.wal_tracker.release_latch(latch)
    }

    /// Blocks until every WAL position allocated before this call is recorded
    /// in the in-memory index (see [`WalTracker::wait_processed`]). Pins
    /// nothing, unlike [`Self::latch`].
    pub fn wait_processed(&self) {
        self.wal_tracker.wait_processed()
    }

    /// [`Self::wait_processed`], and also until every position below
    /// `position`, an earlier value of [`Self::position`], is recorded in the
    /// in-memory index (see [`WalTracker::wait_processed_through`]).
    pub fn wait_processed_through(&self, position: u64) {
        self.wal_tracker.wait_processed_through(position)
    }

    /// Test hook: see [`WalTracker::wait_requests_sent`].
    #[cfg(any(test, feature = "test-utils"))]
    pub fn wait_requests_sent(&self) -> u64 {
        self.wal_tracker.wait_requests_sent()
    }

    /// Requests deletion of WAL files that have been fully processed by the relocation process up to the watermark position.
    ///
    /// Given watermark positions will be preserved.
    /// The actual file deletion is performed by the mapper thread.
    pub fn gc(&self, watermark: u64) -> io::Result<()> {
        // Send message to mapper thread to update minimum WAL position and remove old files
        self.wal_tracker.min_wal_position_updated(watermark);
        self.wal
            .metrics
            .gc_position
            .with_label_values(&[self.wal.layout.label.as_str()])
            .set(watermark as i64);
        Ok(())
    }

    /// Requests deletion of a specific set of WAL files (gaps allowed).
    /// Read-only maps over those files are dropped; files that still have a
    /// writeable map are skipped and will be reconsidered on a later call
    /// once their maps have been evicted. Blocks until the mapper has
    /// removed the deletable entries from the file map; the actual
    /// `remove_file` syscalls run on a background unlink worker.
    pub fn delete_files(&self, files: Vec<position::WalFileId>) -> io::Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        self.wal_tracker.delete_files(files);
        Ok(())
    }

    /// Waits until wal_tracker processes all in-flight messages.
    pub fn wal_tracker_barrier(&self) {
        self.wal_tracker.barrier()
    }
}

/// Where the bytes for a frame live right now: the mmap covering its
/// fragment (with the frame's offset within that map), or the WAL file for
/// a syscall read. Produced by `Wal::frame_source`; `None` there means the
/// file was garbage-collected.
enum FrameSource {
    Mapped(Map, u64),
    File(Arc<File>),
}

/// Explicit member-only read policy; native whole-record reads are unchanged.
#[cfg(feature = "experimental-distributed")]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalMemberReadPolicy {
    #[default]
    Mapped,
    Positional,
    /// Kernel-submitted positional reads; only the asynchronous executor may
    /// execute this policy. Synchronous member APIs reject it explicitly.
    Async,
}

/// Validated member range retaining its exact file, never a pathname reopened
/// after submission. Distributed readers additionally retain their PartitionLog
/// authority/segment lifetime until the completion is retired.
#[cfg(feature = "experimental-distributed")]
#[derive(Clone)]
pub(crate) struct WalMemberReadPlan {
    pub(crate) file: Arc<File>,
    pub(crate) offset: u64,
    pub(crate) len: usize,
}

impl Wal {
    #[cfg(all(target_os = "linux", feature = "test-utils"))]
    pub(crate) fn read_evidence_for_benchmark(
        &self,
        evict: bool,
    ) -> io::Result<crate::read_probe::ReadEvidence> {
        let files = self.files.load();
        if evict {
            for file in files.files.values() {
                file.sync_all()?;
            }
            self.maps.load().discard_resident_pages_for_benchmark()?;
        }
        let mut evidence = crate::read_probe::ReadEvidence::process()?;
        for file in files.files.values() {
            let (bytes, resident) = crate::read_probe::file_residency(file, evict)?;
            evidence.file_bytes += bytes;
            evidence.resident_bytes += resident;
        }
        Ok(evidence)
    }
    #[doc(hidden)] // Used by tools/tideconsole to open WAL files directly
    pub fn open(
        base_path: &Path,
        layout: WalLayout,
        metrics: Arc<Metrics>,
    ) -> io::Result<Arc<Self>> {
        Self::open_inner(
            base_path,
            layout,
            metrics,
            true,
            #[cfg(feature = "experimental-distributed")]
            Arc::new(BackgroundHealth::inactive()),
            #[cfg(feature = "experimental-distributed")]
            false,
            #[cfg(feature = "experimental-distributed")]
            false,
            #[cfg(feature = "experimental-distributed")]
            false,
        )
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn open_with_background_health(
        base_path: &Path,
        layout: WalLayout,
        metrics: Arc<Metrics>,
        background_health: Arc<BackgroundHealth>,
    ) -> io::Result<Arc<Self>> {
        Self::open_inner(
            base_path,
            layout,
            metrics,
            true,
            background_health,
            #[cfg(feature = "experimental-distributed")]
            false,
            #[cfg(feature = "experimental-distributed")]
            false,
            #[cfg(feature = "experimental-distributed")]
            false,
        )
    }

    /// Only newly created owner streams use this entry point. Recovery opens
    /// retained WALs instead: it must never zero acknowledged historical bytes.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn open_owner(
        base_path: &Path,
        layout: WalLayout,
        metrics: Arc<Metrics>,
        prewrite: bool,
    ) -> io::Result<Arc<Self>> {
        // The owner grants fragments to a remote writer: the background
        // preparer prepares their files before readiness publishes, never at open.
        Self::open_inner(
            base_path,
            layout,
            metrics,
            /* populate_maps */ false,
            Arc::default(),
            prewrite,
            /* pin_reads */ true,
            /* live_owner */ true,
        )
    }

    // Private constructor behind four public entry points; the distributed
    // flags are cfg-gated, so the default build passes four arguments.
    #[allow(clippy::too_many_arguments)]
    fn open_inner(
        base_path: &Path,
        layout: WalLayout,
        metrics: Arc<Metrics>,
        populate_maps: bool,
        #[cfg(feature = "experimental-distributed")] background_health: Arc<BackgroundHealth>,
        #[cfg(feature = "experimental-distributed")] prewrite: bool,
        #[cfg(feature = "experimental-distributed")] pin_reads: bool,
        #[cfg(feature = "experimental-distributed")] live_owner: bool,
    ) -> io::Result<Arc<Self>> {
        layout.assert_layout();
        let files = WalFiles::new(
            base_path,
            &layout,
            #[cfg(feature = "experimental-distributed")]
            pin_reads,
        )?;
        let deletions = files.load().deletions.clone();
        #[cfg(feature = "experimental-distributed")]
        let external_preparation = {
            let registry = files.load();
            // Only files that existed on disk at open can hold stale bytes: a
            // load that created the directory fresh has none (its file 0 is a
            // hole or a fallocated extent, and every read inside it sees
            // zeros). The prewrite knob zeroes reopened files at open; fresh
            // files are allocated only, and the background preparer prepares
            // each lease file before readiness publishes it.
            let prewritten_through = if prewrite && !registry.created {
                registry.files.keys().next_back().map_or(0, |&id| id.0 + 1)
            } else {
                0
            };
            let preparation = Arc::new(external::ExternalPreparation::new(
                prewrite,
                live_owner,
                prewritten_through,
            ));
            if prewrite {
                for (&id, file) in &registry.files {
                    preparation.prepare(file, id, layout.wal_file_size, &mut Vec::new())?;
                }
            }
            preparation
        };
        // Read before `files` moves into the struct: the flag is one shot and
        // one `Wal` creates each writer once. Native opens do not set it.
        #[cfg(feature = "experimental-distributed")]
        let first_file_created = if live_owner {
            Some(std::sync::atomic::AtomicBool::new(files.load().created))
        } else {
            None
        };
        #[cfg(not(feature = "experimental-distributed"))]
        let first_file_created: Option<std::sync::atomic::AtomicBool> = None;
        let wal = Wal {
            files,
            deletions,
            layout,
            maps: Default::default(),
            metrics,
            #[cfg(feature = "experimental-distributed")]
            background_health,
            #[cfg(feature = "experimental-distributed")]
            retained: false,
            #[cfg(feature = "experimental-distributed")]
            external_preparation,
            synced_below: AtomicU64::new(0),
            first_file_created,
            populate_maps,
        };
        Ok(Arc::new(wal))
    }

    /// Open a sealed distributed WAL without creating or extending files.
    /// The caller validates its durable recovery root and missing-file proofs
    /// first. An entirely reclaimed stream has an empty file registry.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn open_retained(
        base_path: &Path,
        layout: WalLayout,
        metrics: Arc<Metrics>,
    ) -> io::Result<Arc<Self>> {
        layout.assert_layout();
        let files = WalFiles::load_retained(base_path, &layout)?;
        let deletions = files.deletions.clone();
        Ok(Arc::new(Self {
            files: Arc::new(ArcSwap::from_pointee(files)),
            deletions,
            layout,
            maps: Default::default(),
            metrics,
            #[cfg(feature = "experimental-distributed")]
            background_health: Arc::default(),
            retained: true,
            #[cfg(feature = "experimental-distributed")]
            external_preparation: Arc::new(external::ExternalPreparation::new(false, false, 0)),
            synced_below: AtomicU64::new(0),
            first_file_created: None,
            // A retained stream is sealed and never gets a writer; its maps
            // are lazy historical maps (`map_readonly`/`create_retained_map`).
            populate_maps: false,
        }))
    }

    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn external_prewrite_stats(&self) -> (u64, u64, u64) {
        self.external_preparation.stats()
    }

    fn is_retained(&self) -> bool {
        #[cfg(feature = "experimental-distributed")]
        {
            self.retained
        }
        #[cfg(not(feature = "experimental-distributed"))]
        {
            false
        }
    }

    pub(crate) fn open_file(path: &Path, layout: &WalLayout) -> io::Result<File> {
        let mut options = OpenOptions::new();
        options.create(true).read(true).write(true);
        set_direct_options(&mut options, layout.direct_io);
        let file = options.open(path)?;
        Wal::resize(layout, &file)?;
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            unsafe {
                assert_eq!(
                    0,
                    libc::posix_fadvise(
                        file.as_raw_fd(),
                        0, /*offset*/
                        0, /*len*/
                        libc::POSIX_FADV_RANDOM,
                    ),
                    "fadvise failed"
                );
            }
        }
        Ok(file)
    }

    /// Read the wal position.
    /// If a pre-faulted mapping exists, it is used for reading.
    /// Otherwise the read syscall is used instead (see `frame_source`).
    ///
    /// This method returns what type of read was used along with bytes read.
    pub fn read(&self, pos: WalPosition) -> Result<(ReadType, Option<Bytes>), WalError> {
        match self.frame_source(pos, true) {
            Some(FrameSource::Mapped(map, offset)) => {
                // using CrcFrame::read_from_slice to avoid holding the larger byte array
                Ok((
                    ReadType::Mapped,
                    Some(
                        CrcFrame::read_from_slice(&map.data, offset as usize)?
                            .to_vec()
                            .into(),
                    ),
                ))
            }
            Some(FrameSource::File(file)) => {
                let bytes = FileReader::new(file, self.layout.direct_io)
                    .read_exact_at(self.layout.offset_in_wal_file(pos.offset), pos.frame_len())?;
                Ok((
                    ReadType::Syscall,
                    Some(CrcFrame::read_from_bytes(&bytes, 0)?),
                ))
            }
            None => Ok((ReadType::Syscall, None)),
        }
    }

    /// Read a bounded sub-range of an authoritative batch span, without
    /// hashing/copying its siblings. The caller MUST first prove membership from
    /// a fully validated frame and then verify the record's own CRC. This is not a
    /// general replacement for read.
    /// Kept crate-private and opt-in so native Db reads retain their CRC contract.
    #[cfg(all(test, feature = "experimental-distributed"))]
    fn checked_member_range(
        &self,
        parent: WalPosition,
        range: Range<usize>,
    ) -> Result<Range<usize>, WalError> {
        let invalid = || {
            WalError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid independently verified record range",
            ))
        };
        let span_len = parent.frame_len();
        let frame_end = parent
            .offset()
            .checked_add(parent.frame_len() as u64)
            .ok_or_else(invalid)?;
        if !parent.is_valid()
            || range.start > range.end
            || range.end > span_len
            || frame_end == 0
            || self.layout.locate(parent.offset()).0 != self.layout.locate(frame_end - 1).0
            || self.layout.direct_io
        {
            // PartitionLog explicitly uses buffered I/O. Aligned subrecord
            // direct-I/O support is a separate path, not a whole-batch fallback.
            return Err(invalid());
        }
        Ok(range)
    }

    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn plan_record_payload_range(
        &self,
        parent: WalPosition,
        range: Range<usize>,
    ) -> Result<Option<WalMemberReadPlan>, WalError> {
        let relative = self.checked_member_range(parent, range)?;
        let file = self
            .files
            .load()
            .get_checked(self.layout.locate_file(parent.offset()))
            .cloned();
        Ok(file.map(|file| WalMemberReadPlan {
            file,
            offset: self.layout.offset_in_wal_file(parent.offset()) + relative.start as u64,
            len: relative.len(),
        }))
    }

    /// Plan a whole native frame, header included, for a valid position.
    ///
    /// [`Self::plan_record_payload_range`] plans a sub-range of one frame's
    /// payload. A hybrid member read transfers the frame itself, because the
    /// reader verifies the member CRC over `frame[8..]` and decodes the header;
    /// this planner returns exactly `[length][crc][payload]`. It refuses direct
    /// I/O and a frame that crosses a file boundary, like the payload planner.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn plan_frame(
        &self,
        position: WalPosition,
    ) -> Result<Option<WalMemberReadPlan>, WalError> {
        let invalid = || {
            WalError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid independently verified frame position",
            ))
        };
        let len = position.frame_len();
        let frame_end = position
            .offset()
            .checked_add(len as u64)
            .ok_or_else(invalid)?;
        if !position.is_valid()
            || len < CrcFrame::CRC_HEADER_LENGTH
            || self.layout.locate(position.offset()).0 != self.layout.locate(frame_end - 1).0
            || self.layout.direct_io
        {
            return Err(invalid());
        }
        let file = self
            .files
            .load()
            .get_checked(self.layout.locate_file(position.offset()))
            .cloned();
        Ok(file.map(|file| WalMemberReadPlan {
            file,
            offset: self.layout.offset_in_wal_file(position.offset()),
            len,
        }))
    }
    /// The high bit closes a file to new leases; remaining bits count leases.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) const READ_PIN_CLOSED: usize = 1 << (usize::BITS - 1);

    /// Test-only: WAL file indices registered in the file table together with
    /// a read-pin counter, in offset order. This is the set a retirement can
    /// target; a file the mapper preallocated but has not registered yet is
    /// absent even though it exists on disk.
    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn registered_file_indices_for_test(&self) -> Vec<u64> {
        let files = self.files.load();
        let mut ids: Vec<u64> = files
            .read_pins
            .as_ref()
            .map(|pins| pins.keys().map(|id| id.as_u64()).collect())
            .unwrap_or_default();
        ids.sort_unstable();
        ids
    }

    /// Returns the pin counter for the registered inode containing `offset`.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn read_pin_counter(
        &self,
        offset: u64,
        expected: &std::fs::Metadata,
    ) -> io::Result<Option<Arc<std::sync::atomic::AtomicUsize>>> {
        use std::os::unix::fs::MetadataExt;

        let files = self.files.load();
        let id = self.layout.locate_file(offset);
        let Some(file) = files.get_checked(id) else {
            return Ok(None);
        };
        let actual = file.metadata()?;
        if actual.dev() != expected.dev() || actual.ino() != expected.ino() {
            return Ok(None);
        }
        Ok(files
            .read_pins
            .as_ref()
            .and_then(|pins| pins.get(&id))
            .cloned())
    }

    /// Snapshot victim counters before taking the read-admission write lock.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn file_read_pin_counters(
        &self,
        offsets: impl Iterator<Item = u64>,
    ) -> Vec<(
        position::WalFileId,
        Option<Arc<std::sync::atomic::AtomicUsize>>,
    )> {
        let files = self.files.load();
        offsets
            .map(|offset| {
                let id = self.layout.locate_file(offset);
                (
                    id,
                    files
                        .read_pins
                        .as_ref()
                        .and_then(|pins| pins.get(&id))
                        .cloned(),
                )
            })
            .collect()
    }

    /// Validate that the counter snapshot still names the current file map.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn file_read_pin_counters_current(
        &self,
        counters: &[(
            position::WalFileId,
            Option<Arc<std::sync::atomic::AtomicUsize>>,
        )],
    ) -> bool {
        let files = self.files.load();
        counters.iter().all(|(id, expected)| {
            match (
                files.read_pins.as_ref().and_then(|pins| pins.get(id)),
                expected,
            ) {
                (Some(actual), Some(expected)) => Arc::ptr_eq(actual, expected),
                (None, None) => true,
                _ => false,
            }
        })
    }

    /// The offset of `position` inside its WAL file, from the layout that owns the
    /// file arithmetic.
    ///
    /// The leased value path holds its own file handle for an open extent, so it
    /// needs the offset without a file-map lookup; calling this keeps one source of
    /// geometry with [`Self::plan_frame`] instead of a second `% wal_file_bytes`.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn offset_in_file(&self, position: WalPosition) -> u64 {
        self.layout.offset_in_wal_file(position.offset())
    }

    #[cfg(all(test, feature = "experimental-distributed"))]
    pub(crate) fn read_record_payload_range(
        &self,
        parent: WalPosition,
        range: Range<usize>,
        policy: WalMemberReadPolicy,
    ) -> Result<(ReadType, Option<Bytes>), WalError> {
        let relative = self.checked_member_range(parent, range.clone())?;
        let relative_start = relative.start;
        let relative_end = relative.end;
        let invalid = || {
            WalError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid independently verified record range",
            ))
        };
        let source = match policy {
            WalMemberReadPolicy::Mapped => self.frame_source(parent, false),
            WalMemberReadPolicy::Positional => self
                .files
                .load()
                .get_checked(self.layout.locate_file(parent.offset()))
                .cloned()
                .map(FrameSource::File),
            WalMemberReadPolicy::Async => {
                return Err(WalError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "async WAL reads require the read executor",
                )));
            }
        };
        match source {
            Some(FrameSource::Mapped(map, offset)) => {
                let start = (offset as usize)
                    .checked_add(relative_start)
                    .ok_or_else(invalid)?;
                let end = (offset as usize)
                    .checked_add(relative_end)
                    .ok_or_else(invalid)?;
                let bytes = map.data.get(start..end).ok_or_else(invalid)?;
                // Retain only the requested member, never the whole mmap.
                Ok((ReadType::Mapped, Some(bytes.to_vec().into())))
            }
            Some(FrameSource::File(file)) => {
                let offset =
                    self.layout.offset_in_wal_file(parent.offset()) + relative_start as u64;
                if policy == WalMemberReadPolicy::Mapped {
                    if range.is_empty() {
                        return Ok((ReadType::Mapped, Some(Bytes::new())));
                    }
                    let end = offset.checked_add(range.len() as u64).ok_or_else(invalid)?;
                    if end > file.metadata()?.len() {
                        return Err(invalid());
                    }
                    // SAFETY: PartitionLog keeps the file immutable and forbids
                    // truncation or address reuse while references are live.
                    // The checked range covers only existing member bytes.
                    let map = unsafe {
                        memmap2::MmapOptions::new()
                            .offset(offset)
                            .len(range.len())
                            .map(file.as_ref())?
                    };
                    return Ok((ReadType::Mapped, Some(map[..].to_vec().into())));
                }
                let mut bytes = vec![0; range.len()];
                file.read_exact_at(&mut bytes, offset)?;
                Ok((ReadType::Syscall, Some(bytes.into())))
            }
            None => Ok((ReadType::Syscall, None)),
        }
    }

    /// Returns whether the frame at `pos` is still readable: its fragment
    /// is mapped, or its WAL file has not been garbage-collected. `false`
    /// corresponds exactly to the `Ok(None)` that [`Self::read`] returns
    /// for reclaimed positions (both go through [`Self::frame_source`]).
    /// Pure lookup — no I/O and no map creation.
    pub(crate) fn is_reachable(&self, pos: WalPosition) -> bool {
        self.frame_source(pos, false).is_some()
    }

    pub fn random_reader_at(
        &self,
        pos: WalPosition,
        inner_offset: usize,
    ) -> Result<WalRandomRead, WalError> {
        self.reader_at(pos, inner_offset, false)
    }

    /// Like [`Self::random_reader_at`], for a caller that will read the whole
    /// frame: a fragment whose pages were not pre-faulted is served through
    /// the file, so the frame comes in one `pread` instead of a fault per
    /// page (see `frame_source`).
    pub fn whole_frame_reader_at(
        &self,
        pos: WalPosition,
        inner_offset: usize,
    ) -> Result<WalRandomRead, WalError> {
        self.reader_at(pos, inner_offset, true)
    }

    fn reader_at(
        &self,
        pos: WalPosition,
        inner_offset: usize,
        whole_frame: bool,
    ) -> Result<WalRandomRead, WalError> {
        match self.frame_source(pos, whole_frame) {
            Some(FrameSource::Mapped(map, offset)) => {
                let offset = offset as usize;
                let header_end = offset + CrcFrame::CRC_HEADER_LENGTH;
                let data = map.data.slice(
                    header_end + inner_offset
                        ..header_end + pos.frame_len() - CrcFrame::CRC_HEADER_LENGTH,
                );
                Ok(WalRandomRead::Mapped(data))
            }
            Some(FrameSource::File(file)) => {
                let offset = self.layout.offset_in_wal_file(pos.offset);
                let header_end = offset + CrcFrame::CRC_HEADER_LENGTH as u64;
                let range = (header_end + inner_offset as u64)..(offset + pos.frame_len() as u64);
                Ok(WalRandomRead::File(FileRange::new(
                    FileReader::new(file, self.layout.direct_io),
                    range,
                )))
            }
            None => panic!(
                "attempt to access non existing file {:?}",
                self.layout.locate_file(pos.offset)
            ),
        }
    }

    /// Resolves where the bytes for the frame at `pos` come from: the mmap
    /// covering its fragment, the WAL file (syscall read), or nowhere
    /// because the file was garbage-collected. Single source of truth for
    /// position resolution — `read`, `random_reader_at` and `is_reachable`
    /// must agree on when a position is gone, so any new resolution
    /// dimension belongs here, not in a caller.
    ///
    /// `whole_frame` says the caller will copy the entire frame. A map whose
    /// pages were not pre-faulted (a read-only historical map, or an owner
    /// map the deferred prefault has not populated yet; see `Wal::populate_maps`)
    /// or a map advised random (`WalLayout::random_maps`) is then resolved to
    /// the file instead: copying a cold frame through such a map would fault it
    /// in piece by piece, while a single `pread` fetches the whole range at
    /// once. Partial reads keep
    /// using the map; they touch a handful of pages. The file always exists
    /// while such a map does: premapping requires it at open and
    /// `delete_files` skips files that have a map.
    fn frame_source(&self, pos: WalPosition, whole_frame: bool) -> Option<FrameSource> {
        assert_ne!(
            pos,
            WalPosition::INVALID,
            "Trying to read invalid wal position"
        );
        let (map, offset) = self.layout.locate(pos.offset);
        if let Some(map) = self.get_map(map)
            && (!whole_frame || map.populated && !self.layout.random_maps)
        {
            return Some(FrameSource::Mapped(map, offset));
        }
        self.files
            .load()
            .get_checked(self.layout.locate_file(pos.offset))
            .map(|file| FrameSource::File(file.clone()))
    }

    fn get_map(&self, id: MapId) -> Option<Map> {
        self.maps.load().get(id).cloned()
    }

    /// Resize to fit the map.
    fn extend_to_map_id(layout: &WalLayout, file: &File, map_id: MapId) -> io::Result<()> {
        let end = Self::map_end_in_file(layout, map_id);
        let len = file.metadata()?.len();
        if len < end {
            file.set_len(end)?;
        }
        Ok(())
    }

    /// Whether `file` is long enough to hold all of fragment `map_id`.
    fn covers_map(layout: &WalLayout, file: &File, map_id: MapId) -> io::Result<bool> {
        Ok(file.metadata()?.len() >= Self::map_end_in_file(layout, map_id))
    }

    /// Byte offset within its WAL file at which fragment `map_id` ends.
    fn map_end_in_file(layout: &WalLayout, map_id: MapId) -> u64 {
        let end = layout.offset_in_wal_file(layout.map_range(map_id).end);
        // The last fragment of a file ends on the file boundary, which the
        // modulo maps to 0.
        if end == 0 { layout.wal_file_size } else { end }
    }

    /// Resize the file to fit the current layout
    fn resize(layout: &WalLayout, file: &File) -> io::Result<()> {
        let len = file.metadata()?.len();
        let r = len % layout.frag_size;
        if r != 0 {
            file.set_len(len + layout.frag_size - r)?;
        }
        Ok(())
    }

    /// Iterate wal from the position after given position. The returned
    /// iterator does not retain mmapped fragments past the cursor and
    /// cannot be turned into a writer — use `wal_iterator_for_writer`
    /// for that.
    pub fn wal_iterator_for_scan(self: &Arc<Self>, position: u64) -> Result<WalIterator, WalError> {
        WalIterator::new_for_scan(self.clone(), position)
    }

    /// Like `wal_iterator_for_scan`, but retains every mmapped fragment in the
    /// iterator's `WalMaps` so they can be handed off to a `WalWriter`
    /// via `into_writer`.
    pub fn wal_iterator_for_writer(
        self: &Arc<Self>,
        position: u64,
    ) -> Result<WalIterator, WalError> {
        WalIterator::new_for_writer(self.clone(), position)
    }

    /// Returns wal writer positions after a given valid write position.
    /// If None is given as position, the returned writer writes from the beginning of the wal.
    pub fn writer_after(
        self: &Arc<Self>,
        position: Option<WalPosition>,
    ) -> Result<WalWriter, WalError> {
        self.writer_after_premapped(position, std::iter::empty())
    }

    /// Like [`Self::writer_after`], but first restores read-only mmaps over
    /// the most recent fragments below the writer that still hold `live`
    /// positions. See [`WalIterator::premap_live_fragments`] for what gets
    /// mapped and why.
    pub fn writer_after_premapped(
        self: &Arc<Self>,
        position: Option<WalPosition>,
        live: impl IntoIterator<Item = WalPosition>,
    ) -> Result<WalWriter, WalError> {
        let position = if let Some(position) = position {
            self.layout.next_after_wal_position(position)
        } else {
            0
        };
        let mut iterator = self.wal_iterator_for_writer(position)?;
        iterator.premap_live_fragments(live)?;
        Ok(iterator.into_writer(None))
    }

    /// Ensure every live file holding an offset at or above `position` is
    /// written to disk (blocking call); with 0, every live file.
    ///
    /// Frames are msync'd by the background `WalSyncer` with no completion
    /// guarantee, so a caller that persists references to frames written
    /// since some position syncs from there: a frame can be in any file
    /// written since, not only in the newest one. Returns how many files it
    /// synced.
    ///
    /// Takes the files out of the current file set before it syncs them:
    /// holding the set across the syncs would keep every file of it open,
    /// and the unlinker of a file deleted meanwhile waits for its last
    /// handle.
    pub fn fsync_from(&self, position: u64) -> io::Result<u64> {
        let first = self.layout.locate_file(position);
        let files: Vec<Arc<File>> = self
            .files
            .load()
            .files
            .range(first..)
            .map(|(_, file)| file.clone())
            .collect();
        let mut synced = 0;
        for file in files {
            file.sync_all()?;
            synced += 1;
        }
        Ok(synced)
    }

    /// `position`, or the start of the file it is in when this WAL has not
    /// created that file yet. The allocator enters a new file before the
    /// mapper creates it, so the writer's position can be in a file that does
    /// not exist, while every frame written so far is in one that does.
    pub(crate) fn within_created_files(&self, position: u64) -> u64 {
        let file = self.layout.locate_file(position);
        if self.files.load().get_checked(file).is_some() {
            position
        } else {
            self.layout.file_start(file)
        }
    }

    /// Persist every registered file up to and including `last`, then the
    /// directory entries. A snapshot calls this before it stores a control
    /// region that depends on these files: the map syncer runs asynchronously
    /// and gives no order relative to the snapshot.
    ///
    /// Every write below `complete_below` has finished, so files below it are
    /// never written again. A later call skips the files this call syncs below
    /// that id; the others it syncs again.
    ///
    /// Native `Db` syncs each WAL's current file (`fsync`); this is the
    /// coordinator's index-snapshot path, hence the dead-code allowance in a
    /// build without the distributed feature.
    #[cfg_attr(not(feature = "experimental-distributed"), allow(dead_code))]
    pub(crate) fn sync_files_through(
        &self,
        last: position::WalFileId,
        complete_below: position::WalFileId,
    ) -> io::Result<()> {
        // Acquire pairs with the Release below: a raised floor follows the
        // completed syncs of the files under it. u64::MAX is the fail-closed
        // latch: after one failed sync no later snapshot can trust the files.
        let floor = position::WalFileId(self.synced_below.load(Ordering::Acquire));
        if floor.0 == u64::MAX {
            return Err(io::Error::other(
                "WAL sync failed for an earlier control-region store",
            ));
        }
        let (base_path, selected) = {
            let files = self.files.load_full();
            let selected: Vec<Arc<File>> = if floor <= last {
                files
                    .files
                    .range(floor..=last)
                    .map(|(_, file)| Arc::clone(file))
                    .collect()
            } else {
                Vec::new()
            };
            (files.base_path.clone(), selected)
        };
        let synced = (|| -> io::Result<()> {
            for file in selected {
                file.sync_all()?;
            }
            File::open(&base_path)?.sync_all()
        })();
        if let Err(error) = synced {
            self.synced_below.store(u64::MAX, Ordering::Release);
            return Err(error);
        }
        let synced_below = complete_below.0.min(last.0.saturating_add(1));
        self.synced_below.fetch_max(synced_below, Ordering::Release);
        Ok(())
    }

    /// Complete deletion authorized by a durable distributed recovery root.
    ///
    /// The caller must have sealed the stream, dropped its writer/mapper and
    /// serialized retirement. No new writer may ever reopen this generation.
    /// Removing lookup admission does not invalidate existing `Arc<File>` or
    /// mapped `Bytes` owners; Unix keeps their inode/mapping alive after unlink.
    /// A partial failure is retried from the already-durable retirement root.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn retire_files(&self, ids: &[position::WalFileId]) -> io::Result<()> {
        if ids.windows(2).any(|pair| pair[0] >= pair[1])
            || ids
                .iter()
                .any(|id| id.0.checked_mul(self.layout.wal_file_size).is_none())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid WAL retirement IDs",
            ));
        }
        if ids.is_empty() {
            return Ok(());
        }
        let files = self.files.load_full();
        let maps = self.maps.load_full();
        self.maps
            .store(Arc::new(maps.without_files(&self.layout, ids)));
        let (remaining, _removed) = files.without_files(ids);
        self.files.store(Arc::new(remaining));
        for id in ids {
            match std::fs::remove_file(self.layout.wal_file_name(&files.base_path, *id)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        File::open(&files.base_path)?.sync_all()
    }

    /// Cold-path benchmark observation; it does not inspect or fault WAL pages.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn registered_file_count(&self) -> usize {
        self.files.load().files.len()
    }

    /// Observe registered file lengths at a diagnostic boundary. Lengths include
    /// preallocated space and do not represent dirty or physically written bytes.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn registered_file_inventory(&self) -> io::Result<(usize, u64)> {
        let files = self.files.load_full();
        let mut bytes = 0_u64;
        for file in files.files.values() {
            bytes = bytes.checked_add(file.metadata()?.len()).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "WAL file length sum overflow")
            })?;
        }
        Ok((files.files.len(), bytes))
    }

    /// Persist every file currently registered and its directory entry.
    ///
    /// The experimental partition service serializes append/persist and invokes
    /// this only after its complete frame has been copied into a registered map.
    /// Unlike `fsync`, this covers a completed frame in an older file even when
    /// the mapper has already created a newer file ahead of the writer. This is
    /// a conservative initial barrier, not an optimized dirty-file/group commit.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn persist_registered_files(&self) -> io::Result<()> {
        let files = self.files.load_full();
        for file in files.files.values() {
            file.sync_all()?;
        }
        File::open(&files.base_path)?.sync_all()
    }

    /// Persist the files from the one holding `offset` on, and the directory.
    /// For a caller that knows everything below `offset` is already durable, as
    /// a fence or a seal of an owner stream does: its cost then follows the
    /// unsynced tail, not the number of files. Returns the files synced.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn persist_registered_files_from(&self, offset: u64) -> io::Result<usize> {
        let files = self.files.load_full();
        let mut synced = 0;
        for file in files.files.range(self.layout.locate_file(offset)..) {
            #[cfg(test)]
            if synced == 0 {
                FIRST_SYNCED.set(Some(file.0.0));
            }
            file.1.sync_all()?;
            synced += 1;
        }
        File::open(&files.base_path)?.sync_all()?;
        Ok(synced)
    }

    /// Profile the same conservative barrier without adding clocks to its
    /// unprofiled path. A failing call still contributes its attempted work.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn persist_registered_files_profiled(
        &self,
        profile: &mut ValueWalPersistenceProfile,
    ) -> io::Result<()> {
        let files = self.files.load_full();
        profile.registered_files = files.files.len() as u64;
        for file in files.files.values() {
            let began = std::time::Instant::now();
            let result = file.sync_all();
            profile.file_ns += began.elapsed().as_nanos() as u64;
            profile.file_calls += 1;
            profile.file_successes += u64::from(result.is_ok());
            result?;
        }
        let began = std::time::Instant::now();
        let result = File::open(&files.base_path).and_then(|directory| directory.sync_all());
        profile.namespace_ns += began.elapsed().as_nanos() as u64;
        profile.namespace_calls += 1;
        profile.namespace_successes += u64::from(result.is_ok());
        result
    }

    /// Persist the file containing a completed frame, even if mapping lookahead
    /// has made another file `current_file`. Returns its exact file identity.
    /// The experimental caller must also call `persist_namespace` before its
    /// first durable acknowledgement in that file. A prior successful namespace
    /// sync for this exact file may be reused only while it cannot be removed or
    /// replaced. `sync_data` also persists retrieval-required file-size changes
    /// from mapper `set_len`; the separate directory barrier persists the name.
    /// This changes no native `Db` durability path.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn persist_frame_file(
        &self,
        position: WalPosition,
    ) -> io::Result<position::WalFileId> {
        let files = self.files.load_full();
        let id = self.layout.locate_file(position.offset());
        let file = files.get_checked(id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "completed WAL frame file disappeared",
            )
        })?;
        // Linux fdatasync retains file size/allocation metadata needed to read
        // data after extension; the caller separately syncs the directory name.
        file.sync_data()?;
        Ok(id)
    }

    /// Make existing WAL filenames durable. The caller must sync a referenced
    /// file first and retain any successful proof only for this `Wal` handle.
    #[cfg(feature = "experimental-distributed")]
    pub(crate) fn persist_namespace(&self) -> io::Result<()> {
        let files = self.files.load_full();
        File::open(&files.base_path)?.sync_all()
    }

    /// Get the minimum WAL position based on the oldest WAL file present.
    /// For sparsely-GC'd WALs (index) this is the lowest still-live file id;
    /// it is not a guarantee that every byte below it has been reclaimed.
    pub fn min_wal_position(&self) -> u64 {
        self.files.load().min_file_id().0 * self.layout.wal_file_size
    }

    /// How many fragments are mapped.
    #[cfg(test)]
    pub(crate) fn mapped_fragments(&self) -> usize {
        self.maps.load().len()
    }

    /// How many times files of this WAL were deleted. It only grows, and it
    /// grows before a deleted file stops being readable: a reader that loads
    /// it before an index lookup and finds the looked-up position unreadable
    /// afterwards can tell from an unchanged count that the file was gone
    /// before the lookup.
    pub(crate) fn deletions(&self) -> u64 {
        self.deletions.load(Ordering::SeqCst)
    }

    /// Snapshot of currently-open WAL file ids, ordered ascending.
    /// Used by the snapshot path to compute the set of unreferenced files
    /// to delete (sparse GC). The active writer file is included.
    pub(crate) fn file_ids(&self) -> Vec<position::WalFileId> {
        self.files.load().files.keys().copied().collect()
    }

    pub fn wal_file_size(&self) -> u64 {
        self.layout.wal_file_size
    }

    pub fn layout(&self) -> &WalLayout {
        &self.layout
    }

    /// Returns the file descriptor of the wal file
    #[cfg(test)]
    pub(crate) fn file(&self) -> File {
        self.files.load().current_file().try_clone().unwrap()
    }
}

impl WalIterator {
    /// Scan-mode iterator. Fragments are mmapped on demand for the
    /// cursor and dropped as soon as the cursor advances past them;
    /// `into_writer` panics on this iterator.
    fn new_for_scan(wal: Arc<Wal>, position: u64) -> Result<Self, WalError> {
        Self::new_impl(wal, position, false)
    }

    /// Writer-mode iterator. Every fragment the iterator opens is
    /// retained in `WalMaps` so that `into_writer` can hand them to
    /// the resulting `WalWriter`.
    fn new_for_writer(wal: Arc<Wal>, position: u64) -> Result<Self, WalError> {
        Self::new_impl(wal, position, true)
    }

    fn new_impl(wal: Arc<Wal>, position: u64, for_writer: bool) -> Result<Self, WalError> {
        if for_writer && wal.is_retained() {
            return Err(
                io::Error::new(io::ErrorKind::PermissionDenied, "retained WAL is sealed").into(),
            );
        }
        let mut maps = WalMaps::default();
        let (map_id, _) = wal.layout.locate(position);
        let files = wal.files.load();
        let map = Self::make_map(
            &wal.layout,
            map_id,
            &files,
            &mut maps,
            wal.metrics.wal_mmap_bytes.clone(),
            for_writer,
            &wal,
        )?;
        // A retained WAL is sealed and never extends a short or unlinked
        // file, so a missing first map is the end of its scan.
        let map = if wal.is_retained() {
            map.ok_or(WalError::EndOfWal)?
        } else {
            map.expect("First map must be available") // todo check this is actually true
        };
        Ok(Self {
            maps,
            wal,
            position,
            map,
            skip_crc: false,
            for_writer,
        })
    }

    #[allow(clippy::should_implement_trait)] // todo better name
    pub fn next(&mut self) -> Result<(WalPosition, Bytes), WalError> {
        let frame = self.read_one();
        let frame = if matches!(frame, Err(WalError::Crc(CrcReadError::SkipMarker))) {
            // handle skip marker - jump to next frag
            let next_map = self.map.id.next_map();
            self.position = self.wal.layout.map_range(next_map).start;
            self.read_one()?
        } else {
            frame?
        };
        let position = WalPosition::new(
            self.position,
            (frame.len() + CrcFrame::CRC_HEADER_LENGTH) as u32,
        );
        self.position += self
            .wal
            .layout
            .align((frame.len() + CrcFrame::CRC_HEADER_LENGTH) as u64);
        Ok((position, frame))
    }

    fn read_one(&mut self) -> Result<Bytes, WalError> {
        let (map_id, offset) = self.wal.layout.locate(self.position);
        if self.map.id != map_id {
            let files = self.wal.files.load();
            let Some(map) = Self::make_map(
                &self.wal.layout,
                map_id,
                &files,
                &mut self.maps,
                self.wal.metrics.wal_mmap_bytes.clone(),
                self.for_writer,
                &self.wal,
            )?
            else {
                return Err(WalError::EndOfWal);
            };
            self.map = map;
        }
        if self.skip_crc {
            Ok(CrcFrame::read_unchecked_from_bytes(
                &self.map.data,
                offset as usize,
            )?)
        } else {
            Ok(CrcFrame::read_from_bytes(&self.map.data, offset as usize)?)
        }
    }

    /// Skip CRC verification when reading frames.
    /// Useful for inspection tools that prioritise speed or need to read potentially
    /// corrupted WAL files.
    pub fn set_skip_crc(&mut self, skip_crc: bool) {
        self.skip_crc = skip_crc;
    }

    fn make_map(
        layout: &WalLayout,
        map_id: MapId,
        files: &WalFiles,
        maps: &mut WalMaps,
        wal_mmap_bytes: MetricIntGauge,
        for_writer: bool,
        wal: &Wal,
    ) -> Result<Option<Map>, WalError> {
        // Check if the file still exists before trying to extend it.
        // GC may have removed the file asynchronously (via the mapper thread)
        // between iterator steps.
        let Some(file) = files.get_checked(layout.file_for_map(map_id)) else {
            return Ok(None);
        };
        if wal.is_retained() {
            return WalMaps::create_retained_map(file, layout, map_id, wal_mmap_bytes)
                .map_err(WalError::from);
        }
        Wal::extend_to_map_id(layout, file, map_id)?;
        if for_writer {
            Ok(Some(
                maps.map(file, layout, map_id, wal_mmap_bytes, wal.populate_maps)
                    .clone(),
            ))
        } else {
            Ok(Some(WalMaps::create_map(
                file,
                layout,
                map_id,
                wal_mmap_bytes,
                wal.populate_maps,
            )))
        }
    }

    /// Restores the read window over historical fragments before this
    /// iterator is turned into a writer.
    ///
    /// The mapper only maps forward from the writer's fragment and evicts the
    /// lowest `MapId` first, so in steady state the mapped set is the
    /// writer's fragment, [`INITIAL_MAPS_BUFFER`] unwritten lookahead
    /// fragments, and the `max_maps - INITIAL_MAPS_BUFFER - 1` most recently
    /// finalized ones. A writer created on an existing WAL starts with only
    /// its own fragment plus whatever this iterator traversed to reach it:
    /// for the replay WAL that is every fragment replay read, for the index
    /// WAL (`Db::open` goes through `Wal::writer_after_premapped`) nothing,
    /// so without this every index blob written before a restart is served
    /// through the syscall read path until its cell happens to be flushed
    /// again. This maps the most recent fragments below the writer's that
    /// hold at least one position from `live`, as many as fit under
    /// `max_maps` once the writer's fragment, the fragments already
    /// retained, and the lookahead are accounted for.
    ///
    /// The maps are read-only and lazily faulted (see
    /// [`WalMaps::map_readonly`]); partial reads use them, whole-frame copies
    /// go through `pread` instead (see `Wal::frame_source`). Fragments whose
    /// file has been garbage-collected, or which their file no longer fully
    /// covers, are skipped. Eviction stays oldest-first, so these maps age
    /// out as the writer advances; sparse GC also drops them as soon as it
    /// deletes their file (see `WalMapperThread::delete_files`).
    ///
    /// Returns the number of fragments mapped.
    pub fn premap_live_fragments(
        &mut self,
        live: impl IntoIterator<Item = WalPosition>,
    ) -> Result<usize, WalError> {
        assert!(
            self.for_writer,
            "premap_live_fragments called on a scan-mode WalIterator"
        );
        let layout = &self.wal.layout;
        let budget = layout
            .max_maps
            .saturating_sub(INITIAL_MAPS_BUFFER + self.maps.len());
        if budget == 0 {
            return Ok(0);
        }
        let writer_map = self.map.id;
        let candidates: BTreeSet<MapId> = live
            .into_iter()
            .filter(|pos| pos.is_valid())
            .map(|pos| layout.locate(pos.offset()).0)
            .filter(|map_id| *map_id < writer_map && !self.maps.contains(*map_id))
            .collect();
        let files = self.wal.files.load();
        let mut mapped = 0;
        for map_id in candidates.into_iter().rev() {
            if mapped == budget {
                break;
            }
            // Sparse GC may have removed the file; positions in it are
            // unreadable regardless of mapping.
            let Some(file) = files.get_checked(layout.file_for_map(map_id)) else {
                continue;
            };
            // A live position in a fragment the file no longer covers is
            // corruption. Leave it on the syscall path, which fails loudly
            // on read, rather than growing the file with zeros and reporting
            // every key in the fragment as missing.
            if !Wal::covers_map(layout, file, map_id)? {
                continue;
            }
            self.maps.map_readonly(
                file,
                layout,
                map_id,
                self.wal.metrics.wal_mmap_bytes.clone(),
            );
            mapped += 1;
        }
        Ok(mapped)
    }

    pub fn into_writer(self, position_override: Option<u64>) -> WalWriter {
        self.into_writer_with_last_processed(position_override, SharedLastProcessed::default())
    }

    /// Like [`Self::into_writer`], but the tracker publishes its externally
    /// observed `last_processed` into `last_processed`, so the caller can
    /// hand that handle to readers built before the writer exists.
    pub fn into_writer_with_last_processed(
        mut self,
        position_override: Option<u64>,
        last_processed: SharedLastProcessed,
    ) -> WalWriter {
        assert!(
            self.for_writer,
            "into_writer called on a scan-mode WalIterator — construct via wal_iterator_for_writer"
        );
        let position = position_override.unwrap_or(self.position);
        let (writer_map, offset_in_map) = self.wal.layout.locate(position);
        if let Some(map) = self.maps.get(writer_map) {
            assert!(
                map.writeable,
                "writer start position {position} falls in a read-only premapped fragment"
            );
        }

        // A writer that starts in file 0 of a stream this open created has
        // nothing to clear: the new file reads as zero everywhere. Skipping the
        // clear avoids faulting and journaling one page per 4 KiB of the first
        // fragment inside the caller's open. At a 1 GiB fragment that clear
        // costs seconds per stream and, with one stream per owner opening at
        // once, exceeds the owner's fencing deadline. Every other writer keeps
        // the clear, so a stale frame above its start can never replay.
        let fresh_start = self.wal.first_file_created.as_ref().is_some_and(|flag| {
            self.wal.layout.locate_file(position) == position::WalFileId(0)
                && flag.swap(false, Ordering::Relaxed)
        });
        if !fresh_start {
            self.clear_fragment_from_position(position);
        }

        // Replay maps every fragment it reads as writeable, but the writer
        // never writes below its start, so nothing finalizes the fragments
        // below the writer's. Left writeable, they would keep their files
        // out of GC until evicted, and a prefix GC would delete the files
        // above them, leaving a hole in the WAL. Mark them read-only, as
        // finalization does. The exception is the fragment right below a
        // writer that starts at the first byte of its fragment: the tracker
        // finalizes that one on the first write, which also syncs it and
        // tops up the mapper's lookahead.
        let keep_writeable_from = if offset_in_map == 0 {
            writer_map.prev_map()
        } else {
            Some(writer_map)
        };
        if let Some(map_id) = keep_writeable_from {
            self.maps.mark_readonly_below(map_id);
        }

        let syncer = WalSyncer::start(
            self.wal.metrics.clone(),
            self.wal.layout.label.clone(),
            #[cfg(feature = "experimental-distributed")]
            self.wal.background_health.clone(),
        );
        self.wal.maps.store(Arc::new(self.maps));
        let mapper = WalMapper::start(&self.wal, syncer);
        // The writer doesn't use `self.map` directly — it looks up the
        // correct map via `get_writeable_map` against `self.wal.maps`,
        // creating the file/mapping on demand via the mapper thread if
        // missing. So `position` being in a fragment we never loaded
        // (e.g. crash between `write_skip_marker` and `get_writeable_map`,
        // see `clear_fragment_from_position` doc) is fine — the writer
        // will materialise it on first write.
        let wal_tracker = WalTracker::start(
            self.wal.layout.clone(),
            mapper,
            LastProcessed::new(position),
            self.wal.metrics.clone(),
            #[cfg(feature = "experimental-distributed")]
            self.wal.background_health.clone(),
            last_processed,
        );
        let allocator = WalAllocator::new(self.wal.layout.clone(), position);
        WalWriter {
            wal: self.wal,
            allocator,
            wal_tracker,
            #[allow(clippy::default_constructed_unit_structs)]
            fp: WalFailPoints::default(),
        }
    }

    /// Fills fragment with zeroes from given position to the end of the fragment.
    ///
    /// If `position` falls in a fragment we don't currently have mapped
    /// this is a no-op: typically replay consumed a skip marker that
    /// advanced `self.position` into the next fragment but `make_map`
    /// then returned `EndOfWal` (the file for that fragment doesn't
    /// exist yet). This can happen in production after a crash between
    /// `multi_write`'s `write_skip_marker` and `get_writeable_map`
    /// steps: the skip marker is on disk but the next fragment's file
    /// was never created. There's no data to zero in a fragment that
    /// doesn't exist; the writer that takes over from this iterator
    /// will create the file lazily via the mapper thread when its first
    /// write lands there.
    /// Zeroes the fragment suffix from `position` to the fragment end.
    ///
    /// A writer never resumes above the replay position it was created at, so
    /// everything after it in the fragment is either a torn frame or space the
    /// writer has not reached; clearing the whole suffix leaves zeros either
    /// way and cannot resurrect a stale frame from an earlier generation.
    fn clear_fragment_from_position(&self, position: u64) {
        let (map_id, offset) = self.wal.layout.locate(position);
        if map_id != self.map.id {
            return;
        }

        let map_range = self.wal.layout.map_range(map_id);
        let fragment_size = (map_range.end - map_range.start) as usize;
        let bytes_to_zero = fragment_size - offset as usize;

        if bytes_to_zero > 0 {
            let buf = write_buf_at(&self.map.data, offset as usize, bytes_to_zero);
            buf.fill(0);
        }
    }

    pub fn wal(&self) -> &Wal {
        &self.wal
    }
}

impl WalRandomRead {
    /// How reads through this reader are served. For `CachedFill` the
    /// answer depends on whether this reader led the fill, so call it after
    /// the reads it is meant to label (see `IndexBlobFill::read_type`).
    pub fn read_type(&self) -> ReadType {
        match self {
            WalRandomRead::Mapped(_) => ReadType::Mapped,
            WalRandomRead::File(_) => ReadType::Syscall,
            WalRandomRead::Cached(_) => ReadType::Cached,
            WalRandomRead::CachedFill(fill) => fill.read_type(),
        }
    }
}

impl RandomRead for WalRandomRead {
    fn read(&self, range: Range<usize>) -> Bytes {
        match self {
            WalRandomRead::Mapped(bytes) | WalRandomRead::Cached(bytes) => bytes.slice(range),
            WalRandomRead::File(fr) => fr.read(range),
            WalRandomRead::CachedFill(fill) => fill.read(range),
        }
    }

    fn len(&self) -> usize {
        match self {
            WalRandomRead::Mapped(bytes) | WalRandomRead::Cached(bytes) => bytes.len(),
            WalRandomRead::File(range) => range.len(),
            WalRandomRead::CachedFill(fill) => fill.len(),
        }
    }
}

#[allow(clippy::mut_from_ref)] // todo look more into it?
fn write_buf_at(data: &Bytes, offset: usize, len: usize) -> &mut [u8] {
    unsafe {
        let ptr = data.as_ptr().add(offset) as *mut u8;
        std::slice::from_raw_parts_mut(ptr, len)
    }
}

pub struct PreparedWalWrite {
    frame: CrcFrame,
}

impl PreparedWalWrite {
    pub fn new(t: &impl IntoBytesFixed) -> Self {
        let frame = CrcFrame::new(t);
        Self { frame }
    }

    pub fn len(&self) -> usize {
        self.frame.len_with_header()
    }
}

#[allow(dead_code)]
#[derive(Debug)]
pub enum WalError {
    Io(io::Error),
    Crc(CrcReadError),
    EndOfWal,
}

impl From<CrcReadError> for WalError {
    fn from(value: CrcReadError) -> Self {
        Self::Crc(value)
    }
}

impl From<io::Error> for WalError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

// WalFailPoints definitions
#[cfg(not(test))]
#[derive(Default)]
pub(crate) struct WalFailPoints;

#[cfg(test)]
pub(crate) struct WalFailPoints(pub(crate) ArcSwap<WalFailPointsInner>);

#[cfg(test)]
#[derive(Default)]
pub(crate) struct WalFailPointsInner {
    /// Hit by a write after it took its WAL position, before it reports the
    /// allocation to the tracker.
    pub fp_multi_write_after_allocate: crate::failpoints::FailPoint,
    pub fp_multi_write_before_write_buf: crate::failpoints::FailPoint,
}

#[cfg(test)]
impl Default for WalFailPoints {
    fn default() -> Self {
        Self(ArcSwap::from_pointee(WalFailPointsInner::default()))
    }
}

#[cfg(not(test))]
impl WalFailPoints {
    pub fn fp_multi_write_after_allocate(&self) {}

    pub fn fp_multi_write_before_write_buf(&self) {}
}

#[cfg(test)]
impl WalFailPoints {
    pub fn fp_multi_write_after_allocate(&self) {
        self.0.load().fp_multi_write_after_allocate.fp();
    }

    pub fn fp_multi_write_before_write_buf(&self) {
        self.0.load().fp_multi_write_before_write_buf.fp();
    }
}

#[cfg(test)]
#[path = "fresh_stream_tests.rs"]
mod fresh_stream_tests;

#[cfg(test)]
mod tests;
