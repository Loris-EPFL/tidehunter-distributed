//! Test access to the table: openers, shortcuts and the arming of its hooks.

use crate::db::CONTROL_REGION_FILE;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::loader::{CutLatch, CutSources, KsContextVec};
use crate::distributed::hybrid::position::VersionPosition;
use crate::distributed::hybrid::region::HybridRegionStore;
use crate::distributed::hybrid::snapshot::StoredSnapshot;
use crate::distributed::hybrid::table::{HybridTable, ResolvedValue, TableInner};
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::BatchVersion;
use crate::key_shape::{KeyShape, KeySpace};
use crate::metrics::Metrics;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

impl HybridTable {
    /// [`Self::open_with_region`] over the control region stored in `dir`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_with_partitions(
        dir: &Path,
        shape: Arc<KeyShape>,
        config: &HybridIndexConfig,
        cuts: CutSources,
        metrics: Arc<Metrics>,
        partitions: &[u32],
        retained_streams: &[(u32, u64)],
    ) -> Result<Self, LocalDbError> {
        let region = HybridRegionStore::read(&dir.join(CONTROL_REGION_FILE))?;
        Self::open_with_region(
            dir,
            shape,
            config,
            cuts,
            metrics,
            partitions,
            retained_streams,
            region,
        )
    }

    /// Opens an index-only table (no owner streams), for unit tests.
    pub(crate) fn open(
        dir: &Path,
        shape: Arc<KeyShape>,
        config: &HybridIndexConfig,
        cuts: CutSources,
        metrics: Arc<Metrics>,
        partitions: &[u32],
    ) -> Result<Self, LocalDbError> {
        Self::open_with_partitions(dir, shape, config, cuts, metrics, partitions, &[])
    }

    /// [`Self::snapshot_with`] for an index-only table, which has no older
    /// generation.
    pub(crate) fn snapshot(&self) -> Result<StoredSnapshot, LocalDbError> {
        self.snapshot_with(&[], &[], |_| Ok(true))
    }

    /// [`Self::snapshot_for_relocation_with`] for an index-only table.
    pub(crate) fn snapshot_for_relocation(
        &self,
        q: BatchVersion,
    ) -> Result<StoredSnapshot, LocalDbError> {
        self.snapshot_for_relocation_with(q, &[], &[], |_| Ok(true))
    }
}

impl TableInner {
    pub(crate) fn contexts(&self) -> &KsContextVec {
        &self.contexts
    }

    /// Park the next pass after it chose its head. Returns (entered, resume).
    pub(crate) fn pause_next_pass(&self) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, started) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.hooks.pass_pause.lock() = Some((entered, released));
        (started, resume)
    }

    /// Park the batch insert after staging shard group `member`, before the
    /// commit. Returns the entered and resume channels; dropping `resume`
    /// unblocks the insert.
    pub(crate) fn pause_after_member(
        &self,
        member: usize,
    ) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
        let (entered, started) = mpsc::sync_channel(1);
        let (resume, released) = mpsc::sync_channel(1);
        *self.hooks.insert_member_pause.lock() = Some((member, (entered, released)));
        (started, resume)
    }

    pub(crate) fn fail_insert_at_member(&self, member: usize) {
        self.hooks
            .fail_insert_member
            .store(member as u64, Ordering::Relaxed);
    }

    pub(crate) fn fail_insert_after_staged_groups(&self, groups: usize) {
        self.hooks.staged_insert_groups.store(0, Ordering::SeqCst);
        self.hooks
            .fail_after_staged_groups
            .store(groups, Ordering::SeqCst);
    }

    pub(crate) fn panic_insert_at_member(&self, member: usize) {
        self.hooks
            .panic_insert_member
            .store(member as u64, Ordering::Relaxed);
    }

    pub(crate) fn commit_pool_task_count(&self) -> usize {
        self.hooks.commit_pool_tasks.load(Ordering::Relaxed)
    }

    /// Run `hook` between the publication sample and the real latch of
    /// [`Self::pin_checkpoint`], where a concurrent flusher would act.
    pub(crate) fn set_after_pin_sample(&self, hook: Box<dyn Fn() + Send + Sync>) {
        *self.hooks.after_pin_sample.lock() = Some(hook);
    }

    /// Make [`Self::pin_checkpoint`] use the naive order (no low latch), the
    /// mutation the interleaving tests must catch.
    pub(crate) fn set_naive_pin(&self) {
        self.hooks.naive_pin.store(true, Ordering::Relaxed);
    }

    /// Pins `cut`, clamping promotion for as long as the latch lives (I6).
    pub(crate) fn pin_cut(&self, cut: BatchVersion) -> CutLatch {
        self.cuts.pin_cut(cut)
    }

    pub(crate) fn index_value_bytes(&self) -> u64 {
        self.cuts.bytes()
    }

    /// The index position of `key` as of `cut`, or `None`.
    ///
    /// A cut is exclusive: it must be above the version being read. A delete is
    /// answered by the index itself, which collapses a removed entry to
    /// `INVALID`, so a returned position is always a live put.
    ///
    /// A keyspace with a value cache (`value_cache_size`) can answer from the
    /// native per-cell LRU instead of a position; callers that read values use
    /// [`Self::get_value`], which carries both answers. This method is for the
    /// index-position callers of the test suites, and reports the LRU answer as
    /// an error rather than a wrong position.
    pub(crate) fn get(
        &self,
        ks: KeySpace,
        key: &[u8],
        cut: BatchVersion,
    ) -> Result<Option<VersionPosition>, LocalDbError> {
        match self.get_value(ks, key, cut)? {
            Some(ResolvedValue::Position(position)) => Ok(Some(position)),
            Some(ResolvedValue::Resident { .. }) => Err(LocalDbError::new(format!(
                "hybrid index answered from the value cache; {} needs the member position",
                self.ks_desc(ks).name()
            ))),
            None => Ok(None),
        }
    }

    /// What the index answers for `key` as of `cut`: a position to fetch, or
    /// the value already resident in the native per-cell LRU.
    ///
    /// The LRU is the native [`LargeTable`] cache, unchanged: it is filled at
    /// publication and by the read refill, bounded per cell by the keyspace's
    /// `value_cache_size`, and consulted by `LargeTable::get_checkpoint` only
    /// when the key's as-of position is also its latest. `value_cache_size = 0`
    /// allocates no LRU, so a position is always returned.
    ///
    /// A live read (the cut [`Self::live_cut`] returns) is native
    /// `LargeTable::get`: it applies committed pending entries, then answers
    /// from the LRU before it reads the index. The LRU holds only the value of
    /// a key's newest applied write: publication skips a stale insert, a
    /// remove, a relocation-filter drop and a range drop evict, and a refill
    /// installs only the latest position. A committed batch becomes visible at
    /// one `Transaction::commit`, so the read sees the batch whole or not at
    /// all. A cut read (a held checkpoint, a snapshot walk, a relocation view)
    /// also applies committed pending entries, filters by its cut and serves
    /// the LRU only when the key is unchanged below it.
    ///
    /// [`LargeTable`]: crate::large_table::LargeTable
    pub(crate) fn get_value(
        &self,
        ks: KeySpace,
        key: &[u8],
        cut: BatchVersion,
    ) -> Result<Option<ResolvedValue>, LocalDbError> {
        let reduced = self.contexts.ks_context(ks).ks_config.reduce_key(key);
        self.resolve_value(ks, &reduced, cut)
    }
}
