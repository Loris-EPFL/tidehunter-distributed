//! One node's durable epoch fence: an epoch is recorded preparing before its
//! files exist and active after registration, with one physical partition.
//! This is a static RF1 deployment: local filesystem locks exclude node restarts,
//! while the service rejects stale epochs. It does not elect a coordinator.

use super::*;
use crate::distributed::storage::{
    PartitionLog, SEAL, ScanStart, encode_metadata, install_metadata, read_metadata,
};
use crate::lock::DbLock;
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

mod archive;
mod archive_retirement;
mod bindings;
mod capacity;
mod fence;
mod file_maintenance;
mod health;
pub(super) use health::ActiveStream;
pub(super) mod hooks;
pub(super) mod lease;
mod open;
pub(super) use open::read_live_target_marker;
mod ready_binding;
mod relocation;
mod retirement;
#[cfg_attr(any(test, feature = "test-utils"), path = "inventory/tests/fixture.rs")]
mod target_open;
#[cfg(any(test, feature = "test-utils"))]
pub(super) use target_open::with_live_target_fixture;

pub use file_maintenance::FileMaintenanceStats;

/// What may still be written to the file of a live binding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BindingAccess {
    /// The namespace accepts writes.
    Writable,
    /// Write-protected. A write the target admitted before may still run.
    Protected,
    /// No write is left: exported read-only, or settled by a fence.
    ReadOnly,
}

pub(super) const MANIFEST: &str = "tcp-node-inventory-v1";
pub(super) const LIVE_TARGET_CONFIG: &str = "tcp-node-live-target-v1";
/// Durable identities of archive retirements whose cleanup the owner must
/// finish after a restart. The WAL root's `cleanup_pending` remains the
/// durable retirement root; this ledger only marks which pending entries are
/// archive retirements so owner restart cleanup does not touch current-
/// generation retirement tombstones.
pub(super) const ARCHIVE_RETIREMENT_PENDING: &str = "tcp-node-archive-retirement-v1";

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct ArchiveRetirementLedger {
    pub(super) victims: Vec<(u64, u64)>,
}

/// Registry of the removed sealed-export route; an owner root that still holds
/// admissions in it is refused.
const LEGACY_EXPORT_LEASES: &str = "nvmeof-export-leases-v1";

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum OpenMode {
    /// Provisioning (or a direct test fixture) can initialize the inventory.
    Prepare,
    /// A Ready host entry requires the surviving ledger and target identity.
    Ready,
}
/// The owner request that created a live export inline, while its caller
/// waited; selects the `LiveInlineExportStats` field it counts in.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum InlineExport {
    Lease,
    Prelease,
    Resolve,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum EpochState {
    Preparing,
    Active,
    Sealed,
    Abandoned,
}
#[derive(Clone, Copy, Serialize, Deserialize)]
struct Epoch {
    epoch: u64,
    state: EpochState,
}
/// Owner fencing ledger (format `generations::FORMAT`). Retained entries can
/// be trimmed; `highest_fenced_generation` never decreases and is the only
/// source of the stale-fence check.
#[derive(Clone, Serialize, Deserialize)]
struct Manifest {
    format: u32,
    partition: PartitionConfig,
    shape_yaml: String,
    highest_fenced_generation: u64,
    /// The one generation whose directory deletion is durably intended.
    trim_pending: Option<u64>,
    epochs: Vec<Epoch>,
}
mod generations;
#[derive(Serialize, Deserialize)]
struct LiveTargetMarker {
    config: super::super::nvmeof::LiveTargetConfig,
    identity: super::super::nvmeof::live_target::LiveTargetIdentity,
}

/// What the lifecycle gate owns: the live target registry when one is configured.
pub(super) type LifecycleSlot = Option<super::super::nvmeof::live_target::LiveTargetManager>;

/// The node lifecycle gate. It is the single writer of the node's durable
/// lifecycle metadata: the epoch manifest, the set of logs, live bindings and
/// pins, and the live target registry (state journal, configfs objects and
/// sealed markers). It is held across their file and directory syncs, so
/// their records reach disk in the order they were decided, and each effect
/// that needs a durable record (a configfs object, an export, a revocation)
/// runs only after that record's sync returned. Pins are memory only: a pin of
/// exported files is added, and any pin released, under the live-control gate
/// and the inventory alone (`control/publication.rs`).
///
/// Lock order: the control context's live-control gate → lifecycle gate →
/// `NodeInventory` →
/// `readers`. The inventory mutex is never held across a sync: holders of the
/// gate release it for every I/O step (`InventoryAccess::released`) and
/// retake it only to read or install state. The gate is never taken while the
/// inventory is held. Foreground work (appends, live completions, position
/// proofs, grant lookups) takes only the inventory, so it never waits for a
/// sync. The file preparer only `try_lock`s the gate, because fence, seal and
/// final shutdown join it while they hold the gate.
pub(super) type LifecycleGate = Arc<Mutex<LifecycleSlot>>;

/// Access to an inventory that a lifecycle step may release during I/O.
pub(super) trait InventoryAccess: std::ops::DerefMut<Target = NodeInventory> {
    /// Run `io` without the inventory mutex, then take it again.
    fn released<R>(&mut self, io: impl FnOnce() -> R) -> R;
}

/// A shared inventory: release the mutex across the I/O. The caller holds the
/// lifecycle gate, so between the two halves no other thread changes bindings,
/// epochs or read pins; work that takes only the inventory, such as a grant of a
/// published file, goes on.
impl InventoryAccess for parking_lot::MutexGuard<'_, NodeInventory> {
    fn released<R>(&mut self, io: impl FnOnce() -> R) -> R {
        parking_lot::MutexGuard::unlocked(self, io)
    }
}

/// An exclusively owned inventory (opening, offline tools and tests): no
/// other thread can observe it, so there is no lock to release.
impl InventoryAccess for &mut NodeInventory {
    fn released<R>(&mut self, io: impl FnOnce() -> R) -> R {
        io()
    }
}

/// The configured live target of a gated lifecycle step: `None` for a node
/// without one. A live inventory reached without its gate content (an owned
/// inventory, or a caller that skipped the gate) is refused, never skipped.
fn live_target<'a>(
    inventory: &NodeInventory,
    slot: &'a mut LifecycleSlot,
) -> Result<Option<&'a mut super::super::nvmeof::live_target::LiveTargetManager>, TcpError> {
    match (inventory.live_target_configured, slot.as_mut()) {
        (false, None) => Ok(None),
        (true, Some(target)) => Ok(Some(target)),
        _ => Err(TcpError::new(
            "live target lifecycle requires the node lifecycle gate",
        )),
    }
}

type LiveTarget = super::super::nvmeof::live_target::LiveTargetManager;
type LiveBinding = (
    super::super::nvmeof::live_storage::LiveWalSegment,
    super::super::nvmeof::live_storage::LiveTargetBinding,
    BindingAccess,
);

fn live_file(
    segment: &super::super::nvmeof::live_storage::LiveWalSegment,
) -> super::super::nvmeof::live_target::LiveFileIdentity {
    super::super::nvmeof::live_target::LiveFileIdentity {
        path: segment.path.clone(),
        device: segment.device,
        inode: segment.inode,
        bytes: segment.bytes,
        block_size: segment.block_size,
    }
}

/// Revoke claimed bindings with one fence and one cleanup pass. Runs with the
/// inventory released and the lifecycle gate held.
fn revoke_bindings<'a>(
    target: &mut LiveTarget,
    claimed: impl Iterator<Item = &'a LiveBinding>,
) -> Result<(), TcpError> {
    let bindings: Vec<_> = claimed.map(|(_, binding, _)| binding).collect();
    target.revoke_all(&bindings).map_err(TcpError::component)
}

pub struct NodeInventory {
    pub(super) config: NodeConfig,
    pub(super) shape: KeyShape,
    manifest: Manifest,
    logs: BTreeMap<u64, Arc<PartitionLog>>,
    /// Written only through [`NodeInventory::set_healthy`].
    health: health::Health,
    pub(super) terminal: Arc<AtomicBool>,
    /// Sticky persistence-failure latch of this incarnation (see
    /// `ControlContext::persistence_failed`). Never cleared.
    pub(super) persistence_failed: Arc<AtomicBool>,
    pub(super) readers: Arc<RwLock<ReaderAuthority>>,
    metrics: Arc<Metrics>,
    // Owner incarnation, created once at open (see `durable_progress::new_incarnation`).
    incarnation: [u8; 16],
    /// Ledger revision of this incarnation, raised per `persist_manifest`; pages freeze at one.
    revision: u64,
    /// The unsynced-bytes bound of the active stream that open left for the
    /// next fence to scan; 0 without one. Fixed until that fence, as no target
    /// is writable after a restart.
    unrecovered_unsynced_bytes: u64,
    pub(super) hooks: hooks::Hooks,
    /// Value WAL files passed to a successful retirement unlink step by this
    /// process. Read by the R0 inventory page; R0 asserts it does not move.
    value_wal_unlinks: u64,
    /// Changed only under this mutex; see `FileMaintenanceStats`.
    pub(super) file_maintenance: FileMaintenanceStats,
    /// Whether a live target is installed. Immutable after installation, so
    /// reading it needs no gate.
    pub(super) live_target_configured: bool,
    /// Cloned out at node open. Never locked by inventory methods: callers
    /// take it before the inventory (see `LifecycleGate`).
    pub(super) lifecycle: LifecycleGate,
    live_shutdown: bool,
    // Keep preparation costs when fencing replaces an active log with recovery.
    retired_prewrite_bytes: u64,
    retired_prewrite_ns: u64,
    retired_prewrite_files: u64,
    // Changed only under this inventory's lock, when an export's binding is
    // installed.
    pub(super) inline_exports: LiveInlineExportStats,
    pub(super) live_bindings: BTreeMap<(u64, u64), LiveBinding>,
    live_archive: Option<archive::LiveArchiveState>,
    /// The archive files the fence of an epoch listed for its report, until
    /// the archive open of that epoch takes them. A removal of sealed files
    /// drops the list.
    pub(super) fenced_archive_files: Option<(
        u64,
        Vec<crate::distributed::nvmeof::live_storage::LiveWalSegment>,
    )>,
    /// Old archive shard NQNs unpublished at the last archive open whose
    /// namespace teardown is deferred until after the new archive serves.
    pub(super) pending_archive_revoke: Vec<String>,
    /// Injectable owner archive MR/QP budget; defaults to the recorded target
    /// accounting.
    archive_budget: crate::distributed::nvmeof::target_accounting::ArchiveBudget,
    /// Write geometry reported by the coordinator at the last archive open.
    write_geometry: Option<super::super::nvmeof::LiveQueueGeometry>,
    pub(super) live_pins: BTreeMap<[u8; 16], super::super::nvmeof::live_storage::LiveEpochPin>,
    lock: Arc<DbLock>,
}

#[derive(Default)]
pub(super) struct ReaderAuthority {
    active_epoch: Option<u64>,
    logs: BTreeMap<u64, Arc<PartitionLog>>,
    partition: u32,
}

pub(super) struct ReaderSnapshot {
    pub(super) members: Vec<(Arc<PartitionLog>, PhysicalValueAddress)>,
}

impl ReaderAuthority {
    pub(super) fn invalidate(&mut self) {
        self.active_epoch = None;
    }

    fn publish(&mut self, epoch: u64, logs: &BTreeMap<u64, Arc<PartitionLog>>) {
        self.logs.clone_from(logs);
        self.active_epoch = Some(epoch);
    }
    /// Resolve member addresses to the logs of their serving generations. The
    /// key is the address alone (no batch epoch: a relocated position keeps its
    /// logical epoch but names the generation holding its bytes); a foreign
    /// partition is `InvalidData`, a generation no longer held is `NotFound`
    /// (the kind the value path retries once).
    pub(super) fn snapshot(
        &self,
        epoch: u64,
        members: &[PhysicalValueAddress],
        terminal: &AtomicBool,
    ) -> Result<ReaderSnapshot, TcpError> {
        if terminal.load(Ordering::Acquire) {
            return Err(TcpError::new("node requires restart and sealed recovery"));
        }
        if self.active_epoch != Some(epoch) {
            return Err(TcpError::new(super::STALE_AUTHORITY));
        }
        let mut resolved = Vec::with_capacity(members.len());
        for address in members {
            if address.partition != self.partition {
                let kind = io::ErrorKind::InvalidData;
                return Err(TcpError::with_kind(kind, "foreign member partition"));
            }
            let Some(log) = self.logs.get(&address.segment_generation) else {
                let kind = io::ErrorKind::NotFound;
                return Err(TcpError::with_kind(kind, "retired member generation"));
            };
            resolved.push((Arc::clone(log), *address));
        }
        Ok(ReaderSnapshot { members: resolved })
    }
    pub(super) fn active_valid(&self, epoch: u64, terminal: &AtomicBool) -> bool {
        !terminal.load(Ordering::Acquire) && self.active_epoch == Some(epoch)
    }
}
impl NodeInventory {
    pub(super) fn healthy(&self) -> bool {
        self.health.get()
    }

    /// Every change of owner health publishes the active stream that lock-free
    /// readers see. A step that changes that stream runs while unhealthy.
    pub(super) fn set_healthy(&mut self, healthy: bool) {
        let active = self
            .manifest
            .epochs
            .last()
            .filter(|e| healthy && e.state == EpochState::Active)
            .and_then(|e| {
                self.logs
                    .get(&e.epoch)
                    .map(|log| (e.epoch, Arc::clone(log)))
            });
        self.health.set(healthy, active);
    }

    pub(super) fn active_stream(&self) -> ActiveStream {
        self.health.stream()
    }

    fn ensure_healthy(&self) -> Result<(), TcpError> {
        if self.healthy() && !self.terminal.load(Ordering::Acquire) {
            Ok(())
        } else {
            let refusal = "node requires restart and sealed recovery; outcome may be unknown";
            Err(match self.health.failure() {
                Some(cause) => TcpError::new(format!(
                    "{refusal} ({cause}); restart this owner process, then reopen"
                )),
                None => TcpError::new(refusal),
            })
        }
    }
    pub fn status(&self) -> Result<NodeStatus, TcpError> {
        self.ensure_healthy()?;
        self.status_snapshot(true)
    }
    pub(super) fn recoverable_status(&self) -> Result<NodeStatus, TcpError> {
        if !self.healthy() || !self.live_target_configured || self.live_shutdown {
            return Err(TcpError::new("live owner requires restart"));
        }
        self.status_snapshot(false)
    }
    fn status_snapshot(&self, healthy: bool) -> Result<NodeStatus, TcpError> {
        let unsynced_wal_bytes = self
            .manifest
            .epochs
            .last()
            .filter(|entry| entry.state == EpochState::Active)
            .map_or(0, |entry| {
                // Without a log, open left the stream for the next fence.
                self.logs
                    .get(&entry.epoch)
                    .map_or(self.unrecovered_unsynced_bytes, |log| {
                        log.unsynced_bytes_bound()
                    })
            });
        Ok(NodeStatus {
            unsynced_wal_bytes,
            partition: self.config.partition.clone(),
            shape_yaml: self.config.shape_yaml.clone(),
            highest_fenced_generation: self.manifest.highest_fenced_generation,
            inventory_revision: self.revision,
            // An epoch still awaiting its fence scan serves nothing.
            active_epoch: self
                .manifest
                .epochs
                .last()
                .filter(|e| e.state == EpochState::Active && self.logs.contains_key(&e.epoch))
                .map(|e| e.epoch),
            healthy,
            max_frame_bytes: HARD_FRAME_LIMIT,
            max_reads: 256,
            recovery_page_batches: 1024,
            polling: PollingPolicy::Adaptive,
            live_nvmeof: self.live_target_configured && !self.live_shutdown,
            incarnation: self.incarnation,
            // Every log this incarnation recovered stays in `logs` (a live fence
            // replaces the old handle with its recovery, and fails unless the old
            // frontier drained), so this covers every recovery since open. A failed
            // fsync may have dropped acknowledged dirty pages without any hole, so a
            // persistence failure or poison (latch, Acquire: pairs with the funnels'
            // Release) or a failed frontier makes every later recovery unprovable.
            recovery_clean: !self.persistence_failed.load(Ordering::Acquire)
                && !self.logs.values().any(|log| {
                    log.recovery_found_hole()
                        || log
                            .frontier()
                            .is_some_and(|frontier| frontier.failure().is_some())
                }),
            fence_prepare: None,
        })
    }
    /// Extend the in-memory and durable shape of every stream without opening a
    /// new owner incarnation. Each stream registration is committed before its
    /// descriptor is replaced; the manifest is persisted after all streams.
    pub(super) fn adopt_shape<H: InventoryAccess>(
        inventory: &mut H,
        shape: KeyShape,
    ) -> Result<(), TcpError> {
        let manifest_shape = crate::distributed::shape_compat::parse_shape(
            &inventory.manifest.shape_yaml,
            "owner manifest shape",
        )
        .map_err(|error| TcpError::with_kind(error.kind(), error.to_string()))?;
        crate::distributed::shape_compat::prefix_extension(&manifest_shape, &shape).map_err(
            |error| {
                TcpError::with_kind(
                    error.kind(),
                    format!("owner manifest shape differs: {error}"),
                )
            },
        )?;
        let shape_yaml = shape.to_yaml().map_err(TcpError::component)?;
        for (adopted, log) in inventory.logs.values().enumerate() {
            log.adopt_shape(shape.clone())
                .map_err(TcpError::component)?;
            inventory.hooks.shape_stream_adopted(adopted + 1)?;
        }
        let mut manifest = inventory.manifest.clone();
        manifest.shape_yaml = shape_yaml.clone();
        let bytes = encode_metadata(&manifest).map_err(TcpError::component)?;
        let revision = inventory
            .revision
            .checked_add(1)
            .ok_or_else(|| TcpError::new("owner inventory revision exhausted"))?;
        inventory.hooks.before_shape_install()?;
        let root = inventory.config.root.clone();
        inventory
            .released(|| install_metadata(&root, MANIFEST, &bytes))
            .map_err(TcpError::component)?;
        inventory.manifest = manifest;
        inventory.revision = revision;
        inventory.shape = shape;
        inventory.config.shape_yaml = shape_yaml;
        Ok(())
    }

    pub(super) fn active(&self, epoch: u64) -> Result<Arc<PartitionLog>, TcpError> {
        self.ensure_healthy()?;
        if !self
            .manifest
            .epochs
            .last()
            .is_some_and(|e| e.epoch == epoch && e.state == EpochState::Active)
        {
            return Err(TcpError::new(super::STALE_AUTHORITY));
        }
        self.logs.get(&epoch).cloned().ok_or_else(|| {
            TcpError::new(format!(
                "epoch {epoch} awaits its fence scan; reopen required"
            ))
        })
    }
    pub(super) fn live_segment_writable(
        &self,
        authority_epoch: u64,
        segment: &super::super::nvmeof::live_storage::LiveWalSegment,
    ) -> Result<bool, TcpError> {
        if segment.epoch != authority_epoch {
            return Ok(false);
        }
        let log = self.active(authority_epoch)?;
        Ok(!log
            .can_release_live_segment(segment.file_index)
            .map_err(TcpError::component)?)
    }

    pub(super) fn live_recovery_log(
        &self,
        authority_epoch: u64,
        epoch: u64,
    ) -> Result<Option<Arc<PartitionLog>>, TcpError> {
        self.active(authority_epoch)?;
        let record = self
            .manifest
            .epochs
            .iter()
            .find(|entry| entry.epoch == epoch)
            .ok_or_else(|| TcpError::new("recovery epoch absent"))?;
        match record.state {
            EpochState::Abandoned => Ok(None),
            EpochState::Sealed => self
                .logs
                .get(&epoch)
                .cloned()
                .map(Some)
                .ok_or_else(|| TcpError::new("recovery stream absent")),
            _ => Err(TcpError::new("recovery requires sealed immutable epoch")),
        }
    }
    pub(super) fn retirement_log(
        &self,
        authority_epoch: u64,
        epoch: u64,
    ) -> Result<Arc<PartitionLog>, TcpError> {
        self.active(authority_epoch)?;
        if epoch >= authority_epoch
            || !self
                .manifest
                .epochs
                .iter()
                .any(|entry| entry.epoch == epoch && entry.state == EpochState::Sealed)
        {
            return Err(TcpError::new("retirement requires an older sealed epoch"));
        }
        self.logs
            .get(&epoch)
            .cloned()
            .ok_or_else(|| TcpError::new("retirement stream absent"))
    }

    /// Owner incarnation created when this owner opened.
    pub(super) fn incarnation(&self) -> [u8; 16] {
        self.incarnation
    }

    /// Log of stream `epoch` for a durable-progress poll under `authority_epoch`.
    /// `None`: the epoch exists but holds no log handle, an empty stream.
    pub(super) fn durable_progress_log(
        &self,
        authority_epoch: u64,
        epoch: u64,
    ) -> Result<Option<Arc<super::super::storage::PartitionLog>>, TcpError> {
        self.active(authority_epoch)?;
        let record = self
            .manifest
            .epochs
            .iter()
            .find(|entry| entry.epoch == epoch)
            .ok_or_else(|| TcpError::new("durable progress epoch absent"))?;
        match record.state {
            EpochState::Active | EpochState::Sealed => Ok(self.logs.get(&epoch).cloned()),
            EpochState::Abandoned => Err(TcpError::new("durable progress epoch abandoned")),
            EpochState::Preparing => Err(TcpError::new("durable progress epoch incomplete")),
        }
    }

    pub(super) fn stats(&self) -> Result<PartitionStats, TcpError> {
        self.ensure_healthy()?;
        Ok(self
            .manifest
            .epochs
            .last()
            .and_then(|e| self.logs.get(&e.epoch))
            .map_or_else(PartitionStats::default, |log| log.stats()))
    }
}
/// The sealed log of `epoch`: its SEAL is loaded, or the unsealed stream is
/// scanned from `start` and sealed. A live stream's writable targets are
/// revoked and drained before this call.
fn recover_epoch(
    root: &Path,
    template: &PartitionConfig,
    epoch: u64,
    shape: &KeyShape,
    metrics: Arc<Metrics>,
    start: ScanStart,
    authority: Arc<DbLock>,
) -> Result<Arc<PartitionLog>, TcpError> {
    let path = epoch_path(root, epoch);
    let expected = partition_at(template, epoch);
    let live = PartitionLog::is_live_path(&path).map_err(TcpError::component)?;
    let log = PartitionLog::recover_adopting(&path, &expected, Some(shape), metrics, live, start)
        .map_err(TcpError::component)?;
    Ok(Arc::new(log.retain_local_authority(authority)))
}
fn partition_at(template: &PartitionConfig, epoch: u64) -> PartitionConfig {
    let mut config = template.clone();
    config.inventory.epoch = epoch;
    config.inventory.segment_generation = epoch;
    config
}
fn epoch_path(root: &Path, epoch: u64) -> PathBuf {
    root.join(format!("epoch_{epoch:016x}"))
}
fn directory(path: &Path) -> Result<(), TcpError> {
    if !fs::symlink_metadata(path)?.file_type().is_dir() {
        return Err(TcpError::new("node inventory path is not a directory"));
    }
    Ok(())
}
fn persist(root: &Path, manifest: &Manifest) -> Result<(), TcpError> {
    install_metadata(
        root,
        MANIFEST,
        &encode_metadata(manifest).map_err(TcpError::component)?,
    )
    .map_err(TcpError::component)
}

#[cfg(test)]
mod tests;
