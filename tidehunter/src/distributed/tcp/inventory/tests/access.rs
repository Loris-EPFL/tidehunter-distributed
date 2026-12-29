//! Constructors, observers and armed parks of the inventory for tests.

use super::super::generations::read_manifest;
use super::super::hooks::RevokeParkTest;
use super::super::*;
use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, LiveTargetBinding};
use crate::distributed::nvmeof::target_accounting::ArchiveBudget;
use crate::distributed::tcp::generation_control::OwnerTrimCrash;
use std::sync::mpsc::sync_channel;

impl NodeInventory {
    pub fn open(config: NodeConfig, metrics: Arc<Metrics>) -> Result<Self, TcpError> {
        Self::open_with_mode(config, metrics, OpenMode::Prepare)
    }

    /// File indexes with an installed live binding for `epoch`.
    pub(crate) fn live_binding_files(&self, epoch: u64) -> Vec<u64> {
        let mut files: Vec<u64> = self
            .live_bindings
            .keys()
            .filter(|(binding_epoch, _)| *binding_epoch == epoch)
            .map(|(_, file)| *file)
            .collect();
        files.sort_unstable();
        files
    }

    /// Persist the installed live target marker so a reopened node can recover
    /// the same target identity.
    pub(in crate::distributed::tcp) fn save_live_target_marker(
        &self,
        slot: &LifecycleSlot,
    ) -> Result<(), TcpError> {
        let target = slot
            .as_ref()
            .ok_or_else(|| TcpError::new("live target not installed"))?;
        let saved = LiveTargetMarker {
            config: target.config().clone(),
            identity: target.identity().map_err(TcpError::component)?,
        };
        let bytes = encode_metadata(&saved).map_err(TcpError::component)?;
        install_metadata(&self.config.root, LIVE_TARGET_CONFIG, &bytes).map_err(TcpError::component)
    }

    pub(in crate::distributed::tcp) fn set_archive_budget(&mut self, budget: ArchiveBudget) {
        self.archive_budget = budget;
    }

    pub(in crate::distributed::tcp) fn sealed_log_for_test(&self, epoch: u64) -> Arc<PartitionLog> {
        assert!(
            self.manifest
                .epochs
                .iter()
                .any(|entry| { entry.epoch == epoch && entry.state == EpochState::Sealed })
        );
        Arc::clone(self.logs.get(&epoch).expect("sealed stream missing"))
    }

    pub(in crate::distributed::tcp) fn stream_count(&self) -> usize {
        self.logs.len()
    }

    /// The installed bindings: key, binding and writability.
    pub(in crate::distributed::tcp) fn live_binding_snapshot(
        &self,
    ) -> Vec<((u64, u64), LiveTargetBinding, bool)> {
        self.live_bindings
            .iter()
            .map(|(key, (_, binding, access))| {
                (*key, binding.clone(), *access == BindingAccess::Writable)
            })
            .collect()
    }

    pub(in crate::distributed::tcp) fn live_binding_snapshot_for(
        &self,
        key: (u64, u64),
    ) -> Option<(LiveTargetBinding, bool)> {
        self.live_bindings
            .get(&key)
            .map(|(_, binding, access)| (binding.clone(), *access == BindingAccess::Writable))
    }

    /// Whether `file_index`'s read-pin counter in `epoch` is closed.
    pub(in crate::distributed::tcp) fn file_pin_closed_for_test(
        &self,
        epoch: u64,
        file_index: u64,
    ) -> bool {
        self.logs
            .get(&epoch)
            .is_some_and(|log| log.file_pin_closed_for_test(file_index))
    }

    /// Takes one owner read pin on `file_index` of `epoch` under `session`,
    /// through the file's real read-pin counters.
    pub(in crate::distributed::tcp) fn pin_file_for_test(
        &mut self,
        token: [u8; 16],
        epoch: u64,
        session: u64,
        file_index: u64,
    ) -> bool {
        let Some(log) = self.logs.get(&epoch).cloned() else {
            return false;
        };
        let Some(file) = log.pin_file_for_test(file_index) else {
            return false;
        };
        self.live_pins
            .insert(
                token,
                crate::distributed::nvmeof::live_storage::LiveEpochPin {
                    epoch,
                    session,
                    files: vec![file],
                },
            )
            .is_none()
    }

    /// Stages every archive shard of the next epoch in one call.
    pub(in crate::distributed::tcp) fn stage_next_archive<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
        epoch: u64,
    ) -> Result<(), TcpError> {
        let segments = Self::staging_segments(inventory, slot, epoch)?;
        let files_per_shard = usize::try_from(FILES_PER_SUBSYSTEM).unwrap_or(usize::MAX);
        for (shard, chunk) in segments.chunks(files_per_shard).enumerate() {
            let shard = u32::try_from(shard)
                .map_err(|_| TcpError::new("archive shard index exceeds u32"))?;
            Self::stage_next_archive_chunk(inventory, slot, epoch, shard, chunk)?;
        }
        Ok(())
    }

    pub(in crate::distributed::tcp) fn inventory_revision(&self) -> u64 {
        self.revision
    }

    /// The trim intent in the ledger file on disk, not the in-memory ledger.
    pub(in crate::distributed::tcp) fn durable_trim_pending(
        &self,
    ) -> Result<Option<u64>, TcpError> {
        read_manifest(&self.config.root.join(MANIFEST)).map(|manifest| manifest.trim_pending)
    }

    /// Parks the next trim after its first deleted WAL file, with no gate and
    /// no inventory held: the next file is still present.
    pub(in crate::distributed::tcp) fn pause_trim_after_file_step(&mut self) -> RevokeParkTest {
        let (ends, handles) = park(0);
        self.hooks.trim_delete_pause = Some(ends);
        handles
    }

    /// Parks the next trim after reader detachment, while the inventory lock is
    /// held.
    pub(in crate::distributed::tcp) fn pause_trim_after_detach(&mut self) -> RevokeParkTest {
        let (ends, handles) = park(0);
        self.hooks.trim_detach_pause = Some(ends);
        handles
    }

    pub(in crate::distributed::tcp) fn fail_next_trim(&mut self, point: OwnerTrimCrash) {
        self.hooks.trim_crash = Some(point);
    }

    /// Parks the next serving retirement between its revoke and its root.
    pub(in crate::distributed::tcp) fn pause_after_revoke(&mut self) -> RevokeParkTest {
        let (ends, handles) = park(1);
        self.hooks.after_revoke = Some(ends);
        handles
    }

    /// Parks the next serving retirement before it closes the victims' counters.
    pub(in crate::distributed::tcp) fn pause_before_serving_reserve(&mut self) -> RevokeParkTest {
        let (ends, handles) = park(1);
        self.hooks.before_serving_reserve = Some(ends);
        handles
    }

    /// Parks the next serving retirement after it closes the victims' counters.
    pub(in crate::distributed::tcp) fn pause_after_serving_reserve(&mut self) -> RevokeParkTest {
        let (ends, handles) = park(1);
        self.hooks.after_serving_reserve = Some(ends);
        handles
    }
}

/// The owner's and the test's ends of a new park with `bound` buffered signals.
fn park(
    bound: usize,
) -> (
    (
        std::sync::mpsc::SyncSender<()>,
        std::sync::mpsc::Receiver<()>,
    ),
    RevokeParkTest,
) {
    let (entered, waiting) = sync_channel(bound);
    let (release, resumed) = sync_channel(bound);
    ((entered, resumed), (waiting, release))
}
