//! Exported live bindings, their read pins and the shutdown of the target.

use super::*;

impl NodeInventory {
    /// Count one export that `kind` created inline.
    pub(in crate::distributed::tcp) fn record_inline_export(&mut self, kind: InlineExport) {
        let stats = &mut self.inline_exports;
        let count = match kind {
            InlineExport::Lease => &mut stats.lease,
            InlineExport::Prelease => &mut stats.prelease,
            InlineExport::Resolve => &mut stats.resolve,
        };
        *count = count.saturating_add(1);
    }

    /// Return the permanent binding of `segment`, creating it if needed. A
    /// sealed segment can only be resolved read-only. The caller holds the
    /// lifecycle gate; the export runs with the inventory released.
    pub(in crate::distributed::tcp) fn publish_permanent_segment<H: InventoryAccess>(
        inventory: &mut H,
        target: &mut LiveTarget,
        segment: &crate::distributed::nvmeof::live_storage::LiveWalSegment,
        readonly: bool,
    ) -> Result<
        (
            crate::distributed::nvmeof::live_storage::LiveTargetBinding,
            bool,
        ),
        TcpError,
    > {
        use crate::distributed::nvmeof::live_storage::wal_export_name;
        let key = (segment.epoch, segment.file_index);
        if let Some((existing, binding, access)) = inventory.live_bindings.get(&key) {
            if existing != segment || (!readonly && *access != BindingAccess::Writable) {
                return Err(TcpError::new("live segment identity or access changed"));
            }
            return Ok((binding.clone(), false));
        }
        let files = crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM;
        let name = wal_export_name(
            files,
            segment.database,
            segment.partition,
            segment.epoch,
            segment.file_index,
        );
        let file = live_file(segment);
        let binding = inventory
            .released(|| target.export_permanent(&name, file, readonly))
            .map_err(TcpError::component)?;
        let access = if readonly {
            BindingAccess::ReadOnly
        } else {
            BindingAccess::Writable
        };
        inventory
            .live_bindings
            .insert(key, (segment.clone(), binding.clone(), access));
        Ok((binding, true))
    }

    /// Release every pin a closed control session owned. A session that ends
    /// can no longer send `ReleaseLiveEpochPin`, so its pins must not defer a
    /// retirement forever. The caller holds the live-control gate where a fence
    /// could race.
    ///
    /// Fault contract: the session is the incarnation's liveness. A read still
    /// in flight on a grant of this session becomes unpinned with this call, so
    /// a concurrent retirement revoke may fail-stop it. RF1 has no failover;
    /// only the coordinator's own I/O deadline and controller-loss probe bound
    /// that window.
    pub(in crate::distributed::tcp) fn release_session_pins(&mut self, session: u64) {
        let tokens: Vec<[u8; 16]> = self
            .live_pins
            .iter()
            .filter(|(_, pin)| pin.session == session)
            .map(|(token, _)| *token)
            .collect();
        for token in tokens {
            // Dropping the pin releases its file counters.
            self.live_pins.remove(&token);
        }
    }

    /// Drop every remaining pin at owner shutdown. The target is going away,
    /// so no later retirement depends on these counters.
    pub(in crate::distributed::tcp) fn release_all_pins(&mut self) {
        // Dropping each pin releases its file counters.
        self.live_pins.clear();
    }

    pub(in crate::distributed::tcp) fn release_live_pin<H: InventoryAccess>(
        inventory: &mut H,
        epoch: u64,
        token: [u8; 16],
    ) -> Result<(), TcpError> {
        let Some(pin) = inventory.live_pins.get(&token) else {
            return Ok(());
        };
        if pin.epoch != epoch {
            return Err(TcpError::new("live pin belongs to another authority epoch"));
        }
        // Dropping the pin releases its file counters. The permanent export
        // stays for the life of its file.
        if inventory.live_pins.remove(&token).is_none() {
            return Err(TcpError::new("live pin disappeared"));
        }
        Ok(())
    }
    /// The caller holds the lifecycle gate; `target` is its content.
    pub(in crate::distributed::tcp) fn shutdown_live_target<H: InventoryAccess>(
        inventory: &mut H,
        target: &mut LiveTarget,
        epoch: u64,
    ) -> Result<crate::distributed::nvmeof::LiveTargetStats, TcpError> {
        inventory.ensure_healthy()?;
        if !inventory
            .manifest
            .epochs
            .last()
            .is_some_and(|entry| entry.epoch == epoch && entry.state == EpochState::Sealed)
        {
            return Err(TcpError::new(
                "live target shutdown requires latest sealed authority",
            ));
        }
        // Shutdown ends every read route: no later retirement depends on these
        // counters, so a zombie coordinator's pins must not block it.
        inventory.release_all_pins();
        Self::finish_target_shutdown(inventory, target)
    }

    /// The caller holds the lifecycle gate; `slot` is its content.
    pub(in crate::distributed::tcp) fn finish_live_target_shutdown<H: InventoryAccess>(
        inventory: &mut H,
        slot: &mut LifecycleSlot,
    ) -> Result<crate::distributed::nvmeof::LiveTargetStats, TcpError> {
        inventory.ensure_healthy()?;
        // Final teardown releases every pin; a zombie session cannot block it.
        inventory.release_all_pins();
        if let Some(epoch) = inventory
            .manifest
            .epochs
            .last()
            .filter(|entry| entry.state == EpochState::Active)
            .map(|entry| entry.epoch)
        {
            Self::seal_epoch(inventory, slot, epoch, |_| Ok(()))?;
        }
        let target = slot
            .as_mut()
            .ok_or_else(|| TcpError::new("live target not configured"))?;
        Self::finish_target_shutdown(inventory, target)
    }

    pub(in crate::distributed::tcp) fn wal_prewrite_stats(&self) -> (u64, u64, u64) {
        let mut bytes = self.retired_prewrite_bytes;
        let mut ns = self.retired_prewrite_ns;
        let mut files = self.retired_prewrite_files;
        for log in self.logs.values() {
            let preparation = log.live_file_preparation_stats();
            bytes = bytes.saturating_add(preparation.live_file_prewrite_bytes);
            ns = ns.saturating_add(preparation.live_file_prewrite_ns);
            files = files.saturating_add(preparation.live_file_prewrite_files);
        }
        (bytes, ns, files)
    }

    fn finish_target_shutdown<H: InventoryAccess>(
        inventory: &mut H,
        target: &mut LiveTarget,
    ) -> Result<crate::distributed::nvmeof::LiveTargetStats, TcpError> {
        if !inventory.live_shutdown
            && let Err(error) = inventory.released(|| target.shutdown())
        {
            inventory.set_healthy(false);
            return Err(TcpError::component(error));
        }
        inventory.live_shutdown = true;
        let stats = match inventory.released(|| target.stats()) {
            Ok(stats) => stats,
            Err(error) => {
                inventory.set_healthy(false);
                return Err(TcpError::component(error));
            }
        };
        if stats.owned_namespace_count != 0 {
            inventory.set_healthy(false);
            return Err(TcpError::new("live target shutdown left owned namespaces"));
        }
        inventory.live_bindings.clear();
        Ok(stats)
    }
}
