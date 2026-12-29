//! Fast paths over an already published binding.
//!
//! A grant whose file was prepared and published in the background, and a read
//! of an exported file, need no target work, so they take only the inventory
//! mutex. They never take the lifecycle gate, which retirement (revoke and
//! tombstone removal), the deferred teardown and preparation hold. This keeps
//! foreground writes, prepared rollovers and reads independent of that work.
use super::*;

impl NodeInventory {
    /// The identity-matched published writable permanent binding of
    /// `segment`, if one exists. `None` sends the grant to the gated
    /// fallback, which reports any identity mismatch. Errors only for a lost
    /// authority: the caller's log is no longer the active one.
    pub(in crate::distributed::tcp) fn ready_permanent_binding(
        &self,
        epoch: u64,
        log: &Arc<PartitionLog>,
        segment: &super::super::super::nvmeof::live_storage::LiveWalSegment,
    ) -> Result<Option<super::super::super::nvmeof::live_storage::LiveTargetBinding>, TcpError>
    {
        if !self.live_target_configured {
            return Ok(None);
        }
        let Some((existing, binding, access)) =
            self.live_bindings.get(&(epoch, segment.file_index))
        else {
            return Ok(None);
        };
        if existing != segment || *access != BindingAccess::Writable || !binding.permanent {
            return Ok(None);
        }
        let binding = binding.clone();
        if !Arc::ptr_eq(&self.active(epoch)?, log) {
            return Err(TcpError::new("live lease authority changed"));
        }
        Ok(Some(binding))
    }

    /// The published binding that a read of `segment` can use as it is: the
    /// archived file's, or the permanent one whose identity and access match.
    /// `None` sends the read to the gated path, which exports the file or
    /// reports the mismatch.
    pub(in crate::distributed::tcp) fn published_read_binding(
        &self,
        epoch: u64,
        segment: &super::super::super::nvmeof::live_storage::LiveWalSegment,
    ) -> Option<super::super::super::nvmeof::live_storage::LiveTargetBinding> {
        if let Some(binding) = self.live_archive_binding(segment.generation, segment.file_index) {
            return Some(binding);
        }
        let (existing, binding, access) = self
            .live_bindings
            .get(&(segment.epoch, segment.file_index))?;
        let usable = existing == segment
            && (*access == BindingAccess::Writable
                || matches!(self.live_segment_writable(epoch, segment), Ok(false)));
        usable.then(|| binding.clone())
    }

}
