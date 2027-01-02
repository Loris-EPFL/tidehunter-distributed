use super::super::RelocatedValue;
use crate::distributed::remote_db::write_core::core::WriteCore;
use crate::distributed::storage::LocalDbError;
use crate::key_shape::KeySpace;

impl WriteCore {
    /// The crash boundary after the durable capture (the region store and the
    /// adopted starts) and before any pruning: the pass fails with every side
    /// effect up to it in place, the way a process crash there leaves the files.
    pub(in super::super) fn relocation_stored(&self) -> Result<(), LocalDbError> {
        if std::mem::take(&mut self.test_hooks.lock().relocation_prune_interruption) {
            return Err(LocalDbError::new("injected relocation prune interruption"));
        }
        Ok(())
    }

    /// The crash boundary after a completed stripe's store, adoption and
    /// retirement, before the next stripe copies.
    pub(in super::super) fn relocation_stripe_done(&self) -> Result<(), LocalDbError> {
        if std::mem::take(&mut self.test_hooks.lock().relocation_stripe_interruption) {
            return Err(LocalDbError::new("injected relocation stripe interruption"));
        }
        Ok(())
    }

    pub(in super::super) fn before_relocation_write(&self, chunk: &mut [RelocatedValue]) {
        let bytes = chunk.iter().map(|(_, _, value, _)| value.len()).sum();
        let mut hooks = self.test_hooks.lock();
        hooks.relocation_largest_chunk = hooks.relocation_largest_chunk.max(bytes);
        if std::mem::take(&mut hooks.relocation_damage_copy)
            && let Some((_, _, value, _)) = chunk.first_mut()
        {
            let mut damaged = value.to_vec();
            damaged[0] ^= 0xFF;
            *value = damaged.into();
        }
    }

    pub(in super::super) fn after_relocation_write(&self, chunk: &[RelocatedValue]) {
        let pause = self.test_hooks.lock().relocation_copy_pause.take();
        if let Some((entered, resume)) = pause {
            let first = chunk.first().map(|(_, key, ..)| key.clone());
            let _ = entered.try_send((chunk.first().map_or(KeySpace(0), |row| row.0), first));
            let _ = resume.recv();
        }
    }

    pub(in super::super) fn relocation_list_limit(&self, limit: usize) -> usize {
        self.test_hooks
            .lock()
            .relocation_list_limit
            .unwrap_or(limit)
    }

    pub(in super::super) fn relocation_listed<T>(&self, parts: &mut [(u64, Vec<T>)]) {
        if let Some((_, rows)) = parts.last_mut()
            && std::mem::take(&mut self.test_hooks.lock().relocation_forget_survivor)
        {
            rows.pop();
        }
    }
}
