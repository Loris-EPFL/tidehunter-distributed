//! Publication of live read leases under the lifecycle gates.
//!
//! Moved from `control.rs` to stay under that file's length baseline; the
//! lease type and the inline-export kind are absolute and the published-lease
//! alias is parent-relative because this module is one level deeper. Lock
//! order: live-control gate, lifecycle gate, inventory; every export below
//! releases the inventory across its configfs and controller work.
//!
//! A lease of exported files takes no lifecycle gate: the deferred teardown
//! holds it for one removal after another, and a read has a deadline. What
//! can remove a binding, change its access or check the pins holds the
//! live-control gate, held here, or is the serving stream's retirement. That
//! one closes its victims' read counters before it claims their bindings, and
//! a lease here holds the counter of its file. The teardown removes
//! subsystems whose bindings are no longer in the inventory.

use super::*;

impl ControlContext {
    /// `kind` names the request (resolve, recovery or replay) that counts an
    /// export created inline here.
    pub(super) fn publish_live_leases(
        &self,
        epoch: u64,
        session: u64,
        leases: Vec<crate::distributed::nvmeof::live_storage::LiveRecordLease>,
        kind: crate::distributed::tcp::inventory::InlineExport,
    ) -> Result<super::PublishedLiveLeases, TcpError> {
        let metadata: Vec<_> = leases
            .iter()
            .map(|lease| (lease.segment.clone(), lease.offset, u64::from(lease.len)))
            .collect();
        let gate = self.live_control_gate.lock();
        if !self.readers.read().active_valid(epoch, &self.terminal) {
            return Err(TcpError::new("stale live read authority"));
        }
        let mut lifecycle = None;
        let mut inventory = self.inventory.lock();
        inventory.active(epoch)?;
        // All bindings of the request, or an incomplete list.
        let published: Vec<_> = metadata
            .iter()
            .map_while(|(segment, ..)| inventory.published_read_binding(epoch, segment))
            .collect();
        let exported = published.len() == metadata.len();
        if !exported {
            // Lock order: live-control gate, lifecycle gate, inventory. Each export
            // below releases the inventory across its journal syncs and configfs work.
            drop(inventory);
            lifecycle = Some(self.lifecycle.lock());
            inventory = self.inventory.lock();
            inventory.active(epoch)?;
        }
        // Looked up before the pin: a refusal must not leave one behind.
        let target = match lifecycle.as_mut() {
            Some(slot) => Some(
                slot.as_mut()
                    .ok_or_else(|| TcpError::new("live target not configured"))?,
            ),
            None => None,
        };
        if inventory.live_pins.len() >= crate::distributed::nvmeof::live_storage::LIVE_PIN_CAPACITY
        {
            return Err(TcpError::new("live pin capacity reached"));
        }
        let token = (0..16)
            .find_map(|_| {
                let candidate = rand::random::<[u8; 16]>();
                (candidate != [0; 16] && !inventory.live_pins.contains_key(&candidate))
                    .then_some(candidate)
            })
            .ok_or_else(|| TcpError::new("live pin token allocation failed"))?;
        // The pin keeps only the file read-pin counters, never a log handle:
        // a fence can then seal and reopen the log while the pin still defers
        // the file's retirement.
        inventory.live_pins.insert(
            token,
            crate::distributed::nvmeof::live_storage::LiveEpochPin {
                epoch,
                session,
                files: leases
                    .into_iter()
                    .map(crate::distributed::nvmeof::live_storage::LiveRecordLease::into_read_pin)
                    .collect(),
            },
        );
        if let Some(events) = inventory.r1_events.as_mut() {
            events.pin(
                "pin_held",
                "record",
                token,
                metadata.iter().map(|(segment, _, _)| {
                    (
                        segment.epoch,
                        segment.file_index,
                        Some((segment.device, segment.inode)),
                    )
                }),
                "resolve",
            );
        }
        let mut locations = Vec::with_capacity(metadata.len());
        let Some(target) = target else {
            // No export was needed: every binding is published.
            locations.extend(
                metadata
                    .into_iter()
                    .zip(published)
                    .map(|((segment, offset, len), binding)| (segment, binding, offset, len)),
            );
            return Ok((token, locations));
        };
        for (segment, offset, len) in metadata {
            let binding = if let Some(binding) =
                inventory.live_archive_binding(segment.generation, segment.file_index)
            {
                Ok(binding)
            } else {
                match inventory.live_segment_writable(epoch, &segment) {
                    Ok(writable) => match NodeInventory::publish_permanent_segment(
                        &mut inventory,
                        target,
                        &segment,
                        !writable,
                    ) {
                        Ok((binding, created)) => {
                            if created {
                                inventory.record_inline_export(kind);
                            }
                            Ok(binding)
                        }
                        Err(error) => Err(error),
                    },
                    Err(error) => Err(error),
                }
            };
            match binding {
                Ok(binding) => locations.push((segment, binding, offset, len)),
                Err(error) => {
                    // Publication can fail after creating a kernel capability.
                    // Keep its in-memory epoch pin and file leases quarantined;
                    // the scoped configfs objects are reconciled on restart.
                    drop(inventory);
                    drop(lifecycle);
                    drop(gate);
                    self.poison_readers();
                    return Err(TcpError::new(format!(
                        "live read export failed; outcome unknown: {error}"
                    )));
                }
            }
        }
        Ok((token, locations))
    }
}
