//! The read path's use of the admission core
//! (`tidehunter_sync_core::admission`).
//!
//! The pending-read byte budget bounds the block bytes of the reads in flight.
//! Each ring holds up to `free` of them without asking, and a call with more
//! takes all of its block bytes from the gate before it claims a ring. The
//! gate holds what the rings do not: `budget - rings * free`. So the blocks in
//! flight stay within the budget, or within it plus one value larger than the
//! gate, which runs there alone. A pooled ring keeps at most
//! `READ_RING_RETAIN_BYTES` of idle blocks and as much again of returned ones;
//! the coordinator memory allowance counts those apart.

use super::*;
use crate::distributed::nvmeof::live_io::READ_RING_RETAIN_BYTES;
use smallvec::SmallVec;
use tidehunter_sync_core::admission::{Admit, OwnerBytes};

/// `(free, limit)`: the block bytes each ring holds without asking, and the
/// bytes of the gate.
pub(super) fn byte_limits(budget: usize, rings: usize) -> (usize, usize) {
    let rings = rings.max(1);
    let free = READ_RING_RETAIN_BYTES.min(budget / (2 * rings));
    (free, budget - free * rings)
}

/// Gate bytes of one call, returned on drop.
pub(in crate::distributed::remote_db) struct GateHold {
    state: Arc<State>,
    bytes: SmallVec<[OwnerBytes; 2]>,
    limit: usize,
}

impl Drop for GateHold {
    fn drop(&mut self) {
        self.state.gate.release(&self.bytes, self.limit);
    }
}

impl State {
    /// Take `bytes` from a gate of `limit` before `deadline`.
    pub(super) fn hold_bytes(
        self: &Arc<Self>,
        bytes: SmallVec<[OwnerBytes; 2]>,
        limit: usize,
        deadline: Instant,
    ) -> Result<GateHold, LocalDbError> {
        match self.gate.acquire(&bytes, limit, deadline) {
            Admit::Granted { waited } => {
                if waited {
                    // Relaxed: diagnostic counts.
                    self.diagnostics
                        .admission_parks
                        .fetch_add(1, Ordering::Relaxed);
                    self.diagnostics
                        .admission_wakes
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok(GateHold {
                    state: Arc::clone(self),
                    bytes,
                    limit,
                })
            }
            Admit::TimedOut => {
                self.diagnostics
                    .admission_parks
                    .fetch_add(1, Ordering::Relaxed);
                Err(deadline_error("remote read admission deadline expired"))
            }
            Admit::Closed => Err(LocalDbError::new("read authority is poisoned or closed")),
        }
    }
}
