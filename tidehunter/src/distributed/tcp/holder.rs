//! The holder of the serving generation.
//!
//! The fence binds a generation to its holder, one open of the database. The
//! holder keeps it until the owner seals the generation or restarts, or until
//! another open fences a newer one, which write-protects the older files first.
//! Nothing expires: a coordinator that pauses or loses the network keeps its
//! generation, as a single process keeps the lock of its directory. The
//! reactor answers whether an open still holds a generation inline, ahead of
//! the control queue.

use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use super::{HolderState, TcpError};

/// The holder of one database's serving generation on this owner. A leaf lock:
/// no other lock is taken and no I/O runs under it.
#[derive(Default)]
pub(super) struct HolderCell {
    /// The newest generation fenced since this process started and the open
    /// that fenced it, `None` once the generation is sealed.
    held: Mutex<Option<(u64, Option<[u8; 16]>)>>,
}

impl HolderCell {
    /// Refuse a fence of the held `epoch` by another open than its holder,
    /// with `AlreadyExists`: another open took the generation. A fence of any
    /// other epoch is judged by the inventory.
    ///
    /// The caller holds the gates that serialize fences until it has bound the
    /// epoch.
    pub(super) fn check_fence(&self, epoch: u64, holder: [u8; 16]) -> Result<(), TcpError> {
        match *self.held.lock() {
            Some((held, Some(other))) if held == epoch && other != holder => {
                Err(TcpError::with_kind(
                    std::io::ErrorKind::AlreadyExists,
                    format!(
                        "this database is open elsewhere, from a copy of its directory \
                     (fencing generation {epoch} is held by another open)"
                    ),
                ))
            }
            _ => Ok(()),
        }
    }

    /// Bind the freshly fenced `epoch` to `holder`. Called after a successful
    /// fence install.
    pub(super) fn bind(&self, epoch: u64, holder: [u8; 16]) {
        *self.held.lock() = Some((epoch, Some(holder)));
    }

    /// Forget the holder of sealed `epoch`. A stale Seal of another epoch
    /// leaves the holder of the newer one.
    pub(super) fn release(&self, epoch: u64) {
        if let Some((bound, by)) = self.held.lock().as_mut()
            && *bound == epoch
        {
            *by = None;
        }
    }

    /// What became of the generation `epoch` that `holder` fenced.
    pub(super) fn state(&self, epoch: u64, holder: [u8; 16]) -> HolderState {
        match *self.held.lock() {
            Some((bound, _)) if bound > epoch => HolderState::TakenOver,
            Some((bound, Some(by))) if bound == epoch && by == holder => HolderState::Held,
            Some((bound, Some(_))) if bound == epoch => HolderState::TakenOver,
            _ => HolderState::Unheld,
        }
    }
}

#[cfg(test)]
mod tests;

/// The coordinator's client methods. They live beside the cell that answers
/// them, so the wire pair reads as one contract.
impl super::Client {
    /// Attach this owner's takeover flag, set once the owner answered that
    /// another open took the database. Only a write worker's client gets one;
    /// every other client leaves it unset.
    pub(crate) fn set_superseded_flag(&mut self, superseded: Arc<AtomicBool>) {
        self.superseded = Some(superseded);
    }

    /// Refuse a write step of a superseded open: the gate of a resume and of a
    /// queue connect, which could otherwise run to their own bounds.
    pub(crate) fn ensure_held(&self) -> Result<(), TcpError> {
        match &self.superseded {
            // Acquire pairs with the watch's Release store.
            Some(superseded) if superseded.load(Ordering::Acquire) => Err(TcpError::with_kind(
                std::io::ErrorKind::ConnectionAborted,
                format!(
                    "this open no longer holds the database on owner partition {}",
                    self.expected.partition
                ),
            )),
            _ => Ok(()),
        }
    }

    /// Ask the owner what became of the generation `authority_epoch` that
    /// `holder` fenced, within `budget` and never more than the session's own
    /// timeout.
    pub(crate) fn check_holder(
        &mut self,
        authority_epoch: u64,
        holder: [u8; 16],
        budget: Duration,
    ) -> Result<HolderState, TcpError> {
        let previous = self.timeout;
        self.timeout = previous.min(budget);
        let reply = self.request(super::Request::CheckHolder {
            authority_epoch,
            holder,
        });
        self.timeout = previous;
        match reply? {
            super::Response::Holder { state } => Ok(state),
            response => self.wrong_variant("CheckHolder", &response, "Holder"),
        }
    }
}
