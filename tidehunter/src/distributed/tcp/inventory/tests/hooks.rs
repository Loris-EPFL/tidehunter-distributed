use super::super::generations::{TrimCrashCuts, TrimTargetAccess};
use super::super::*;
use crate::distributed::storage::BusyCause;
use crate::distributed::tcp::generation_control::OwnerTrimCrash;
use std::cell::Cell;
use std::sync::mpsc::{Receiver, SyncSender};

/// The owner's end of a park: it signals "entered", then waits for "resume".
type Ends = (SyncSender<()>, Receiver<()>);

/// The test's end of a park: wait for "entered", then send "resume".
pub(in crate::distributed::tcp) type RevokeParkTest = (Receiver<()>, SyncSender<()>);

/// An armed or unarmed park of one step.
pub(in crate::distributed::tcp) struct Park(Option<Ends>);

impl Park {
    /// A test that dropped its receiver means "do not park". The owner's
    /// threads must not panic here, so a dropped resume end only lets go.
    pub(in crate::distributed::tcp) fn hold(self) {
        if let Some((entered, resumed)) = self.0
            && entered.send(()).is_ok()
        {
            let _ = resumed.recv();
        }
    }
}

#[derive(Default)]
pub(in crate::distributed::tcp) struct Hooks {
    /// Fail a shape adoption after this many streams; 0 is off.
    pub(in crate::distributed::tcp) shape_adopt_fail_after: Cell<usize>,
    pub(in crate::distributed::tcp) shape_adopt_install_fail: bool,
    pub(in crate::distributed::tcp) trim_crash: Option<OwnerTrimCrash>,
    pub(in crate::distributed::tcp) trim_detach_pause: Option<Ends>,
    pub(in crate::distributed::tcp) trim_delete_pause: Option<Ends>,
    /// Parks a serving retirement between its revoke and its root, where a
    /// victim's binding is gone but its file still exists.
    pub(in crate::distributed::tcp) after_revoke: Option<Ends>,
    /// Parks a serving retirement after its proofs are validated and before
    /// it closes the victims' counters.
    pub(in crate::distributed::tcp) before_serving_reserve: Option<Ends>,
    /// Parks a serving retirement after it closes the victims' counters and
    /// before it checks pins and revokes their bindings.
    pub(in crate::distributed::tcp) after_serving_reserve: Option<Ends>,
}

impl Hooks {
    pub(in crate::distributed::tcp) fn shape_stream_adopted(
        &self,
        adopted: usize,
    ) -> Result<(), TcpError> {
        let fail_after = self.shape_adopt_fail_after.get();
        if fail_after != 0 && adopted >= fail_after {
            self.shape_adopt_fail_after.set(0);
            return Err(TcpError::new("injected crash between owner streams"));
        }
        Ok(())
    }

    pub(in crate::distributed::tcp) fn before_shape_install(&mut self) -> Result<(), TcpError> {
        if std::mem::take(&mut self.shape_adopt_install_fail) {
            return Err(TcpError::new("injected owner manifest install failure"));
        }
        Ok(())
    }

    pub(in crate::distributed::tcp) fn trim_detached(&mut self) {
        Park(self.trim_detach_pause.take()).hold();
    }

    fn take_crash(&mut self, point: OwnerTrimCrash) -> bool {
        if self.trim_crash == Some(point) {
            self.trim_crash = None;
            return true;
        }
        false
    }

    fn crash_at(&mut self, point: OwnerTrimCrash, cause: &str) -> Result<(), TcpError> {
        if self.take_crash(point) {
            return Err(TcpError::new(cause));
        }
        Ok(())
    }

    pub(in crate::distributed::tcp) fn after_empty_seal(&mut self) -> Result<(), TcpError> {
        self.crash_at(
            OwnerTrimCrash::AfterEmptySeal,
            "injected owner crash after empty seal",
        )
    }

    pub(in crate::distributed::tcp) fn after_pending_files(&mut self) -> Result<(), TcpError> {
        self.crash_at(
            OwnerTrimCrash::AfterPendingFiles,
            "injected owner crash after pending files",
        )
    }

    pub(in crate::distributed::tcp) fn after_trim_ledger(&mut self) -> Result<(), TcpError> {
        self.crash_at(
            OwnerTrimCrash::AfterLedger,
            "injected owner crash after trim ledger",
        )
    }

    pub(in crate::distributed::tcp) fn after_trim_unlink(&mut self) -> Result<(), TcpError> {
        self.crash_at(
            OwnerTrimCrash::AfterUnlink,
            "injected owner crash after trim unlink",
        )
    }

    pub(in crate::distributed::tcp::inventory) fn trim_cuts(&mut self) -> TrimCrashCuts {
        TrimCrashCuts {
            before_marker_sync: self.take_crash(OwnerTrimCrash::AfterLookaheadMarkerUnlink),
            after_marker: self.take_crash(OwnerTrimCrash::AfterLookaheadMarker),
            after_unlink: self.take_crash(OwnerTrimCrash::AfterLookaheadFileUnlink),
            after_file_sync: self.take_crash(OwnerTrimCrash::AfterLookaheadUnlink),
        }
    }

    pub(in crate::distributed::tcp) fn take_after_revoke(&mut self) -> Park {
        Park(self.after_revoke.take())
    }
}

impl NodeInventory {
    pub(in crate::distributed::tcp) fn park_before_serving_reserve(
        inventory: &Mutex<NodeInventory>,
    ) {
        let park = inventory.lock().hooks.before_serving_reserve.take();
        Park(park).hold();
    }

    pub(in crate::distributed::tcp) fn park_after_serving_reserve(
        inventory: &Mutex<NodeInventory>,
    ) {
        let park = inventory.lock().hooks.after_serving_reserve.take();
        Park(park).hold();
    }

    pub(in crate::distributed::tcp) fn sealed_retirement_pinned(
        &self,
        log: &PartitionLog,
        epoch: u64,
        files: &[u64],
    ) {
        self.record_victim_pins(log, epoch, files);
    }

    pub(in crate::distributed::tcp) fn serving_retirement_deferred(
        &self,
        log: &PartitionLog,
        epoch: u64,
        files: &[u64],
    ) {
        self.record_victim_pins(log, epoch, files);
        if !self.victims_pinned(epoch, files) {
            for &file in files {
                log.record_busy(file, BusyCause::Other("successor not published"));
            }
        }
    }

    fn record_victim_pins(&self, log: &PartitionLog, epoch: u64, files: &[u64]) {
        let bytes = self.config.partition.wal_file_bytes;
        for pin in self.live_pins.values() {
            for file_pin in &pin.files {
                let file = file_pin.segment.file_index * bytes;
                if file_pin.segment.epoch == epoch && files.contains(&file) {
                    log.record_busy(file, BusyCause::RecordPin);
                }
            }
        }
    }
}

impl TrimTargetAccess<'_> {
    /// Parks after one file step, with no gate and no inventory held: the park
    /// is taken out first, so the inventory guard does not live through the
    /// wait. The owned access has no inventory and never parks.
    pub(in crate::distributed::tcp) fn after_file_step(&self) {
        if let Self::Gated { inventory, .. } = self {
            let park = inventory.lock().hooks.trim_delete_pause.take();
            Park(park).hold();
        }
    }
}
