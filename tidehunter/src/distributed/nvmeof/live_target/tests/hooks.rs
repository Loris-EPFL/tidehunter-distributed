//! The test version of the target manager's hooks.
use super::super::live_connect::LiveConnectTarget;
use super::LiveTargetManager;
use std::cell::Cell;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

/// Crash cut of one configfs mutation, for fixture tests. The hook runs before
/// the mutation and an error is returned as if the process died there.
pub(crate) type ConfigfsHook = Box<dyn FnMut(usize) -> io::Result<()> + Send>;

/// Test double for the commissioning controller: it stands in for the fabrics
/// connect and the admin queue, so a fixture test drives the kernel
/// write-protect sequence without root or a real target.
pub(crate) trait CommissioningDouble: Send {
    /// The fabrics connect of the controller that fences the subsystem.
    fn connect(
        &mut self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        deadline: Instant,
    ) -> io::Result<()>;
    /// Write-protect one namespace through the controller's admin queue.
    fn set_read_only_member(
        &mut self,
        nsid: u32,
        uuid: [u8; 16],
        deadline: Instant,
    ) -> io::Result<()>;
    /// Give the controller back.
    fn disconnect(&mut self, deadline: Instant) -> io::Result<()>;
}

pub(super) struct Double(Box<dyn CommissioningDouble>);

impl Double {
    pub(super) fn connect(
        &mut self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        deadline: Instant,
    ) -> io::Result<()> {
        self.0.connect(target, host_nqn, deadline)
    }

    pub(super) fn set_read_only_member(
        &mut self,
        nsid: u32,
        uuid: [u8; 16],
        deadline: Instant,
    ) -> io::Result<()> {
        self.0.set_read_only_member(nsid, uuid, deadline)
    }

    pub(super) fn settle_namespace(&mut self, _deadline: Instant) -> io::Result<()> {
        Ok(())
    }

    pub(super) fn disconnect(&mut self, deadline: Instant) -> io::Result<()> {
        self.0.disconnect(deadline)
    }
}

#[derive(Default)]
pub(crate) struct Hooks {
    configfs: Mutex<Option<ConfigfsHook>>,
    pub(crate) configfs_steps: Cell<usize>,
    pub(crate) commission_groups: Cell<u64>,
    /// Namespaces drained so far.
    pub(crate) drains: u64,
    /// Namespaces published so far.
    pub(crate) namespaces_exposed: u64,
    /// Subsystems the controller protected so far.
    pub(crate) write_protected: u64,
    /// The next trim fails between a marker's unlink and the directory sync.
    pub(crate) crash_before_trim_marker_sync: bool,
    /// Replaces the fabrics connect and admin queue, so a fixture drives the
    /// kernel write-protect sequence.
    double: Option<Double>,
}

/// Each path fails its next sync before a marker.
pub(super) static FAIL_MARKED_SYNC: parking_lot::Mutex<Vec<PathBuf>> =
    parking_lot::Mutex::new(Vec::new());

impl Hooks {
    /// Hooks that run `hook` before every configfs change, those of opening
    /// included.
    pub(super) fn with_configfs_hook(hook: ConfigfsHook) -> Self {
        Self {
            configfs: Mutex::new(Some(hook)),
            ..Self::default()
        }
    }

    pub(super) fn configfs_step(&self, fixture: bool) -> io::Result<()> {
        if !fixture {
            return Ok(());
        }
        let index = self.configfs_steps.get();
        self.configfs_steps.set(index.saturating_add(1));
        match self
            .configfs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            Some(hook) => hook(index),
            None => Ok(()),
        }
    }

    pub(super) fn commission_group(&self) {
        self.commission_groups
            .set(self.commission_groups.get().saturating_add(1));
    }

    pub(super) fn drain(&mut self) {
        self.drains += 1;
    }

    pub(super) fn exposed(&mut self, namespaces: usize) {
        self.namespaces_exposed += namespaces as u64;
    }

    pub(super) fn write_protected(&mut self) {
        self.write_protected += 1;
    }

    pub(super) fn before_trim_marker_sync(&mut self) -> io::Result<()> {
        if std::mem::take(&mut self.crash_before_trim_marker_sync) {
            return Err(io::Error::other(
                "injected crash before marker directory sync",
            ));
        }
        Ok(())
    }

    pub(super) fn protects_by_attribute(&self, fixture: bool) -> bool {
        fixture && self.double.is_none()
    }

    pub(super) fn take_double(&mut self) -> Option<Double> {
        self.double.take()
    }

    pub(super) fn restore_double(&mut self, double: Double) {
        self.double = Some(double);
    }

    pub(super) fn before_marked_sync(path: &Path) -> io::Result<()> {
        let mut failing = FAIL_MARKED_SYNC.lock();
        if let Some(index) = failing.iter().position(|failed| failed == path) {
            failing.swap_remove(index);
            return Err(io::Error::other("injected sync failure"));
        }
        Ok(())
    }
}

impl LiveTargetManager {
    pub(crate) fn config(&self) -> &crate::distributed::nvmeof::LiveTargetConfig {
        &self.config
    }

    /// Install a hook that runs before every fixture configfs mutation.
    pub(crate) fn set_configfs_hook(&self, hook: ConfigfsHook) {
        *self
            .hooks
            .configfs
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(hook);
    }

    /// Replace the commissioning controller with a test double. A fixture with
    /// a double runs the kernel write-protect sequence the double records,
    /// instead of writing the ordinary-file `write_protect` attribute.
    pub(crate) fn set_commissioning_double(&mut self, double: Box<dyn CommissioningDouble>) {
        self.hooks.double = Some(Double(double));
    }

    /// The scope-lock descriptor: a case models a forked child's inherited copy
    /// (`dup`) to prove that the copy alone refuses the reopen.
    pub(crate) fn scope_lock_descriptor_for_test(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        self._scope_lock.as_raw_fd()
    }
}
