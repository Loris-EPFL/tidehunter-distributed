//! The points where tests observe the target manager and inject failures. A
//! production build has this empty version.
use super::super::live_connect::LiveConnectTarget;
use std::io;
use std::path::Path;
use std::time::Instant;

#[derive(Default)]
pub(crate) struct Hooks {}

/// The test controller that replaces the commissioning one. There is none here.
pub(super) enum Double {}

impl Double {
    pub(super) fn connect(
        &mut self,
        _target: &LiveConnectTarget,
        _host_nqn: &str,
        _deadline: Instant,
    ) -> io::Result<()> {
        match *self {}
    }

    pub(super) fn set_read_only_member(
        &mut self,
        _nsid: u32,
        _uuid: [u8; 16],
        _deadline: Instant,
    ) -> io::Result<()> {
        match *self {}
    }

    pub(super) fn settle_namespace(&mut self, _deadline: Instant) -> io::Result<()> {
        match *self {}
    }

    pub(super) fn disconnect(&mut self, _deadline: Instant) -> io::Result<()> {
        match *self {}
    }
}

impl Hooks {
    /// Runs before every configfs change.
    #[inline]
    pub(super) fn configfs_step(&self, _fixture: bool) -> io::Result<()> {
        Ok(())
    }

    /// One subsystem is about to be write-protected.
    #[inline]
    pub(super) fn commission_group(&self) {}

    /// One namespace is about to be drained.
    #[inline]
    pub(super) fn drain(&mut self) {}

    /// `namespaces` more namespaces are published.
    #[inline]
    pub(super) fn exposed(&mut self, _namespaces: usize) {}

    /// The controller protected one subsystem's namespaces.
    #[inline]
    pub(super) fn write_protected(&mut self) {}

    /// A lookahead marker is unlinked and its directory not yet synced.
    #[inline]
    pub(super) fn before_trim_marker_sync(&mut self) -> io::Result<()> {
        Ok(())
    }

    /// Whether write protection is the fixture's ordinary-file attribute
    /// instead of the commissioning controller's admin command.
    #[inline]
    pub(super) fn protects_by_attribute(&self, fixture: bool) -> bool {
        fixture
    }

    #[inline]
    pub(super) fn take_double(&mut self) -> Option<Double> {
        None
    }

    #[inline]
    pub(super) fn restore_double(&mut self, double: Double) {
        match double {}
    }

    /// Runs before each sync that precedes a sealed marker.
    #[inline]
    pub(super) fn before_marked_sync(_path: &Path) -> io::Result<()> {
        Ok(())
    }
}
