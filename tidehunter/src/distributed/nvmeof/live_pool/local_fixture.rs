//! Test builds serve local files in place of kernel namespaces. A production
//! build has this empty version.
use super::{
    LiveConnectTarget, LiveConnectionRegistry, LiveController, LiveControllerLease, LiveNamespace,
    LiveNamespaceAccess, LiveNamespaceBinding,
};
use std::io;
use std::sync::Arc;
use std::time::Instant;

#[derive(Default)]
pub(super) struct LocalFixture;

#[derive(Default)]
pub(super) struct LeaseFixture;

impl LocalFixture {
    #[inline]
    pub(super) fn connect(
        &self,
        _registry: &LiveConnectionRegistry,
        _target: &LiveConnectTarget,
        _access: LiveNamespaceAccess,
    ) -> io::Result<Option<(LiveController, LiveNamespaceBinding)>> {
        Ok(None)
    }

    #[inline]
    pub(super) fn lease(&self, _target: &LiveConnectTarget) -> io::Result<LeaseFixture> {
        Ok(LeaseFixture)
    }
}

impl LeaseFixture {
    #[inline]
    pub(super) fn is_local(&self) -> bool {
        false
    }
}

impl LiveControllerLease {
    #[inline]
    pub(super) fn open_fixture_namespace(
        &self,
        _nsid: u32,
        _uuid: [u8; 16],
        _access: LiveNamespaceAccess,
        _deadline: Instant,
    ) -> io::Result<Option<(Arc<LiveNamespace>, LiveNamespaceBinding)>> {
        Ok(None)
    }
}
