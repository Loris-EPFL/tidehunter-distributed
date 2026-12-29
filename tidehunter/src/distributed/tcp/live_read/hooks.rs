//! The points where tests perturb the grant cache. Every hook is empty in this
//! file and has no size; a test build takes `tests/hooks.rs`.

use super::{Client, OwnerPins, PinKey, PinReady, TcpError};
use std::sync::Arc;

/// Hooks of one grant cache.
#[derive(Default)]
pub(super) struct CacheHooks;

impl CacheHooks {
    /// The error the next resolve returns.
    #[inline]
    pub(super) fn resolve_fault(&mut self) -> Option<TcpError> {
        None
    }

    /// A pin no owner knows, in the place of a resolve on the owner.
    #[inline]
    pub(super) fn synthetic_pin(
        &self,
        _client: &Client,
        _pins: &Arc<OwnerPins>,
        _key: PinKey,
        _file_bytes: u64,
    ) -> Option<PinReady> {
        None
    }
}

/// Hooks of one grant.
#[derive(Default)]
pub(super) struct GrantHooks;

impl GrantHooks {
    /// What the controller-lost probe of the grant reports instead of its
    /// lease.
    #[inline]
    pub(super) fn controller_lost(&self) -> Option<bool> {
        None
    }
}
