//! The injections behind the hooks of the grant cache.

use super::local_fixture::FixturePath;
use super::{Client, OwnerPins, PinKey, PinLocation, PinReady, TcpError};
use crate::distributed::nvmeof::NvmeofTransport;
use std::io;
use std::sync::Arc;

#[derive(Default)]
pub(in super::super) struct CacheHooks {
    pub(super) next_resolve_fault: Option<io::ErrorKind>,
}

impl CacheHooks {
    pub(in super::super) fn resolve_fault(&mut self) -> Option<TcpError> {
        let kind = self.next_resolve_fault.take()?;
        Some(TcpError::with_kind(
            kind,
            "test: the owner refused the grant",
        ))
    }

    /// For a fixture that fakes the owner's permanent export: no owner token
    /// exists, so the release skips it.
    pub(in super::super) fn synthetic_pin(
        &self,
        client: &Client,
        pins: &Arc<OwnerPins>,
        key: PinKey,
        file_bytes: u64,
    ) -> Option<PinReady> {
        if !client.synthetic_permanent_pin {
            return None;
        }
        let location = PinLocation {
            bytes: file_bytes,
            block_size: 4096,
            address: String::new(),
            service: 0,
            transport: NvmeofTransport::Tcp,
            path: FixturePath::default(),
        };
        let lease = pins.acquire_synthetic(key, location.clone());
        Some(PinReady::Ready { location, lease })
    }
}

#[derive(Default)]
pub(in super::super) struct GrantHooks {
    /// A local-file grant has no kernel controller to inspect.
    pub(super) controller_lost: Option<bool>,
}

impl GrantHooks {
    pub(in super::super) fn controller_lost(&self) -> Option<bool> {
        self.controller_lost
    }
}
