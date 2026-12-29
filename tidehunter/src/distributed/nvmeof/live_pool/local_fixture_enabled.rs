//! Local files in place of kernel namespaces. This does not create or qualify
//! a kernel controller.
use super::{
    Entry, Identity, LiveConnectTarget, LiveConnectionRegistry, LiveController,
    LiveControllerLease, LiveControllerPool, LiveNamespace, LiveNamespaceAccess,
    LiveNamespaceBinding, invalid, timeout,
};
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// Fixture-only export path by subsystem NQN and namespace.
type LocalTargets = Arc<Mutex<HashMap<(String, u32), PathBuf>>>;

#[derive(Default)]
pub(super) struct LocalFixture {
    pub(super) targets: LocalTargets,
}

#[derive(Default)]
pub(super) struct LeaseFixture {
    local: bool,
    /// Shared with the pool, so a lazily attached sibling file of a local
    /// subsystem resolves its own namespace without a kernel target.
    targets: Option<LocalTargets>,
}

impl LocalFixture {
    /// The connect of a target that was registered as a local file.
    pub(super) fn connect(
        &self,
        registry: &LiveConnectionRegistry,
        target: &LiveConnectTarget,
        access: LiveNamespaceAccess,
    ) -> io::Result<Option<(LiveController, LiveNamespaceBinding)>> {
        let targets = self
            .targets
            .lock()
            .map_err(|_| invalid("local target map poisoned"))?;
        let Some(path) = targets.get(&(target.nqn.clone(), target.nsid)) else {
            return Ok(None);
        };
        let parent = path
            .parent()
            .ok_or_else(|| invalid("local target has no parent"))?;
        Ok(Some((
            LiveController::deleted_for_test(registry, parent, target)?,
            binding(path, target, access),
        )))
    }

    pub(super) fn lease(&self, target: &LiveConnectTarget) -> io::Result<LeaseFixture> {
        Ok(LeaseFixture {
            local: self
                .targets
                .lock()
                .map_err(|_| invalid("local target map poisoned"))?
                .contains_key(&(target.nqn.clone(), target.nsid)),
            targets: Some(Arc::clone(&self.targets)),
        })
    }
}

impl LeaseFixture {
    pub(super) fn is_local(&self) -> bool {
        self.local
    }
}

fn binding(
    path: &Path,
    target: &LiveConnectTarget,
    access: LiveNamespaceAccess,
) -> LiveNamespaceBinding {
    LiveNamespaceBinding {
        namespace_path: path.to_owned(),
        transport: target.transport,
        nqn: target.nqn.clone(),
        uuid: target.uuid,
        nsid: target.nsid,
        bytes: target.bytes,
        block_size: target.block_size,
        access,
    }
}

/// One member of a shared lease, keyed like `LiveControllerLease::namespace`.
pub(super) fn cache_local_member(
    lease: &LiveControllerLease,
    target: &LiveConnectTarget,
    access: LiveNamespaceAccess,
    path: &Path,
) -> io::Result<()> {
    let mut namespace =
        LiveNamespace::open_local_file(path, target.bytes, target.block_size, access)?;
    namespace.controller_lease = Some(lease.pin.clone());
    lease
        .namespaces
        .lock()
        .map_err(|_| invalid("namespace map poisoned"))?
        .insert(
            (target.nsid, access == LiveNamespaceAccess::ReadWrite),
            (Arc::new(namespace), binding(path, target, access)),
        );
    Ok(())
}

impl LiveControllerLease {
    /// A local file has no kernel controller to resolve a member on; the
    /// connect path named the member's file directly. `None` for a lease of a
    /// kernel controller.
    pub(super) fn open_fixture_namespace(
        &self,
        nsid: u32,
        uuid: [u8; 16],
        access: LiveNamespaceAccess,
        deadline: Instant,
    ) -> io::Result<Option<(Arc<LiveNamespace>, LiveNamespaceBinding)>> {
        if !self.fixture.local {
            return Ok(None);
        }
        if Instant::now() >= deadline {
            return Err(timeout());
        }
        let path = if nsid == self.binding.nsid {
            Some(self.binding.namespace_path.clone())
        } else {
            self.fixture.targets.as_ref().and_then(|targets| {
                targets
                    .lock()
                    .ok()
                    .and_then(|targets| targets.get(&(self.binding.nqn.clone(), nsid)).cloned())
            })
        };
        let Some(path) = path else {
            return Err(invalid("local fixture namespace is not registered"));
        };
        let mut namespace = LiveNamespace::open_local_file(
            &path,
            self.binding.bytes,
            self.binding.block_size,
            access,
        )?;
        namespace.controller_lease = Some(self.pin.clone());
        let binding = LiveNamespaceBinding {
            namespace_path: path,
            nsid,
            uuid,
            access,
            ..self.binding.clone()
        };
        self.keep_namespace(
            (nsid, access == LiveNamespaceAccess::ReadWrite),
            Arc::new(namespace),
            binding,
        )
        .map(Some)
    }
}

impl LiveControllerPool {
    /// Cache a controller that serves the local file `path` as `target`.
    pub(crate) fn cache_local_shared_namespace(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        path: &Path,
    ) -> io::Result<()> {
        let existing = {
            let state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            match state.entries.get(&target.nqn) {
                Some(Entry::Ready { lease, .. }) => Some(lease.clone()),
                _ => None,
            }
        };
        if let Some(lease) = existing {
            return cache_local_member(&lease, target, LiveNamespaceAccess::ReadShared, path);
        }
        let parent = path
            .parent()
            .ok_or_else(|| invalid("fixture path has no parent"))?;
        let controller = LiveController::deleted_for_test(&self.registry, parent, target)?;
        let lease = Arc::new(LiveControllerLease {
            binding: binding(path, target, LiveNamespaceAccess::ReadShared),
            pin: Arc::new(()),
            instance: 0,
            resolver: controller.resolver(),
            namespaces: Mutex::new(HashMap::new()),
            fixture: LeaseFixture {
                local: true,
                targets: Some(Arc::clone(&self.fixture.targets)),
            },
            hooks: Default::default(),
        });
        cache_local_member(&lease, target, LiveNamespaceAccess::ReadShared, path)?;
        let mut identity = Identity {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            access: LiveNamespaceAccess::ReadWrite,
            serving: true,
            file: None,
        };
        identity.target.nsid = 0;
        identity.target.uuid = [0; 16];
        self.state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?
            .entries
            .insert(
                target.nqn.clone(),
                Entry::Ready {
                    identity,
                    lease,
                    controller,
                    usable: true,
                    last_used: 0,
                },
            );
        Ok(())
    }

    pub(crate) fn register_local_namespace(
        &self,
        nqn: &str,
        nsid: u32,
        path: PathBuf,
    ) -> io::Result<()> {
        self.fixture
            .targets
            .lock()
            .map_err(|_| invalid("local target map poisoned"))?
            .insert((nqn.to_owned(), nsid), path);
        Ok(())
    }
}
