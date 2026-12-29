//! The shared lease of one controller and the namespaces opened through it.
use super::*;

pub(super) fn idle(lease: &Arc<LiveControllerLease>) -> bool {
    // A setup caller holds an external lease while resolving a namespace.
    // Reject it before taking its map lock under the pool state lock.
    if Arc::strong_count(lease) != 1 {
        return false;
    }
    let Ok(namespaces) = lease.namespaces.lock() else {
        std::process::abort()
    };
    namespaces
        .values()
        .all(|(namespace, _)| Arc::strong_count(namespace) == 1)
        && Arc::strong_count(&lease.pin) == namespaces.len() + 1
}

impl LiveControllerLease {
    /// The namespace this controller was connected and verified with. Under a
    /// shared lease, other members of the subsystem have their own bindings.
    pub fn binding(&self) -> &LiveNamespaceBinding {
        &self.binding
    }

    /// Instance returned by the successful kernel fabrics creation.
    pub fn controller_instance(&self) -> u32 {
        self.instance
    }

    /// Queue geometry and sysfs identity the connect-time check recorded;
    /// `None` for a local-file fixture.
    pub(crate) fn evidence(&self) -> Option<LiveControllerEvidence> {
        self.resolver.evidence()
    }

    /// Whether this lease's pinned controller is verifiably not live. Reads
    /// sysfs, so it is an error-path check only: a caller runs it after an
    /// `EIO`/`EBADF` to tell a media verdict from a controller the kernel has
    /// already stopped.
    ///
    /// A vanished namespace node is no proof: retirement removes the
    /// namespaces of dead WAL files, also the one this controller was
    /// connected with ([`Self::binding`]), and the controller goes on serving
    /// the others.
    pub(crate) fn controller_lost(&self) -> bool {
        if let Some(lost) = self.hooks.lost_override() {
            return lost;
        }
        if self.fixture.is_local() {
            return false;
        }
        self.resolver.lost()
    }

    /// Forget a cached member handle after a read on it failed: the next
    /// [`Self::namespace`] opens the device again.
    pub(crate) fn forget_namespace(&self, failed: &Arc<LiveNamespace>) {
        if let Ok(mut namespaces) = self.namespaces.lock() {
            namespaces.retain(|_, (cached, _)| !Arc::ptr_eq(cached, failed));
        }
    }

    /// Opens one member of a shared subsystem. Returns the handle and the
    /// binding of that member, which route evidence must name. The map is not
    /// locked while the kernel shows the member, so a slow one delays no other.
    pub fn namespace(
        &self,
        nsid: u32,
        uuid: [u8; 16],
        access: LiveNamespaceAccess,
        deadline: Instant,
    ) -> io::Result<(Arc<LiveNamespace>, LiveNamespaceBinding)> {
        let key = (nsid, access == LiveNamespaceAccess::ReadWrite);
        if let Some((namespace, binding)) = self.open_namespaces()?.get(&key) {
            return Ok((namespace.clone(), binding.clone()));
        }
        if let Some(opened) = self.open_fixture_namespace(nsid, uuid, access, deadline)? {
            return Ok(opened);
        }
        let binding = self
            .resolver
            .resolve_namespace(nsid, uuid, access, deadline)?;
        let mut namespace = LiveNamespace::open(&binding)?;
        namespace.controller_lease = Some(self.pin.clone());
        self.keep_namespace(key, Arc::new(namespace), binding)
    }

    /// Keep the first handle opened for `key`: a concurrent opener's duplicate
    /// is dropped.
    pub(super) fn keep_namespace(
        &self,
        key: (u32, bool),
        namespace: Arc<LiveNamespace>,
        binding: LiveNamespaceBinding,
    ) -> io::Result<(Arc<LiveNamespace>, LiveNamespaceBinding)> {
        let mut namespaces = self.open_namespaces()?;
        let (namespace, binding) = namespaces.entry(key).or_insert((namespace, binding));
        Ok((namespace.clone(), binding.clone()))
    }

    pub(super) fn open_namespaces(&self) -> io::Result<MutexGuard<'_, LeaseNamespaces>> {
        self.namespaces
            .lock()
            .map_err(|_| invalid("namespace map poisoned"))
    }
}
