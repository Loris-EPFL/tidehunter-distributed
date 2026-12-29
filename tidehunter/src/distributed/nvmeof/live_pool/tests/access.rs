//! Observers and setters that only tests use.
use super::super::local_fixture::cache_local_member;
use super::*;

impl LiveControllerPool {
    /// Local-file fixture: one more member of an already cached shared lease.
    pub(crate) fn cache_local_member_for_test(
        &self,
        target: &LiveConnectTarget,
        access: LiveNamespaceAccess,
        path: &std::path::Path,
    ) -> io::Result<()> {
        let lease = match self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?
            .entries
            .get(&target.nqn)
        {
            Some(Entry::Ready { lease, .. }) => lease.clone(),
            _ => return Err(invalid("fixture controller absent")),
        };
        cache_local_member(&lease, target, access, path)
    }

    /// The queue geometry the cached controller of `nqn` was connected with.
    pub(crate) fn cached_geometry_for_test(
        &self,
        nqn: &str,
    ) -> Option<crate::distributed::nvmeof::LiveQueueGeometry> {
        match self.state.lock().ok()?.entries.get(nqn) {
            Some(Entry::Ready { identity, .. }) => Some(identity.target.geometry),
            _ => None,
        }
    }

    pub(crate) fn register_local_target(
        &self,
        target: &LiveConnectTarget,
        access: LiveNamespaceAccess,
        path: std::path::PathBuf,
    ) -> io::Result<()> {
        // A poisoned map holds only fixture paths; recover it rather than panic.
        self.fixture
            .targets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((target.nqn.clone(), target.nsid), path.clone());
        // A subsystem lease already serving another file resolves this member
        // through its own map, not the kernel.
        let lease = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?
            .entries
            .get(&target.nqn)
            .and_then(|entry| match entry {
                Entry::Ready { lease, .. } => Some(lease.clone()),
                _ => None,
            });
        match lease {
            Some(lease) => cache_local_member(&lease, target, access, &path),
            None => Ok(()),
        }
    }

    /// Must run on a bounded setup worker, never the reactor. Existing in-flight
    /// requests for this exact target wait for the one shared connection.
    pub(crate) fn get_or_connect(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        deadline: Instant,
    ) -> io::Result<(Arc<LiveControllerLease>, LivePoolAcquisition)> {
        self.acquire_inner(target, host_nqn, host_id, access, None, deadline, None)
            .map(|(lease, acquisition, _)| (lease, acquisition))
    }

    /// `get_or_connect` that also reports the blocking connect and eviction
    /// durations.
    pub(crate) fn acquire(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        owner_incarnation: Option<[u8; 16]>,
        deadline: Instant,
    ) -> io::Result<(
        Arc<LiveControllerLease>,
        LivePoolAcquisition,
        LivePoolTimings,
    )> {
        self.acquire_inner(
            target,
            host_nqn,
            host_id,
            access,
            owner_incarnation,
            deadline,
            None,
        )
    }

    pub(crate) fn entry_keys(&self) -> Vec<String> {
        self.state
            .lock()
            .map(|state| state.entries.keys().cloned().collect())
            .unwrap_or_default()
    }

    fn identity_for_test(
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) -> Identity {
        let mut identity = Identity {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            access: LiveNamespaceAccess::ReadWrite,
            serving: false,
            file: None,
        };
        identity.target.nsid = 0;
        identity.target.uuid = [0; 16];
        identity
    }

    pub(crate) fn insert_pending_for_test(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) {
        let identity = Self::identity_for_test(target, host_nqn, host_id);
        self.state
            .lock()
            .expect("pool lock")
            .entries
            .insert(identity.target.nqn.clone(), Entry::Pending(identity));
    }

    pub(crate) fn insert_quarantined_for_test(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) {
        let identity = Self::identity_for_test(target, host_nqn, host_id);
        self.state.lock().expect("pool lock").entries.insert(
            identity.target.nqn.clone(),
            Entry::Quarantined {
                cause: QuarantineCause::Completed,
                late: None,
                identity,
            },
        );
    }

    pub(crate) fn clear_entries_for_test(&self) {
        self.state.lock().expect("pool lock").entries.clear();
    }

    pub(crate) fn hold_entry_lease(&self, key: &str) -> Option<Arc<LiveControllerLease>> {
        self.state
            .lock()
            .ok()
            .and_then(|state| match state.entries.get(key) {
                Some(Entry::Ready { lease, .. }) => Some(lease.clone()),
                _ => None,
            })
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.state
            .lock()
            .map(|state| state.closing)
            .unwrap_or(false)
    }
}
