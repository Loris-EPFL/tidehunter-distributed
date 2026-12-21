//! Bounded controller sharing. Connection setup and shutdown are blocking and
//! must run outside the reactor. A cached lease needs no pool lock to open I/O.
use super::live_connect::{
    ControllerAdoption, DELETE_MAX_DEADLINE_SECS, LiveConnectTarget, LiveConnectionRegistry,
    LiveController, LiveNamespaceResolver,
};
use super::live_metrics::LiveControllerEvidence;
use super::live_namespace::{
    ExpectedPaths, LiveNamespace, LiveNamespaceAccess, LiveNamespaceBinding,
};
use super::live_storage::FILES_PER_SUBSYSTEM;
use super::{LiveQueueGeometry, NvmeofTransport};
use crate::distributed::tcp::checkpoint::RetirementResult;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

mod rdma;
pub(crate) use rdma::{ControllerResourceBudget, controller_resources, probe_rdma_budget};

#[cfg(test)]
mod tests;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn full() -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        "live controller pool capacity exhausted",
    )
}
fn timeout() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "live controller pool deadline")
}

fn state_resource_usage(state: &State) -> (u64, u64) {
    state
        .entries
        .values()
        .map(|entry| match entry {
            Entry::Pending(identity)
            | Entry::Closing { identity, .. }
            | Entry::Ready { identity, .. }
            | Entry::Quarantined { identity, .. } => controller_resources(identity.target.geometry),
        })
        .fold((0u64, 0u64), |(mr, qp), (add_mr, add_qp)| {
            (mr.saturating_add(add_mr), qp.saturating_add(add_qp))
        })
}

/// The least recently acquired idle non-serving controller, if one exists.
fn idle_non_serving_lru(state: &State) -> Option<PoolKey> {
    state
        .entries
        .iter()
        .filter_map(|(name, entry)| match entry {
            Entry::Ready {
                identity,
                lease,
                usable: true,
                last_used,
                ..
            } if !identity.serving && idle(lease) => Some((*last_used, name.clone())),
            _ => None,
        })
        .min_by_key(|(last_used, _)| *last_used)
        .map(|(_, name)| name)
}

#[derive(Debug)]
pub(crate) struct ControllerBudgetExhausted {
    pub(crate) geometry: LiveQueueGeometry,
    pub(crate) used: (u64, u64),
    pub(crate) requested: (u64, u64),
    pub(crate) budget: ControllerResourceBudget,
}

impl std::fmt::Display for ControllerBudgetExhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "live controller resource bound exhausted: adding controller geometry {io}/{poll}/{size} \
             needs {add_mr} MRs and {add_qp} QPs; pool uses {used_mr}/{used_qp}; \
             bound is {max_mr} MRs and {max_qp} QPs ({capacity} controllers of this geometry)",
            io = self.geometry.io_queues,
            poll = self.geometry.poll_queues,
            size = self.geometry.queue_size,
            add_mr = self.requested.0,
            add_qp = self.requested.1,
            used_mr = self.used.0,
            used_qp = self.used.1,
            max_mr = self.budget.max_mr,
            max_qp = self.budget.max_qp,
            capacity = self.budget.max_controllers(self.geometry),
        )
    }
}

impl std::error::Error for ControllerBudgetExhausted {}

/// Whether `error` carries the typed pool resource-bound marker, walking the
/// source chain so a context wrapper still classifies.
pub(crate) fn controller_budget_exhausted(error: &io::Error) -> bool {
    super::live_connect::error_chain_contains::<ControllerBudgetExhausted>(error)
}

fn resource_bound_error(
    budget: ControllerResourceBudget,
    used: (u64, u64),
    requested: (u64, u64),
    geometry: LiveQueueGeometry,
) -> io::Error {
    io::Error::new(
        io::ErrorKind::OutOfMemory,
        ControllerBudgetExhausted {
            geometry,
            used,
            requested,
            budget,
        },
    )
}

/// Bound the parallel controller teardown so a wide pool cannot spawn one
/// thread per controller.
const SHUTDOWN_WORKERS: usize = 8;

#[derive(Clone)]
struct Identity {
    target: LiveConnectTarget,
    host_nqn: String,
    host_id: [u8; 16],
    access: LiveNamespaceAccess,
    /// Archive controller path index; part of the pool key.
    path: u32,
    /// Whether this controller serves the current serving generation's full
    /// geometry. Non-serving (sealed/read-only) generations are evictable
    /// first when the RDMA MR/QP budget is tight.
    serving: bool,
    // Retirement routing only, not part of the controller's transport identity:
    // partition, source epoch and WAL subsystem of the files it serves.
    file: Option<(u32, u64, u64)>,
}
impl PartialEq for Identity {
    fn eq(&self, other: &Self) -> bool {
        self.target == other.target
            && self.host_nqn == other.host_nqn
            && self.host_id == other.host_id
            && self.access == other.access
            && self.path == other.path
    }
}
impl Eq for Identity {}

/// Members opened through one shared controller, keyed by NSID and write
/// access. Each handle keeps the binding it was resolved and verified from.
type LeaseNamespaces = HashMap<(u32, bool), (Arc<LiveNamespace>, LiveNamespaceBinding)>;

/// The lease is cheap to share. Namespace handles opened through this object
/// retain an independent shutdown pin until their file descriptor is dropped.
/// Clients must release idle leases and namespace handles to permit rollover
/// eviction; active cached bindings are never evicted.
pub struct LiveControllerLease {
    binding: LiveNamespaceBinding,
    pin: Arc<()>,
    instance: u32,
    /// Archive controller path index this lease belongs to.
    path: u32,
    /// Expected controllers in the namespace's subsystem for this lease.
    expected_paths: u32,
    resolver: Arc<LiveNamespaceResolver>,
    // Cold-path lock only: first file open is serialized and bounded by the
    // connect deadline. In-flight reads hold an Arc and never take this lock.
    namespaces: Mutex<LeaseNamespaces>,
    #[cfg(any(test, feature = "test-utils"))]
    local_fixture: bool,
    /// Shared fixture namespace paths, so a lazily attached sibling file of a
    /// local subsystem can resolve its own namespace without a kernel target.
    #[cfg(any(test, feature = "test-utils"))]
    local_targets: Option<Arc<Mutex<HashMap<LocalTargetKey, std::path::PathBuf>>>>,
    /// Test override of the liveness probe: 0 uses the real probe, 1 reports
    /// lost, 2 reports live. A local-file fixture has no kernel controller.
    #[cfg(test)]
    controller_lost_override: std::sync::atomic::AtomicU8,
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
    /// Expected controllers in the namespace's subsystem for this lease.
    pub(crate) fn expected_paths(&self) -> u32 {
        self.expected_paths
    }
    /// Write the subsystem's multipath `iopolicy` through this controller's
    /// sysfs `subsystem` link.
    pub(crate) fn set_subsystem_iopolicy(&self, policy: &str) -> io::Result<()> {
        self.resolver.set_subsystem_iopolicy(policy)
    }
    /// Queue geometry and sysfs identity the connect-time check recorded;
    /// `None` for a local-file fixture.
    pub(crate) fn evidence(&self) -> Option<LiveControllerEvidence> {
        self.resolver.evidence()
    }
    /// Whether this lease's pinned controller is verifiably not live, or its
    /// namespace node vanished. Reads sysfs and stat, so it is an error-path
    /// check only: a caller runs it after an `EIO`/`EBADF` to tell a media
    /// verdict from a controller the kernel has already stopped.
    pub(crate) fn controller_lost(&self) -> bool {
        #[cfg(test)]
        match self
            .controller_lost_override
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            1 => return true,
            2 => return false,
            _ => {}
        }
        #[cfg(any(test, feature = "test-utils"))]
        if self.local_fixture {
            return false;
        }
        if self.resolver.lost() {
            return true;
        }
        match std::fs::metadata(&self.binding.namespace_path) {
            Ok(_) => false,
            Err(error) => error.kind() == io::ErrorKind::NotFound,
        }
    }
    /// Test only: drive the liveness probe without a kernel controller.
    #[cfg(test)]
    pub(crate) fn force_controller_lost(&self, lost: bool) {
        self.controller_lost_override.store(
            if lost { 1 } else { 2 },
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    pub fn open_namespace(&self) -> io::Result<LiveNamespace> {
        #[cfg(any(test, feature = "test-utils"))]
        if self.local_fixture {
            let mut namespace = LiveNamespace::open_local_file(
                &self.binding.namespace_path,
                self.binding.bytes,
                self.binding.block_size,
                self.binding.access,
            )?;
            namespace.controller_lease = Some(self.pin.clone());
            return Ok(namespace);
        }
        let mut namespace = LiveNamespace::open_with_paths(
            &self.binding,
            ExpectedPaths::Exact(self.expected_paths),
        )?;
        namespace.controller_lease = Some(self.pin.clone());
        Ok(namespace)
    }
    /// Opens one member of a shared subsystem. Returns the handle and the
    /// binding of that member, which route evidence must name.
    pub fn namespace(
        &self,
        nsid: u32,
        uuid: [u8; 16],
        access: LiveNamespaceAccess,
        deadline: Instant,
    ) -> io::Result<(Arc<LiveNamespace>, LiveNamespaceBinding)> {
        let mut namespaces = self
            .namespaces
            .lock()
            .map_err(|_| invalid("namespace map poisoned"))?;
        let key = (nsid, access == LiveNamespaceAccess::ReadWrite);
        if let Some((namespace, binding)) = namespaces.get(&key) {
            return Ok((namespace.clone(), binding.clone()));
        }
        // The ordinary-file fixture has no kernel controller to resolve a
        // member on; the connect path named the member's file directly.
        #[cfg(any(test, feature = "test-utils"))]
        if self.local_fixture {
            if Instant::now() >= deadline {
                return Err(timeout());
            }
            let path = if nsid == self.binding.nsid {
                Some(self.binding.namespace_path.clone())
            } else {
                self.local_targets.as_ref().and_then(|targets| {
                    targets.lock().ok().and_then(|targets| {
                        targets
                            .get(&(self.binding.nqn.clone(), nsid, self.path))
                            .cloned()
                    })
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
            let namespace = Arc::new(namespace);
            let binding = LiveNamespaceBinding {
                namespace_path: path.to_path_buf(),
                nsid,
                uuid,
                access,
                ..self.binding.clone()
            };
            namespaces.insert(key, (namespace.clone(), binding.clone()));
            return Ok((namespace, binding));
        }
        let binding = self.resolver.resolve_namespace_with_paths(
            nsid,
            uuid,
            access,
            ExpectedPaths::Exact(self.expected_paths),
            deadline,
        )?;
        let mut namespace =
            LiveNamespace::open_with_paths(&binding, ExpectedPaths::Exact(self.expected_paths))?;
        namespace.controller_lease = Some(self.pin.clone());
        let namespace = Arc::new(namespace);
        namespaces.insert(key, (namespace.clone(), binding.clone()));
        Ok((namespace, binding))
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LivePoolAcquisition {
    Connected,
    Reused,
}
/// Blocking work one acquisition performed, for evidence. Both are `None` when
/// the acquisition was a cache hit.
#[derive(Clone, Copy, Debug, Default)]
pub struct LivePoolTimings {
    /// Kernel fabrics connect and namespace verification of a new controller.
    pub connect: Option<Duration>,
    /// Deletion of an idle controller evicted to make room.
    pub disconnect: Option<Duration>,
}
/// One controller per `(subsystem NQN, archive path)`: a permanent export
/// shares its subsystem NQN across up to 1024 files, and the kernel groups
/// every controller of a subsystem under one `nvme-subsysN`. Namespaces
/// resolve through that lease.
type PoolKey = (String, u32);
/// Fixture-only export path by subsystem NQN, namespace and archive path.
#[cfg(any(test, feature = "test-utils"))]
type LocalTargetKey = (String, u32, u32);

fn idle(lease: &Arc<LiveControllerLease>) -> bool {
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
/// Local-file fixture member of a shared lease, keyed like `namespace`.
#[cfg(any(test, feature = "test-utils"))]
fn cache_local_member(
    lease: &LiveControllerLease,
    target: &LiveConnectTarget,
    access: LiveNamespaceAccess,
    path: &std::path::Path,
) -> io::Result<()> {
    let mut namespace =
        LiveNamespace::open_local_file(path, target.bytes, target.block_size, access)?;
    namespace.controller_lease = Some(lease.pin.clone());
    let binding = LiveNamespaceBinding {
        namespace_path: path.to_owned(),
        transport: target.transport,
        nqn: target.nqn.clone(),
        uuid: target.uuid,
        nsid: target.nsid,
        bytes: target.bytes,
        block_size: target.block_size,
        access,
    };
    lease
        .namespaces
        .lock()
        .map_err(|_| invalid("namespace map poisoned"))?
        .insert(
            (target.nsid, access == LiveNamespaceAccess::ReadWrite),
            (Arc::new(namespace), binding),
        );
    Ok(())
}
/// Why a connect outcome remains quarantined. Only a completed connect can be
/// cleared by a fresh recovery acquisition; an outcome whose worker may still
/// run, or whose durable intent could not be read, stays sealed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum QuarantineCause {
    /// The connect finished with an error and left its durable intent.
    Completed,
    /// The caller stopped waiting for a worker that may still create a
    /// controller; clearing the intent could orphan that controller.
    WorkerUncertain,
    /// The durable intent could not be read, so neither absence nor safety is
    /// proven.
    RegistryUnknown,
}

// Keep bounded controller state inline; boxing would add an allocation at setup.
#[allow(clippy::large_enum_variant)]
enum Entry {
    Pending(Identity),
    /// A failed connect whose durable intent or late worker may still hold a
    /// kernel controller. The identity keeps its geometry in resource
    /// accounting until the entry is reconciled.
    Quarantined {
        cause: QuarantineCause,
        identity: Identity,
    },
    /// An idle controller whose deletion runs outside the pool lock. The entry
    /// still counts against capacity; waiters block until it is removed or, on
    /// a failed delete, restored as an unusable `Ready` entry.
    Closing {
        identity: Identity,
        lease: Arc<LiveControllerLease>,
    },
    Ready {
        identity: Identity,
        lease: Arc<LiveControllerLease>,
        controller: LiveController,
        usable: bool,
        last_used: u64,
    },
}
struct State {
    entries: HashMap<PoolKey, Entry>,
    clock: u64,
    // One cold metadata connection per configured owner, independent of entry
    // count. Entry creation/eviction never borrows a caller's Client lock.
    closing: bool,
    /// Park events on a `Pending` or `Closing` entry (a re-park counts again). Test
    /// barrier only, see `LiveControllerPool::wait_parked_waiters`.
    #[cfg(test)]
    parked_waiters: u64,
}
/// One read lane's private pool-capacity eventfd. Dropping it unregisters the
/// waiter on the pool's next registration sweep; a release writes every live
/// waiter, so no lane can consume another lane's wake.
pub(crate) struct PoolWakeWaiter(Arc<OwnedFd>);
impl PoolWakeWaiter {
    pub(crate) fn wake_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

pub struct LiveControllerPool {
    registry: LiveConnectionRegistry,
    capacity: usize,
    max_pending: usize,
    /// Explicit MR/QP budget override; `None` resolves lazily on the first
    /// RDMA acquire and never probes for TCP targets.
    resource_budget: Option<ControllerResourceBudget>,
    /// Cached first RDMA probe result. The error is stored as `(kind, text)`
    /// because `io::Error` is not `Clone`.
    rdma_budget: OnceLock<Result<ControllerResourceBudget, (io::ErrorKind, String)>>,
    /// Last budget for which pre-existing Adopt intents were bounded.
    adopt_budget: Mutex<Option<Option<ControllerResourceBudget>>>,
    state: Mutex<State>,
    changed: Condvar,
    /// One eventfd per waiting read lane. The releasing side writes every live
    /// waiter; each lane drains only its own descriptor, so a lane that has
    /// not entered poll yet still observes its counter.
    waiters: Mutex<Vec<Weak<OwnedFd>>>,
    #[cfg(any(test, feature = "test-utils"))]
    local_targets: Arc<Mutex<HashMap<LocalTargetKey, std::path::PathBuf>>>,
    /// Test only: the next connects report a controller the kernel stopped,
    /// exactly as a first-connect verify does. A count keeps a retry budget
    /// observable: the pool must consume exactly one per lost connect.
    #[cfg(test)]
    fail_next_connect_lost: std::sync::atomic::AtomicU32,
    /// Test only: every connect attempt, lost or not. A retry-budget test
    /// reads it to prove the number of page attempts, independent of how many
    /// fixture losses were armed.
    #[cfg(test)]
    connect_attempts: std::sync::atomic::AtomicU32,
    /// Test only: connects the fixture answered with a lost controller. A
    /// budget test reads it to prove every expected attempt saw its loss.
    #[cfg(test)]
    lost_connect_injections: std::sync::atomic::AtomicU32,
    /// Test only: the next connect returns a definitive target rejection
    /// (`ConnectionReset`) before any fixture or kernel connect runs.
    #[cfg(test)]
    inject_connect_rejected: std::sync::atomic::AtomicU32,
}
impl LiveControllerPool {
    /// Local-file pool fixture. It does not create or qualify a kernel controller.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn cache_local_shared_namespace(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        path: &std::path::Path,
    ) -> io::Result<()> {
        let existing = {
            let state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            match state.entries.get(&(target.nqn.clone(), target.path)) {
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
            binding: LiveNamespaceBinding {
                namespace_path: path.to_owned(),
                transport: target.transport,
                nqn: target.nqn.clone(),
                uuid: target.uuid,
                nsid: target.nsid,
                bytes: target.bytes,
                block_size: target.block_size,
                access: LiveNamespaceAccess::ReadShared,
            },
            pin: Arc::new(()),
            instance: 0,
            path: target.path,
            expected_paths: 1,
            resolver: controller.resolver(),
            namespaces: Mutex::new(HashMap::new()),
            local_fixture: true,
            local_targets: Some(Arc::clone(&self.local_targets)),
            #[cfg(test)]
            controller_lost_override: std::sync::atomic::AtomicU8::new(0),
        });
        cache_local_member(&lease, target, LiveNamespaceAccess::ReadShared, path)?;
        let mut identity = Identity {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            access: LiveNamespaceAccess::ReadWrite,
            path: target.path,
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
                (target.nqn.clone(), target.path),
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

    /// Local-file fixture: one more member of an already cached shared lease.
    #[cfg(test)]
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
            .get(&(target.nqn.clone(), target.path))
        {
            Some(Entry::Ready { lease, .. }) => lease.clone(),
            _ => return Err(invalid("fixture controller absent")),
        };
        cache_local_member(&lease, target, access, path)
    }

    pub fn new(
        registry: LiveConnectionRegistry,
        max_controllers: usize,
        max_pending: usize,
    ) -> io::Result<Self> {
        if max_controllers == 0 || max_pending == 0 || max_pending > max_controllers {
            return Err(invalid("invalid controller pool limits"));
        }
        Self::with_resource_budget(registry, max_controllers, max_pending, None)
    }

    pub(crate) fn with_resource_budget(
        registry: LiveConnectionRegistry,
        max_controllers: usize,
        max_pending: usize,
        resource_budget: Option<ControllerResourceBudget>,
    ) -> io::Result<Self> {
        if max_controllers == 0 || max_pending == 0 || max_pending > max_controllers {
            return Err(invalid("invalid controller pool limits"));
        }
        registry.enforce_adopt_budget(resource_budget, max_controllers)?;
        Ok(Self {
            registry,
            capacity: max_controllers,
            max_pending,
            resource_budget,
            rdma_budget: OnceLock::new(),
            adopt_budget: Mutex::new(Some(resource_budget)),
            state: Mutex::new(State {
                entries: HashMap::new(),
                clock: 0,
                closing: false,
                #[cfg(test)]
                parked_waiters: 0,
            }),
            changed: Condvar::new(),
            waiters: Mutex::new(Vec::new()),
            #[cfg(any(test, feature = "test-utils"))]
            local_targets: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(test)]
            fail_next_connect_lost: std::sync::atomic::AtomicU32::new(0),
            #[cfg(test)]
            connect_attempts: std::sync::atomic::AtomicU32::new(0),
            #[cfg(test)]
            lost_connect_injections: std::sync::atomic::AtomicU32::new(0),
            #[cfg(test)]
            inject_connect_rejected: std::sync::atomic::AtomicU32::new(0),
        })
    }

    /// Register one read lane's private capacity wake descriptor.
    pub(crate) fn register_waiter(&self) -> io::Result<PoolWakeWaiter> {
        let fd = Arc::new(crate::distributed::sys::eventfd()?);
        let mut waiters = self
            .waiters
            .lock()
            .map_err(|_| invalid("controller pool waiter list poisoned"))?;
        waiters.retain(|waiter| waiter.strong_count() > 0);
        waiters.push(Arc::downgrade(&fd));
        Ok(PoolWakeWaiter(fd))
    }

    /// Wake every read lane waiting for controller pool capacity.
    ///
    /// Called whenever a controller slot changes state: a connect completes or
    /// fails, a controller is evicted or closed, or a read grant releases its
    /// lease. Each lane has its own eventfd, so one lane draining its wake
    /// cannot consume another lane's notification; dead waiters are pruned here.
    pub(crate) fn wake_waiters(&self) {
        let Ok(mut waiters) = self.waiters.lock() else {
            return;
        };
        waiters.retain(|waiter| {
            let Some(fd) = waiter.upgrade() else {
                return false;
            };
            // A saturated eventfd already reads as ready, so a failed write
            // means notification is pending and is ignored.
            let _ = crate::distributed::sys::signal_eventfd(fd.as_raw_fd());
            true
        });
    }

    fn notify_changed(&self) {
        self.changed.notify_all();
        self.wake_waiters();
    }

    /// Poison cleanup on a bounded setup/lane worker, never an I/O reactor.
    /// One capacity-bounded snapshot; active and pending entries are left for
    /// their owners to drain. Every uncertain outcome keeps its connection pin.
    pub(crate) fn drain_idle(&self, deadline: Instant) -> io::Result<()> {
        let keys: Vec<_> = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            state.closing = true;
            state
                .entries
                .iter()
                .filter_map(|(key, entry)| match entry {
                    Entry::Ready {
                        lease,
                        usable: true,
                        ..
                    } if idle(lease) => Some(key.clone()),
                    _ => None,
                })
                .take(self.capacity)
                .collect()
        };
        let mut first_error = None;
        for key in keys {
            if Instant::now() >= deadline {
                return Err(first_error.unwrap_or_else(timeout));
            }
            let mut state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            // Another lane may already have tried this snapshot's entry.
            // Never retry its uncertain delete/release during poison cleanup.
            if !matches!(state.entries.get(&key), Some(Entry::Ready { lease, usable: true, .. }) if idle(lease))
            {
                continue;
            }
            let controller = Self::begin_close(&mut state, &key)?;
            let (state, result) =
                self.finish_close(state, &key, controller, |c| c.disconnect(deadline))?;
            drop(state);
            if let Err(error) = result
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Disconnect only controllers for the exact retirement files. Busy/pending
    /// entries refuse immediately; unrelated controllers stay cached.
    pub(crate) fn evict_files(
        &self,
        partition: u32,
        epoch: u64,
        bytes: u64,
        files: &[u64],
        deadline: Instant,
    ) -> io::Result<RetirementResult> {
        if bytes == 0 {
            return Err(invalid("live file size is zero"));
        }
        // A controller serves every namespace of its subsystem, so a victim
        // file matches the controller of its subsystem. Busy controllers defer.
        let subsystems: Vec<u64> = files
            .iter()
            .map(|start| start / bytes / FILES_PER_SUBSYSTEM)
            .collect();
        let matches = |identity: &Identity| {
            identity.file.is_some_and(|(owner, source, subsystem)| {
                owner == partition && source == epoch && subsystems.contains(&subsystem)
            })
        };
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        loop {
            if Instant::now() >= deadline {
                return Err(timeout());
            }
            // Check all matching users before disconnecting any idle sibling.
            if state.entries.values().any(|entry| match entry {
                Entry::Pending(identity) | Entry::Closing { identity, .. } => matches(identity),
                Entry::Ready {
                    identity, lease, ..
                } => matches(identity) && !idle(lease),
                Entry::Quarantined { .. } => false,
            }) {
                return Ok(RetirementResult::Busy);
            }
            let Some(key) = state.entries.iter().find_map(|(key, entry)| match entry {
                Entry::Ready { identity, .. } if matches(identity) => Some(key.clone()),
                _ => None,
            }) else {
                return Ok(RetirementResult::Completed);
            };
            let controller = Self::begin_close(&mut state, &key)?;
            let (next, result) =
                self.finish_close(state, &key, controller, |c| c.disconnect(deadline))?;
            state = next;
            result?;
        }
    }

    /// Evict the cached controller of one subsystem after its data path broke.
    ///
    /// Retires the entry only when its lease is verifiably not live: a healthy
    /// replacement another lane cached is left alone. `deadline` is the
    /// teardown's own bound (the callers pass `connect_timeout_ms`), never a
    /// nearly spent operation budget. A delete that does not confirm removal
    /// while the lease is still verifiably not live drops the entry anyway: the
    /// durable intent stays in the registry and the next connect reconciles it,
    /// so a slow teardown never quarantines the subsystem.
    pub(crate) fn evict_lost(&self, nqn: &str, deadline: Instant) -> io::Result<()> {
        // Every path of the subsystem is evicted when any path is lost: the
        // archive grant holds all paths and has no per-path partial state.
        let leases: Vec<(PoolKey, Arc<LiveControllerLease>)> = {
            let state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            state
                .entries
                .iter()
                .filter_map(|(key, entry)| match entry {
                    Entry::Ready { lease, .. } if key.0 == nqn => {
                        Some((key.clone(), lease.clone()))
                    }
                    _ => None,
                })
                .collect()
        };
        if leases.is_empty() {
            return Ok(());
        }
        // The probe reads sysfs, so it runs with no pool lock held.
        if !leases.iter().any(|(_, lease)| lease.controller_lost()) {
            return Ok(());
        }
        self.evict_ready(leases, deadline)
    }

    /// Retire every cached path of an archive subsystem after one path failed
    /// its page read. The failed path may read live again, so this does not
    /// gate on the liveness probe; it retires the cached leases the grant
    /// actually holds.
    pub(crate) fn evict_archive_paths(
        &self,
        failed: &Arc<LiveControllerLease>,
        deadline: Instant,
    ) -> io::Result<()> {
        let nqn = failed.binding().nqn.clone();
        let leases: Vec<(PoolKey, Arc<LiveControllerLease>)> = {
            let state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            state
                .entries
                .iter()
                .filter_map(|(key, entry)| match entry {
                    Entry::Ready { lease, .. } if key.0 == nqn => {
                        Some((key.clone(), lease.clone()))
                    }
                    _ => None,
                })
                .collect()
        };
        self.evict_ready(leases, deadline)
    }

    fn evict_ready(
        &self,
        leases: Vec<(PoolKey, Arc<LiveControllerLease>)>,
        deadline: Instant,
    ) -> io::Result<()> {
        let mut first_error = None;
        for (key, lease) in leases {
            let controller = {
                let mut state = self
                    .state
                    .lock()
                    .map_err(|_| invalid("controller pool poisoned"))?;
                match state.entries.get(&key) {
                    Some(Entry::Ready { lease: current, .. }) if Arc::ptr_eq(current, &lease) => {}
                    // Another lane retired or replaced it between the probe and now.
                    _ => continue,
                }
                Self::begin_close(&mut state, &key)?
            };
            let mut controller = controller;
            let result = controller.disconnect(deadline);
            let remaining_lost = result.is_err() && lease.controller_lost();
            let mut state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            if result.is_ok() || remaining_lost {
                state.entries.remove(&key);
            } else if let Some(Entry::Closing { identity, lease }) = state.entries.remove(&key) {
                // The lease is live again, so the delete failed for another reason:
                // keep the controller for reconciliation, unusable until then.
                state.entries.insert(
                    key.clone(),
                    Entry::Ready {
                        identity,
                        lease,
                        controller,
                        usable: false,
                        last_used: 0,
                    },
                );
            }
            self.notify_changed();
            drop(state);
            if let Err(error) = result
                && !remaining_lost
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Retire exactly the lease a failed page read used, without a second
    /// liveness probe.
    ///
    /// The retry must not reuse that lease. A generic `evict_lost` vetoes the
    /// eviction when its probe reads live again, after which the pool returns
    /// the failed lease as `Reused`. A different cached lease is left in
    /// place; an entry that is absent, pending or closing cannot be reused by
    /// this retry and is left for its owner.
    pub(crate) fn evict_lease(
        &self,
        failed: &Arc<LiveControllerLease>,
        deadline: Instant,
    ) -> io::Result<()> {
        let key = (failed.binding().nqn.clone(), failed.path);
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        match state.entries.get(&key) {
            Some(Entry::Ready { lease, .. }) if Arc::ptr_eq(lease, failed) => {}
            // Not cached under this key: the retry cannot reuse it. A
            // pending or closing entry belongs to a lane that will decide.
            _ => return Ok(()),
        }
        let controller = Self::begin_close(&mut state, &key)?;
        let (state, result) =
            self.finish_close(state, &key, controller, |c| c.disconnect(deadline))?;
        drop(state);
        result
    }

    /// Test only: the next connect fails with the typed lost-controller error,
    /// as a first connect that verifies a controller the kernel stopped does.
    #[cfg(test)]
    pub(crate) fn fail_next_connect_lost(&self) {
        self.fail_next_connect_lost
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Test only: how many armed lost-connects remain unconsumed. A retry
    /// budget test reads it to prove every attempt reached its connect.
    #[cfg(test)]
    pub(crate) fn connect_losses_remaining(&self) -> u32 {
        self.fail_next_connect_lost
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Test only: how many connects this pool attempted.
    #[cfg(test)]
    pub(crate) fn connect_attempts(&self) -> u32 {
        self.connect_attempts
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Test only: how many connects the fixture answered as a lost controller.
    #[cfg(test)]
    pub(crate) fn lost_connect_injections(&self) -> u32 {
        self.lost_connect_injections
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Test only: arm one definitive target rejection on the next connect.
    #[cfg(test)]
    pub(crate) fn fail_next_connect_rejected_for_test(&self) {
        self.inject_connect_rejected
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Retire every durable intent whose target NQN matches `predicate` and
    /// its matching controllers, regardless of ownership. The coordinator
    /// calls this at open before any new archive controller connects, so
    /// previous-epoch archive controllers stop counting against the budget
    /// and are never reused.
    pub(crate) fn retire_intents_where(&self, predicate: impl Fn(&str) -> bool) -> io::Result<()> {
        self.registry.retire_intents_where(predicate)
    }

    /// Controllers a fresh recovery acquisition retired from intents that
    /// predate this registry process.
    pub(crate) fn retired_leftover_controllers(&self) -> u64 {
        self.registry.retired_leftover_controllers()
    }

    /// Of those retired pre-existing controllers, how many the Adopt path
    /// would have adopted.
    pub(crate) fn retired_adoptable_leftovers(&self) -> u64 {
        self.registry.retired_adoptable_leftovers()
    }

    /// Whether the subsystem's cached controller is verifiably not live. Reads
    /// sysfs, so a caller runs it only after an acquisition failed.
    pub(crate) fn entry_lost(&self, nqn: &str) -> bool {
        let leases: Vec<Arc<LiveControllerLease>> = {
            let Ok(state) = self.state.lock() else {
                return false;
            };
            state
                .entries
                .iter()
                .filter_map(|(key, entry)| match entry {
                    Entry::Ready { lease, .. } if key.0 == nqn => Some(lease.clone()),
                    _ => None,
                })
                .collect()
        };
        leases.iter().any(|lease| lease.controller_lost())
    }

    /// The lease a subsystem currently caches, if it is `Ready`. A test reads
    /// it before and after a data break to prove the resume evicted the lost
    /// controller instead of reopening on it; archive retirement reads it to
    /// disconnect an empty shard's controller before deleting the shard.
    pub(crate) fn cached_lease(&self, nqn: &str, path: u32) -> Option<Arc<LiveControllerLease>> {
        match self.state.lock().ok()?.entries.get(&(nqn.to_owned(), path)) {
            Some(Entry::Ready { lease, .. }) => Some(lease.clone()),
            _ => None,
        }
    }

    /// Every cached lease of one subsystem, ordered by path.
    pub(crate) fn cached_leases(&self, nqn: &str) -> Vec<Arc<LiveControllerLease>> {
        let Ok(state) = self.state.lock() else {
            return Vec::new();
        };
        let mut leases: Vec<(u32, Arc<LiveControllerLease>)> = state
            .entries
            .iter()
            .filter_map(|(key, entry)| match entry {
                Entry::Ready { lease, .. } if key.0 == nqn => Some((key.1, lease.clone())),
                _ => None,
            })
            .collect();
        leases.sort_unstable_by_key(|(path, _)| *path);
        leases.into_iter().map(|(_, lease)| lease).collect()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn register_local_namespace(
        &self,
        nqn: &str,
        nsid: u32,
        path: std::path::PathBuf,
    ) -> io::Result<()> {
        self.local_targets
            .lock()
            .map_err(|_| invalid("local target map poisoned"))?
            .insert((nqn.to_owned(), nsid, 0), path);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn register_local_target(
        &self,
        target: &LiveConnectTarget,
        access: LiveNamespaceAccess,
        path: std::path::PathBuf,
    ) -> io::Result<()> {
        // A poisoned map holds only fixture paths; recover it rather than panic.
        self.local_targets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((target.nqn.clone(), target.nsid, target.path), path.clone());
        // A subsystem lease already serving another file resolves this member
        // through its own map, not the kernel.
        let lease = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?
            .entries
            .get(&(target.nqn.clone(), target.path))
            .and_then(|entry| match entry {
                Entry::Ready { lease, .. } => Some(lease.clone()),
                _ => None,
            });
        match lease {
            Some(lease) => cache_local_member(&lease, target, access, &path),
            None => Ok(()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn connect(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        adoption: ControllerAdoption,
        expected_paths: u32,
        deadline: Instant,
    ) -> io::Result<(LiveController, LiveNamespaceBinding)> {
        #[cfg(test)]
        self.connect_attempts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(test)]
        if self
            .inject_connect_rejected
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |armed| armed.checked_sub(1),
            )
            .is_ok()
        {
            return Err(super::live_connect::definitive_rejection_for_test());
        }
        // Exactly one armed loss per connect: a retry budget must be able to
        // spend several without swallowing the rest.
        #[cfg(test)]
        if self
            .fail_next_connect_lost
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |armed| armed.checked_sub(1),
            )
            .is_ok()
        {
            self.lost_connect_injections
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Err(crate::distributed::nvmeof::live_namespace::controller_lost_error());
        }
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(path) = self
            .local_targets
            .lock()
            .map_err(|_| invalid("local target map poisoned"))?
            .get(&(target.nqn.clone(), target.nsid, target.path))
        {
            let parent = path
                .parent()
                .ok_or_else(|| invalid("local target has no parent"))?;
            return Ok((
                LiveController::deleted_for_test(&self.registry, parent, target)?,
                LiveNamespaceBinding {
                    namespace_path: path.clone(),
                    transport: target.transport,
                    nqn: target.nqn.clone(),
                    uuid: target.uuid,
                    nsid: target.nsid,
                    bytes: target.bytes,
                    block_size: target.block_size,
                    access,
                },
            ));
        }
        self.registry.connect_with_paths(
            target,
            host_nqn,
            host_id,
            access,
            adoption,
            expected_paths,
            deadline,
        )
    }

    /// Must run on a bounded setup worker, never the reactor. Existing in-flight
    /// requests for this exact target wait for the one shared connection.
    pub fn get_or_connect(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        deadline: Instant,
    ) -> io::Result<(Arc<LiveControllerLease>, LivePoolAcquisition)> {
        self.acquire_inner(
            target,
            host_nqn,
            host_id,
            access,
            ControllerAdoption::Adopt {
                owner_incarnation: None,
            },
            1,
            deadline,
            None,
        )
        .map(|(lease, acquisition, _)| (lease, acquisition))
    }
    /// `get_or_connect` that also reports the blocking connect and eviction
    /// durations. The pool lock is held only for map operations: a controller
    /// connect or delete never runs under it.
    #[cfg(test)]
    pub(crate) fn acquire(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        adoption: ControllerAdoption,
        deadline: Instant,
    ) -> io::Result<(
        Arc<LiveControllerLease>,
        LivePoolAcquisition,
        LivePoolTimings,
    )> {
        self.acquire_inner(
            target, host_nqn, host_id, access, adoption, 1, deadline, None,
        )
    }

    /// File grant: tag the subsystem controller with the WAL subsystem it
    /// serves, so a retirement evicts the controller of its victims.
    /// `adoption` is explicit at each call: a recovery acquisition adopts only
    /// a controller whose intent records the owner incarnation this reopen sees.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn acquire_file(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        adoption: ControllerAdoption,
        deadline: Instant,
        file: (u32, u64, u64),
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
            adoption,
            1,
            deadline,
            Some(file),
        )
    }

    pub(crate) fn acquire_shared(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        adoption: ControllerAdoption,
        deadline: Instant,
    ) -> io::Result<(
        Arc<LiveControllerLease>,
        LivePoolAcquisition,
        LivePoolTimings,
    )> {
        self.acquire_inner(
            target, host_nqn, host_id, access, adoption, 1, deadline, None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn acquire_shared_with_paths(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        adoption: ControllerAdoption,
        expected_paths: u32,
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
            adoption,
            expected_paths,
            deadline,
            None,
        )
    }

    /// The initiator device budget for `transport`, or `None` when the
    /// transport has no MR/QP limit (TCP). The archive open uses the same
    /// budget and accounting as the live controller pool.
    pub(crate) fn resource_budget(
        &self,
        transport: NvmeofTransport,
    ) -> io::Result<Option<ControllerResourceBudget>> {
        self.resolve_resource_budget(transport)
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_resource_budget(
        &self,
        transport: NvmeofTransport,
    ) -> io::Result<Option<ControllerResourceBudget>> {
        if let Some(budget) = self.resource_budget {
            return Ok(Some(budget));
        }
        if transport != NvmeofTransport::Rdma {
            return Ok(None);
        }
        let cached = self.rdma_budget.get_or_init(|| match probe_rdma_budget() {
            Ok(Some(budget)) => Ok(budget),
            Ok(None) => Err((
                io::ErrorKind::NotFound,
                "RDMA controller budget unavailable: no RDMA device".to_owned(),
            )),
            Err(error) => Err((error.kind(), error.to_string())),
        });
        match cached {
            Ok(budget) => Ok(Some(*budget)),
            Err((kind, message)) => Err(io::Error::new(*kind, message.clone())),
        }
    }

    fn enforce_adopt_budget(&self, budget: Option<ControllerResourceBudget>) -> io::Result<()> {
        let mut checked = self
            .adopt_budget
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        if *checked == Some(budget) {
            return Ok(());
        }
        self.registry.enforce_adopt_budget(budget, self.capacity)?;
        *checked = Some(budget);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn acquire_inner(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        access: LiveNamespaceAccess,
        adoption: ControllerAdoption,
        expected_paths: u32,
        deadline: Instant,
        file: Option<(u32, u64, u64)>,
    ) -> io::Result<(
        Arc<LiveControllerLease>,
        LivePoolAcquisition,
        LivePoolTimings,
    )> {
        let resource_budget = self.resolve_resource_budget(target.transport)?;
        self.enforce_adopt_budget(resource_budget)?;
        // One controller serves every namespace of a subsystem. Identity names
        // the subsystem, not the member that triggered this acquisition; the
        // member resolves through `LiveControllerLease::namespace`.
        let mut identity = Identity {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            access: LiveNamespaceAccess::ReadWrite,
            path: target.path,
            serving: file.is_none(),
            file: file
                .map(|(partition, epoch, file)| (partition, epoch, file / FILES_PER_SUBSYSTEM)),
        };
        identity.target.nsid = 0;
        identity.target.uuid = [0; 16];
        let key = (identity.target.nqn.clone(), identity.path);
        let mut timings = LivePoolTimings::default();
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        loop {
            if state.closing {
                return Err(invalid("controller pool is closing"));
            }
            if Instant::now() >= deadline {
                return Err(timeout());
            }
            match state.entries.get(&key) {
                Some(Entry::Ready {
                    identity: current,
                    lease,
                    usable,
                    ..
                }) => {
                    if !usable {
                        return Err(invalid("controller is quarantined"));
                    }
                    if *current != identity {
                        return Err(invalid("controller identity conflicts with cached target"));
                    }
                    if lease.expected_paths != expected_paths {
                        return Err(invalid(
                            "controller path count conflicts with cached target",
                        ));
                    }
                    let lease = lease.clone();
                    let serving = identity.serving;
                    state.clock = state.clock.wrapping_add(1);
                    let now = state.clock;
                    if let Some(Entry::Ready {
                        identity,
                        last_used,
                        ..
                    }) = state.entries.get_mut(&key)
                    {
                        identity.serving |= serving;
                        *last_used = now;
                    }
                    return Ok((lease, LivePoolAcquisition::Reused, timings));
                }
                Some(entry @ (Entry::Pending(_) | Entry::Closing { .. })) => {
                    if let Entry::Pending(current) = entry
                        && *current != identity
                    {
                        return Err(invalid("controller identity conflicts with pending target"));
                    }
                    let remaining = deadline
                        .checked_duration_since(Instant::now())
                        .ok_or_else(timeout)?;
                    #[cfg(test)]
                    {
                        state.parked_waiters += 1;
                        self.changed.notify_all();
                    }
                    let (next, wait) = self
                        .changed
                        .wait_timeout(state, remaining)
                        .map_err(|_| invalid("controller pool poisoned"))?;
                    state = next;
                    if wait.timed_out() {
                        return Err(timeout());
                    }
                }
                Some(Entry::Quarantined { cause, .. }) => {
                    // A fresh recovery connect may clear only a completed
                    // outcome. A worker that may still run, or an unreadable
                    // registry, can hold a controller whose intent must stay
                    // sealed until a process restart reconciles it.
                    if matches!(adoption, ControllerAdoption::Adopt { .. })
                        || *cause != QuarantineCause::Completed
                    {
                        return Err(invalid("connection outcome remains quarantined"));
                    }
                    state.entries.remove(&key);
                    // The freed slot and pending count changed: decide again.
                    continue;
                }
                None => {
                    if state
                        .entries
                        .values()
                        .filter(|e| matches!(e, Entry::Pending(_) | Entry::Quarantined { .. }))
                        .count()
                        >= self.max_pending
                    {
                        return Err(full());
                    }
                    let requested = controller_resources(identity.target.geometry);
                    let exceeded = if let Some(budget) = resource_budget {
                        // Kept pre-existing intents still own live kernel
                        // controllers. Count them until this acquisition adopts
                        // or retires the matching identity.
                        let reserved = self.registry.adopt_reserved_resources()?;
                        let matching = self
                            .registry
                            .adopt_reserved_for_identity(target, host_nqn, host_id)?;
                        let state_used = state_resource_usage(&state);
                        let used = (
                            state_used
                                .0
                                .saturating_add(reserved.0.saturating_sub(matching.0)),
                            state_used
                                .1
                                .saturating_add(reserved.1.saturating_sub(matching.1)),
                        );
                        (used.0.saturating_add(requested.0) > budget.max_mr
                            || used.1.saturating_add(requested.1) > budget.max_qp)
                            .then_some((budget, used))
                    } else {
                        None
                    };
                    if let Some((budget, used)) = exceeded {
                        let victim = idle_non_serving_lru(&state);
                        let Some(victim) = victim else {
                            return Err(resource_bound_error(
                                budget,
                                used,
                                requested,
                                identity.target.geometry,
                            ));
                        };
                        let controller = Self::begin_close(&mut state, &victim)?;
                        let started = Instant::now();
                        let (next, result) =
                            self.finish_close(state, &victim, controller, |c| {
                                c.disconnect(deadline)
                            })?;
                        state = next;
                        timings.disconnect = Some(started.elapsed());
                        result?;
                        continue;
                    }
                    if state.entries.len() >= self.capacity {
                        let idle = state
                            .entries
                            .iter()
                            .find_map(|(name, entry)| match entry {
                                Entry::Ready { lease, .. } if idle(lease) => Some(name.clone()),
                                _ => None,
                            })
                            .ok_or_else(full)?;
                        let controller = Self::begin_close(&mut state, &idle)?;
                        let started = Instant::now();
                        let (next, result) = self
                            .finish_close(state, &idle, controller, |c| c.disconnect(deadline))?;
                        state = next;
                        timings.disconnect = Some(started.elapsed());
                        result?;
                        // The freed slot may have been taken, or the wanted key
                        // created, while the lock was released: decide again.
                        continue;
                    }
                    // The pool entry now accounts for this identity's
                    // resources; release any kept pre-existing reservation.
                    self.registry
                        .take_adopt_reserved_for_identity(target, host_nqn, host_id)?;
                    state.clock = state.clock.wrapping_add(1);
                    state
                        .entries
                        .insert(key.clone(), Entry::Pending(identity.clone()));
                    break;
                }
            }
        }
        drop(state);
        let started = Instant::now();
        let result = self.connect(
            target,
            host_nqn,
            host_id,
            access,
            adoption,
            expected_paths,
            deadline,
        );
        let connect_time = started.elapsed();
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        match result {
            Ok((controller, binding)) => {
                let lease = Arc::new(LiveControllerLease {
                    binding,
                    pin: Arc::new(()),
                    instance: controller.instance(),
                    path: identity.path,
                    expected_paths,
                    resolver: controller.resolver(),
                    namespaces: Mutex::new(HashMap::new()),
                    #[cfg(any(test, feature = "test-utils"))]
                    local_fixture: self
                        .local_targets
                        .lock()
                        .map_err(|_| invalid("local target map poisoned"))?
                        .contains_key(&(target.nqn.clone(), target.nsid, target.path)),
                    #[cfg(any(test, feature = "test-utils"))]
                    local_targets: Some(Arc::clone(&self.local_targets)),
                    #[cfg(test)]
                    controller_lost_override: std::sync::atomic::AtomicU8::new(0),
                });
                let last_used = state.clock;
                state.entries.insert(
                    key,
                    Entry::Ready {
                        identity,
                        lease: lease.clone(),
                        controller,
                        usable: true,
                        last_used,
                    },
                );
                self.notify_changed();
                timings.connect = Some(connect_time);
                Ok((lease, LivePoolAcquisition::Connected, timings))
            }
            Err(error) => {
                // Every failure after intent publication can leave a controller
                // or a late worker, not just timeouts. An unreadable registry
                // is also unknown; release capacity only on confirmed absence.
                let cause = if super::live_connect::connect_worker_uncertain(&error) {
                    // A late worker can still create a controller even when
                    // the intent currently reads absent.
                    QuarantineCause::WorkerUncertain
                } else {
                    match self.registry.has_intent(&target.nqn, host_nqn, target.path) {
                        Ok(false) => {
                            drop(state);
                            // No kernel intent exists: the failed connect left
                            // no controller.
                            self.state
                                .lock()
                                .map_err(|_| invalid("controller pool poisoned"))?
                                .entries
                                .remove(&key);
                            self.notify_changed();
                            return Err(error);
                        }
                        Ok(true) => QuarantineCause::Completed,
                        Err(_) => QuarantineCause::RegistryUnknown,
                    }
                };
                state
                    .entries
                    .insert(key, Entry::Quarantined { cause, identity });
                self.notify_changed();
                Err(error)
            }
        }
    }
    /// Marks an idle `Ready` entry `Closing` and takes its controller, so the
    /// delete can run without the pool lock. Caller must hold the lock.
    fn begin_close(state: &mut State, key: &PoolKey) -> io::Result<LiveController> {
        match state.entries.remove(key) {
            Some(Entry::Ready {
                identity,
                lease,
                controller,
                ..
            }) => {
                lease
                    .namespaces
                    .lock()
                    .map_err(|_| invalid("namespace map poisoned"))?
                    .clear();
                state
                    .entries
                    .insert(key.clone(), Entry::Closing { identity, lease });
                Ok(controller)
            }
            Some(other) => {
                state.entries.insert(key.clone(), other);
                Err(invalid("controller pool accounting changed"))
            }
            None => Err(invalid("controller pool accounting changed")),
        }
    }
    /// Runs `delete` with the pool lock released, then relocks. Success removes
    /// the `Closing` entry. Failure restores it as an unusable `Ready` entry that
    /// keeps its controller and durable intent for retry or reconciliation: the
    /// delete may have taken effect before the error. Waiters are woken either way.
    fn finish_close<'a>(
        &'a self,
        state: MutexGuard<'a, State>,
        key: &PoolKey,
        mut controller: LiveController,
        delete: impl FnOnce(&mut LiveController) -> io::Result<()>,
    ) -> io::Result<(MutexGuard<'a, State>, io::Result<()>)> {
        drop(state);
        let result = delete(&mut controller);
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        if result.is_ok() {
            state.entries.remove(key);
        } else if let Some(Entry::Closing { identity, lease }) = state.entries.remove(key) {
            state.entries.insert(
                key.to_owned(),
                Entry::Ready {
                    identity,
                    lease,
                    controller,
                    usable: false,
                    last_used: 0,
                },
            );
        }
        self.notify_changed();
        Ok((state, result))
    }
    #[cfg(test)]
    pub(crate) fn entry_keys(&self) -> Vec<String> {
        self.state
            .lock()
            .map(|state| state.entries.keys().map(|(nqn, _)| nqn.clone()).collect())
            .unwrap_or_default()
    }

    #[cfg(test)]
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
            path: target.path,
            serving: false,
            file: None,
        };
        identity.target.nsid = 0;
        identity.target.uuid = [0; 16];
        identity
    }

    #[cfg(test)]
    pub(crate) fn insert_pending_for_test(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) {
        let identity = Self::identity_for_test(target, host_nqn, host_id);
        self.state.lock().expect("pool lock").entries.insert(
            (identity.target.nqn.clone(), identity.path),
            Entry::Pending(identity),
        );
    }

    #[cfg(test)]
    pub(crate) fn insert_quarantined_for_test(
        &self,
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
    ) {
        let identity = Self::identity_for_test(target, host_nqn, host_id);
        self.state.lock().expect("pool lock").entries.insert(
            (identity.target.nqn.clone(), identity.path),
            Entry::Quarantined {
                cause: QuarantineCause::Completed,
                identity,
            },
        );
    }

    #[cfg(test)]
    pub(crate) fn clear_entries_for_test(&self) {
        self.state.lock().expect("pool lock").entries.clear();
    }

    #[cfg(test)]
    pub(crate) fn hold_entry_lease(&self, key: &str) -> Option<Arc<LiveControllerLease>> {
        self.state
            .lock()
            .ok()
            .and_then(|state| match state.entries.get(&(key.to_owned(), 0)) {
                Some(Entry::Ready { lease, .. }) => Some(lease.clone()),
                _ => None,
            })
    }

    #[cfg(test)]
    pub(crate) fn is_closing(&self) -> bool {
        self.state
            .lock()
            .map(|state| state.closing)
            .unwrap_or(false)
    }

    /// Test barrier: block until `count` park events happened on a `Pending` or `Closing`
    /// entry. The count rises under the pool lock right before a caller parks, so a test
    /// that sees it knows a caller is parked. A caller that wakes and parks again counts
    /// again, so a test with more than one waiter must not read the count as a number of
    /// distinct callers. Panics with a message if `deadline` (a hang guard, never a
    /// premise) passes first.
    #[cfg(test)]
    fn wait_parked_waiters(&self, count: u64, deadline: Instant) {
        let mut state = self.state.lock().expect("pool lock");
        while state.parked_waiters < count {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_default();
            assert!(
                !remaining.is_zero(),
                "parked waiters stayed below {count} (now {}) before the hang-guard deadline",
                state.parked_waiters
            );
            state = self
                .changed
                .wait_timeout(state, remaining)
                .expect("pool lock")
                .0;
        }
    }
    /// All accepted I/O must be drained, all namespace descriptors dropped and
    /// every externally held lease released before shutdown. Failed disconnects
    /// retain their entry and durable intent for retry or startup reconciliation.
    pub fn shutdown(&self, deadline: Instant) -> io::Result<()> {
        self.shutdown_with(deadline, None, false)
    }

    /// [`Self::shutdown`] with `per_controller` for each tracked controller.
    /// Idle controllers are disconnected in a bounded parallel batch: one
    /// udev settle covers the batch and each controller gets its own deadline
    /// when its worker starts its delete. The per-controller bound scales with
    /// the namespace count (about 102 s at 1024 namespaces), and the overall
    /// settle deadline is at least the maximum delete deadline (255 s). A
    /// failed delete keeps its entry and durable intent for retry or startup
    /// reconciliation.
    pub fn shutdown_each(&self, per_controller: Duration) -> io::Result<()> {
        let count = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?
            .entries
            .len();
        let count = u32::try_from(count.max(1)).unwrap_or(u32::MAX);
        let overall = per_controller
            .saturating_mul(count)
            .max(Duration::from_secs(DELETE_MAX_DEADLINE_SECS));
        self.shutdown_with(Instant::now() + overall, Some(per_controller), false)
    }

    /// Tear down every healthy idle controller while leaving busy, pending,
    /// quarantined, or closing entries intact. Used when one writer drain
    /// failed during shutdown: the failed client's controller keeps its
    /// intent for recovery, while unrelated healthy controllers are deleted.
    pub(crate) fn shutdown_idle_each(&self, per_controller: Duration) -> io::Result<()> {
        let count = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?
            .entries
            .len();
        let count = u32::try_from(count.max(1)).unwrap_or(u32::MAX);
        self.shutdown_with(
            Instant::now() + per_controller.saturating_mul(count),
            Some(per_controller),
            true,
        )
    }

    fn shutdown_worker_count(items: usize) -> usize {
        items.min(SHUTDOWN_WORKERS)
    }

    fn validate_shutdown(state: &State) -> io::Result<()> {
        for entry in state.entries.values() {
            match entry {
                Entry::Pending(_) | Entry::Quarantined { .. } | Entry::Closing { .. } => {
                    return Err(full());
                }
                Entry::Ready { lease, .. } if !idle(lease) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "controller still has namespace or lease users",
                    ));
                }
                Entry::Ready { .. } => {}
            }
        }
        Ok(())
    }

    fn shutdown_with(
        &self,
        settle_deadline: Instant,
        per_controller: Option<Duration>,
        only_idle: bool,
    ) -> io::Result<()> {
        let (items, validation_error) = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            let validation_error = if only_idle {
                None
            } else {
                Self::validate_shutdown(&state).err()
            };
            if validation_error.is_none() {
                state.closing = true;
            }
            let keys: Vec<PoolKey> = state
                .entries
                .iter()
                .filter_map(|(key, entry)| match entry {
                    Entry::Ready { lease, usable, .. }
                        if idle(lease) && (!only_idle || *usable) =>
                    {
                        Some(key.clone())
                    }
                    _ => None,
                })
                .collect();
            let mut items = Vec::with_capacity(keys.len());
            for key in keys {
                let controller = Self::begin_close(&mut state, &key)?;
                items.push((key, controller));
            }
            (items, validation_error)
        };
        if items.is_empty() {
            let retire_error = if !only_idle && validation_error.is_none() {
                self.registry.retire_unowned_intents().err()
            } else {
                None
            };
            return match (validation_error, retire_error) {
                (Some(primary), Some(secondary)) => Err(io::Error::new(
                    primary.kind(),
                    format!("{primary}; unowned intent retirement failed: {secondary}"),
                )),
                (Some(error), None) | (None, Some(error)) => Err(error),
                (None, None) => Ok(()),
            };
        }
        // One udev settle for the batch; the pre-delete wait is shared, so one
        // controller's event backlog cannot consume every other controller's
        // deadline.
        if let Some((_, controller)) = items
            .iter()
            .find(|(_, controller)| controller.needs_udev_settle())
            && let Err(error) = controller.settle_udev(settle_deadline)
        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| invalid("controller pool poisoned"))?;
            for (key, controller) in items {
                if let Some(Entry::Closing { identity, lease }) = state.entries.remove(&key) {
                    state.entries.insert(
                        key,
                        Entry::Ready {
                            identity,
                            lease,
                            controller,
                            usable: false,
                            last_used: 0,
                        },
                    );
                }
            }
            self.changed.notify_all();
            return Err(error);
        }
        let worker_count = Self::shutdown_worker_count(items.len());
        let results_capacity = items.len();
        let queue = Mutex::new(VecDeque::from(items));
        let results = Mutex::new(Vec::with_capacity(results_capacity));
        std::thread::scope(|scope| {
            for _ in 1..worker_count {
                let spawned = std::thread::Builder::new()
                    .name("nvme-controller-shutdown".into())
                    .spawn_scoped(scope, || {
                        Self::drain_shutdown_queue(
                            &queue,
                            &results,
                            settle_deadline,
                            per_controller,
                        );
                    });
                if spawned.is_err() {
                    break;
                }
            }
            // The caller always participates, so a spawn failure still drains
            // every controller even with fewer workers.
            Self::drain_shutdown_queue(&queue, &results, settle_deadline, per_controller);
        });
        let results = results
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut state = self
            .state
            .lock()
            .map_err(|_| invalid("controller pool poisoned"))?;
        let mut first_error = None;
        for (key, controller, result) in results {
            match result {
                Ok(()) => {
                    state.entries.remove(&key);
                }
                Err(error) => {
                    if let Some(Entry::Closing { identity, lease }) = state.entries.remove(&key) {
                        state.entries.insert(
                            key,
                            Entry::Ready {
                                identity,
                                lease,
                                controller,
                                usable: false,
                                last_used: 0,
                            },
                        );
                    }
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        self.changed.notify_all();
        drop(state);
        if !only_idle
            && validation_error.is_none()
            && first_error.is_none()
            && let Err(error) = self.registry.retire_unowned_intents()
        {
            first_error = Some(error);
        }
        match (validation_error, first_error) {
            (Some(primary), Some(secondary)) => Err(io::Error::new(
                primary.kind(),
                format!("{primary}; {secondary}"),
            )),
            (Some(error), None) | (None, Some(error)) => Err(error),
            (None, None) => Ok(()),
        }
    }

    fn drain_shutdown_queue(
        queue: &Mutex<VecDeque<(PoolKey, LiveController)>>,
        results: &Mutex<Vec<(PoolKey, LiveController, io::Result<()>)>>,
        settle_deadline: Instant,
        per_controller: Option<Duration>,
    ) {
        loop {
            let item = queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front();
            let Some((key, mut controller)) = item else {
                break;
            };
            let deadline = match per_controller {
                Some(per) => Instant::now() + per,
                None => settle_deadline,
            };
            let result = controller.disconnect_after_udev_settle(deadline);
            results
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((key, controller, result));
        }
    }
}

impl Drop for LiveControllerPool {
    fn drop(&mut self) {
        // Pool destruction is blocking, like explicit shutdown. Do not release
        // a pin after an uncertain delete.
        if let Err(error) = self.shutdown_each(Duration::from_secs(30)) {
            eprintln!("live controller pool cleanup failed; pins retained until fence: {error}");
        }
        let Ok(state) = self.state.get_mut() else {
            std::process::abort()
        };
        // A dropped pool must never release its registry lock while a tracked
        // namespace can still have kernel I/O or an external lease can open it.
        if state.entries.values().any(|entry| match entry {
            Entry::Pending(_) => true,
            // Nothing can open I/O on a controller whose delete was started.
            Entry::Quarantined { .. } | Entry::Closing { .. } => false,
            Entry::Ready { lease, .. } => !idle(lease),
        }) {
            std::process::abort();
        }
    }
}
