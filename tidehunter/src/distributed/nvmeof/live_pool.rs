//! Bounded controller sharing. Connection setup and shutdown are blocking and
//! must run outside the reactor. A cached lease needs no pool lock to open I/O.
use super::live_connect::{
    DELETE_MAX_DEADLINE_SECS, LateConnect, LateReturn, LiveConnectTarget, LiveConnectionRegistry,
    LiveController, LiveNamespaceResolver, run_side_by_side,
};
use super::live_metrics::LiveControllerEvidence;
use super::live_namespace::{LiveNamespace, LiveNamespaceAccess, LiveNamespaceBinding};
use super::live_storage::FILES_PER_SUBSYSTEM;
use super::{LiveQueueGeometry, NvmeofTransport};
use crate::distributed::tcp::checkpoint::RetirementResult;
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use super::live_connect;
mod acquire;
mod evict;
#[cfg_attr(test, path = "live_pool/tests/hooks.rs")]
mod hooks;
mod lease;
use lease::idle;
mod shutdown;
pub(crate) use acquire::{ControllerBudgetExhausted, controller_budget_exhausted};
#[cfg_attr(
    any(test, feature = "test-utils"),
    path = "live_pool/local_fixture_enabled.rs"
)]
mod local_fixture;
mod rdma;
pub(crate) use rdma::{
    ControllerResourceBudget, controller_resources, local_address_to, probe_rdma_budget,
};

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

#[derive(Clone)]
struct Identity {
    target: LiveConnectTarget,
    host_nqn: String,
    host_id: [u8; 16],
    access: LiveNamespaceAccess,
    /// Whether this controller serves the current serving generation's full
    /// geometry. Non-serving (sealed/read-only) generations are evictable
    /// first when the RDMA MR/QP budget is tight.
    serving: bool,
    // Retirement routing only, not part of the controller's transport identity:
    // partition, source epoch and WAL subsystem of the files it serves.
    file: Option<(u32, u64, u64)>,
}
impl Identity {
    /// One controller serves every namespace of a subsystem, so the identity
    /// names the subsystem, not the member that triggered an acquisition; the
    /// member resolves through `LiveControllerLease::namespace`. `file` is the
    /// partition, source epoch and file index of a file grant.
    fn of_subsystem(
        target: &LiveConnectTarget,
        host_nqn: &str,
        host_id: [u8; 16],
        file: Option<(u32, u64, u64)>,
    ) -> Self {
        let mut identity = Self {
            target: target.clone(),
            host_nqn: host_nqn.to_owned(),
            host_id,
            access: LiveNamespaceAccess::ReadWrite,
            serving: file.is_none(),
            file: file
                .map(|(partition, epoch, file)| (partition, epoch, file / FILES_PER_SUBSYSTEM)),
        };
        identity.target.nsid = 0;
        identity.target.uuid = [0; 16];
        identity
    }
}
impl PartialEq for Identity {
    fn eq(&self, other: &Self) -> bool {
        self.target == other.target
            && self.host_nqn == other.host_nqn
            && self.host_id == other.host_id
            && self.access == other.access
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
    resolver: Arc<LiveNamespaceResolver>,
    // Cold-path lock only, never held while a member is resolved or opened.
    // In-flight reads hold an Arc and never take this lock.
    namespaces: Mutex<LeaseNamespaces>,
    fixture: local_fixture::LeaseFixture,
    hooks: hooks::LeaseHooks,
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
/// One controller per subsystem NQN: a permanent export shares its subsystem
/// NQN across up to 1024 files, and the kernel groups every controller of a
/// subsystem under one `nvme-subsysN`. Namespaces resolve through that lease.
type PoolKey = String;

/// Why a connect outcome remains quarantined. The next connect clears a
/// completed one, and one whose durable intent can be read again; an outcome
/// whose worker may still run stays sealed.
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
        /// Where a `WorkerUncertain` connect reports its return.
        late: Option<LateConnect>,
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
/// End the block of each connect that returned after its caller gave up: with
/// nothing left the entry goes, otherwise its intent is that of a completed
/// failed connect.
fn settle_returned(state: &mut State) {
    state.entries.retain(|_, entry| {
        let Entry::Quarantined { cause, late, .. } = entry else {
            return true;
        };
        match late.as_deref().and_then(OnceLock::get) {
            None => true,
            Some(LateReturn::Gone) => false,
            Some(LateReturn::MayRemain) => {
                *cause = QuarantineCause::Completed;
                *late = None;
                true
            }
        }
    });
}

struct State {
    entries: HashMap<PoolKey, Entry>,
    clock: u64,
    // One cold metadata connection per configured owner, independent of entry
    // count. Entry creation/eviction never borrows a caller's Client lock.
    closing: bool,
    hooks: hooks::StateHooks,
}
pub struct LiveControllerPool {
    registry: LiveConnectionRegistry,
    /// Controller entries the pool keeps before it evicts idle ones. Raised at
    /// open when the database needs more grants than configured.
    capacity: AtomicUsize,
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
    fixture: local_fixture::LocalFixture,
    hooks: hooks::PoolHooks,
}
impl LiveControllerPool {
    pub(crate) fn raise_capacity(&self, controllers: usize) {
        // Relaxed: raised during open, before the threads that read it start.
        self.capacity.fetch_max(controllers, Ordering::Relaxed);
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
            capacity: AtomicUsize::new(max_controllers),
            max_pending,
            resource_budget,
            rdma_budget: OnceLock::new(),
            adopt_budget: Mutex::new(Some(resource_budget)),
            state: Mutex::new(State {
                entries: HashMap::new(),
                clock: 0,
                closing: false,
                hooks: Default::default(),
            }),
            changed: Condvar::new(),
            fixture: Default::default(),
            hooks: Default::default(),
        })
    }

    fn notify_changed(&self) {
        self.changed.notify_all();
    }
}
