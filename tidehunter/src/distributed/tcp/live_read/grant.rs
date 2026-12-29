//! One grant, the files attached from it, and the request that opens one.

use super::*;

pub(super) struct Grant {
    pub(super) id: u64,
    pub(super) scope: GrantScope,
    /// Authority generation this grant was opened under. A grant is never used
    /// for a later generation: its owner pin belongs to the old authority.
    pub(super) authority: u64,
    /// Control session this grant's owner pin belongs to. The owner releases a
    /// session's pins when that session closes, so a grant of an older session
    /// is never reused.
    pub(super) session: u64,
    /// Lane flights admitted through this grant and not yet harvested. The
    /// ring is shared by every grant of the lane; this per-grant count keeps
    /// retirement from detaching a namespace that still has I/O.
    pub(super) active: usize,
    /// Lane clock value at the last use; the smallest is evicted first.
    pub(super) last_used: u64,
    /// Its namespace failed: never submit again, retire when drained.
    pub(super) broken: bool,
    pub(super) hooks: GrantHooks,
    // The lease outlives every descriptor on the shared ring: retirement
    // detaches the grant's namespace slots before dropping the lease.
    // `None` only for grants over local files in tests.
    pub(super) lease: Option<Arc<LiveControllerLease>>,
}

/// One owner WAL subsystem, keyed by `(generation, partition, subsystem)`.
/// One grant covers all of that subsystem's WAL namespaces (up to
/// [`FILES_PER_SUBSYSTEM`] files): namespaces attach lazily into `slots`, so
/// reading more files of a generation never evicts the grant.
pub(super) type GrantKey = (u64, u32, u64);

/// Sentinel generation of an archive grant. One archive shard serves files of
/// many older generations, so the grant is keyed by the shard, not by a WAL
/// generation; `archive_slots` maps each `(generation, file)` to its slot.
pub(super) const ARCHIVE_GENERATION: u64 = 0;

/// One archive snapshot entry: the shard grant that serves it and the slot
/// index of its namespace inside that grant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ArchiveSlot {
    pub(super) shard: u32,
    pub(super) slot_index: u64,
}

/// Byte offsets of retired WAL files, one per file start. The eviction API
/// takes offsets, not file indices, so callers cannot mix the two units.
#[derive(Clone, Debug, Default)]
pub(crate) struct WalFileOffsets(Vec<u64>);

impl WalFileOffsets {
    pub(crate) fn from_offsets(offsets: Vec<u64>) -> Self {
        Self(offsets)
    }
    pub(crate) fn from_file_indices(indices: &[u64], file_bytes: u64) -> Self {
        Self(
            indices
                .iter()
                .map(|&file| file.saturating_mul(file_bytes))
                .collect(),
        )
    }
    pub(crate) fn as_slice(&self) -> &[u64] {
        &self.0
    }
}

pub(super) struct GrantScope {
    /// Owner WAL file generation these exports belong to. Grants are keyed by
    /// the address, never the batch epoch: a relocated position keeps its
    /// logical batch and names the generation that holds its bytes. An archive
    /// grant uses [`ARCHIVE_GENERATION`] and `archive_slots`.
    pub(super) generation: u64,
    pub(super) partition: u32,
    pub(super) subsystem: u64,
    pub(super) files_per_subsystem: u64,
    pub(super) file_bytes: u64,
    pub(super) slots: Vec<Option<NamespaceSlot>>,
    /// Archive shard slot map: `(generation, file_index) -> slot index`.
    pub(super) archive_slots: Option<BTreeMap<(u64, u64), u64>>,
}

impl GrantScope {
    pub(super) fn slot_index(&self, generation: u64, file: u64) -> Option<usize> {
        let slot = match &self.archive_slots {
            Some(map) => *map.get(&(generation, file))?,
            None if generation == self.generation => file % self.files_per_subsystem,
            None => return None,
        };
        usize::try_from(slot).ok()
    }

    /// The `(generation, file_index)` identity of a slot, for owner pin
    /// detach and idle-slot release.
    pub(super) fn slot_identity(&self, slot: usize) -> Option<(u64, u64)> {
        match &self.archive_slots {
            Some(map) => map.iter().find_map(|(&(generation, file), &index)| {
                (index == slot as u64).then_some((generation, file))
            }),
            None => Some((
                self.generation,
                self.subsystem
                    .saturating_mul(self.files_per_subsystem)
                    .saturating_add(slot as u64),
            )),
        }
    }
    pub(super) fn key(&self) -> GrantKey {
        (self.generation, self.partition, self.subsystem)
    }
    pub(super) fn covers(&self, position: &PhysicalValueAddress) -> bool {
        if position.partition != self.partition {
            return false;
        }
        let file = position.offset / self.file_bytes;
        match &self.archive_slots {
            Some(map) => map.contains_key(&(position.segment_generation, file)),
            None => {
                position.segment_generation == self.generation
                    && file / self.files_per_subsystem == self.subsystem
            }
        }
    }
}

impl Grant {
    pub(super) fn outstanding(&self) -> usize {
        self.active
    }
}

/// One owner pin whose release exchange has not completed. `session` names the
/// control session that owns the pin: the owner drops a closed session's pins
/// with the session, so a queued release is discarded without an exchange once
/// the client advances its session or breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct UnreleasedPin {
    pub(crate) authority: u64,
    pub(crate) session: u64,
    pub(crate) token: [u8; 16],
}

/// Whether the lane holds a referenced pin for the file a read needs.
#[derive(Debug)]
pub(super) enum PinReady {
    /// The shared pin exists and this lease owns one reference for the slot
    /// the caller is about to attach.
    Ready {
        location: PinLocation,
        lease: PinLease,
    },
    /// The owner pin set is full; the requester waits on the release wake and
    /// retries until its request deadline.
    Wait,
}

pub(super) struct InFlightRequest {
    pub(super) positions: Vec<PhysicalValueAddress>,
    pub(super) deadline: Instant,
    pub(super) waiting_pool: bool,
    pub(super) waiting_pins: bool,
    pub(super) connect_since: Option<Instant>,
}

pub(super) enum Opened {
    Grant(usize),
    /// This pass made no progress: a pin table entry is busy or the
    /// controller pool had no free slot. The next progress pass retries.
    Retry,
}

impl InFlightRequest {
    /// One-member request used by the direct control actor to reuse the
    /// existing grant open path.
    pub(super) fn new_single(position: PhysicalValueAddress, deadline: Instant) -> Self {
        Self {
            positions: vec![position],
            deadline,
            waiting_pool: false,
            waiting_pins: false,
            connect_since: None,
        }
    }
}
/// The grant to evict: the least recently used one that is idle and healthy.
/// Items are `(index, evictable, last_used)`.
pub(super) fn lru_victim(grants: impl Iterator<Item = (usize, bool, u64)>) -> Option<usize> {
    grants
        .filter(|&(_, evictable, _)| evictable)
        .min_by_key(|&(_, _, last_used)| last_used)
        .map(|(index, _, _)| index)
}

/// Whether a grant's pinned controller is verifiably gone.
pub(super) fn grant_controller_lost(grant: &Grant) -> bool {
    grant.hooks.controller_lost().unwrap_or_else(|| {
        grant
            .lease
            .as_ref()
            .is_some_and(|lease| lease.controller_lost())
    })
}

/// One attached namespace file of a grant in the direct read path.
///
/// The slot owns the namespace handle and the owner pin reference for the
/// file. A read takes an active reference through [`FileSlot::try_acquire`]
/// after admission and releases it only after the terminal CQE, including a
/// quarantined completion. Retirement clears the snapshot entry, starts the
/// [`RetireGate`], and releases the owner pin when the gate reports no active
/// reader. The handle and pin therefore outlive every DMA reference.
pub(crate) struct FileSlot {
    pub(super) namespace: Arc<LiveNamespace>,
    gate: RetireGate,
    controller_lost: std::sync::atomic::AtomicBool,
    key: PinKey,
    lease: Option<Arc<LiveControllerLease>>,
    /// Read since the last pass that looked for a file to detach.
    pub(super) used: std::sync::atomic::AtomicBool,
}

impl FileSlot {
    pub(super) fn new(
        namespace: Arc<LiveNamespace>,
        key: PinKey,
        lease: Option<Arc<LiveControllerLease>>,
    ) -> Self {
        Self {
            namespace,
            gate: RetireGate::new(),
            controller_lost: std::sync::atomic::AtomicBool::new(false),
            key,
            lease,
            used: std::sync::atomic::AtomicBool::new(true),
        }
    }

    /// The controller lease this file's namespace belongs to, if any.
    pub(crate) fn lease(&self) -> Option<&Arc<LiveControllerLease>> {
        self.lease.as_ref()
    }

    pub(crate) fn mark_controller_lost(&self) {
        self.controller_lost.store(true, Ordering::Release);
    }

    pub(crate) fn controller_lost(&self) -> bool {
        self.controller_lost.load(Ordering::Acquire)
    }

    pub(crate) fn fd(&self) -> RawFd {
        self.namespace.file.as_raw_fd()
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.namespace.bytes
    }

    pub(crate) fn pin_key(&self) -> PinKey {
        self.key
    }

    /// Take one active reference. False means the slot is retiring; when the
    /// back-off released the last active reference of a deferred retirement,
    /// `notify` is true and the caller must publish a retire-pending notice.
    pub(crate) fn try_acquire(&self) -> Result<(), bool> {
        // Relaxed: a hint for the choice of a file to detach; it publishes no
        // data. Stored only when clear, so warm reads do not write the line.
        if !self.used.load(Ordering::Relaxed) {
            self.used.store(true, Ordering::Relaxed);
        }
        match self.gate.try_enter() {
            Acquire::Entered => Ok(()),
            Acquire::Retiring { notify } => Err(notify),
        }
    }

    /// Release one active reference. `Ok(true)` means the last active
    /// reference noticed a deferred retirement and the actor must be warned.
    pub(crate) fn release(&self) -> Result<bool, ()> {
        match self.gate.release() {
            Release::Released { notify } => Ok(notify),
            Release::Underflow => Err(()),
        }
    }

    /// Start retirement. True means no active reference remains and the pin
    /// may be released now; false means the last release will notify.
    pub(crate) fn begin_retire(&self) -> bool {
        match self.gate.begin_retire() {
            Retire::Retired => true,
            Retire::Deferred => false,
        }
    }

    pub(crate) fn active(&self) -> usize {
        self.gate.active()
    }

    pub(crate) fn is_retiring(&self) -> bool {
        self.gate.is_retiring()
    }
}
