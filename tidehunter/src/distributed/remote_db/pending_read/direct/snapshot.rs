//! The immutable grant snapshot each owner control actor publishes, and what a
//! resolve returns.

use super::*;

/// Immutable grant snapshot published by one owner control actor.
#[derive(Default)]
pub(super) struct GrantSnapshot {
    pub(super) authority: u64,
    pub(super) session: u64,
    /// `OwnerPins::lost_sessions` at publication: after a newer loss the
    /// slots have no owner pin.
    pub(super) lost_pins: u64,
    pub(super) map: HashMap<FileKey, Arc<FileSlot>, PositionHashBuilder>,
}

impl GrantSnapshot {
    pub(super) fn lookup(
        &self,
        wal_file_bytes: u64,
        position: &PhysicalValueAddress,
    ) -> Option<&Arc<FileSlot>> {
        if wal_file_bytes == 0 {
            return None;
        }
        let file = position.offset / wal_file_bytes;
        let slot = self
            .map
            .get(&(position.segment_generation, position.partition, file))?;
        (!slot.is_retiring() && !slot.controller_lost()).then_some(slot)
    }
}

/// The grant snapshots one call holds, one per owner it touches.
pub(super) type Snapshots = SmallVec<[(usize, Guard<Arc<GrantSnapshot>>); 2]>;

/// A file slot one call reads: borrowed from a snapshot the call holds, or
/// owned when a control actor answered the resolve.
pub(super) enum SlotRef<'s> {
    Snapshot(&'s Arc<FileSlot>),
    Resolved(Arc<FileSlot>),
}

impl std::ops::Deref for SlotRef<'_> {
    type Target = Arc<FileSlot>;

    fn deref(&self) -> &Arc<FileSlot> {
        match self {
            Self::Snapshot(slot) => slot,
            Self::Resolved(slot) => slot,
        }
    }
}

/// What a resolve found.
pub(super) enum Resolved {
    Slot(Arc<FileSlot>),
    /// The pins or the pool are full. `seen`: the owner's wake generation when
    /// the actor answered.
    ///
    /// Only the control actor notifies, and it reads `seen` after the last
    /// notification of its command, so only a later notification moves the
    /// generation past `seen`. The reader compares and starts to wait under the
    /// generation's mutex, so none is lost, however long the answer took.
    Full {
        seen: u64,
    },
}
pub(super) type ResolveReply = Result<Resolved, TcpError>;
pub(super) type EvictReply = Result<bool, TcpError>;
pub(super) type FailureReply = Result<(), TcpError>;
pub(super) type QuiesceReply = Result<(), TcpError>;
pub(super) type ShutdownReply = ();

/// An owner asked for the slot of a file.
pub(super) enum Asked {
    Attached(Arc<FileSlot>),
    Reply(mpsc::Receiver<ResolveReply>),
    /// The owner's mailbox was full: ask again, waiting for room.
    Full,
}

pub(super) fn publish_snapshot(
    cache: &LiveReadCache,
    client: &Client,
    authority: u64,
    snapshot: &ArcSwap<GrantSnapshot>,
    session: &AtomicU64,
) {
    let session_value = client.read_session();
    session.store(session_value, Ordering::Release);
    let entries = cache.direct_snapshot(authority, session_value);
    let mut map = HashMap::with_capacity_and_hasher(entries.len(), PositionHashBuilder);
    for (key, slot) in entries {
        map.insert(key, slot);
    }
    snapshot.store(Arc::new(GrantSnapshot {
        authority,
        session: session_value,
        lost_pins: cache.lost_pins(),
        map,
    }));
}
