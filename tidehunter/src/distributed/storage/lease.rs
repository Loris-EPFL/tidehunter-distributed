//! Live extent grants: at most one open and one preleased extent per log, and
//! the preparation of the files they lie in.

use super::*;

impl PartitionLog {
    /// Whether monotonic allocation has permanently passed a live WAL file.
    /// The target owner must separately wait for its namespace/read I/O pins
    /// and synchronously revoke/drain before removing a binding.
    pub fn can_release_live_segment(&self, file_index: u64) -> Result<bool, StorageError> {
        let state = self.state.lock();
        if !state.live {
            return Err(StorageError::Invalid("not a live WAL stream"));
        }
        if state.poison.is_some() {
            return Err(StorageError::Poisoned);
        }
        if state
            .open_live_extent
            .as_ref()
            .is_some_and(|open| open.extent.segment.file_index == file_index)
            || state
                .next_live_extent
                .as_ref()
                .is_some_and(|open| open.extent.segment.file_index == file_index)
        {
            return Ok(false);
        }
        Ok(match state.writer.as_ref() {
            Some(writer) => file_index < writer.position() / self.config().wal_file_bytes,
            None => state.sealed,
        })
    }

    /// Grant exactly one native fragment remainder to the single live writer, or
    /// answer a repeat of `request` with the extent it already granted while
    /// nothing of it is adopted.
    pub(crate) fn lease_live_extent_or_repeated(
        &self,
        authority: RequestAuthority,
        request: [u8; 16],
    ) -> Result<
        (
            super::nvmeof::live_storage::LiveWriteExtent,
            super::tcp::LeaseProfile,
        ),
        StorageError,
    > {
        self.lease_live_extent_impl(authority, None, false, Some(request))
    }

    /// Grant the successor after `after`, or return the reservation an earlier
    /// request already made for the same open extent.
    pub(crate) fn prelease_live_extent_or_repeated(
        &self,
        authority: RequestAuthority,
        after: [u8; 16],
    ) -> Result<
        (
            super::nvmeof::live_storage::LiveWriteExtent,
            super::tcp::LeaseProfile,
        ),
        StorageError,
    > {
        self.lease_live_extent_impl(authority, Some(after), true, None)
    }

    /// The answer to a repeated request, without a grant: the reservation of a
    /// repeated prelease, or the extent a repeated plain lease already has.
    /// A plain lease whose extent is no longer open and unused is refused.
    /// `None` sends the caller to the grant path.
    #[allow(clippy::type_complexity)]
    fn repeated_grant_locked(
        &self,
        state: &State,
        authority: RequestAuthority,
        after: Option<[u8; 16]>,
        allow_repeated: bool,
        request: Option<[u8; 16]>,
    ) -> Option<
        Result<
            (
                super::nvmeof::live_storage::LiveWriteExtent,
                super::tcp::LeaseProfile,
            ),
            StorageError,
        >,
    > {
        if let Some(after) = after {
            if !allow_repeated {
                return None;
            }
            return self
                .repeated_prelease_locked(state, authority, after)
                .map(Ok);
        }
        let (granted, token) = state.plain_lease?;
        if request != Some(granted) {
            return None;
        }
        // The grant path names why such a log grants nothing.
        if authority.epoch != self.config().inventory.epoch
            || state.poison.is_some()
            || state.sealed
            || state.is_sealing()
            || !state.live
        {
            return None;
        }
        // The request's only writer retries it before it binds a queue, so an
        // extent with nothing adopted has no write of it in flight either.
        let answer = state.open_live_extent.as_ref().filter(|open| {
            open.extent.token == token
                && !open.closing
                && open.adoption.adopted_end == open.extent.start
        });
        Some(match answer {
            Some(open) => Ok((open.extent.clone(), open.lease)),
            None => Err(StorageError::Invalid(
                "live lease request was already granted",
            )),
        })
    }

    /// The reservation a *repeated* prelease already holds, when the request is
    /// the same grant: `after` is still the open extent, the reserved successor
    /// continues it, and both live under this request's fenced epoch and
    /// generation. Read-only: it takes no allocation and grants nothing, so a
    /// lost reply can be answered again without a second reservation.
    ///
    /// `None` sends the caller to the ordinary grant path, which refuses every
    /// other case exactly as before.
    pub(super) fn repeated_prelease_locked(
        &self,
        state: &State,
        authority: RequestAuthority,
        after: [u8; 16],
    ) -> Option<(
        super::nvmeof::live_storage::LiveWriteExtent,
        super::tcp::LeaseProfile,
    )> {
        let config = self.config();
        if authority.epoch != config.inventory.epoch
            || state.poison.is_some()
            || state.sealed
            || state.is_sealing()
            || !state.live
        {
            return None;
        }
        let open = state.open_live_extent.as_ref()?;
        if open.closing || open.extent.token != after {
            return None;
        }
        let next = state.next_live_extent.as_ref()?;
        let segment = &next.extent.segment;
        if next.extent.token == after
            || segment.epoch != authority.epoch
            || segment.generation != config.inventory.segment_generation
            || next.extent.start != open.extent.end
        {
            return None;
        }
        Some((next.extent.clone(), next.lease))
    }

    /// Prepare the next file before the next grant exposes it.
    pub fn prepare_next_live_file(&self) -> Result<Option<u64>, StorageError> {
        self.prepare_next_live_file_inner()
    }

    /// Preallocate the file after the highest prepared one, or the file the
    /// allocator is in when none is (the first file of a fenced epoch). At most
    /// one file beyond the allocator-position file (two beyond the last grant
    /// with two-fragment files). Allocation runs unlocked. Nothing is synced: as
    /// in native, a new file and its name become durable with the first barrier
    /// that covers its bytes.
    fn prepare_next_live_file_inner(&self) -> Result<Option<u64>, StorageError> {
        use crate::wal::position::WalFileId;
        let config = self.config();
        let live = |state: &State| {
            state.live
                && !state.sealed
                && !state.is_sealing()
                && state.poison.is_none()
                && state.writer.is_some()
        };
        // The target file and the namespace publication it extends.
        let eligible_target = |state: &State| {
            if !live(state) {
                return None;
            }
            let position = state.writer.as_ref()?.position();
            let file = position / config.wal_file_bytes;
            let Some(prepared) = state.prepared_file else {
                return Some((file, None));
            };
            let target = prepared.as_u64() + 1;
            let near_end = file == prepared.as_u64()
                && target * config.wal_file_bytes - position <= 2 * config.fragment_bytes;
            (near_end || file == target).then_some((target, Some(prepared)))
        };
        // State alone; never wait for the mapper while holding either owner lock.
        let (target, previous, preparer) = {
            let state = self.state.lock();
            let Some((target, previous)) = eligible_target(&state) else {
                return Ok(None);
            };
            let Some(writer) = state.writer.as_ref() else {
                return Ok(None);
            };
            self.check_file_cap(&state, target)?;
            (target, previous, writer.external_file_preparer())
        };
        let allocated = preparer.ensure(WalFileId::from_u64(target));
        // Release the sender before seal drops the writer and joins the mapper.
        drop(preparer);
        if allocated.is_err() {
            self.state
                .lock()
                .live_file_preparation
                .live_file_prepare_failures += 1;
            return Ok(None);
        }
        self.hooks.prepare_before_publish();
        let mut state = self.state.lock();
        // A grant that moved into the target file prepared it itself.
        if !live(&state) || state.prepared_file != previous {
            return Ok(None);
        }
        state.prepared_file = Some(WalFileId::from_u64(target));
        state.live_file_preparation.live_files_prepared += 1;
        Ok(Some(target))
    }

    pub(crate) fn live_file_published(&self) {
        self.state.lock().live_file_preparation.live_files_published += 1;
    }

    pub(super) fn lease_live_extent_impl(
        &self,
        authority: RequestAuthority,
        after: Option<[u8; 16]>,
        allow_repeated: bool,
        request: Option<[u8; 16]>,
    ) -> Result<
        (
            super::nvmeof::live_storage::LiveWriteExtent,
            super::tcp::LeaseProfile,
        ),
        StorageError,
    > {
        let state_timer = Stopwatch::start();
        let mut state = self.state.lock();
        if let Some(answer) =
            self.repeated_grant_locked(&state, authority, after, allow_repeated, request)
        {
            return answer;
        }
        let initial_state_wait_ns = state_timer.elapsed_ns();
        let (range, ready) = self.validate_live_extent_grant(&state, authority, after)?;
        if ready {
            state.hooks.lease_waited(0, initial_state_wait_ns);
            // Readiness proves reserve_external needs no mapper request.
            // The pinned allocator range cannot retire while this state owns it.
            return self.reserve_live_extent_grant(&mut state, range, after.is_some(), request);
        }
        drop(state);
        self.hooks.lease_waiting_for_persistence();
        let persistence_timer = Stopwatch::start();
        let _persistence = self.persistence.lock();
        let persistence_wait_ns = persistence_timer.elapsed_ns();
        let state_timer = Stopwatch::start();
        let mut state = self.state.lock();
        if let Some(answer) =
            self.repeated_grant_locked(&state, authority, after, allow_repeated, request)
        {
            return answer;
        }
        state.hooks.lease_waited(
            persistence_wait_ns,
            initial_state_wait_ns + state_timer.elapsed_ns(),
        );
        // State may have changed while waiting for persistence. Recheck authority,
        // lifecycle, token, geometry and readiness before any allocator mutation.
        let (mut range, ready) = self.validate_live_extent_grant(&state, authority, after)?;
        if !ready {
            // Prepare the file before taking `state` again: the mapper's
            // fallocate must never hold the owner state lock. Holding persistence
            // freezes the writer position, so the validated range cannot move
            // while it is prepared.
            let config = self.config();
            let file =
                crate::wal::position::WalFileId::from_u64(range.start / config.wal_file_bytes);
            let preparer = state
                .writer
                .as_ref()
                .ok_or(StorageError::Sealed)?
                .external_file_preparer();
            drop(state);
            self.hooks.lease_preparing_file();
            preparer
                .ensure(file)
                .map_err(|error| StorageError::Unknown(WalError::Io(error)))?;
            state = self.state.lock();
            if let Some(answer) =
                self.repeated_grant_locked(&state, authority, after, allow_repeated, request)
            {
                return answer;
            }
            range = self.validate_live_extent_grant(&state, authority, after)?.0;
        }
        self.reserve_live_extent_grant(&mut state, range, after.is_some(), request)
    }

    /// Refuses current-generation file `file` when the files below it that are
    /// not retired already fill the per-owner cap. Every retired file lies
    /// below the allocator.
    fn check_file_cap(&self, state: &State, file: u64) -> Result<(), StorageError> {
        let config = self.config();
        let retired = state
            .wal_root
            .as_ref()
            .map_or(0, |root| root.retired.file_count(config.wal_file_bytes));
        let held = file.saturating_sub(retired);
        let cap = state
            .hooks
            .file_cap(super::nvmeof::MAX_UNRETIRED_FILES_PER_OWNER);
        if held < cap {
            return Ok(());
        }
        Err(StorageError::CurrentFileCapExhausted(
            super::nvmeof::CurrentFileCapExhausted {
                database: config.inventory.database,
                partition: config.partition,
                current_files: held,
                cap,
            },
        ))
    }

    /// Validate without changing the allocator; both grant paths use this check.
    fn validate_live_extent_grant(
        &self,
        state: &State,
        authority: RequestAuthority,
        after: Option<[u8; 16]>,
    ) -> Result<(std::ops::Range<u64>, bool), StorageError> {
        let config = self.config();
        if authority.epoch != config.inventory.epoch {
            return Err(StorageError::Fenced);
        }
        if state.poison.is_some() {
            return Err(StorageError::Poisoned);
        }
        if state.sealed {
            return Err(StorageError::Sealed);
        }
        if state.is_sealing() {
            return Err(StorageError::Invalid("live stream is sealing"));
        }
        if !state.live {
            return Err(StorageError::Invalid("not a live WAL stream"));
        }
        if let Some(token) = after {
            if !state
                .open_live_extent
                .as_ref()
                .is_some_and(|open| open.extent.token == token && !open.closing)
            {
                return Err(StorageError::Invalid(
                    "prelease requires the open live extent",
                ));
            }
            if state.next_live_extent.is_some() {
                return Err(StorageError::Invalid("live extent already preleased"));
            }
        } else if state.open_live_extent.is_some() || state.next_live_extent.is_some() {
            // Never a second grant: a repeat of the same request is answered
            // before this check.
            return Err(StorageError::Invalid("live extent already open"));
        }
        let start = state
            .writer
            .as_ref()
            .ok_or(StorageError::Sealed)?
            .position();
        // A sealed or retired file is closed to every later grant, even if a
        // defect moved the allocator back: its seal certified its bytes.
        if state
            .wal_root
            .as_ref()
            .is_some_and(|root| start < root.seal_cursor())
        {
            return Err(StorageError::Invalid(
                "live grant inside a sealed or retired WAL file",
            ));
        }
        let len = config.fragment_bytes - start % config.fragment_bytes;
        if len >= 1 << 30 || !start.is_multiple_of(4096) || !len.is_multiple_of(4096) {
            return Err(StorageError::Invalid("invalid live extent geometry"));
        }
        check_stream_end(start, len)?;
        let end = start + len;
        let file = crate::wal::position::WalFileId::from_u64(start / config.wal_file_bytes);
        self.check_file_cap(state, file.as_u64())?;
        let preparer = state
            .writer
            .as_ref()
            .ok_or(StorageError::Sealed)?
            .external_file_preparer();
        // Preallocation gates the grant; the mapper never fills native
        // fragments.
        let ready = self.hooks.grant_ready(preparer.is_ready(file));
        Ok((start..end, ready))
    }

    /// Reserve/install atomically under state. Any uncertain reservation leaves
    /// fatal poison; successful transient poison never escapes this lock hold.
    fn reserve_live_extent_grant(
        &self,
        state: &mut State,
        range: std::ops::Range<u64>,
        prelease: bool,
        request: Option<[u8; 16]>,
    ) -> Result<
        (
            super::nvmeof::live_storage::LiveWriteExtent,
            super::tcp::LeaseProfile,
        ),
        StorageError,
    > {
        use super::nvmeof::live_storage::{LiveAdoption, LiveWalSegment, LiveWriteExtent};
        let config = self.config();
        let start = range.start;
        let end = range.end;
        let file = crate::wal::position::WalFileId::from_u64(start / config.wal_file_bytes);
        let preparer = state
            .writer
            .as_ref()
            .ok_or(StorageError::Sealed)?
            .external_file_preparer();
        // Never enter the mapper's file preparation while `state` is held. The
        // lease slow path prepared the file before this lock; a refusal here is
        // a caller invariant failure, not a reason to fallocate under `state`.
        // The check precedes the fatal poison below, so this refusal leaves
        // state unchanged.
        if !preparer.is_ready(file) {
            return Err(StorageError::Invalid("live extent file is not prepared"));
        }
        state.poison = Some(WriterPoison::Fatal);
        let reserve_started = Instant::now();
        let allocation = state
            .writer
            .as_ref()
            .ok_or(StorageError::Sealed)?
            .reserve_external((end - start) as u32)
            .map_err(|error| StorageError::Unknown(WalError::Io(error)))?;
        let reserve_ns = duration_ns(reserve_started.elapsed());
        let metadata = allocation
            .file
            .metadata()
            .map_err(|error| StorageError::Unknown(WalError::Io(error)))?;
        if metadata.len() != config.wal_file_bytes {
            return Err(StorageError::Unknown(WalError::Io(io::Error::other(
                "WAL file size changed",
            ))));
        }
        let extent = LiveWriteExtent {
            token: rand::random(),
            segment: LiveWalSegment {
                database: config.inventory.database,
                partition: config.partition,
                epoch: config.inventory.epoch,
                generation: config.inventory.segment_generation,
                file_index: start / config.wal_file_bytes,
                path: allocation.path.clone(),
                bytes: metadata.len(),
                device: metadata.dev(),
                inode: metadata.ino(),
                block_size: 4096,
            },
            start,
            end,
        };
        let open = OpenLiveExtent {
            adoption: LiveAdoption {
                token: extent.token,
                adopted_end: start,
                receipt_count: 0,
                receipt_digest: 0,
                closed: false,
            },
            extent: extent.clone(),
            closing: false,
            allocation,
            buffer: Vec::new(),
            round: Arc::new(Mutex::new(AdoptionRound::default())),
            lease: super::tcp::LeaseProfile {
                reserve_ns,
                publish_ns: 0,
            },
        };
        let profile = open.lease;
        state.prepared_file = state.prepared_file.max(Some(file));
        if let Some(request) = request {
            state.plain_lease = Some((request, extent.token));
        }
        if prelease {
            state.next_live_extent = Some(open);
        } else {
            state.open_live_extent = Some(open);
        }
        state.poison = None;
        Ok((extent, profile))
    }

}
