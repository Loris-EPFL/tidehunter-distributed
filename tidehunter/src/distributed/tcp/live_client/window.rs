use super::*;

/// The §5.5 seal predicate over the facts an owner observes. `k_target` is the
/// adaptive bound of the same turn; `max_wait_us == 0` disables the deadline so
/// the decision never reads a timer.
pub(super) fn seal_now(
    in_flight: usize,
    k_target: usize,
    max_wait_us: u64,
    frame_full: bool,
    waited_us: u64,
) -> bool {
    frame_full
        || in_flight == 0
        || in_flight < k_target
        || (max_wait_us != 0 && waited_us >= max_wait_us)
}

impl super::Client {
    pub(crate) fn leased_write_window(&self) -> usize {
        self.live_config.as_ref().map_or(1, |config| {
            config
                .leased_write_window
                .unwrap_or(self.live_leased.flight_bound)
        })
    }

    /// Hard bound of the adaptive `K_target`: the flight window, one slot less
    /// than the ring (a tail skip marker can take the last one), at least one.
    pub(crate) fn leased_seal_limit(&self) -> usize {
        self.leased_write_window()
            .min(LEASED_SLOT_COUNT.saturating_sub(1))
            .max(1)
    }

    /// Batches carried by frames that are submitted and not yet harvested. The
    /// owner's seal policy counts them with its staged groups as `unresolved`.
    pub(crate) fn leased_members_in_flight(&self) -> usize {
        self.live_leased
            .slots
            .iter()
            .map(|slot| slot.members.len())
            .sum()
    }

    /// Whether a packed frame must wait instead of sealing now: its end falls
    /// inside a page write already in flight, or the page-write window is
    /// full. Both wait for a page completion; no timer is involved.
    pub(crate) fn leased_packed_seal_withheld(&mut self, frame_len: usize) -> bool {
        let withheld = if self.live_leased.packed.inflight.is_empty() {
            false
        } else if self.live_leased.packed.inflight.len() >= self.packed_page_inflight {
            true
        } else if let Some(current) = self.live_leased.current.as_ref() {
            let cursor = current.cursor();
            let highest_end = self
                .live_leased
                .packed
                .inflight
                .iter()
                .map(|write| write.end)
                .max()
                .unwrap_or(0);
            let frame_end = u64::try_from(frame_len)
                .ok()
                .and_then(|len| cursor.checked_add(len))
                .unwrap_or(u64::MAX);
            frame_end <= highest_end
        } else {
            false
        };
        self.live_leased.hooks.seal_withheld(withheld);
        withheld
    }

    /// The §5.5 seal predicate. A composed, fully ready stage seals when the
    /// next member does not fit, when nothing is in flight (the latency
    /// floor), or when the device has room below the adaptive `K_target`. A
    /// non-zero `max_wait_us` also seals at that deadline; zero never adds a
    /// timer, so the default path keeps today's latency.
    pub(crate) fn leased_seal_now(
        &self,
        k_target: usize,
        max_wait_us: u64,
        frame_full: bool,
        waited_us: u64,
    ) -> bool {
        seal_now(
            self.live_leased.slots.len(),
            k_target,
            max_wait_us,
            frame_full,
            waited_us,
        )
    }

    /// Frames submitted and not yet released. The leased write window bounds
    /// these; page writes have their own bound.
    pub(crate) fn leased_frames_in_flight(&self) -> usize {
        self.live_leased.slots.len()
    }

    pub(crate) fn leased_flights_in_flight(&self) -> usize {
        // A packed page write owes one CQE of its own, and it can outlive every
        // slot it covers, so it counts as a flight for the wait gate.
        self.live_leased
            .slots
            .len()
            .saturating_add(self.live_leased.packed.inflight.len())
    }

    /// Attach a submitted frame's caller groups to its slot. Called by the
    /// worker on the submitting thread, before the next harvest, so the slot
    /// owns the handles for the whole time they can be released.
    pub(crate) fn attach_leased_members(
        &mut self,
        id: u64,
        members: &mut LeasedMembers,
    ) -> Result<(), super::TcpError> {
        let Some(slot) = self.live_leased.slots.iter_mut().find(|slot| slot.id == id) else {
            return Err(super::TcpError::new("submitted frame has no leased slot"));
        };
        if slot.frame_len == 0 || !slot.members.is_empty() {
            return Err(super::TcpError::new(
                "leased slot cannot take caller groups",
            ));
        }
        slot.members = std::mem::take(members);
        Ok(())
    }

    /// The oldest unresolved batch version of this stream, when one is known.
    /// A failure record names it so the authority can mark exactly the writes
    /// whose outcome is unknown.
    pub(crate) fn leased_first_unresolved(&self) -> Option<BatchVersion> {
        self.live_leased
            .slots
            .iter()
            .find_map(|slot| slot.members.first().map(|(version, _, _)| *version))
    }

    /// The caller groups of the frames released since the last call, in the
    /// same order as the receipts that release walk returned.
    /// Draining keeps the buffer's capacity for the next release walk.
    pub(crate) fn drain_released_members(&mut self) -> std::vec::Drain<'_, (u64, LeasedMembers)> {
        self.live_leased.released_members.drain(..)
    }

    /// Every caller group this writer still owes an answer for: released but
    /// not yet handed to publication, then the frames still in the ring.
    pub(crate) fn take_unresolved_members(&mut self) -> Vec<LeasedMembers> {
        let mut members: Vec<LeasedMembers> =
            std::mem::take(&mut self.live_leased.released_members)
                .into_iter()
                .map(|(_, members)| members)
                .collect();
        for slot in self.live_leased.slots.iter_mut() {
            if !slot.members.is_empty() {
                members.push(std::mem::take(&mut slot.members));
            }
        }
        members
    }
}
