use super::*;

impl Default for SlotRing {
    fn default() -> Self {
        Self {
            slots: Box::new(std::array::from_fn::<Option<Slot>, LEASED_SLOT_COUNT, _>(
                |_| None,
            )),
            next_seq: 0,
            release_seq: 0,
        }
    }
}

impl SlotRing {
    pub(super) fn len(&self) -> usize {
        usize::try_from(self.next_seq - self.release_seq).unwrap_or(usize::MAX)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.next_seq == self.release_seq
    }

    pub(super) fn is_full(&self) -> bool {
        self.len() == self.slots.len()
    }

    /// Append one sealed frame. Full is the caller's admission decision, so it
    /// is an error here: a silent drop would strand the frame's callers.
    pub(super) fn push(&mut self, slot: Slot) -> Result<(), super::TcpError> {
        let index = usize::try_from(self.next_seq % self.slots.len() as u64)
            .map_err(|_| super::TcpError::new("leased slot index overflow"))?;
        if self.slots[index].is_some() {
            return Err(super::TcpError::new("leased slot ring is full"));
        }
        self.slots[index] = Some(slot);
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .ok_or_else(|| super::TcpError::new("leased slot sequence overflow"))?;
        Ok(())
    }

    pub(super) fn front(&self) -> Option<&Slot> {
        if self.is_empty() {
            return None;
        }
        let index = usize::try_from(self.release_seq % self.slots.len() as u64).ok()?;
        self.slots[index].as_ref()
    }

    /// Drop the release-order front where it lies, so the frame's record is not
    /// moved out. The caller has already proven it durable and committed.
    pub(super) fn drop_front(&mut self) {
        if self.is_empty() {
            return;
        }
        if let Ok(index) = usize::try_from(self.release_seq % self.slots.len() as u64) {
            self.slots[index] = None;
            self.release_seq += 1;
        }
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Slot> {
        (self.release_seq..self.next_seq).filter_map(|seq| {
            let index = usize::try_from(seq % self.slots.len() as u64).ok()?;
            self.slots[index].as_ref()
        })
    }

    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = &mut Slot> {
        self.slots.iter_mut().filter_map(Option::as_mut)
    }

    pub(super) fn find_mut(&mut self, id: u64) -> Option<&mut Slot> {
        self.iter_mut()
            .find(|slot| slot.id == id && !slot.completed)
    }

    /// Whether any frame of `token` is still in the ring. A closing extent is
    /// adopted and recycled only when this is false.
    pub(super) fn has_token(&self, token: [u8; 16]) -> bool {
        self.iter().any(|slot| slot.token == token)
    }
}
