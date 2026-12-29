//! Point reads and batched reads at a published cut.

use super::*;

/// The rows of one owner read of a multi-get.
struct PageRows<'a> {
    /// The key each member must name, and its position.
    rows: Vec<(&'a [u8], VersionPosition)>,
    /// The index key of each row.
    reduced_keys: Vec<Cow<'a, [u8]>>,
    /// The result each row answers.
    slots: Vec<usize>,
    /// The rows of one owner, split from a read that met its deadline.
    alone: bool,
}

impl<'a> PageRows<'a> {
    /// The rows at the indexes of `picked`, its second field.
    fn select(&self, picked: &[(usize, usize)], alone: bool) -> Self {
        Self {
            rows: picked.iter().map(|&(_, row)| self.rows[row]).collect(),
            reduced_keys: picked
                .iter()
                .map(|&(_, row)| self.reduced_keys[row].clone())
                .collect(),
            slots: picked.iter().map(|&(_, row)| self.slots[row]).collect(),
            alone,
        }
    }
}

impl RemoteDatabase {
    /// The value of `key` at `cut`, given what the index names for it.
    ///
    /// `reduced` is the index key of `key`, computed once per read. As native's
    /// record read, the value path compares the member's full key with `key`. A
    /// `Reduction` keyspace indexes only a slice of the key, so another full key
    /// can share the index entry (`need_check_index_key`): it reads through the
    /// entry read that returns the member's own key and bypasses the
    /// position-keyed reader cache, which would answer for the wrong key.
    ///
    /// `refill` installs a fetched value into the native per-cell LRU, exactly
    /// what native `Db::get` does and native `DbCheckpoint::get` does not, so a
    /// checkpoint or presence read passes `None`. It carries the stamp the
    /// resolve took. A resident answer needs no refill: it came from that LRU.
    /// A keyspace without a value cache has no LRU to fill, and the refill then
    /// costs nothing.
    pub(super) fn read_value(
        &self,
        ks: KeySpace,
        key: &[u8],
        reduced: Cow<'_, [u8]>,
        cut: BatchVersion,
        resolved: ResolvedValue,
        refill: Option<&LevelStamp>,
    ) -> Result<Option<Bytes>, LocalDbError> {
        let table = &self.core.table;
        let descriptor = table.ks_desc(ks);
        let position = match resolved {
            ResolvedValue::Position(position) => position,
            ResolvedValue::Resident { full_key, value } => {
                return Ok(
                    (!descriptor.need_check_index_key() || full_key.as_ref() == key)
                        .then_some(value),
                );
            }
        };
        let refill = refill.filter(|_| descriptor.value_cache_size().is_some());
        if is_empty_value_position(descriptor, key, position) {
            let value = Bytes::new();
            if let Some(stamp) = refill {
                table.refill_resolved(
                    ks,
                    reduced.into_owned().into(),
                    position,
                    stamp,
                    Bytes::copy_from_slice(key),
                    value.clone(),
                );
            }
            return Ok(Some(value));
        }
        let at = reduced.as_ref();
        let reader = &self.reader;
        let resolve = || table.resolve_value(ks, at, cut);
        if descriptor.need_check_index_key() {
            let entry = reader.read_entry_with_resolve(ks, at, position, resolve)?;
            let Some((full_key, value)) = entry else {
                return Ok(None);
            };
            // A `Reduction` keyspace's index entry is only a slice of the key:
            // the member's own key is the one that binds the value.
            if full_key.as_ref() != key {
                return Ok(None);
            }
            if let Some(stamp) = refill {
                // The member's own key is the key the value is stored under, and
                // it is the one the read just bound the value to.
                table.refill_resolved(
                    ks,
                    reduced.into_owned().into(),
                    position,
                    stamp,
                    full_key,
                    value.clone(),
                );
            }
            return Ok(Some(value));
        }
        let value = reader.read_with_resolve(ks, key, position, resolve)?;
        if let Some(stamp) = refill
            && let Some(value) = &value
        {
            table.refill_resolved(
                ks,
                reduced.into_owned().into(),
                position,
                stamp,
                Bytes::copy_from_slice(key),
                value.clone(),
            );
        }
        Ok(value)
    }

    /// One key: an index lookup, then either the value the native per-cell LRU
    /// holds or the owner read of the member frame the position names. The owner
    /// may retire the file between the two, so the value path looks a missing
    /// record up again (see `ValueReader`).
    ///
    /// `refill` is the caller's statement that this is a live read which may
    /// seed the LRU (see [`Self::read_value`]); a checkpoint view passes `false`.
    pub(super) fn get_at_cut(
        &self,
        ks: KeySpace,
        key: &[u8],
        cut: BatchVersion,
        refill: bool,
    ) -> Result<Option<Bytes>, LocalDbError> {
        self.ensure_healthy()?;
        let reduced = self.core.table.ks_desc(ks).reduce_key(key);
        let mut stamp = LevelStamp::new();
        let resolved = self.core.table.resolve_value_stamped(
            ks,
            &reduced,
            cut,
            refill.then_some(&mut stamp),
        )?;
        let Some(resolved) = resolved else {
            return Ok(None);
        };
        let value = self.read_value(ks, key, reduced, cut, resolved, refill.then_some(&stamp));
        self.ensure_healthy()?;
        value
    }

    /// Presence at `cut`. A keyspace whose index key is a reduction of the full
    /// key needs the member's own key to decide; every other keyspace is answered
    /// by the index alone, with no owner round trip. A resident value is the
    /// answer without any round trip, exactly as native `exists` reads its LRU.
    pub(super) fn exists_at_cut(
        &self,
        ks: KeySpace,
        key: &[u8],
        cut: BatchVersion,
    ) -> Result<bool, LocalDbError> {
        self.ensure_healthy()?;
        let reduced = self.core.table.ks_desc(ks).reduce_key(key);
        let resolved = self.core.table.resolve_value(ks, &reduced, cut)?;
        let Some(resolved) = resolved else {
            return Ok(false);
        };
        // An entry may name a reclaimed record, which only a read can tell:
        // native `exists` answers absent for an unreachable position.
        if !self.core.table.ks_desc(ks).need_check_index_key()
            && !matches!(&resolved, ResolvedValue::Position(position)
                if self.reader.may_be_reclaimed(*position))
        {
            return Ok(true);
        }
        // Native `exists` never refills the LRU: presence is not a value read.
        Ok(self
            .read_value(ks, key, reduced, cut, resolved, None)?
            .is_some())
    }

    /// Any number of keys at one cut, fetched in pages of the value reader's
    /// bound. A key error fails only its own slot; when an owner page fails, the
    /// page falls back to scalar per-key reads so each slot reports its own
    /// result. A resident value is answered without any owner contact, and a
    /// fetched one refills the native per-cell LRU only when `refill` says this
    /// is a live read (see [`Self::read_value`]); a caller that is not a live
    /// read passes `false`.
    ///
    /// A keyspace whose index key is a reduction of the full key is fetched the
    /// same way: the member's own key binds each slot, a member naming another
    /// full key with the same reduction answers absent, and the page costs one
    /// owner read per owner while one wave of members fits the read byte gate
    /// (`pending_read/admission.rs`). A wave above it is split, so one call can
    /// issue several owner reads per owner (see [`Self::get_many_with`]). A
    /// failed owner page re-reads every slot through the scalar path so one bad
    /// member fails only its own slot; the reduced scalar read also verifies the
    /// full key. A page that met its deadline is not re-read per slot (see
    /// [`Self::after_deadline`]).
    ///
    /// Every key is resolved at the one sampled `cut`: a publication landing
    /// mid-call must not let different slots observe different publication
    /// points, and the batch has no per-key cut to fall back on.
    pub(super) fn get_many_at_cut<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        cut: BatchVersion,
        refill: bool,
    ) -> Result<Vec<Result<Option<Bytes>, LocalDbError>>, LocalDbError> {
        self.get_many_with(ks, keys, cut, refill)
    }

    /// The batch read of the Sui adapter at the live cut: the keys are resolved
    /// at that one cut, a resident value answers inline, and
    /// every miss is fetched in one batched owner read per owner while one
    /// wave of members fits the read byte gate; a wave above it is split, so one
    /// call can issue several owner reads per owner.
    /// Native
    /// `multi_get` runs one `Db::get` per key, so a retired member is retried
    /// per slot (see [`Self::get_many_with`]).
    pub(super) fn get_many_live<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
    ) -> Result<Vec<Result<Option<Bytes>, LocalDbError>>, LocalDbError> {
        self.get_many_with(ks, keys, self.core.table.live_cut(), true)
    }

    /// Both batch reads. A failed owner page is re-read through the scalar path
    /// per slot, which looks each missing record up again and reports the error
    /// only on the slot whose member failed, matching native `multi_get`. A
    /// page deadline fails only the keys that needed the read that missed it.
    fn get_many_with<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        cut: BatchVersion,
        refill: bool,
    ) -> Result<Vec<Result<Option<Bytes>, LocalDbError>>, LocalDbError> {
        /// Rows one `ValueReader::read_many` call may hold.
        const PAGE_KEYS: usize = 256;
        self.ensure_healthy()?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let table = &self.core.table;
        let descriptor = table.ks_desc(ks);
        let mut results = Vec::with_capacity(keys.len());
        // Owners whose read deadline passed in this call: they are not waited
        // for again, so one dead owner costs one timeout per call.
        let mut late: Vec<usize> = Vec::new();
        // The resolve stamps of the slots that may refill the value cache,
        // indexed by slot; empty without a value cache.
        let refills = refill && descriptor.value_cache_size().is_some();
        let mut stamps: Vec<LevelStamp> = Vec::new();
        let no_stamp = LevelStamp::new();
        let waited = || {
            LocalDbError::with_kind(
                std::io::ErrorKind::TimedOut,
                "owner timed out earlier in this multi-get",
            )
        };
        for page in keys.chunks(PAGE_KEYS) {
            // Allocated on the first position of the page: a page answered
            // entirely from resident values and empty cells touches no owner,
            // and pre-sizing these two vectors would allocate for nothing.
            // Each row borrows the key its member must name from the caller:
            // the full key, or the index key of a reducing keyspace.
            // `reduced_keys` holds the index key of each row, which only a
            // hashed keyspace owns.
            let mut rows: Vec<(&[u8], VersionPosition)> = Vec::new();
            let mut reduced_keys: Vec<Cow<'_, [u8]>> = Vec::new();
            let mut slots: Vec<usize> = Vec::new();
            for key in page {
                let key = key.as_ref();
                let reduced = descriptor.reduce_key(key);
                let mut stamp = LevelStamp::new();
                let resolved =
                    table.resolve_value_stamped(ks, &reduced, cut, refills.then_some(&mut stamp));
                match resolved {
                    Ok(Some(ResolvedValue::Resident { full_key, value })) => {
                        results.push(Ok((!descriptor.need_check_index_key()
                            || full_key.as_ref() == key)
                            .then_some(value)));
                    }
                    Ok(Some(ResolvedValue::Position(position))) => {
                        if is_empty_value_position(descriptor, key, position) {
                            let value = Bytes::new();
                            if refills {
                                table.refill_resolved(
                                    ks,
                                    reduced.into_owned().into(),
                                    position,
                                    &stamp,
                                    Bytes::copy_from_slice(key),
                                    value.clone(),
                                );
                            }
                            results.push(Ok(Some(value)));
                            continue;
                        }
                        if rows.is_empty() {
                            rows.reserve(page.len());
                            reduced_keys.reserve(page.len());
                            slots.reserve(page.len());
                        }
                        slots.push(results.len());
                        if refills {
                            stamps.resize_with(results.len(), LevelStamp::new);
                            stamps.push(stamp);
                        }
                        let row_key = match &reduced {
                            // A reducing keyspace's index key is a slice of
                            // the caller's key.
                            &Cow::Borrowed(index_key) if descriptor.need_check_index_key() => {
                                index_key
                            }
                            _ => key,
                        };
                        reduced_keys.push(reduced);
                        rows.push((row_key, position));
                        results.push(Ok(None));
                    }
                    Ok(None) => results.push(Ok(None)),
                    Err(error) => results.push(Err(error)),
                }
            }
            let waits_on_late = |position: VersionPosition| {
                self.reader
                    .owner_to_fetch(ks, position, descriptor.need_check_index_key())
            };
            if !late.is_empty() {
                let mut kept = 0;
                for index in 0..rows.len() {
                    if waits_on_late(rows[index].1).is_some_and(|node| late.contains(&node)) {
                        results[slots[index]] = Err(waited());
                    } else {
                        rows.swap(kept, index);
                        reduced_keys.swap(kept, index);
                        slots.swap(kept, index);
                        kept += 1;
                    }
                }
                rows.truncate(kept);
                reduced_keys.truncate(kept);
                slots.truncate(kept);
            }
            if rows.is_empty() {
                continue;
            }
            // The page is one group. A deadline replaces it with smaller ones
            // (`after_deadline`); only then `split` allocates.
            let mut next = Some(PageRows {
                rows,
                reduced_keys,
                slots,
                alone: false,
            });
            let mut split: Vec<PageRows<'_>> = Vec::new();
            while let Some(mut group) = next.take().or_else(|| split.pop()) {
                // A failed batched page cannot attribute the failure to one
                // slot, so the page falls back to the scalar read per slot: one
                // bad member fails only its own key, like native `multi_get`.
                // The scalar read also re-resolves a retired member exactly
                // once and verifies the full key for a reduced index. A
                // deadline is not a member error: the re-reads would wait it
                // out once per slot.
                match self.fetch_rows(ks, keys, &mut group, refill, &stamps, &mut results) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                        self.after_deadline(
                            ks,
                            &group,
                            &error,
                            &mut late,
                            &mut split,
                            &mut results,
                        );
                    }
                    Err(_) => {
                        for ((slot, reduced), (_, position)) in group
                            .slots
                            .iter()
                            .copied()
                            .zip(&group.reduced_keys)
                            .zip(&group.rows)
                        {
                            if !late.is_empty()
                                && self
                                    .reader
                                    .owner_to_fetch(
                                        ks,
                                        *position,
                                        descriptor.need_check_index_key(),
                                    )
                                    .is_some_and(|node| late.contains(&node))
                            {
                                results[slot] = Err(waited());
                                continue;
                            }
                            results[slot] = self.read_value(
                                ks,
                                keys[slot].as_ref(),
                                Cow::Borrowed(reduced),
                                cut,
                                ResolvedValue::Position(*position),
                                refill.then(|| stamps.get(slot).unwrap_or(&no_stamp)),
                            );
                            if let Err(error) = &results[slot] {
                                late.extend_from_slice(error.late_owners());
                            }
                        }
                    }
                }
            }
        }
        self.ensure_healthy()?;
        Ok(results)
    }

    /// One batched owner read of `group`, answering the result of each of its
    /// slots. An error leaves every slot of the group unanswered.
    fn fetch_rows<K: AsRef<[u8]>>(
        &self,
        ks: KeySpace,
        keys: &[K],
        group: &mut PageRows<'_>,
        refill: bool,
        stamps: &[LevelStamp],
        results: &mut [Result<Option<Bytes>, LocalDbError>],
    ) -> Result<(), LocalDbError> {
        let no_stamp = LevelStamp::new();
        let stamp = |slot: usize| stamps.get(slot).unwrap_or(&no_stamp);
        let table = &self.core.table;
        let descriptor = table.ks_desc(ks);
        let PageRows {
            rows,
            reduced_keys,
            slots,
            ..
        } = group;
        let refill = refill && descriptor.value_cache_size().is_some();
        if descriptor.need_check_index_key() {
            // A reduced index entry is shared by every full key with the same
            // reduction, so the batch must return the member's own key: only
            // that key binds the value, exactly as the scalar read does.
            let entries = self.reader.read_many_entries(ks, rows)?;
            for ((slot, (reduced, position)), entry) in
                slots.iter().copied().zip(rows.iter()).zip(entries)
            {
                let Some((full_key, value)) = entry else {
                    results[slot] = Ok(None);
                    continue;
                };
                if full_key.as_ref() != keys[slot].as_ref() {
                    // The member names another full key that shares this
                    // reduction: this key is absent.
                    results[slot] = Ok(None);
                    continue;
                }
                if refill {
                    table.refill_resolved(
                        ks,
                        Bytes::copy_from_slice(reduced),
                        *position,
                        stamp(slot),
                        full_key,
                        value.clone(),
                    );
                }
                results[slot] = Ok(Some(value));
            }
        } else {
            let values = self.reader.read_many(ks, rows)?;
            for (((slot, reduced), (full, position)), value) in slots
                .iter()
                .copied()
                .zip(reduced_keys.drain(..))
                .zip(rows.iter())
                .zip(values)
            {
                if refill && let Some(value) = &value {
                    let full = Bytes::copy_from_slice(full);
                    let reduced = match reduced {
                        Cow::Owned(hashed) => hashed.into(),
                        // Fixed and variable-length keys are their own index
                        // key.
                        Cow::Borrowed(_) => full.clone(),
                    };
                    table.refill_resolved(ks, reduced, *position, stamp(slot), full, value.clone());
                }
                results[slot] = Ok(value);
            }
        }
        Ok(())
    }

    /// What a deadline of `group` leaves. A failure belongs to the keys that
    /// needed the failed read, as in native `multi_get`: the read cache answers
    /// what it holds, the keys of a late owner fail, and the others are read
    /// again in `split`. When the deadline names no owner (a wait for a ring or
    /// for the byte gate), the rows of each owner are read alone. An owner
    /// whose rows met a deadline alone is not waited for again.
    fn after_deadline<'a>(
        &self,
        ks: KeySpace,
        group: &PageRows<'a>,
        error: &LocalDbError,
        late: &mut Vec<usize>,
        split: &mut Vec<PageRows<'a>>,
        results: &mut [Result<Option<Bytes>, LocalDbError>],
    ) {
        let entries = self.core.table.ks_desc(ks).need_check_index_key();
        let failed = || LocalDbError::with_kind(error.kind(), error.message());
        let mut named = false;
        for &owner in error.late_owners() {
            if !late.contains(&owner) {
                late.push(owner);
                named = true;
            }
        }
        // `(owner, row)` of the rows to read again, and the owners this read
        // asked.
        let mut left: Vec<(usize, usize)> = Vec::new();
        let mut asked: SmallVec<[usize; 4]> = SmallVec::new();
        for (row, (&(_, position), &slot)) in group.rows.iter().zip(&group.slots).enumerate() {
            if !entries && let Some(value) = self.reader.cached_value(ks, position) {
                results[slot] = Ok(Some(value));
                continue;
            }
            let owner = self.reader.owner_to_fetch(ks, position, entries);
            if let Some(owner) = owner
                && !asked.contains(&owner)
            {
                asked.push(owner);
            }
            match owner {
                Some(owner) if !late.contains(&owner) => left.push((owner, row)),
                _ => results[slot] = Err(failed()),
            }
        }
        // Each retry asks fewer owners: a newly late one is left out, or one
        // owner is asked alone, and a lone owner is not asked again.
        if named {
            if !left.is_empty() {
                split.push(group.select(&left, false));
            }
        } else if asked.len() > 1 {
            left.sort_unstable();
            for rows in left.chunk_by(|a, b| a.0 == b.0) {
                split.push(group.select(rows, true));
            }
        } else {
            if group.alone {
                late.extend_from_slice(&asked);
            }
            for (_, row) in left {
                results[group.slots[row]] = Err(failed());
            }
        }
    }
}
