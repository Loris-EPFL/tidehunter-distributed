//! One shard's four-way CLOCK table and its admission history.

use super::*;

#[derive(Clone, Copy, Default)]
pub(super) struct AccessHistory {
    fingerprint: u64,
    observations: u8,
}

/// Immutable logical identity of a cached member, with its keyspace.
///
/// The physical address is deliberately absent: relocation rewrites only the
/// address, so a re-pointed value must still hit its cached bytes. The keyspace
/// is part of the key because per-keyspace admission, protection and statistics
/// are decided on it and the cache does not retain the user key.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct CacheKey {
    pub(super) identity: MutationVersion,
    pub(super) keyspace: u8,
}

pub(super) struct Entry {
    pub(super) key: CacheKey,
    pub(super) value: Bytes,
    pub(super) benefit: u8,
    protected: bool,
}

impl Entry {
    fn payload_bytes(&self) -> usize {
        self.value.len() + BYTE_OWNER_BYTES * usize::from(!self.value.is_empty())
    }

    pub(super) fn charge(&self) -> usize {
        self.payload_bytes() + ENTRY_BYTES
    }
}

pub(super) struct PreparedEntry {
    key: CacheKey,
    /// The caller's bytes until the table detaches them to store them.
    pub(super) value: Bytes,
    pub(super) detached: bool,
    payload_bytes: usize,
    /// A warm from a published put, which the placement policy can skip.
    pub(super) post_publish: bool,
}

/// Prepared entries are transient stack-owned values; boxing this enum would
/// add a per-candidate allocation before its detached payload is retained.
#[allow(clippy::large_enum_variant)]
pub(super) enum InsertPreparation {
    Prepared(PreparedEntry),
    Disabled,
    Oversize,
}

/// One shard's CLOCK table. Mutated only under its shard mutex; its counters
/// live in a shared block that is readable without that mutex.
pub(super) struct CacheTable {
    pub(super) slots: Box<[Option<Box<Entry>>]>,
    pub(super) tags: Box<[u64]>,
    pub(super) history: Box<[AccessHistory]>,
    history_clock: usize,
    hash: RandomState,
    clock: usize,
    pub(super) policy: ReadCachePolicy,
    pub(super) budget_bytes: usize,
    pub(super) metadata_bytes: usize,
    // Reserve a quarter of resident bytes from unrelated keyspaces; protected
    // entries may use the rest of the shared budget when it is available.
    pub(super) protected_reserve_bytes: usize,
    pub(super) protected_retained_bytes: usize,
    pub(super) regular_retained_bytes: usize,
    pub(super) counters: Arc<ShardCounters>,
}

impl CacheTable {
    pub(super) fn slot_count(budget_bytes: usize) -> usize {
        (budget_bytes / (FIXED_SLOT_BYTES + MIN_ENTRY_CHARGE) / WAYS) * WAYS
    }

    pub(super) fn metadata_bytes(budget_bytes: usize) -> usize {
        Self::slot_count(budget_bytes) * FIXED_SLOT_BYTES
    }

    pub(super) fn with_counters(
        budget_bytes: usize,
        policy: ReadCachePolicy,
        counters: Arc<ShardCounters>,
    ) -> Self {
        let slot_count = Self::slot_count(budget_bytes);
        let slots: Box<[_]> = (0..slot_count).map(|_| None).collect();
        let tags = vec![0; slot_count].into_boxed_slice();
        let history = vec![AccessHistory::default(); slot_count].into_boxed_slice();
        let metadata_bytes = Self::metadata_bytes(budget_bytes);
        let payload_budget = budget_bytes.saturating_sub(metadata_bytes);
        Self {
            slots,
            tags,
            history,
            history_clock: 0,
            hash: RandomState::new(),
            clock: 0,
            policy,
            budget_bytes,
            metadata_bytes,
            protected_reserve_bytes: if policy.protected_keyspace.is_some() {
                payload_budget / 4
            } else {
                0
            },
            protected_retained_bytes: 0,
            regular_retained_bytes: 0,
            counters,
        }
    }

    pub(super) fn set_start(&self, fingerprint: u64) -> usize {
        (fingerprint as usize % (self.slots.len() / WAYS)) * WAYS
    }

    // Seed identity placement with RandomState, then fold every identity field
    // into the tag. This is not an identity check: full equality remains
    // mandatory, even when folded tags collide.
    pub(super) fn fingerprint(&self, key: &CacheKey) -> u64 {
        self.hash.hash_one(key.identity)
            ^ key.identity.batch.epoch.rotate_left(3)
            ^ key.identity.batch.sequence.rotate_left(7)
            ^ u64::from(key.identity.operation_index).rotate_left(11)
            ^ u64::from(key.keyspace).rotate_left(17)
    }

    fn observe(&mut self, fingerprint: u64) -> u8 {
        let slot = fingerprint as usize % self.history.len();
        let history = &mut self.history[slot];
        if history.observations != 0 && history.fingerprint == fingerprint {
            history.observations = history.observations.saturating_add(1).min(3);
        } else {
            *history = AccessHistory {
                fingerprint,
                observations: 1,
            };
        }
        history.observations
    }

    /// Return the value bytes of `key`, or `None` when absent.
    ///
    /// The index already holds the user key, so a resident identity is a hit
    /// without comparing keys; the value is the only payload retained.
    pub(super) fn get(&mut self, key: &CacheKey) -> Option<Bytes> {
        let found = if !self.slots.is_empty() {
            let fingerprint = self.fingerprint(key);
            let start = self.set_start(fingerprint);
            let found = self.slots[start..start + WAYS]
                .iter_mut()
                .zip(&self.tags[start..start + WAYS])
                .filter(|(_, tag)| **tag == fingerprint)
                .filter_map(|(slot, _)| slot.as_mut())
                .find(|entry| entry.key == *key)
                .map(|entry| {
                    entry.benefit = entry.benefit.saturating_add(1).min(3);
                    (entry.value.clone(), entry.payload_bytes())
                });
            // Only a miss feeds admission history, matching the scalar path the
            // RejectFirst policy was calibrated on.
            if found.is_none() {
                self.observe(fingerprint);
            }
            found
        } else {
            None
        };
        if let Some((value, payload_bytes)) = found {
            self.counters.record_hit(key.keyspace, payload_bytes);
            Some(value)
        } else {
            self.counters.record_miss(key.keyspace);
            None
        }
    }

    fn preflight(&mut self, key: &CacheKey, payload_bytes: usize) -> Option<u64> {
        let protected = self.policy.protected_keyspace == Some(key.keyspace);
        let reserve = if protected {
            0
        } else {
            self.protected_reserve_bytes
        };
        let limit = self
            .budget_bytes
            .saturating_sub(self.metadata_bytes)
            .saturating_sub(reserve);
        if payload_bytes + ENTRY_BYTES > limit {
            return None;
        }
        let fingerprint = self.fingerprint(key);
        let history = &self.history[fingerprint as usize % self.history.len()];
        if history.observations != 0 && history.fingerprint == fingerprint {
            return Some(fingerprint);
        }
        let start = self.set_start(fingerprint);
        if self.slots[start..start + WAYS].iter().any(|slot| {
            slot.as_ref().is_none_or(|entry| {
                entry.key == *key || (entry.benefit == 0 && self.can_evict_entry(entry, protected))
            })
        }) {
            return Some(fingerprint);
        }
        self.observe(fingerprint);
        None
    }

    fn can_evict_entry(&self, entry: &Entry, protected_candidate: bool) -> bool {
        !entry.protected
            || protected_candidate
            || self.protected_retained_bytes.saturating_sub(entry.charge())
                >= self.protected_reserve_bytes
    }

    pub(super) fn configure_policy(&mut self, policy: ReadCachePolicy) {
        debug_assert_eq!(self.counters.entries.load(Ordering::Relaxed), 0);
        self.policy = policy;
        let payload_budget = self.budget_bytes.saturating_sub(self.metadata_bytes);
        self.protected_reserve_bytes = if policy.protected_keyspace.is_some() {
            payload_budget / 4
        } else {
            0
        };
    }

    /// The lock-free size checks against `budget_bytes`, this shard's budget.
    pub(super) fn prepare_with(
        budget_bytes: usize,
        key: CacheKey,
        value: &Bytes,
    ) -> InsertPreparation {
        let metadata_bytes = Self::metadata_bytes(budget_bytes);
        if metadata_bytes == 0 {
            return InsertPreparation::Disabled;
        }
        let Some(payload_bytes) = value
            .len()
            .checked_add(BYTE_OWNER_BYTES * usize::from(!value.is_empty()))
        else {
            return InsertPreparation::Oversize;
        };
        if payload_bytes
            .checked_add(ENTRY_BYTES)
            .is_none_or(|charge| charge > budget_bytes.saturating_sub(metadata_bytes))
        {
            return InsertPreparation::Oversize;
        }
        InsertPreparation::Prepared(PreparedEntry {
            key,
            value: value.clone(),
            detached: false,
            payload_bytes,
            post_publish: false,
        })
    }

    /// The admission decision: `None` refuses the entry, otherwise its
    /// placement fingerprint.
    pub(super) fn admit(&mut self, entry: &PreparedEntry) -> Option<u64> {
        if entry.post_publish && self.policy.skips_post_publish_warming(entry.key.keyspace) {
            return None;
        }
        self.preflight(&entry.key, entry.payload_bytes)
    }

    /// Admit and place one prepared entry in one hold of the table.
    pub(super) fn insert(&mut self, entry: PreparedEntry) -> bool {
        let Some(fingerprint) = self.admit(&entry) else {
            bump(&self.counters.bypass_admission);
            return false;
        };
        self.insert_entry(entry, fingerprint)
    }

    /// Admit one prepared entry, rechecking the current table state.
    #[allow(
        clippy::expect_used,
        reason = "the candidate set only contains occupied slots"
    )]
    fn insert_entry(&mut self, prepared: PreparedEntry, fingerprint: u64) -> bool {
        let PreparedEntry {
            key,
            value,
            detached,
            payload_bytes,
            post_publish: _,
        } = prepared;
        let keyspace_id = usize::from(key.keyspace);
        let protected = self.policy.protected_keyspace == Some(key.keyspace);
        let start = self.set_start(fingerprint);
        if self.slots[start..start + WAYS]
            .iter()
            .flatten()
            .any(|entry| entry.key == key)
        {
            return true;
        }
        let seen = self.observe(fingerprint);
        // Age the finite history incrementally; no key/ghost map grows with churn.
        self.history_clock = (self.history_clock + 1) % self.history.len();
        self.history[self.history_clock].observations = self.history[self.history_clock]
            .observations
            .saturating_sub(1);
        let slot = if let Some(slot) = (start..start + WAYS).find(|&i| self.slots[i].is_none()) {
            slot
        } else {
            let replaceable = (start..start + WAYS).filter(|&i| {
                self.slots[i]
                    .as_ref()
                    .is_some_and(|entry| self.can_evict_entry(entry, protected))
            });
            let slot = replaceable.min_by_key(|&i| {
                let entry = self.slots[i].as_ref().expect("occupied slot");
                (u8::from(entry.protected), entry.benefit)
            });
            let Some(slot) = slot else {
                bump(&self.counters.bypass_admission);
                return false;
            };
            if seen < 2 && self.slots[slot].as_ref().expect("occupied slot").benefit != 0 {
                bump(&self.counters.bypass_admission);
                return false;
            }
            slot
        };
        let replacing_regular_bytes = self.slots[slot]
            .as_ref()
            .filter(|entry| !entry.protected)
            .map_or(0, |entry| entry.charge());
        for _ in 0..MAX_EVICTION_STEPS {
            if self.can_fit_replacing(payload_bytes, protected, slot) {
                break;
            }
            let index = self.clock;
            self.clock = (self.clock + 1) % self.slots.len();
            if index != slot
                && self.slots[index].as_ref().is_some_and(|entry| {
                    self.can_evict_entry(entry, protected)
                        && (!protected
                            || !entry.protected
                            || self.regular_retained_bytes <= replacing_regular_bytes)
                })
            {
                if self.slots[index]
                    .as_ref()
                    .is_some_and(|entry| entry.benefit != 0)
                {
                    if seen >= 2
                        && let Some(entry) = self.slots[index].as_mut()
                    {
                        entry.benefit -= 1;
                    }
                } else {
                    self.evict(index);
                }
            }
        }
        if !self.can_fit_replacing(payload_bytes, protected, slot) {
            bump(&self.counters.bypass_eviction_limit);
            return false;
        }
        let allocation = self.remove_entry(slot);
        let entry = Entry {
            key,
            value: if detached { value } else { detach(&value) },
            benefit: u8::from(seen >= 2),
            protected,
        };
        self.slots[slot] = Some(if let Some(mut allocation) = allocation {
            *allocation = entry;
            allocation
        } else {
            // Only a vacant slot needs a new allocation. Replacement reuses it.
            Box::new(entry)
        });
        self.tags[slot] = fingerprint;
        let charge = payload_bytes + ENTRY_BYTES;
        self.counters
            .resident_bytes
            .fetch_add(charge, Ordering::Relaxed);
        if protected {
            self.protected_retained_bytes += charge;
        } else {
            self.regular_retained_bytes += charge;
        }
        self.counters.entries.fetch_add(1, Ordering::Relaxed);
        bump(&self.counters.inserts);
        self.counters
            .admitted_bytes
            .fetch_add(payload_bytes as u64, Ordering::Relaxed);
        bump(&self.counters.keyspace(keyspace_id as u8).inserts);
        true
    }

    fn can_fit_replacing(&self, payload_bytes: usize, protected: bool, slot: usize) -> bool {
        let charge = payload_bytes + ENTRY_BYTES;
        let replaced = self.slots[slot].as_ref();
        let released_protected_bytes = replaced
            .filter(|entry| entry.protected)
            .map_or(0, |entry| entry.charge());
        let released_regular_bytes = replaced
            .filter(|entry| !entry.protected)
            .map_or(0, |entry| entry.charge());
        let payload_budget = self.budget_bytes.saturating_sub(self.metadata_bytes);
        let protected_after_replace = self
            .protected_retained_bytes
            .saturating_sub(released_protected_bytes);
        if charge
            > payload_budget.saturating_sub(
                protected_after_replace.saturating_add(
                    self.regular_retained_bytes
                        .saturating_sub(released_regular_bytes),
                ),
            )
        {
            return false;
        }
        if !protected
            && released_protected_bytes != 0
            && protected_after_replace < self.protected_reserve_bytes
        {
            return false;
        }
        protected
            || charge
                <= payload_budget
                    .saturating_sub(self.protected_reserve_bytes)
                    .saturating_sub(
                        self.regular_retained_bytes
                            .saturating_sub(released_regular_bytes),
                    )
    }

    pub(super) fn evict(&mut self, slot: usize) {
        drop(self.remove_entry(slot));
    }

    fn remove_entry(&mut self, slot: usize) -> Option<Box<Entry>> {
        let entry = self.slots[slot].take()?;
        self.tags[slot] = 0;
        let charge = entry.charge();
        self.counters
            .resident_bytes
            .fetch_sub(charge, Ordering::Relaxed);
        if entry.protected {
            self.protected_retained_bytes -= charge;
        } else {
            self.regular_retained_bytes -= charge;
        }
        self.counters.entries.fetch_sub(1, Ordering::Relaxed);
        bump(&self.counters.evictions);
        bump(&self.counters.keyspace(entry.key.keyspace).evictions);
        Some(entry)
    }
}

pub(super) fn detach(bytes: &Bytes) -> Bytes {
    if bytes.is_empty() {
        Bytes::new()
    } else {
        Bytes::from(bytes.as_ref().to_vec().into_boxed_slice())
    }
}
