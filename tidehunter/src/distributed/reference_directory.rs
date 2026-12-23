//! A recent receipt window and a descriptor cache.
//!
//! WAL replay is the only history: published groups move straight into the
//! in-memory receipt window. Metadata credits survive final read/CQ owners,
//! not just cache entries.
use super::storage::history::{History, HistoryReader};
use super::storage::{AppendedBatch, PartitionConfig, StorageError};
use super::types::{
    BatchId, BatchVersion, PayloadDigest, PhysicalValueAddress, RecordDescriptor,
    ValueRecordReference,
};
use lru::LruCache;
use parking_lot::{Mutex, RwLock};
use std::mem::size_of;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const MAX_RESIDENT_BATCHES: usize = 1024;
const AUTHORITY_CACHE_ENTRIES: usize = 64;
// The separately charged table and descriptor credits, not an artificial
// 1,024-batch ceiling, bound useful authority residency for larger budgets.
const MAX_AUTHORITY_CACHE_ENTRIES: usize = 8192;
// The base allowance covers the 64-entry hash table and LRU sentinels. Charge
// extra capacity conservatively for hashbrown's bucket/control-byte rounding.
const CACHE_TABLE_BYTES_PER_EXTRA_ENTRY: usize = 64;
const CACHE_TABLE_HEADROOM_DIVISOR: usize = 16;
const CACHE_ENTRY_BYTES: usize = 128;

#[derive(Debug)]
pub(crate) struct RegisteredBatch {
    id: BatchId,
    version: BatchVersion,
    digest: PayloadDigest,
    address: PhysicalValueAddress,
    descriptors: Box<[RecordDescriptor]>,
    group_end: u64,
    credit: Option<MetadataCredit>,
}
impl RegisteredBatch {
    pub(crate) fn new(
        id: BatchId,
        version: BatchVersion,
        digest: PayloadDigest,
        address: PhysicalValueAddress,
        descriptors: Box<[RecordDescriptor]>,
        group_end: u64,
    ) -> Self {
        Self {
            id,
            version,
            digest,
            address,
            descriptors,
            group_end,
            credit: None,
        }
    }
    pub(crate) fn with_credit(mut self, credit: MetadataCredit) -> Self {
        self.credit = Some(credit);
        self
    }
    #[cfg(test)]
    pub(crate) fn authority_bytes(&self) -> usize {
        self.credit.as_ref().map_or(0, |credit| credit.bytes)
    }
    pub(crate) fn descriptors(&self) -> &[RecordDescriptor] {
        &self.descriptors
    }
    pub(crate) fn receipt(&self) -> AppendedBatch {
        AppendedBatch::from_parts(self.id, self.version, self.digest, self.address)
    }
    pub(crate) fn matches(
        &self,
        id: BatchId,
        version: BatchVersion,
        digest: PayloadDigest,
        address: PhysicalValueAddress,
    ) -> bool {
        self.id == id && self.version == version && self.digest == digest && self.address == address
    }
    pub(crate) fn group_end(&self) -> u64 {
        self.group_end
    }
    pub(crate) fn validate_reference(
        &self,
        reference: &ValueRecordReference,
    ) -> Result<(), StorageError> {
        if self.reference(reference.descriptor.operation_index)? != *reference {
            return Err(StorageError::Invalid("foreign record reference"));
        }
        Ok(())
    }
    pub(crate) fn reference(
        &self,
        operation_index: u32,
    ) -> Result<ValueRecordReference, StorageError> {
        let descriptor = *self
            .descriptors
            .get(operation_index as usize)
            .ok_or(StorageError::Invalid("unknown operation reference"))?;
        Ok(ValueRecordReference {
            batch_id: self.id,
            batch_version: self.version,
            batch_digest: self.digest,
            batch_address: self.address,
            descriptor,
        })
    }
}

/// Work done by one conflict lookup, for opt-in write diagnostics.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LookupWork {
    /// Reads of the receipt window.
    pub(crate) history_lookups: u64,
}

/// Result of an exact identity-then-version lookup for one batch.
pub(crate) enum ConflictLookup {
    Free,
    /// The identity is already registered; the caller compares version/digest.
    Existing(AppendedBatch),
    /// A different batch owns this version.
    VersionTaken,
}

struct CachedAuthority {
    batch: Arc<RegisteredBatch>,
    _entry_credit: MetadataCredit,
}
struct AuthorityCache {
    entries: LruCache<PhysicalValueAddress, CachedAuthority>,
    bytes: usize,
}
impl AuthorityCache {
    fn charge(batch: &RegisteredBatch) -> usize {
        batch_charge() + batch.descriptors.len() * size_of::<RecordDescriptor>() + CACHE_ENTRY_BYTES
    }
    fn evict(&mut self) -> bool {
        let Some((_, entry)) = self.entries.pop_lru() else {
            return false;
        };
        self.bytes -= Self::charge(&entry.batch);
        true
    }
    fn trim(&mut self, budget: usize) {
        while self.bytes > budget {
            if !self.evict() {
                break;
            }
        }
    }
}
fn batch_charge() -> usize {
    size_of::<RegisteredBatch>() + size_of::<Arc<RegisteredBatch>>() + 2 * size_of::<usize>()
}
// The fixed root term of the per-frame limit. A coordinator splits its windows
// by the same limit, so the value stays until `max_reference_metadata_bytes`
// leaves the configuration.
const ROOT_CHARGE: usize = 29_032;

fn authority_cache_capacity(metadata_limit: usize) -> usize {
    let table_headroom = metadata_limit.saturating_sub(ROOT_CHARGE) / CACHE_TABLE_HEADROOM_DIVISOR;
    AUTHORITY_CACHE_ENTRIES
        + (table_headroom / CACHE_TABLE_BYTES_PER_EXTRA_ENTRY)
            .min(MAX_AUTHORITY_CACHE_ENTRIES - AUTHORITY_CACHE_ENTRIES)
}

fn extra_cache_table_bytes(metadata_limit: usize) -> usize {
    (authority_cache_capacity(metadata_limit) - AUTHORITY_CACHE_ENTRIES)
        * CACHE_TABLE_BYTES_PER_EXTRA_ENTRY
}

/// Fixed charge taken from the budget at open, before any batch.
fn extra_fixed_bytes(metadata_limit: usize) -> usize {
    extra_cache_table_bytes(metadata_limit)
}

#[derive(Debug)]
struct MetadataBudget {
    limit: usize,
    used: AtomicUsize,
    descriptors: AtomicUsize,
}
#[derive(Debug)]
pub(crate) struct MetadataCredit {
    budget: Arc<MetadataBudget>,
    bytes: usize,
    descriptors: usize,
}
impl MetadataBudget {
    fn reserve(self: &Arc<Self>, bytes: usize, descriptors: usize) -> Option<MetadataCredit> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|total| *total <= self.limit)
            })
            .ok()?;
        self.descriptors.fetch_add(descriptors, Ordering::Relaxed);
        Some(MetadataCredit {
            budget: self.clone(),
            bytes,
            descriptors,
        })
    }
}
impl MetadataCredit {
    /// Split a pre-WAL group reservation into inline per-batch credits, without
    /// another allocation or retaining other completed members behind one pin.
    pub(crate) fn take_batch(&mut self, descriptors: usize) -> Result<Self, StorageError> {
        let bytes = descriptors
            .checked_mul(size_of::<RecordDescriptor>())
            .and_then(|bytes| bytes.checked_add(batch_charge()))
            .ok_or(StorageError::Capacity)?;
        let remaining_bytes = self.bytes.checked_sub(bytes).ok_or(StorageError::Invalid(
            "batch authority exceeds reserved credit",
        ))?;
        let remaining_descriptors =
            self.descriptors
                .checked_sub(descriptors)
                .ok_or(StorageError::Invalid(
                    "descriptor authority exceeds reserved credit",
                ))?;
        self.bytes = remaining_bytes;
        self.descriptors = remaining_descriptors;
        Ok(Self {
            budget: self.budget.clone(),
            bytes,
            descriptors,
        })
    }
}
impl Drop for MetadataCredit {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
        }
        if self.descriptors != 0 {
            self.budget
                .descriptors
                .fetch_sub(self.descriptors, Ordering::Relaxed);
        }
    }
}

pub(crate) struct ReferenceDirectory {
    partition: u32,
    generation: u64,
    max_batches: usize,
    max_metadata_bytes: usize,
    history_view: RwLock<HistoryReader>,
    cache: Mutex<AuthorityCache>,
    budget: Arc<MetadataBudget>,
}
pub(crate) struct ReferenceDirectoryWriter {
    directory: Arc<ReferenceDirectory>,
    history: Arc<Mutex<History>>,
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct DirectoryStats {
    pub retained_descriptors: usize,
    pub charged_metadata_bytes: usize,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DirectoryError {
    InvalidLimits,
    Capacity,
    InvalidMetadata,
}
impl std::fmt::Display for DirectoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "reference directory: {self:?}")
    }
}
impl std::error::Error for DirectoryError {}

impl ReferenceDirectory {
    pub(crate) fn check_fresh_total_capacity(
        max_batches: usize,
        max_metadata_bytes: usize,
        batches: usize,
        descriptors: usize,
    ) -> Result<(), DirectoryError> {
        if max_batches == 0 || max_batches > 1_000_000 || max_metadata_bytes < ROOT_CHARGE {
            return Err(DirectoryError::InvalidLimits);
        }
        if batches > max_batches.min(MAX_RESIDENT_BATCHES)
            || Self::metadata_bytes(batches, descriptors)?
                .checked_add(extra_fixed_bytes(max_metadata_bytes))
                .is_none_or(|bytes| bytes > max_metadata_bytes)
        {
            return Err(DirectoryError::Capacity);
        }
        Ok(())
    }
    pub(crate) fn metadata_bytes(
        batches: usize,
        descriptors: usize,
    ) -> Result<usize, DirectoryError> {
        batches
            .checked_mul(batch_charge())
            .and_then(|n| {
                descriptors
                    .checked_mul(size_of::<RecordDescriptor>())
                    .and_then(|d| n.checked_add(d))
            })
            .and_then(|n| n.checked_add(ROOT_CHARGE))
            .ok_or(DirectoryError::Capacity)
    }
    pub(crate) fn open(
        config: &PartitionConfig,
    ) -> Result<(Arc<Self>, ReferenceDirectoryWriter), StorageError> {
        Self::check_fresh_total_capacity(
            config.max_batches,
            config.max_reference_metadata_bytes,
            0,
            0,
        )?;
        let history = History::new();
        let directory = Arc::new(Self {
            partition: config.partition,
            generation: config.inventory.segment_generation,
            max_batches: config.max_batches.min(MAX_RESIDENT_BATCHES),
            max_metadata_bytes: config.max_reference_metadata_bytes,
            history_view: RwLock::new(history.reader()),
            cache: Mutex::new(AuthorityCache {
                entries: LruCache::new(
                    NonZeroUsize::new(authority_cache_capacity(
                        config.max_reference_metadata_bytes,
                    ))
                    .ok_or(DirectoryError::InvalidLimits)?,
                ),
                bytes: 0,
            }),
            budget: Arc::new(MetadataBudget {
                limit: config.max_reference_metadata_bytes - ROOT_CHARGE,
                used: AtomicUsize::new(extra_fixed_bytes(config.max_reference_metadata_bytes)),
                descriptors: AtomicUsize::new(0),
            }),
        });
        Ok((
            directory.clone(),
            ReferenceDirectoryWriter {
                directory,
                history: Arc::new(Mutex::new(history)),
            },
        ))
    }

    pub(crate) fn cache_registered(
        &self,
        batch: RegisteredBatch,
    ) -> Result<Arc<RegisteredBatch>, StorageError> {
        let count = batch.descriptors().len();
        let core = Self::metadata_bytes(1, count)?
            .checked_sub(ROOT_CHARGE)
            .ok_or(StorageError::Capacity)?;
        let mut cache = self.cache.lock();
        if let Some(entry) = cache.entries.get(&batch.address) {
            return Ok(entry.batch.clone());
        }
        let (core_credit, entry_credit) =
            match self.reserve_with_cache(&mut cache, core + CACHE_ENTRY_BYTES, count) {
                Ok(mut credit) => (credit.take_batch(count)?, Some(credit)),
                Err(StorageError::Capacity) => {
                    (self.reserve_with_cache(&mut cache, core, count)?, None)
                }
                Err(error) => return Err(error),
            };
        let batch = Arc::new(batch.with_credit(core_credit));
        if let Some(entry_credit) = entry_credit {
            if cache.entries.len() == cache.entries.cap().get() {
                cache.evict();
            }
            cache.bytes += AuthorityCache::charge(&batch);
            cache.entries.put(
                batch.address,
                CachedAuthority {
                    batch: batch.clone(),
                    _entry_credit: entry_credit,
                },
            );
        }
        Ok(batch)
    }

    pub(crate) fn len(&self) -> usize {
        self.history_view.read().root().count
    }
    fn reserve_with_cache(
        &self,
        cache: &mut AuthorityCache,
        bytes: usize,
        descriptors: usize,
    ) -> Result<MetadataCredit, StorageError> {
        for _ in 0..=cache.entries.len() {
            if let Some(credit) = self.budget.reserve(bytes, descriptors) {
                return Ok(credit);
            }
            if !cache.evict() {
                break;
            }
        }
        Err(StorageError::Capacity)
    }
    /// Carry already charged descriptors across root adoption without making
    /// optional cache residency part of the durable publication boundary.
    fn retain_adopted(&self, captured: impl IntoIterator<Item = Arc<RegisteredBatch>>) {
        let mut captured = captured.into_iter();
        while let Some(first) = captured.next() {
            let mut cache = self.cache.lock();
            for batch in std::iter::once(first).chain(captured.by_ref().take(31)) {
                if cache.entries.contains(&batch.address) {
                    continue;
                }
                if cache.entries.len() == cache.entries.cap().get() {
                    cache.evict();
                }
                let Some(entry_credit) = self.budget.reserve(CACHE_ENTRY_BYTES, 0) else {
                    continue;
                };
                cache.bytes += AuthorityCache::charge(&batch);
                cache.entries.put(
                    batch.address,
                    CachedAuthority {
                        batch,
                        _entry_credit: entry_credit,
                    },
                );
            }
        }
    }
    pub(crate) fn lookup(
        &self,
        address: PhysicalValueAddress,
    ) -> Result<Option<Arc<RegisteredBatch>>, StorageError> {
        if address.partition != self.partition || address.segment_generation != self.generation {
            return Ok(None);
        }
        if let Some(entry) = self.cache.lock().entries.get(&address) {
            return Ok(Some(entry.batch.clone()));
        }
        // The receipt window holds no descriptors: the WAL frame is the authority.
        Ok(None)
    }
    pub(crate) fn lookup_id(&self, id: BatchId) -> Result<Option<AppendedBatch>, StorageError> {
        Ok(self
            .history_view
            .read()
            .lookup(id)?
            .map(|record| record.receipt()))
    }
    pub(crate) fn lookup_version(
        &self,
        version: BatchVersion,
    ) -> Result<Option<AppendedBatch>, StorageError> {
        Ok(self
            .history_view
            .read()
            .lookup_version(version)?
            .map(|record| record.receipt()))
    }
    /// Exact identity-then-version admission lookup under one window view.
    pub(crate) fn lookup_conflict(
        &self,
        id: BatchId,
        version: BatchVersion,
        work: &mut LookupWork,
    ) -> Result<ConflictLookup, StorageError> {
        let history = self.history_view.read();
        if history.root().count == 0 {
            return Ok(ConflictLookup::Free);
        }
        work.history_lookups += 1;
        if let Some(record) = history.lookup(id)? {
            return Ok(ConflictLookup::Existing(record.receipt()));
        }
        work.history_lookups += 1;
        Ok(if history.lookup_version(version)?.is_some() {
            ConflictLookup::VersionTaken
        } else {
            ConflictLookup::Free
        })
    }
    pub(crate) fn receipt_page(
        &self,
        start: usize,
        limit: usize,
    ) -> Result<Vec<AppendedBatch>, StorageError> {
        if limit == 0 || limit > 256 {
            return Err(StorageError::Invalid("receipt page limit must be 1..=256"));
        }
        let history = self.history_view.read();
        let count = history.root().count;
        if start < history.base() {
            return Err(StorageError::Invalid(
                "receipt ordinal outside the replay window",
            ));
        }
        if start > count {
            return Err(StorageError::Invalid(
                "receipt page starts beyond authority",
            ));
        }
        (start..start.saturating_add(limit).min(count))
            .map(|ordinal| history.at(ordinal).map(|record| record.receipt()))
            .collect()
    }
    #[cfg(test)]
    pub(crate) fn evict_cache(&self) {
        let mut cache = self.cache.lock();
        cache.entries.clear();
        cache.bytes = 0;
    }
}

impl ReferenceDirectoryWriter {
    pub(crate) fn receipt_group_end(&self, receipt: AppendedBatch) -> Result<u64, StorageError> {
        // By version: an operation id can name more than one batch.
        let record = self
            .directory
            .history_view
            .read()
            .lookup_version(receipt.version())?
            .filter(|record| record.receipt() == receipt)
            .ok_or(StorageError::Invalid("receipt not from this log"))?;
        Ok(record.group_end)
    }
    pub(crate) fn stats(&self) -> DirectoryStats {
        DirectoryStats {
            retained_descriptors: self.directory.budget.descriptors.load(Ordering::Relaxed),
            charged_metadata_bytes: ROOT_CHARGE
                + self.directory.budget.used.load(Ordering::Acquire),
        }
    }
    pub(crate) fn reserve_group(
        &self,
        batches: usize,
        descriptors: usize,
    ) -> Result<MetadataCredit, StorageError> {
        let bytes = ReferenceDirectory::metadata_bytes(batches, descriptors)?
            .checked_sub(ROOT_CHARGE)
            .ok_or(StorageError::Capacity)?;
        self.directory
            .reserve_with_cache(&mut self.directory.cache.lock(), bytes, descriptors)
    }
    pub(crate) fn check_capacity(
        &self,
        batches: usize,
        descriptors: usize,
    ) -> Result<(), DirectoryError> {
        ReferenceDirectory::check_fresh_total_capacity(
            self.directory.max_batches,
            self.directory.max_metadata_bytes,
            batches,
            descriptors,
        )
    }
    pub(crate) fn publish_group(
        &mut self,
        mut batches: Vec<RegisteredBatch>,
    ) -> Result<(), StorageError> {
        let descriptors = batches.iter().map(|batch| batch.descriptors.len()).sum();
        self.check_capacity(batches.len(), descriptors)?;
        if batches.is_empty() {
            return Err(StorageError::Invalid("empty authority group"));
        }
        if batches.iter().any(|batch| batch.credit.is_none()) {
            let mut credit = self.reserve_group(batches.len(), descriptors)?;
            for batch in &mut batches {
                batch.credit = Some(credit.take_batch(batch.descriptors.len())?);
            }
        }
        // Lock order: history, then the readers' view of it.
        let mut history = self.history.lock();
        let mut view = self.directory.history_view.write();
        let group_end = batches[0].group_end;
        let database = batches[0].id.database;
        let epoch = batches[0].version.epoch;
        let mut previous_end = view.root().end;
        for batch in &batches {
            let address = batch.address;
            let end = address
                .offset
                .checked_add(u64::from(address.len))
                .ok_or(DirectoryError::InvalidMetadata)?;
            if address.partition != self.directory.partition
                || address.segment_generation != self.directory.generation
                || address.len <= 8
                || address.offset < previous_end
                || end > group_end
                || batch.group_end != group_end
                || batch.id.database != database
                || batch.version.epoch != epoch
            {
                return Err(DirectoryError::InvalidMetadata.into());
            }
            let mut descriptor_end = 0;
            for (index, descriptor) in batch.descriptors.iter().enumerate() {
                let end = descriptor
                    .offset
                    .checked_add(descriptor.len)
                    .ok_or(DirectoryError::InvalidMetadata)?;
                if descriptor.operation_index as usize != index
                    || descriptor.offset < descriptor_end
                    || end > address.len - 8
                    || descriptor.len == 0
                    || descriptor.value_offset.checked_add(descriptor.value_len)
                        != Some(descriptor.len)
                {
                    return Err(DirectoryError::InvalidMetadata.into());
                }
                descriptor_end = end;
            }
            previous_end = end;
        }
        let bytes = ReferenceDirectory::metadata_bytes(batches.len(), descriptors)?;
        self.directory.cache.lock().trim(
            self.directory
                .max_metadata_bytes
                .saturating_sub(bytes)
                .saturating_sub(extra_fixed_bytes(self.directory.max_metadata_bytes)),
        );
        // The receipt window consumes each group in O(group size).
        history.append(&batches)?;
        *view = history.reader();
        self.directory
            .retain_adopted(batches.into_iter().map(Arc::new));
        Ok(())
    }
}
