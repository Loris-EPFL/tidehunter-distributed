//! Initiator configuration of the NVMe-oF data plane.

use super::super::LiveQueueGeometry;
use crate::distributed::nvmeof::MAX_ARCHIVE_IO_QUEUES;
use serde::{Deserialize, Serialize};

/// Stable identity for one storage owner when several owners share a target VM.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveInitiatorIdentity {
    pub host_nqn: String,
    pub host_id: [u8; 16],
}

/// Default archive controller queue size when `archive_queue_size` is unset;
/// RDMA uses 64 above 4 archive I/O queues.
///
/// All namespaces of one archive controller share one blk-mq tag set, with
/// `queue_size - 1` tags per hardware context. The old per-generation layout
/// had several tag sets per owner. A shallow depth parks batch reads in io-wq.
pub const DEFAULT_ARCHIVE_QUEUE_SIZE: u32 = 128;

/// Validated maximum archive controller queue size.
///
/// The open rejects an explicit `archive_queue_size` above this kernel limit.
pub const MAX_ARCHIVE_QUEUE_SIZE: u32 = 128;

/// Bounded initiator resources. The permanent per-owner export's namespace
/// identity is computed from the WAL file index.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct LiveClientConfig {
    pub host_nqn: String,
    /// Stable initiator UUID; must remain the same across authority reopen.
    pub host_id: [u8; 16],
    /// Empty retains the base identity. Otherwise every partition needs an entry.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub owner_identities: std::collections::BTreeMap<u32, LiveInitiatorIdentity>,
    pub max_inflight_requests: usize,
    /// Optional software window. None uses queue credit and owner append occupancy only.
    /// A frame's receipts release when its own write completes; only an extent
    /// tail marker holds back the frames behind it.
    #[serde(default)]
    pub leased_write_window: Option<usize>,
    pub max_inflight_bytes: usize,
    pub connect_timeout_ms: u64,
    pub io_timeout_ms: u64,
    /// No write sets FUA or DSYNC; the owner's sync makes it durable.
    #[serde(default)]
    pub queue_geometry: LiveQueueGeometry,
    /// Optional explicit archive I/O queue count. Absent uses
    /// `queue_geometry.io_queues`; on RDMA, at least `min(16, CPUs)`, or at
    /// least `min(8, CPUs)` when 16 do not fit a device or leave a writer too
    /// little room. A host or target that grants fewer queues than this default
    /// asks still opens, down to `max(queue_geometry.io_queues, min(8, CPUs))`.
    /// An explicit value must be granted in full and be in `1..=48`; the open
    /// rejects an invalid value. A host grants at most one queue per online CPU.
    /// The RDMA MR/QP budget gate can lower the queues.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_io_queues: Option<u32>,
    /// Optional explicit archive queue size. Absent uses
    /// `DEFAULT_ARCHIVE_QUEUE_SIZE` (128); on RDMA, 64 when the archive queue
    /// count, after `archive_read_io_cap`, is above 4. This also applies to an
    /// explicit `archive_io_queues`. The value must be in `2..=128`; the open
    /// rejects an invalid value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_queue_size: Option<u32>,
    /// Optional cap on the archive read I/O queue count. The archive geometry
    /// otherwise uses `archive_io_queues`; this cap can only lower it. The
    /// value must be in `1..=48`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_read_io_cap: Option<u32>,
}

fn reject_removed_leased_sync<'de, D>(deserializer: D) -> Result<(), D::Error>
where
    D: serde::Deserializer<'de>,
{
    let _ = <serde::de::IgnoredAny as serde::Deserialize>::deserialize(deserializer)?;
    Err(serde::de::Error::custom(
        "live_nvme.leased_sync was removed from the main line; the only durability is native. Remove the key. Synchronous durability is on feat/nvmeof-extras.",
    ))
}

fn reject_removed_leased_flush<'de, D>(deserializer: D) -> Result<(), D::Error>
where
    D: serde::Deserializer<'de>,
{
    let _ = <serde::de::IgnoredAny as serde::Deserialize>::deserialize(deserializer)?;
    Err(serde::de::Error::custom(
        "live_nvme.leased_flush_min_frame_bytes was removed from the main line; the only durability is native. Remove the key. Synchronous durability is on feat/nvmeof-extras.",
    ))
}

fn reject_removed_inline_reads<'de, D>(deserializer: D) -> Result<(), D::Error>
where
    D: serde::Deserializer<'de>,
{
    let _ = <serde::de::IgnoredAny as serde::Deserialize>::deserialize(deserializer)?;
    Err(serde::de::Error::custom(
        "live_nvme.inline_reads was removed: every read runs directly on the calling thread's private ring; remove the key",
    ))
}

fn accept_only_native_leased_durability<'de, D>(deserializer: D) -> Result<(), D::Error>
where
    D: serde::Deserializer<'de>,
{
    match <String as serde::Deserialize>::deserialize(deserializer) {
        Ok(tier) if tier == "native" => Ok(()),
        _ => Err(serde::de::Error::custom(
            "live_nvme.leased_durability was removed from the main line; the only durability is native. Remove the key. Synchronous durability is on feat/nvmeof-extras.",
        )),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveClientConfigInput {
    host_nqn: String,
    host_id: [u8; 16],
    #[serde(default)]
    owner_identities: std::collections::BTreeMap<u32, LiveInitiatorIdentity>,
    max_inflight_requests: usize,
    #[serde(default)]
    leased_write_window: Option<usize>,
    #[serde(default, deserialize_with = "reject_removed_leased_sync")]
    leased_sync: (),
    #[serde(default, deserialize_with = "reject_removed_leased_flush")]
    leased_flush_min_frame_bytes: (),
    max_inflight_bytes: usize,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    #[serde(default, deserialize_with = "accept_only_native_leased_durability")]
    leased_durability: (),
    #[serde(default, deserialize_with = "reject_removed_inline_reads")]
    inline_reads: (),
    #[serde(default)]
    queue_geometry: LiveQueueGeometry,
    #[serde(default)]
    archive_io_queues: Option<u32>,
    #[serde(default)]
    archive_queue_size: Option<u32>,
    #[serde(default)]
    archive_read_io_cap: Option<u32>,
}

impl<'de> serde::Deserialize<'de> for LiveClientConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let input = LiveClientConfigInput::deserialize(deserializer)?;
        let _ = (
            input.leased_sync,
            input.leased_flush_min_frame_bytes,
            input.leased_durability,
            input.inline_reads,
        );
        Ok(Self {
            host_nqn: input.host_nqn,
            host_id: input.host_id,
            owner_identities: input.owner_identities,
            max_inflight_requests: input.max_inflight_requests,
            leased_write_window: input.leased_write_window,
            max_inflight_bytes: input.max_inflight_bytes,
            connect_timeout_ms: input.connect_timeout_ms,
            io_timeout_ms: input.io_timeout_ms,
            queue_geometry: input.queue_geometry,
            archive_io_queues: input.archive_io_queues,
            archive_queue_size: input.archive_queue_size,
            archive_read_io_cap: input.archive_read_io_cap,
        })
    }
}

/// Bytes of page writes in flight per owner worker: two write windows.
const PAGE_WRITE_BUDGET_WINDOWS: usize = 2;
/// Hard cap on the bytes of page writes in flight per owner worker.
const PAGE_WRITE_BUDGET_CAP: usize = 64 * 1024 * 1024;

impl LiveClientConfig {
    /// Largest page write and the size of the DMA write buffers. A larger frame
    /// spans several writes.
    pub(crate) const MAX_PAGE_WRITE_BYTES: usize = 16 * 1024 * 1024;

    /// Bytes of page writes in flight: two write windows, hard capped. The
    /// adaptive seal policy validates that its `target_inflight` writes fit.
    pub(crate) const fn page_write_budget_for(max_inflight_bytes: usize) -> usize {
        let windows = max_inflight_bytes.saturating_mul(PAGE_WRITE_BUDGET_WINDOWS);
        if windows < PAGE_WRITE_BUDGET_CAP {
            windows
        } else {
            PAGE_WRITE_BUDGET_CAP
        }
    }

    /// Acknowledgement contract of a leased write.
    pub const fn acknowledgement() -> &'static str {
        "leased extent: page-cache write"
    }

    pub(super) fn for_owner(
        &self,
        partition: u32,
    ) -> Result<std::borrow::Cow<'_, Self>, &'static str> {
        if self.owner_identities.is_empty() {
            return Ok(std::borrow::Cow::Borrowed(self));
        }
        let identity = self
            .owner_identities
            .get(&partition)
            .ok_or("missing live NVMe-oF owner initiator identity")?;
        // Copy only scalar settings, not the map of other owners' identities.
        Ok(std::borrow::Cow::Owned(Self {
            host_nqn: identity.host_nqn.clone(),
            host_id: identity.host_id,
            owner_identities: Default::default(),
            max_inflight_requests: self.max_inflight_requests,
            leased_write_window: self.leased_write_window,
            max_inflight_bytes: self.max_inflight_bytes,
            connect_timeout_ms: self.connect_timeout_ms,
            io_timeout_ms: self.io_timeout_ms,
            queue_geometry: self.queue_geometry,
            archive_io_queues: self.archive_io_queues,
            archive_queue_size: self.archive_queue_size,
            archive_read_io_cap: self.archive_read_io_cap,
        }))
    }

    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        self.queue_geometry.validate()?;
        for (partition, identity) in &self.owner_identities {
            if identity.host_id == [0; 16]
                || !identity.host_nqn.starts_with("nqn.")
                || identity.host_nqn.len() > 223
                || !identity
                    .host_nqn
                    .bytes()
                    .all(|b| b.is_ascii_graphic() && b != b',' && b != b'=')
                || self
                    .owner_identities
                    .range(..partition)
                    .any(|(_, previous)| {
                        previous.host_nqn == identity.host_nqn
                            || previous.host_id == identity.host_id
                    })
            {
                return Err("invalid or duplicate live NVMe-oF owner initiator identity");
            }
        }
        if self
            .archive_io_queues
            .is_some_and(|queues| !(1..=MAX_ARCHIVE_IO_QUEUES).contains(&queues))
        {
            return Err("invalid archive I/O queue count");
        }
        if self
            .archive_queue_size
            .is_some_and(|size| !(2..=MAX_ARCHIVE_QUEUE_SIZE).contains(&size))
        {
            return Err("invalid archive queue size");
        }
        if self
            .archive_read_io_cap
            .is_some_and(|cap| !(1..=MAX_ARCHIVE_IO_QUEUES).contains(&cap))
        {
            return Err("invalid archive read I/O cap");
        }
        if self.host_id == [0; 16]
            || !self.host_nqn.starts_with("nqn.")
            || self.host_nqn.len() > 223
            || !self
                .host_nqn
                .bytes()
                .all(|b| b.is_ascii_graphic() && b != b',' && b != b'=')
            || !(1..=32768).contains(&self.max_inflight_requests)
            || self
                .leased_write_window
                .is_some_and(|window| window == 0 || window > self.max_inflight_requests)
            || self.max_inflight_bytes == 0
            || !(1..=300_000).contains(&self.connect_timeout_ms)
            || !(1..=300_000).contains(&self.io_timeout_ms)
        {
            return Err("invalid live NVMe-oF initiator configuration");
        }
        Ok(())
    }
}
