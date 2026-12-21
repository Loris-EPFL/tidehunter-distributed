//! Recorded target RDMA queue accounting for the live controller budget.
//!
//! Every NVMe/RDMA queue owns one MR pool of `queue_size` entries, and every
//! controller has one admin queue plus its I/O and poll queues. The target
//! device limits are the hard, fail-fast gate for the archive open; CPU queue
//! count is only a soft preference.

use super::LiveQueueGeometry;
use std::fmt;

/// One recorded target RDMA measurement row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TargetQueueRow {
    pub geometry: LiveQueueGeometry,
    pub mr: u64,
    pub qp: u64,
}

/// Checked-in target accounting fixture for the irdma0 target hosts. The
/// measured deltas are the per-controller queue cost: one admin queue plus
/// every I/O and poll queue, each with an MR pool of `queue_size` entries.
pub struct TargetQueueAccounting {
    pub max_mr: u64,
    pub max_qp: u64,
    pub reserve_mr: u64,
    pub reserve_qp: u64,
}

impl TargetQueueAccounting {
    pub const IRDMA: Self = Self {
        max_mr: 16383,
        max_qp: 2044,
        reserve_mr: 0,
        reserve_qp: 1,
    };
}

pub const TARGET_QUEUE_ACCOUNTING: &[TargetQueueRow] = &[
    TargetQueueRow {
        geometry: LiveQueueGeometry {
            io_queues: 4,
            queue_size: 128,
            poll_queues: 0,
        },
        mr: 640,
        qp: 5,
    },
    TargetQueueRow {
        geometry: LiveQueueGeometry {
            io_queues: 4,
            queue_size: 64,
            poll_queues: 0,
        },
        mr: 320,
        qp: 5,
    },
    TargetQueueRow {
        geometry: LiveQueueGeometry {
            io_queues: 4,
            queue_size: 128,
            poll_queues: 1,
        },
        mr: 768,
        qp: 6,
    },
    TargetQueueRow {
        geometry: LiveQueueGeometry {
            io_queues: 3,
            queue_size: 32,
            poll_queues: 0,
        },
        mr: 128,
        qp: 4,
    },
    TargetQueueRow {
        geometry: LiveQueueGeometry {
            io_queues: 2,
            queue_size: 32,
            poll_queues: 1,
        },
        mr: 128,
        qp: 4,
    },
];

/// `(MRs, QPs)` one controller consumes for `geometry`. The recorded target
/// rows are the runtime source of truth; a geometry outside the table
/// extrapolates from the recorded per-queue cost (one admin queue plus every
/// I/O and poll queue, each with an MR pool of `queue_size` entries).
pub fn controller_resources(geometry: LiveQueueGeometry) -> (u64, u64) {
    if let Some(row) = TARGET_QUEUE_ACCOUNTING
        .iter()
        .find(|row| row.geometry == geometry)
    {
        return (row.mr, row.qp);
    }
    let queues = u64::from(geometry.io_queues)
        .saturating_add(u64::from(geometry.poll_queues))
        .saturating_add(1);
    (
        queues.saturating_mul(u64::from(geometry.queue_size)),
        queues,
    )
}

/// Injectable owner archive budget: the target NIC limits and the device
/// reserves. The default is the recorded irdma0 target accounting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArchiveBudget {
    pub max_mr: u64,
    pub max_qp: u64,
    pub reserve_mr: u64,
    pub reserve_qp: u64,
}

impl Default for ArchiveBudget {
    fn default() -> Self {
        let accounting = TargetQueueAccounting::IRDMA;
        Self {
            max_mr: accounting.max_mr,
            max_qp: accounting.max_qp,
            reserve_mr: accounting.reserve_mr,
            reserve_qp: accounting.reserve_qp,
        }
    }
}

/// Typed refusal when the owner archive geometry does not fit the target
/// MR/QP budget. Returned before any archive configfs object is created.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControllerBudgetExhausted {
    pub geometry: LiveQueueGeometry,
    pub archive_paths: u64,
    pub used_mr: u64,
    pub used_qp: u64,
    pub requested_mr: u64,
    pub requested_qp: u64,
    pub max_mr: u64,
    pub max_qp: u64,
}

impl fmt::Display for ControllerBudgetExhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "controller budget exhausted: archive geometry {io}/{poll}/{size} x {paths} paths needs \
             {requested_mr} MRs and {requested_qp} QPs; owner uses {used_mr}/{used_qp}; \
             bound is {max_mr} MRs and {max_qp} QPs",
            io = self.geometry.io_queues,
            poll = self.geometry.poll_queues,
            size = self.geometry.queue_size,
            paths = self.archive_paths,
            requested_mr = self.requested_mr,
            requested_qp = self.requested_qp,
            used_mr = self.used_mr,
            used_qp = self.used_qp,
            max_mr = self.max_mr,
            max_qp = self.max_qp,
        )
    }
}

impl std::error::Error for ControllerBudgetExhausted {}

impl ArchiveBudget {
    /// Validate the per-owner archive inequality before any archive configfs
    /// object is created. `current_shards` is the current-generation shard
    /// count at `write_geometry`; one extra current shard is reserved. The
    /// reconnect reserve is one largest-geometry controller.
    // The archive budget inequality has one input per geometry and reserve;
    // grouping them into a struct would only rename the same fields.
    #[allow(clippy::too_many_arguments)]
    pub fn validate_archive(
        self,
        current_shards: u64,
        write_geometry: LiveQueueGeometry,
        archive_shards: u64,
        archive_geometry: LiveQueueGeometry,
        archive_paths: u64,
        old_attached: u64,
        old_geometry: LiveQueueGeometry,
    ) -> Result<(), ControllerBudgetExhausted> {
        let (write_mr, write_qp) = controller_resources(write_geometry);
        let (archive_mr, archive_qp) = controller_resources(archive_geometry);
        let (old_mr, old_qp) = controller_resources(old_geometry);
        let reconn_mr = write_mr.max(archive_mr);
        let reconn_qp = write_qp.max(archive_qp);
        let archive_controllers = archive_shards.saturating_mul(archive_paths);
        let used_mr = current_shards
            .saturating_add(1)
            .saturating_mul(write_mr)
            .saturating_add(archive_controllers.saturating_mul(archive_mr))
            .saturating_add(old_attached.saturating_mul(old_mr))
            .saturating_add(reconn_mr);
        let used_qp = current_shards
            .saturating_add(1)
            .saturating_mul(write_qp)
            .saturating_add(archive_controllers.saturating_mul(archive_qp))
            .saturating_add(old_attached.saturating_mul(old_qp))
            .saturating_add(reconn_qp);
        let max_mr = self.max_mr.saturating_sub(self.reserve_mr);
        let max_qp = self.max_qp.saturating_sub(self.reserve_qp);
        if used_mr > max_mr || used_qp > max_qp {
            return Err(ControllerBudgetExhausted {
                geometry: archive_geometry,
                archive_paths,
                used_mr,
                used_qp,
                requested_mr: archive_mr,
                requested_qp: archive_qp,
                max_mr,
                max_qp,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
