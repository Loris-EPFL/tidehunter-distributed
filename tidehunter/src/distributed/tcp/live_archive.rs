//! Coordinator-side archive open plan: the uniform archive read geometry and
//! the initiator MR/QP budget gate from the live controller pool.
//!
//! CPU queue count is a soft preference; the initiator device MR/QP budget is
//! the only hard, fail-fast gate. The per-owner reserve is one extra current
//! shard at the write geometry, and the reconnect reserve is one
//! largest-geometry controller. The budget and accounting are the same as the
//! live controller pool: RDMA uses the device limits, TCP has no MR/QP limit.

use crate::distributed::nvmeof::LiveQueueGeometry;
use crate::distributed::nvmeof::live_pool::{
    ControllerBudgetExhausted, ControllerResourceBudget, controller_resources,
};
use crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM;
use crate::distributed::tcp::live_client::{DEFAULT_ARCHIVE_QUEUE_SIZE, LiveClientConfig};
use crate::distributed::tcp::live_wire::FencePrepareReport;

/// Per-owner archive open plan sent to `OpenLiveArchive`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ArchiveOpenPlan {
    pub geometry: LiveQueueGeometry,
    pub archive_shards: u32,
    pub write_geometry: LiveQueueGeometry,
    /// WAL subsystems each owner's writer can connect within the device
    /// budget; `u64::MAX` without one.
    pub writer_subsystems: u64,
}

/// The archive read geometry for `read_geometry` and the optional archive
/// overrides. The archive controller serves every sealed generation through
/// one controller, so its I/O queue count defaults to the base read geometry
/// unless `archive_io_queues` sets it explicitly. Its queue size defaults to
/// `DEFAULT_ARCHIVE_QUEUE_SIZE` (128) unless `archive_queue_size` sets it.
/// Lanes above the archive queue count share archive queues round-robin.
/// `archive_read_io_cap` can only lower the count. The open validates explicit
/// values against the target limits.
pub(crate) fn archive_geometry(
    read_geometry: LiveQueueGeometry,
    archive_io_queues: Option<u32>,
    archive_queue_size: Option<u32>,
    configured_cap: Option<u32>,
) -> LiveQueueGeometry {
    let base_io = archive_io_queues.unwrap_or(read_geometry.io_queues);
    let io_queues = configured_cap.map_or(base_io, |cap| cap.min(base_io));
    LiveQueueGeometry {
        io_queues,
        queue_size: archive_queue_size.unwrap_or(DEFAULT_ARCHIVE_QUEUE_SIZE),
        poll_queues: read_geometry.poll_queues,
    }
}

/// Compute one archive open plan per owner and validate the coordinator's
/// initiator MR/QP inequality with the extra-current and reconnect reserves.
///
/// `budget` is the initiator device budget from the live controller pool:
/// `None` for a transport with no MR/QP limit (TCP), `Some` for RDMA. The
/// budget gate reduces `io_a` only when the base geometry does not fit.
///
/// `reports` are in endpoint order. The returned plans are in the same order.
pub(crate) fn plan_archive_open(
    reports: &[FencePrepareReport],
    config: &LiveClientConfig,
    budget: Option<ControllerResourceBudget>,
) -> Result<Vec<ArchiveOpenPlan>, ControllerBudgetExhausted> {
    let write_geometry = config.queue_geometry;
    let base_geometry = archive_geometry(
        write_geometry,
        config.archive_io_queues,
        config.archive_queue_size,
        config.archive_read_io_cap,
    );
    let mut shard_counts = Vec::with_capacity(reports.len());
    for report in reports {
        let archive_shards = u32::try_from(
            report.archive_owner_files.div_ceil(FILES_PER_SUBSYSTEM),
        )
        .map_err(|_| ControllerBudgetExhausted {
            geometry: base_geometry,
            used: (0, 0),
            requested: (0, 0),
            budget: budget.unwrap_or(ControllerResourceBudget {
                max_mr: u64::MAX,
                max_qp: u64::MAX,
            }),
        })?;
        shard_counts.push(archive_shards);
    }
    let Some(budget) = budget else {
        return Ok(reports
            .iter()
            .zip(&shard_counts)
            .map(|(_, &archive_shards)| ArchiveOpenPlan {
                geometry: base_geometry,
                archive_shards,
                write_geometry,
                writer_subsystems: u64::MAX,
            })
            .collect());
    };
    let mut last_error = None;
    for io_queues in (1..=base_geometry.io_queues).rev() {
        let geometry = LiveQueueGeometry {
            io_queues,
            ..base_geometry
        };
        match plan_archive_open_with_geometry(
            reports,
            &shard_counts,
            write_geometry,
            geometry,
            budget,
        ) {
            Ok(plans) => {
                if geometry.io_queues < base_geometry.io_queues {
                    eprintln!(
                        "live archive budget gate reduced io_queues from {} to {} (max_mr={} max_qp={})",
                        base_geometry.io_queues, geometry.io_queues, budget.max_mr, budget.max_qp,
                    );
                }
                return Ok(plans);
            }
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or(ControllerBudgetExhausted {
        geometry: base_geometry,
        used: (0, 0),
        requested: (0, 0),
        budget,
    }))
}

fn plan_archive_open_with_geometry(
    reports: &[FencePrepareReport],
    shard_counts: &[u32],
    write_geometry: LiveQueueGeometry,
    archive_geometry: LiveQueueGeometry,
    budget: ControllerResourceBudget,
) -> Result<Vec<ArchiveOpenPlan>, ControllerBudgetExhausted> {
    let (write_mr, write_qp) = controller_resources(write_geometry);
    let (archive_mr, archive_qp) = controller_resources(archive_geometry);
    // The residual old attached controllers are charged conservatively at the
    // largest of the write and archive geometries, matching the owner bound.
    let old_geometry = LiveQueueGeometry {
        io_queues: write_geometry.io_queues.max(archive_geometry.io_queues),
        poll_queues: write_geometry.poll_queues.max(archive_geometry.poll_queues),
        queue_size: write_geometry.queue_size.max(archive_geometry.queue_size),
    };
    let (old_mr, old_qp) = controller_resources(old_geometry);
    let reconn_mr = write_mr.max(archive_mr);
    let reconn_qp = write_qp.max(archive_qp);
    let mut used_mr = reconn_mr;
    let mut used_qp = reconn_qp;
    let mut plans = Vec::with_capacity(reports.len());
    for (report, &archive_shards) in reports.iter().zip(shard_counts) {
        let current = u64::from(report.current_controllers);
        let old = u64::from(report.old_attached_controllers);
        used_mr = used_mr
            .saturating_add(current.saturating_add(1).saturating_mul(write_mr))
            .saturating_add(u64::from(archive_shards).saturating_mul(archive_mr))
            .saturating_add(old.saturating_mul(old_mr));
        used_qp = used_qp
            .saturating_add(current.saturating_add(1).saturating_mul(write_qp))
            .saturating_add(u64::from(archive_shards).saturating_mul(archive_qp))
            .saturating_add(old.saturating_mul(old_qp));
        plans.push(ArchiveOpenPlan {
            geometry: archive_geometry,
            archive_shards,
            write_geometry,
            writer_subsystems: 0,
        });
    }
    if used_mr > budget.max_mr || used_qp > budget.max_qp {
        return Err(ControllerBudgetExhausted {
            geometry: archive_geometry,
            used: (used_mr, used_qp),
            requested: (archive_mr, archive_qp),
            budget,
        });
    }
    // The writer keeps every subsystem controller it connects. Each owner has
    // its planned current ones and spare, and an even share of the rest.
    let free = ((budget.max_mr - used_mr) / write_mr).min((budget.max_qp - used_qp) / write_qp);
    let planned = reports
        .iter()
        .map(|report| u64::from(report.current_controllers) + 1)
        .min()
        .unwrap_or(0);
    let writer_subsystems = planned + free / reports.len().max(1) as u64;
    for plan in &mut plans {
        plan.writer_subsystems = writer_subsystems;
    }
    Ok(plans)
}

#[cfg(test)]
#[path = "live_archive_tests.rs"]
mod tests;
