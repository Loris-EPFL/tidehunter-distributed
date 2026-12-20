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
use crate::distributed::nvmeof::live_storage::archive_shard_count;
use crate::distributed::tcp::live_client::{DEFAULT_ARCHIVE_QUEUE_SIZE, LiveClientConfig};
use crate::distributed::tcp::live_wire::FencePrepareReport;

/// Per-owner archive open plan sent to `OpenLiveArchive`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ArchiveOpenPlan {
    pub geometry: LiveQueueGeometry,
    pub archive_shard_count: u32,
    pub archive_shards: Option<u32>,
    pub write_geometry: LiveQueueGeometry,
}

/// The archive read geometry for `read_geometry` and the optional archive
/// overrides. Each archive shard controller serves its retained files through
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

/// Balanced round-robin lane-to-queue mapping: lane `lane` uses queue
/// `lane % queues`. With `queues == lanes` each lane owns one queue; with
/// fewer queues the counts differ by at most one.
pub(crate) fn lane_queue(lane: usize, queues: usize) -> usize {
    debug_assert!(queues > 0, "lane mapping needs at least one queue");
    lane % queues
}

/// Choose the CPU for `lane`: the first CPU of the archive queue that also
/// belongs to the balanced current queue, else the first CPU of the archive
/// queue. The archive queue is `lane % archive_queues.len()` and the current
/// queue is `lane % current_queues.len()`.
pub(crate) fn lane_cpu(
    lane: usize,
    archive_queues: &[Vec<usize>],
    current_queues: &[Vec<usize>],
) -> Option<usize> {
    let archive_queue = lane_queue(lane, archive_queues.len());
    let current_queue = lane_queue(lane, current_queues.len());
    let archive_cpus = archive_queues.get(archive_queue)?;
    let current_cpus = current_queues.get(current_queue)?;
    archive_cpus
        .iter()
        .find(|cpu| current_cpus.contains(cpu))
        .or_else(|| archive_cpus.first())
        .copied()
}

/// Compute the per-lane CPU table for one owner from the sysfs queue CPU
/// lists. `archive_queues` is `None` when the database has no archive shards
/// or its archive queue CPU list is not readable; the current controller is
/// then used alone.
pub(crate) fn lane_pin_cpus(
    read_lanes: usize,
    archive_queues: Option<&[Vec<usize>]>,
    current_queues: Option<&[Vec<usize>]>,
) -> Vec<Option<usize>> {
    (0..read_lanes)
        .map(|lane| match (archive_queues, current_queues) {
            (Some(archive), Some(current)) => lane_cpu(lane, archive, current),
            (Some(archive), None) => lane_cpu(lane, archive, archive),
            (None, Some(current)) => lane_cpu(lane, current, current),
            (None, None) => None,
        })
        .collect()
}

/// Log the final lane -> CPU -> (archive queue, current queue) map once at
/// open. `archive_queues` and `current_queues` are the per-queue CPU lists
/// from sysfs; the queue indices include poll queues, matching `lane_cpu`.
/// `None` logs the CPU as unknown.
pub(crate) fn log_lane_map(
    read_lanes: usize,
    archive_queues: Option<&[Vec<usize>]>,
    current_queues: Option<&[Vec<usize>]>,
) {
    if archive_queues.is_none() && current_queues.is_none() {
        for lane in 0..read_lanes {
            eprintln!(
                "live read lane map: lane={lane} cpu=unknown archive_queue=unknown current_queue=unknown"
            );
        }
        return;
    }
    for lane in 0..read_lanes {
        let archive_queue = archive_queues.map(|queues| lane_queue(lane, queues.len()));
        let current_queue = current_queues.map(|queues| lane_queue(lane, queues.len()));
        let cpu = match (archive_queues, current_queues) {
            (Some(archive), Some(current)) => lane_cpu(lane, archive, current),
            (Some(archive), None) => lane_cpu(lane, archive, archive),
            (None, Some(current)) => lane_cpu(lane, current, current),
            (None, None) => None,
        };
        eprintln!(
            "live read lane map: lane={lane} cpu={} archive_queue={} current_queue={}",
            cpu.map_or_else(|| "unknown".to_string(), |cpu| cpu.to_string()),
            archive_queue.map_or_else(|| "none".to_string(), |queue| queue.to_string()),
            current_queue.map_or_else(|| "none".to_string(), |queue| queue.to_string()),
        );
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
/// `pool_used` is the live controller pool's current `(MR, QP)` usage; the
/// gate counts it as old controllers so it is never less conservative than
/// the pool.
pub(crate) fn plan_archive_open(
    reports: &[FencePrepareReport],
    config: &LiveClientConfig,
    budget: Option<ControllerResourceBudget>,
    pool_used: (u64, u64),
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
        let shard_count = u32::try_from(archive_shard_count(
            report.archive_owner_files,
            config.archive_shards,
        ))
        .map_err(|_| ControllerBudgetExhausted {
            geometry: base_geometry,
            used: (0, 0),
            requested: (0, 0),
            budget: budget.unwrap_or(ControllerResourceBudget {
                max_mr: u64::MAX,
                max_qp: u64::MAX,
            }),
        })?;
        shard_counts.push(shard_count);
    }
    let Some(budget) = budget else {
        return Ok(reports
            .iter()
            .zip(&shard_counts)
            .map(|(_, &archive_shard_count)| ArchiveOpenPlan {
                geometry: base_geometry,
                archive_shard_count,
                archive_shards: config.archive_shards,
                write_geometry,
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
            config.archive_shards,
            write_geometry,
            geometry,
            budget,
            pool_used,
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
    archive_shards: Option<u32>,
    write_geometry: LiveQueueGeometry,
    archive_geometry: LiveQueueGeometry,
    budget: ControllerResourceBudget,
    pool_used: (u64, u64),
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
    let mut new_mr = 0u64;
    let mut new_qp = 0u64;
    let mut old_mr_total = 0u64;
    let mut old_qp_total = 0u64;
    let mut plans = Vec::with_capacity(reports.len());
    for (report, &archive_shard_count) in reports.iter().zip(shard_counts) {
        let current = u64::from(report.current_controllers);
        let old = u64::from(report.old_attached_controllers);
        new_mr = new_mr
            .saturating_add(current.saturating_add(1).saturating_mul(write_mr))
            .saturating_add(u64::from(archive_shard_count).saturating_mul(archive_mr));
        new_qp = new_qp
            .saturating_add(current.saturating_add(1).saturating_mul(write_qp))
            .saturating_add(u64::from(archive_shard_count).saturating_mul(archive_qp));
        old_mr_total = old_mr_total.saturating_add(old.saturating_mul(old_mr));
        old_qp_total = old_qp_total.saturating_add(old.saturating_mul(old_qp));
        plans.push(ArchiveOpenPlan {
            geometry: archive_geometry,
            archive_shard_count,
            archive_shards,
            write_geometry,
        });
    }
    // The pool can hold controllers that the owner's live bindings no longer
    // name (for example previous-epoch archive shards). Count the larger of
    // the owner-reported old controllers and the pool's current usage.
    let old_mr_total = old_mr_total.max(pool_used.0);
    let old_qp_total = old_qp_total.max(pool_used.1);
    let used_mr = reconn_mr
        .saturating_add(new_mr)
        .saturating_add(old_mr_total);
    let used_qp = reconn_qp
        .saturating_add(new_qp)
        .saturating_add(old_qp_total);
    if used_mr > budget.max_mr || used_qp > budget.max_qp {
        return Err(ControllerBudgetExhausted {
            geometry: archive_geometry,
            used: (used_mr, used_qp),
            requested: (archive_mr, archive_qp),
            budget,
        });
    }
    Ok(plans)
}

#[cfg(test)]
#[path = "live_archive_tests.rs"]
mod tests;
