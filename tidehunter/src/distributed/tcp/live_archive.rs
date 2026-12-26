//! Coordinator-side archive open plan: the uniform archive read geometry and
//! the initiator MR/QP budget gate from the live controller pool.
//!
//! CPU queue count is a soft preference; the initiator device MR/QP budget is
//! the only hard, fail-fast gate here. Each owner checks its own device before
//! it exports; the default geometry is chosen to pass that check too. The
//! per-owner reserve is one extra current shard at the write geometry, and the
//! reconnect reserve is one largest-geometry controller. The budget and
//! accounting are the same as the live controller pool: RDMA uses the device
//! limits, TCP has no MR/QP limit.

use std::borrow::Cow;

use crate::distributed::nvmeof::LiveQueueGeometry;
use crate::distributed::nvmeof::live_pool::{
    ControllerBudgetExhausted, ControllerResourceBudget, controller_resources,
};
use crate::distributed::nvmeof::live_storage::FILES_PER_SUBSYSTEM;
use crate::distributed::nvmeof::target_accounting::ArchiveBudget;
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

/// Archive I/O queues an RDMA host takes without `archive_io_queues`, when it
/// has the CPUs: the queue count is the read rate limit of an owner.
const HOST_ARCHIVE_IO_QUEUES: u32 = 16;

/// The count the plan uses when [`HOST_ARCHIVE_IO_QUEUES`] do not fit a device
/// or leave a writer too little room.
const FALLBACK_ARCHIVE_IO_QUEUES: u32 = 8;

/// The WAL subsystems that more archive queues must leave each writer: the one
/// it writes, the one it rolls into while the first stays connected (the
/// current shard and the spare of the budget plan), and one more.
const MIN_WRITER_SUBSYSTEMS: u64 = 3;

/// Up to this count an RDMA archive controller keeps
/// `DEFAULT_ARCHIVE_QUEUE_SIZE`; above it, [`MANY_QUEUES_ARCHIVE_QUEUE_SIZE`].
const DEEP_ARCHIVE_MAX_QUEUES: u32 = 4;

/// Archive queue size above [`DEEP_ARCHIVE_MAX_QUEUES`] queues: 8 x 64 has the
/// tags and the owner memory of 4 x 128.
const MANY_QUEUES_ARCHIVE_QUEUE_SIZE: u32 = 64;

/// The archive read geometry for `read_geometry` and the optional archive
/// overrides. The archive controller serves every sealed generation through
/// one controller. `host_cpus` is `Some` on a transport with an MR/QP budget
/// (RDMA) and `None` otherwise (TCP).
///
/// I/O queues, without `archive_io_queues`: the read geometry's count, on RDMA
/// raised to `min(16, host_cpus)`. `archive_read_io_cap` can only lower it.
///
/// Queue size, without `archive_queue_size`: 128, on RDMA 64 when the count
/// after the cap is above 4.
///
/// The kernel picks the queue from the CPU that submits the read. The open
/// validates explicit values against the target limits.
pub(crate) fn archive_geometry(
    read_geometry: LiveQueueGeometry,
    archive_io_queues: Option<u32>,
    archive_queue_size: Option<u32>,
    configured_cap: Option<u32>,
    host_cpus: Option<usize>,
) -> LiveQueueGeometry {
    let default_io = host_cpus.map_or(read_geometry.io_queues, |cpus| {
        let host_queues = cpus.min(HOST_ARCHIVE_IO_QUEUES as usize) as u32;
        read_geometry.io_queues.max(host_queues)
    });
    let base_io = archive_io_queues.unwrap_or(default_io);
    let io_queues = configured_cap.map_or(base_io, |cap| cap.min(base_io));
    let default_size = if host_cpus.is_some() && io_queues > DEEP_ARCHIVE_MAX_QUEUES {
        MANY_QUEUES_ARCHIVE_QUEUE_SIZE
    } else {
        DEFAULT_ARCHIVE_QUEUE_SIZE
    };
    LiveQueueGeometry {
        io_queues,
        queue_size: archive_queue_size.unwrap_or(default_size),
    }
}

/// The fewest I/O queues a connect of this coordinator takes when it asked for
/// more: those of the plan with [`FALLBACK_ARCHIVE_IO_QUEUES`], and no fewer
/// than the write queues. So a host or a target that grants fewer queues than
/// the default archive geometry asks for still opens. `None` with an explicit
/// `archive_io_queues`: the open gets that count or fails.
pub(crate) fn archive_queue_floor(config: &LiveClientConfig, host_cpus: usize) -> Option<u32> {
    if config.archive_io_queues.is_some() {
        return None;
    }
    let write = config.queue_geometry;
    let fallback = archive_geometry(
        write,
        None,
        None,
        config.archive_read_io_cap,
        Some(host_cpus.min(FALLBACK_ARCHIVE_IO_QUEUES as usize)),
    );
    Some(write.io_queues.max(fallback.io_queues))
}

/// Compute one archive open plan per owner and validate the coordinator's
/// initiator MR/QP inequality with the extra-current and reconnect reserves.
///
/// `budget` is the initiator device budget from the live controller pool:
/// `None` for a transport with no MR/QP limit (TCP), `Some` for RDMA. The
/// budget gate shrinks the queues only as far as the plan needs (see
/// [`geometry_candidates`]), and bounds each writer so that the next open fits.
///
/// `host_cpus` is the CPU count of this host, for the default archive queues
/// (see [`archive_geometry`]). The default count is used only when it passes
/// every owner's check and leaves each writer [`MIN_WRITER_SUBSYSTEMS`], or all
/// that [`FALLBACK_ARCHIVE_IO_QUEUES`] leave it; else the plan is the one of
/// the fallback count. An explicit `archive_io_queues` wins and is left to the
/// owners' check.
///
/// `reports` are in endpoint order. The returned plans are in the same order.
pub(crate) fn plan_archive_open(
    reports: &[FencePrepareReport],
    config: &LiveClientConfig,
    budget: Option<ControllerResourceBudget>,
    host_cpus: usize,
) -> Result<Vec<ArchiveOpenPlan>, ControllerBudgetExhausted> {
    let write_geometry = config.queue_geometry;
    let rdma_cpus = budget.map(|_| host_cpus);
    let geometry_for = |cpus| {
        archive_geometry(
            write_geometry,
            config.archive_io_queues,
            config.archive_queue_size,
            config.archive_read_io_cap,
            cpus,
        )
    };
    let base_geometry = geometry_for(rdma_cpus);
    // Differs from the base only when the default takes more than the fallback
    // count.
    let fallback_geometry =
        geometry_for(rdma_cpus.map(|cpus| cpus.min(FALLBACK_ARCHIVE_IO_QUEUES as usize)));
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
    let candidates = geometry_candidates(write_geometry, fallback_geometry);
    let smallest = candidates[candidates.len() - 1];
    let cap = reopenable_subsystems(reports, smallest, budget);
    let plan_at = |(write, archive)| {
        let mut plans =
            plan_archive_open_with_geometry(reports, &shard_counts, write, archive, budget)?;
        for plan in &mut plans {
            plan.writer_subsystems = plan.writer_subsystems.min(cap);
        }
        Ok(plans)
    };
    let owners_take = |(write, archive)| {
        config.archive_io_queues.is_some() || owners_fit(reports, &shard_counts, write, archive)
    };
    let fitting = candidates.iter().find_map(|&geometry| {
        let plans = owners_take(geometry).then(|| plan_at(geometry).ok())??;
        Some((geometry, plans))
    });
    // The smallest geometry uses the least: when it does not fit, none does.
    // An owner that cannot take even that one refuses it with its own limits.
    let (mut chosen, mut plans) = match fitting {
        Some(found) => found,
        None => (smallest, plan_at(smallest)?),
    };
    let mut reason = Cow::Borrowed("the queues do not fit every device");
    let preferred = (write_geometry, base_geometry);
    if base_geometry != fallback_geometry
        && owners_take(preferred)
        && let Ok(more) = plan_at(preferred)
    {
        let room =
            |plans: &[ArchiveOpenPlan]| plans.first().map_or(0, |plan| plan.writer_subsystems);
        let left = room(&more);
        if left >= room(&plans).min(MIN_WRITER_SUBSYSTEMS) {
            (chosen, plans) = (preferred, more);
        } else {
            reason = Cow::Owned(format!(
                "{} archive queues would leave a writer {left} WAL subsystems",
                base_geometry.io_queues
            ));
        }
    }
    if chosen != preferred {
        let (write, archive) = chosen;
        eprintln!(
            "live archive budget gate reduced the queues ({reason}; max_mr={} max_qp={}): write {write_geometry:?} -> {write:?}, archive {base_geometry:?} -> {archive:?}",
            budget.max_mr, budget.max_qp,
        );
    }
    Ok(plans)
}

/// Whether every owner takes the geometry on its own device, which can be
/// smaller than the initiator's: the check the owner runs before it exports.
fn owners_fit(
    reports: &[FencePrepareReport],
    shard_counts: &[u32],
    write_geometry: LiveQueueGeometry,
    archive_geometry: LiveQueueGeometry,
) -> bool {
    reports
        .iter()
        .zip(shard_counts)
        .all(|(report, &archive_shards)| {
            let owner = ArchiveBudget {
                max_mr: report.max_mr,
                max_qp: report.max_qp,
                reserve_mr: 0,
                reserve_qp: 0,
            };
            owner
                .validate_archive(
                    u64::from(report.current_controllers),
                    write_geometry,
                    u64::from(archive_shards),
                    archive_geometry,
                )
                .is_ok()
        })
}

/// The smallest queue depth the kernel takes for a fabrics controller.
const MIN_QUEUE_SIZE: u32 = 16;

/// The gate shallows the archive queues to this size before it takes queues
/// away: the queue count limits the read rate.
const DEPTH_STEP_QUEUE_SIZE: u32 = 32;

/// Write and archive geometries to plan with, the configured ones first:
/// shallower archive queues down to [`DEPTH_STEP_QUEUE_SIZE`], then fewer
/// archive I/O queues,
/// then shallower archive queues, then fewer and shallower queues of the
/// current controllers.
fn geometry_candidates(
    write: LiveQueueGeometry,
    base: LiveQueueGeometry,
) -> Vec<(LiveQueueGeometry, LiveQueueGeometry)> {
    let shallower = |geometry: &mut LiveQueueGeometry| {
        let next = (geometry.queue_size / 2).max(MIN_QUEUE_SIZE);
        std::mem::replace(&mut geometry.queue_size, next) > next
    };
    let mut candidates = vec![(write, base)];
    let mut archive = base;
    while archive.queue_size > DEPTH_STEP_QUEUE_SIZE {
        archive.queue_size = (archive.queue_size / 2).max(DEPTH_STEP_QUEUE_SIZE);
        candidates.push((write, archive));
    }
    for io_queues in (1..base.io_queues).rev() {
        archive.io_queues = io_queues;
        candidates.push((write, archive));
    }
    while shallower(&mut archive) {
        candidates.push((write, archive));
    }
    let mut current = write;
    for io_queues in (1..write.io_queues).rev() {
        current.io_queues = io_queues;
        candidates.push((current, archive));
    }
    while shallower(&mut current) {
        candidates.push((current, archive));
    }
    candidates
}

/// Subsystems each owner may write so that the next open still fits at the
/// `smallest` geometry with every one of them archived.
fn reopenable_subsystems(
    reports: &[FencePrepareReport],
    smallest: (LiveQueueGeometry, LiveQueueGeometry),
    budget: ControllerResourceBudget,
) -> u64 {
    let (write_mr, write_qp) = controller_resources(smallest.0);
    let (archive_mr, archive_qp) = controller_resources(smallest.1);
    let owners = reports.len().max(1) as u64;
    // Today's archive, with one more shard per owner for a partly filled one.
    let archived = reports
        .iter()
        .map(|report| report.archive_owner_files.div_ceil(FILES_PER_SUBSYSTEM) + 1)
        .fold(0, u64::saturating_add);
    let per_owner = |max: u64, write: u64, archive: u64| {
        // The reconnect reserve, and a current controller and spare per owner.
        let fixed = write.max(archive) + owners * 2 * write;
        max.saturating_sub(fixed.saturating_add(archived.saturating_mul(archive)))
            / (owners * archive)
    };
    per_owner(budget.max_mr, write_mr, archive_mr).min(per_owner(
        budget.max_qp,
        write_qp,
        archive_qp,
    ))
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
    // Controllers of earlier generations are not charged: the open retired
    // this host's intents before this plan, and the owner disables their
    // subsystems before any new connect.
    let reconn_mr = write_mr.max(archive_mr);
    let reconn_qp = write_qp.max(archive_qp);
    let mut used_mr = reconn_mr;
    let mut used_qp = reconn_qp;
    let mut plans = Vec::with_capacity(reports.len());
    for (report, &archive_shards) in reports.iter().zip(shard_counts) {
        let current = u64::from(report.current_controllers);
        used_mr = used_mr
            .saturating_add(current.saturating_add(1).saturating_mul(write_mr))
            .saturating_add(u64::from(archive_shards).saturating_mul(archive_mr));
        used_qp = used_qp
            .saturating_add(current.saturating_add(1).saturating_mul(write_qp))
            .saturating_add(u64::from(archive_shards).saturating_mul(archive_qp));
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
