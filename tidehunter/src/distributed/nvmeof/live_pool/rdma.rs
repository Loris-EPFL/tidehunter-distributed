//! RDMA device MR/QP budget for the live controller pool.
//!
//! Every NVMe/RDMA queue owns one MR pool of `queue_size` entries, and every
//! controller has one admin queue plus its I/O and poll queues. The driver's
//! device-wide `max_mr` and `max_qp` limits are therefore the binding resource
//! limits for a host's live controllers. We read them lazily on the first RDMA
//! acquire (TCP pools never probe), cache the result, and reserve one QP for
//! the device's base state.

use crate::distributed::nvmeof::LiveQueueGeometry;
use std::io;
use std::process::Command;

/// irdma0 reports max_mr=16383 on the target hosts. The capability is the MR
/// limit used by the controller queues; no extra MR reserve is subtracted.
pub(crate) const RDMA_MR_RESERVE: u64 = 0;
/// One QP is left outside the pool for the device/port base state; irdma0
/// reports max_qp=2044, so 2043 QPs are available to controller queues.
pub(crate) const RDMA_QP_RESERVE: u64 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ControllerResourceBudget {
    pub(crate) max_mr: u64,
    pub(crate) max_qp: u64,
}

impl ControllerResourceBudget {
    pub(crate) fn from_device(max_mr: u64, max_qp: u64) -> Self {
        Self {
            max_mr: max_mr.saturating_sub(RDMA_MR_RESERVE),
            max_qp: max_qp.saturating_sub(RDMA_QP_RESERVE),
        }
    }

    /// Maximum controllers of `geometry` this device budget can hold, bounded
    /// by both the MR and QP limits. The admin queue is part of each
    /// controller's cost.
    pub(crate) fn max_controllers(self, geometry: LiveQueueGeometry) -> u64 {
        let (mr, qp) = controller_resources(geometry);
        if mr == 0 || qp == 0 {
            return 0;
        }
        (self.max_mr / mr).min(self.max_qp / qp)
    }
}

/// `(MRs, QPs)` one controller consumes for `geometry`: one admin queue plus
/// every I/O and poll queue, each with an MR pool of `queue_size` entries.
pub(crate) fn controller_resources(geometry: LiveQueueGeometry) -> (u64, u64) {
    let queues = u64::from(geometry.io_queues) + u64::from(geometry.poll_queues) + 1;
    (
        queues.saturating_mul(u64::from(geometry.queue_size)),
        queues,
    )
}

fn parse_number(value: &str) -> Option<u64> {
    let value = value.trim();
    if let Some(hex) = value.strip_prefix("0x") {
        u64::from_str_radix(hex, 16).ok()
    } else {
        value.parse().ok()
    }
}

/// Parse the `hca_id`/`max_mr`/`max_qp` fields of `ibv_devinfo -v`, taking the
/// minimum device capacity so a multi-device host is bounded by its weakest
/// HCA. Unknown devices without either capability are an error rather than
/// silently disabling the bound.
pub(crate) fn parse_ibv_devinfo_limits(raw: &str) -> io::Result<Option<(u64, u64)>> {
    let mut devices: Vec<(Option<u64>, Option<u64>)> = Vec::new();
    for line in raw.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("hca_id:") {
            let name = rest.trim();
            if name.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "ibv_devinfo reported an empty hca_id",
                ));
            }
            devices.push((None, None));
            continue;
        }
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let slot = devices.last_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "ibv_devinfo capability appeared before hca_id",
            )
        })?;
        match key.trim() {
            "max_mr" => {
                slot.0 = Some(parse_number(value).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid ibv_devinfo max_mr")
                })?)
            }
            "max_qp" => {
                slot.1 = Some(parse_number(value).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid ibv_devinfo max_qp")
                })?)
            }
            _ => {}
        }
    }
    if devices.is_empty() {
        return Ok(None);
    }
    let mut limits: Option<(u64, u64)> = None;
    for (index, (mr, qp)) in devices.into_iter().enumerate() {
        let (mr, qp) = match (mr, qp) {
            (Some(mr), Some(qp)) => (mr, qp),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("ibv_devinfo device {index} lacks max_mr/max_qp"),
                ));
            }
        };
        limits = Some(match limits {
            Some((old_mr, old_qp)) => (old_mr.min(mr), old_qp.min(qp)),
            None => (mr, qp),
        });
    }
    Ok(limits)
}

/// Read the local RDMA device capabilities at open. Hosts without an RDMA
/// device (NVMe/TCP, fixture tests) have no MR/QP budget. When a device exists
/// but `ibv_devinfo` cannot be read we fail the open instead of silently
/// returning to the unbounded pool.
pub(crate) fn probe_rdma_budget() -> io::Result<Option<ControllerResourceBudget>> {
    match std::fs::read_dir("/sys/class/infiniband") {
        Ok(entries) => {
            let mut any = false;
            for entry in entries {
                entry.map_err(|error| {
                    io::Error::new(error.kind(), format!("read RDMA device list: {error}"))
                })?;
                any = true;
            }
            if !any {
                return Ok(None);
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(io::Error::new(
                error.kind(),
                format!("read /sys/class/infiniband: {error}"),
            ));
        }
    }
    let output = Command::new("ibv_devinfo")
        .arg("-v")
        .output()
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("run ibv_devinfo -v for the RDMA controller budget: {error}"),
            )
        })?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "ibv_devinfo -v failed with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let raw = String::from_utf8(output.stdout).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("ibv_devinfo output is not UTF-8: {error}"),
        )
    })?;
    let Some((max_mr, max_qp)) = parse_ibv_devinfo_limits(&raw)? else {
        return Ok(None);
    };
    Ok(Some(ControllerResourceBudget::from_device(max_mr, max_qp)))
}

#[cfg(test)]
mod tests;
