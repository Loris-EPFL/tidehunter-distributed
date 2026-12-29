//! RDMA device MR/QP budget for the live controller pool.
//!
//! Every NVMe/RDMA queue owns one MR pool of `queue_size` entries, and every
//! controller has one admin queue plus its I/O and poll queues. The driver's
//! device-wide `max_mr` and `max_qp` limits are therefore the binding resource
//! limits for a host's live controllers. The coordinator reads them on its
//! first RDMA acquire (TCP pools never probe) and an owner at its start; both
//! reserve one QP for the device's base state.

use crate::distributed::nvmeof::LiveQueueGeometry;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::path::Path;
use std::process::Command;

/// The capability is the MR limit used by the controller queues; no extra MR
/// reserve is subtracted.
pub(crate) const RDMA_MR_RESERVE: u64 = 0;
/// One QP is left outside the pool for the device/port base state.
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

    /// Whether `(MRs, QPs)` stay within the budget.
    pub(crate) fn fits(self, (mr, qp): (u64, u64)) -> bool {
        mr <= self.max_mr && qp <= self.max_qp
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

/// The saturating sum of two `(MRs, QPs)` amounts.
pub(crate) fn add_resources((mr, qp): (u64, u64), (add_mr, add_qp): (u64, u64)) -> (u64, u64) {
    (mr.saturating_add(add_mr), qp.saturating_add(add_qp))
}

/// `(MRs, QPs)` one controller consumes for `geometry`: one admin queue plus
/// every I/O queue, each with an MR pool of `queue_size` entries.
pub(crate) fn controller_resources(geometry: LiveQueueGeometry) -> (u64, u64) {
    let queues = u64::from(geometry.io_queues) + 1;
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

/// Parse the `hca_id`/`max_mr`/`max_qp` fields of `ibv_devinfo -v` and take the
/// smallest capacity of the devices named in `serving`, or of every device when
/// `serving` names none of them. Unknown devices without either capability are
/// an error rather than silently disabling the bound.
pub(crate) fn parse_ibv_devinfo_limits(
    raw: &str,
    serving: &[String],
) -> io::Result<Option<(u64, u64)>> {
    let mut devices: Vec<(&str, Option<u64>, Option<u64>)> = Vec::new();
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
            devices.push((name, None, None));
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
                slot.1 = Some(parse_number(value).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid ibv_devinfo max_mr")
                })?)
            }
            "max_qp" => {
                slot.2 = Some(parse_number(value).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid ibv_devinfo max_qp")
                })?)
            }
            _ => {}
        }
    }
    let named = devices
        .iter()
        .any(|(name, ..)| serving.iter().any(|known| known == name));
    let mut limits: Option<(u64, u64)> = None;
    for (name, mr, qp) in devices {
        if named && !serving.iter().any(|known| known == name) {
            continue;
        }
        let (mr, qp) = match (mr, qp) {
            (Some(mr), Some(qp)) => (mr, qp),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("ibv_devinfo device {name} lacks max_mr/max_qp"),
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

/// The local address a connection to `peer` leaves from, whose device serves
/// it. Sends nothing.
pub(crate) fn local_address_to(peer: (&str, u16)) -> Option<IpAddr> {
    let peer = peer.to_socket_addrs().ok()?.next()?;
    let any: SocketAddr = if peer.is_ipv4() {
        (Ipv4Addr::UNSPECIFIED, 0).into()
    } else {
        (Ipv6Addr::UNSPECIFIED, 0).into()
    };
    let socket = UdpSocket::bind(any).ok()?;
    socket.connect(peer).ok()?;
    Some(socket.local_addr().ok()?.ip())
}

const DEVICE_ROOT: &str = "/sys/class/infiniband";

/// The devices under `root` with a GID of `address`. RoCE lists the addresses
/// of its interfaces as GIDs; InfiniBand GIDs name ports and iWARP GIDs MAC
/// addresses, so on them none is named. An unreadable entry names nothing.
pub(crate) fn devices_serving(root: &Path, address: IpAddr) -> Vec<String> {
    let wanted = match address {
        IpAddr::V4(address) => address.to_ipv6_mapped(),
        IpAddr::V6(address) => address,
    };
    let entries = |path: &Path| {
        std::fs::read_dir(path)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
    };
    entries(root)
        .filter(|device| {
            entries(&device.path().join("ports")).any(|port| {
                entries(&port.path().join("gids")).any(|gid| {
                    std::fs::read_to_string(gid.path())
                        .is_ok_and(|gid| gid.trim().parse::<Ipv6Addr>() == Ok(wanted))
                })
            })
        })
        .filter_map(|device| device.file_name().into_string().ok())
        .collect()
}

/// Read the capabilities of the local RDMA device that serves `local`, or of
/// the weakest device when none is named for it. Hosts without an RDMA device
/// have no budget. When a device exists but `ibv_devinfo` cannot be read this
/// fails instead of silently returning to the unbounded pool.
pub(crate) fn probe_rdma_budget(
    local: Option<IpAddr>,
) -> io::Result<Option<ControllerResourceBudget>> {
    match std::fs::read_dir(DEVICE_ROOT) {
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
                format!("read {DEVICE_ROOT}: {error}"),
            ));
        }
    }
    let serving = local.map_or_else(Vec::new, |local| {
        devices_serving(Path::new(DEVICE_ROOT), local)
    });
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
    let Some((max_mr, max_qp)) = parse_ibv_devinfo_limits(&raw, &serving)? else {
        return Ok(None);
    };
    Ok(Some(ControllerResourceBudget::from_device(max_mr, max_qp)))
}

#[cfg(test)]
mod tests;
