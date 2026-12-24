//! Proof that a writable RDMA controller takes the in-capsule writes its port
//! advertises.
//!
//! The Linux nvmet RDMA target keeps one device object for all ports of a card
//! and posts receive buffers of the size of the port that connected there first
//! (`nvmet_rdma_find_get_device`), while Identify advertises each port's own
//! size. A larger write then ends the controller. Nothing shows the size a
//! controller really has, so one write of the advertised size is sent before
//! the first real one. It starts at the end of the namespace: the target's file
//! backend refuses it before any I/O (`nvmet_file_execute_io`, `-ENOSPC`).
//! The size cannot change while the controller has a queue.
//!
//! A controller that dies in this write marks its subsystem, once: the next
//! controller is limited to [`CAPPED_KIB`] per command, the target's default
//! in-capsule size, and proves that much. The one after it tries the full size
//! again, so that a loss of the link during a probe does not limit the
//! subsystem for good.
//!
//! The limit is set on the namespace disk and, under native multipath, on every
//! path disk: the head splits requests, but a path's queue merges adjacent ones
//! up to its own limit (`blk_rq_get_max_sectors` reads the request's queue).

use super::*;
use std::collections::HashSet;
use std::sync::atomic::AtomicU64;

/// The largest in-capsule write the kernel target takes.
const INLINE_BYTES: u32 = 16 << 10;
/// Request size limit after a death in the probe.
const CAPPED_KIB: u32 = 4;
/// NVMe generic status "Capacity Exceeded", and the status code bits of a
/// completion (the rest are retry flags).
const CAPACITY_EXCEEDED: u32 = 0x81;
const STATUS_CODE: u32 = 0x7ff;
/// `_IOWR('N', 0x43, struct nvme_passthru_cmd)`.
const NVME_IOCTL_IO_CMD: libc::c_ulong = 0xc048_4e43;
/// Byte offset of IOCCSZ, the command capsule size in 16-byte units, in the
/// Identify Controller data.
const IOCCSZ_OFFSET: usize = 1792;

/// Controllers that proved in-capsule writes of 16 KiB, those that did not, and
/// subsystems that fell back to the cap. Process totals. `Relaxed`: they are
/// statistics, and nothing is read on the strength of their values.
pub(crate) static PROVEN_16K: AtomicU64 = AtomicU64::new(0);
pub(crate) static BELOW_16K: AtomicU64 = AtomicU64::new(0);
pub(crate) static FALLBACKS: AtomicU64 = AtomicU64::new(0);

/// What the proof needs from one opened writable namespace.
pub(super) trait ProbeTarget {
    /// In-capsule bytes Identify Controller advertises.
    fn advertised_bytes(&mut self) -> io::Result<u32>;
    /// The namespace size (NSZE) and the block size in bytes.
    fn blocks(&mut self) -> io::Result<(u64, u32)>;
    /// Sends a write of `bytes` zeros at block `start` and returns the status
    /// the target completed it with.
    fn write(&mut self, start: u64, blocks: u32, bytes: u32) -> io::Result<u32>;
    fn lost(&self) -> bool;
    /// Which namespace, and so which file of the owner, an error is about.
    fn namespace(&self) -> String {
        "fixture".to_owned()
    }
    /// Limits each request of this namespace, on the disk and on its paths,
    /// and reads each limit back.
    fn limit_request(&mut self, kib: u32) -> io::Result<()>;
}

#[derive(Clone, Copy, Debug, Default)]
enum Proof {
    #[default]
    Missing,
    Held {
        capped: bool,
    },
    /// The controller died in the probe.
    Dead,
}

/// The proof of one controller.
#[derive(Default)]
pub(super) struct InlineGate {
    /// Held while the probe runs, so that a controller is probed once and no
    /// opener passes before the proof. Taken on namespace open only; the probe
    /// ends with its opener's connect deadline. No other lock is taken under
    /// it except `capped`.
    proof: Mutex<Proof>,
    /// Subsystem NQNs whose controller died in a probe and whose next one is to
    /// be capped, shared by a registry.
    capped: Arc<Mutex<HashSet<String>>>,
    /// Test only: stands in for the kernel on a fixture controller.
    #[cfg(test)]
    pub(super) double: Mutex<Option<Box<dyn ProbeTarget + Send>>>,
}

fn poisoned<T>(_: T) -> io::Error {
    io::Error::other("in-capsule probe state poisoned")
}

impl InlineGate {
    pub(super) fn new(capped: Arc<Mutex<HashSet<String>>>) -> Self {
        Self {
            capped,
            ..Self::default()
        }
    }

    /// Returns only when a write on `target` cannot end the controller by its
    /// size: the probe passed, and a capped namespace has its limit.
    pub(super) fn admit_writer(&self, nqn: &str, target: &mut dyn ProbeTarget) -> io::Result<()> {
        let mut proof = self.proof.lock().map_err(poisoned)?;
        let capped = match *proof {
            Proof::Held { capped } => capped,
            Proof::Dead => return Err(controller_lost_error()),
            Proof::Missing => {
                // Taken, not read: the mark caps one controller.
                let capped = self.capped.lock().map_err(poisoned)?.remove(nqn);
                let limit = if capped {
                    CAPPED_KIB << 10
                } else {
                    INLINE_BYTES
                };
                match prove(target, limit) {
                    Ok(bytes) => {
                        let full = bytes >= INLINE_BYTES;
                        let counter = if full { &PROVEN_16K } else { &BELOW_16K };
                        counter.fetch_add(1, Ordering::Relaxed);
                        eprintln!(
                            "nvmeof {nqn}: in-capsule writes of {bytes} bytes proven \
                             (16 KiB: {})",
                            if full { "yes" } else { "no" }
                        );
                        *proof = Proof::Held { capped };
                        capped
                    }
                    Err(Refusal::Died) => {
                        *proof = Proof::Dead;
                        // The resumable cause in both cases: a lost link or a
                        // restarted owner looks the same as a small card.
                        if capped {
                            eprintln!(
                                "warning: nvmeof {nqn}: the controller was lost in a \
                                 {CAPPED_KIB} KiB in-capsule probe too; if this repeats, another \
                                 nvmet RDMA port on the owner's card takes less: remove it"
                            );
                        } else {
                            self.capped.lock().map_err(poisoned)?.insert(nqn.to_owned());
                            FALLBACKS.fetch_add(1, Ordering::Relaxed);
                            eprintln!(
                                "warning: nvmeof {nqn}: the controller was lost in the 16 KiB \
                                 in-capsule probe (most likely another nvmet RDMA port with a \
                                 smaller size connected first on the owner's card); reads and \
                                 writes through its next controller are limited to {CAPPED_KIB} \
                                 KiB per command. Remove that port or run one engine version on \
                                 the owner host"
                            );
                        }
                        return Err(controller_lost_error());
                    }
                    Err(Refusal::Failed(error)) => {
                        return Err(io::Error::new(
                            error.kind(),
                            format!("nvmeof {nqn}: in-capsule probe: {error}"),
                        ));
                    }
                }
            }
        };
        if capped {
            target.limit_request(CAPPED_KIB)?;
        }
        Ok(())
    }
}

#[cfg(test)]
impl InlineGate {
    /// The gate of a fixture controller, which has no block device.
    pub(super) fn admit_double(&self, nqn: &str) -> io::Result<()> {
        let mut double = self.double.lock().map_err(poisoned)?;
        match double.as_mut() {
            Some(target) => self.admit_writer(nqn, target.as_mut()),
            None => Ok(()),
        }
    }
}

enum Refusal {
    /// The controller was lost in the probe's write.
    Died,
    Failed(io::Error),
}

/// Writes past the namespace end with the most data the port advertises, up to
/// `limit`, and returns that many bytes when the target refused the range.
fn prove(target: &mut dyn ProbeTarget, limit: u32) -> Result<u32, Refusal> {
    let lost_or_failed = |target: &dyn ProbeTarget, error| {
        Refusal::Failed(if target.lost() {
            controller_lost_error()
        } else {
            error
        })
    };
    let advertised = match target.advertised_bytes() {
        Ok(bytes) => bytes.min(limit),
        Err(error) => return Err(lost_or_failed(target, error)),
    };
    let (start, block_size) = match target.blocks() {
        Ok(blocks) => blocks,
        Err(error) => return Err(lost_or_failed(target, error)),
    };
    let count = advertised.checked_div(block_size).unwrap_or(0);
    if count == 0 {
        // No write of a whole block travels in the capsule.
        return Ok(0);
    }
    if start == 0 || start.checked_add(u64::from(count)).is_none() {
        return Err(Refusal::Failed(invalid("invalid namespace size")));
    }
    let bytes = count * block_size;
    match target.write(start, count, bytes) {
        Ok(status) if status & STATUS_CODE == CAPACITY_EXCEEDED => Ok(bytes),
        Ok(0) => Err(Refusal::Failed(io::Error::other(format!(
            "the target ACCEPTED a write of {bytes} bytes at block {start}, past the end of {}: \
             its backing file may have grown",
            target.namespace()
        )))),
        _ if target.lost() => Err(Refusal::Died),
        Ok(status) => Err(Refusal::Failed(io::Error::other(format!(
            "unexpected NVMe status {status:#x}"
        )))),
        Err(error) => Err(Refusal::Failed(error)),
    }
}

/// The data of the probe: page aligned, so it is at most four segments and the
/// host sends it in the capsule.
#[repr(C, align(4096))]
struct ProbeData([u8; INLINE_BYTES as usize]);

/// The probe on the verified namespace descriptor. The descriptor keeps the
/// device, so no command can reach a later device of the same name.
pub(super) struct KernelProbe<'a> {
    pub(super) resolver: &'a LiveNamespaceResolver,
    pub(super) file: &'a File,
    pub(super) namespace_path: &'a Path,
    pub(super) nsid: u32,
    pub(super) uuid: [u8; 16],
    pub(super) block_size: u32,
    pub(super) deadline: Instant,
}

impl ProbeTarget for KernelProbe<'_> {
    fn advertised_bytes(&mut self) -> io::Result<u32> {
        let identify = identify_namespace(self.file, self.namespace_path, 0, 1, self.deadline)?;
        let mut field = [0; 4];
        field.copy_from_slice(&identify[IOCCSZ_OFFSET..IOCCSZ_OFFSET + 4]);
        Ok(u32::from_le_bytes(field)
            .saturating_mul(16)
            .saturating_sub(64))
    }

    fn blocks(&mut self) -> io::Result<(u64, u32)> {
        let identify =
            identify_namespace(self.file, self.namespace_path, self.nsid, 0, self.deadline)?;
        let mut field = [0; 8];
        field.copy_from_slice(&identify[..8]);
        Ok((u64::from_le_bytes(field), self.block_size))
    }

    fn write(&mut self, start: u64, blocks: u32, bytes: u32) -> io::Result<u32> {
        let data = Box::new(ProbeData([0; INLINE_BYTES as usize]));
        let ms = remaining(self.deadline)?
            .as_millis()
            .clamp(1, u128::from(u32::MAX)) as u32;
        let mut command = NvmeAdminCommand {
            opcode: 0x01,
            nsid: self.nsid,
            addr: data.0.as_ptr() as u64,
            data_len: bytes.min(INLINE_BYTES),
            cdw10: start as u32,
            cdw11: (start >> 32) as u32,
            // Zero-based block count.
            cdw12: blocks - 1,
            timeout_ms: ms,
            ..Default::default()
        };
        // SAFETY: `command` has the layout of `struct nvme_passthru_cmd`. A
        // write makes the kernel only read `data_len` bytes at `addr`;
        // `data_len` is at most the size of `data`, and `data` lives until the
        // synchronous ioctl has returned, when the kernel holds no page of it.
        let status = unsafe { libc::ioctl(self.file.as_raw_fd(), NVME_IOCTL_IO_CMD, &mut command) };
        u32::try_from(status).map_err(|_| io::Error::last_os_error())
    }

    fn lost(&self) -> bool {
        self.resolver.lost()
    }

    fn namespace(&self) -> String {
        format!(
            "namespace {} (nsid {}, uuid {:032x})",
            self.namespace_path.display(),
            self.nsid,
            u128::from_be_bytes(self.uuid)
        )
    }

    fn limit_request(&mut self, kib: u32) -> io::Result<()> {
        let name = self
            .namespace_path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| invalid("namespace path has no name"))?;
        limit_disks(&self.resolver.block_root, name, kib)
    }
}

/// The path disks `nvme<S>c<C>n<N>` of the namespace disk `nvme<S>n<N>`. Without
/// native multipath the disk has none.
fn path_disks(block_root: &Path, head: &str) -> io::Result<Vec<String>> {
    let (subsystem, namespace) = head
        .strip_prefix("nvme")
        .and_then(|rest| rest.split_once('n'))
        .ok_or_else(|| invalid("not a namespace disk name"))?;
    let prefix = format!("nvme{subsystem}c");
    let suffix = format!("n{namespace}");
    let mut disks = Vec::new();
    for entry in std::fs::read_dir(block_root)
        .map_err(|error| with_context("list block devices", block_root, error))?
    {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let controller = name
            .strip_prefix(&prefix)
            .and_then(|rest| rest.strip_suffix(&suffix));
        if controller.is_some_and(|c| !c.is_empty() && c.bytes().all(|b| b.is_ascii_digit())) {
            disks.push(name.to_owned());
        }
    }
    Ok(disks)
}

/// Sets `max_sectors_kb` of the namespace disk `head` and of every path disk of
/// it, and reads each back. A path disk that is gone needs no limit; a gone
/// head is the loss of its controller. Any other failure fails the open.
fn limit_disks(block_root: &Path, head: &str, kib: u32) -> io::Result<()> {
    for disk in path_disks(block_root, head)? {
        match limit_disk(block_root, &disk, kib) {
            Err(error) if !block_root.join(&disk).exists() => {
                eprintln!("path disk {disk} is gone, nothing to limit: {error}");
            }
            limited => limited?,
        }
    }
    limit_disk(block_root, head, kib).map_err(|error| {
        if block_root.join(head).exists() {
            error
        } else {
            controller_lost_error()
        }
    })
}

fn limit_disk(block_root: &Path, disk: &str, kib: u32) -> io::Result<()> {
    let wanted = kib.to_string();
    let path = block_root.join(disk).join("queue/max_sectors_kb");
    std::fs::write(&path, &wanted)
        .map_err(|error| with_context("limit request size", &path, error))?;
    let actual = std::fs::read_to_string(&path)
        .map_err(|error| with_context("read request size limit", &path, error))?;
    if actual.trim() != wanted {
        return Err(with_context(
            "limit request size",
            &path,
            io::Error::other(format!("the limit reads {} KiB, not {kib}", actual.trim())),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "inline_tests.rs"]
mod tests;
