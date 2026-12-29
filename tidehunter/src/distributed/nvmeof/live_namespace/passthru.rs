//! The NVMe passthrough ioctls of Linux as safe calls. Every entry point sets
//! the pointer fields of the command itself, from the slice it borrows, so that
//! no caller can make the kernel access other memory.

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;

const NVME_IOCTL_ID: libc::c_ulong = 0x4e40;
const NVME_IOCTL_ADMIN_CMD: libc::c_ulong = 0xc048_4e41;
const NVME_IOCTL_IO_CMD: libc::c_ulong = 0xc048_4e43;

/// `struct nvme_passthru_cmd` of `linux/nvme_ioctl.h`.
#[repr(C)]
#[derive(Default)]
pub(in crate::distributed::nvmeof) struct Command {
    pub(in crate::distributed::nvmeof) opcode: u8,
    pub(in crate::distributed::nvmeof) flags: u8,
    pub(in crate::distributed::nvmeof) reserved: u16,
    pub(in crate::distributed::nvmeof) nsid: u32,
    pub(in crate::distributed::nvmeof) cdw2: u32,
    pub(in crate::distributed::nvmeof) cdw3: u32,
    pub(in crate::distributed::nvmeof) metadata: u64,
    pub(in crate::distributed::nvmeof) addr: u64,
    pub(in crate::distributed::nvmeof) metadata_len: u32,
    pub(in crate::distributed::nvmeof) data_len: u32,
    pub(in crate::distributed::nvmeof) cdw10: u32,
    pub(in crate::distributed::nvmeof) cdw11: u32,
    pub(in crate::distributed::nvmeof) cdw12: u32,
    pub(in crate::distributed::nvmeof) cdw13: u32,
    pub(in crate::distributed::nvmeof) cdw14: u32,
    pub(in crate::distributed::nvmeof) cdw15: u32,
    pub(in crate::distributed::nvmeof) timeout_ms: u32,
    pub(in crate::distributed::nvmeof) result: u32,
}

/// The namespace id behind an open NVMe block device.
pub(in crate::distributed::nvmeof) fn namespace_id(file: &File) -> io::Result<u32> {
    // SAFETY: NVME_IOCTL_ID takes no argument.
    let nsid = unsafe { libc::ioctl(file.as_raw_fd(), NVME_IOCTL_ID) };
    u32::try_from(nsid).map_err(|_| io::Error::last_os_error())
}

/// Runs an admin command that transfers no data and returns its NVMe status.
pub(in crate::distributed::nvmeof) fn admin(file: &File, command: &mut Command) -> io::Result<u32> {
    set_data(command, 0, 0);
    // SAFETY: the command names no memory.
    unsafe { submit(file, NVME_IOCTL_ADMIN_CMD, command) }
}

/// Runs an admin command whose data the kernel writes into, or reads from,
/// `data`, and returns its NVMe status.
pub(in crate::distributed::nvmeof) fn admin_data(
    file: &File,
    command: &mut Command,
    data: &mut [u8],
) -> io::Result<u32> {
    let len = data_len(data)?;
    set_data(command, data.as_mut_ptr() as u64, len);
    // SAFETY: the command names `data` alone, which is borrowed exclusively, so
    // the kernel may access it in either direction.
    unsafe { submit(file, NVME_IOCTL_ADMIN_CMD, command) }
}

/// Runs an I/O command that sends `data` to the controller and returns its NVMe
/// status.
pub(in crate::distributed::nvmeof) fn io_write(
    file: &File,
    command: &mut Command,
    data: &[u8],
) -> io::Result<u32> {
    // The kernel takes the transfer direction from the low opcode bit
    // (`nvme_is_write`). With it clear, the kernel would write into `data`.
    if command.opcode & 1 == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a host-to-controller opcode",
        ));
    }
    let len = data_len(data)?;
    set_data(command, data.as_ptr() as u64, len);
    // SAFETY: the command names `data` alone and its opcode makes the kernel
    // only read it.
    unsafe { submit(file, NVME_IOCTL_IO_CMD, command) }
}

fn data_len(data: &[u8]) -> io::Result<u32> {
    u32::try_from(data.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "passthrough data too large"))
}

fn set_data(command: &mut Command, addr: u64, data_len: u32) {
    command.addr = addr;
    command.data_len = data_len;
    command.metadata = 0;
    command.metadata_len = 0;
}

/// # Safety
/// `addr` and `data_len` of `command` must be zero, or name memory that stays
/// valid for the access the command's opcode makes.
unsafe fn submit(file: &File, request: libc::c_ulong, command: &mut Command) -> io::Result<u32> {
    // SAFETY: `command` has the layout the ioctl expects; the ioctl is
    // synchronous, so the kernel holds neither it nor its data after returning;
    // the caller vouches for the data.
    let status = unsafe { libc::ioctl(file.as_raw_fd(), request, command as *mut Command) };
    u32::try_from(status).map_err(|_| io::Error::last_os_error())
}
