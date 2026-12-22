//! Linux system interface of the leased live NVMe-oF route: io_uring, eventfd,
//! CPU affinity, block-device numbers, `O_DIRECT`, file preallocation and
//! page-cache dropping.
//!
//! This is the only target-specific boundary of the distributed build. Other
//! targets compile an unsupported stand-in whose operations fail. Every remote
//! open and every owner node open is refused first with [`route_unavailable`],
//! so the stand-in is never reached in a supported call sequence.

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(not(target_os = "linux"), path = "unsupported.rs")]
mod imp;

pub(crate) use imp::*;

/// Whether a `poll`-family result reports `POLLIN` on the awaited descriptor.
///
/// A timeout (`result` 0), an interrupt and an error event leave the eventfd
/// counter empty, so only `POLLIN` justifies the drain read.
#[cfg_attr(
    all(not(target_os = "linux"), not(test)),
    expect(dead_code, reason = "only the Linux wait interprets poll results")
)]
pub(crate) fn poll_reported_readable(result: libc::c_int, revents: libc::c_short) -> bool {
    result > 0 && revents & libc::POLLIN != 0
}

/// One submission of the live data plane. Raw buffer pointers must stay valid
/// until the operation's completion (see [`Ring::push`]).
#[derive(Clone, Copy, Debug)]
#[cfg_attr(
    not(target_os = "linux"),
    expect(dead_code, reason = "only the Linux ring reads submissions")
)]
pub(crate) enum Sqe {
    /// `fixed_file` sends `fd` as an index into the ring's registered file
    /// table (`IOSQE_FIXED_FILE`) instead of as a descriptor.
    Read {
        fd: std::os::fd::RawFd,
        buf: *mut u8,
        len: u32,
        offset: u64,
        fixed_file: bool,
    },
    /// `data_sync` requests `RWF_DSYNC` (FUA on a block namespace).
    /// `fixed_file` is the same registered-file index as on `Read`.
    Write {
        fd: std::os::fd::RawFd,
        buf: *const u8,
        len: u32,
        offset: u64,
        data_sync: bool,
        fixed_file: bool,
    },
    /// `fixed_file` is the same registered-file index as on `Read`.
    DataSync {
        fd: std::os::fd::RawFd,
        fixed_file: bool,
    },
    /// Wait until `fd` reports `POLLIN`. The owner uses it on the worker wake
    /// eventfd, so a producer or committer write posts a CQE and wakes a
    /// blocked `io_uring_enter`; the eventfd counter is read by the owner when
    /// the completion is reaped. One-shot: the owner re-arms it.
    PollAdd { fd: std::os::fd::RawFd },
    /// Remove the poll request whose user data is `target` (the kernel's
    /// `IORING_OP_POLL_REMOVE`).
    PollRemove { target: u64 },
}
