//! Linux implementation of the live NVMe-oF system interface.
use super::Sqe;
use io_uring::{IoUring, opcode, types};
use smallvec::SmallVec;
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::time::Duration;

#[cfg(test)]
#[path = "tests/ring.rs"]
mod tests;

/// `None`: Linux runs the leased live NVMe-oF route.
pub(crate) fn route_unavailable() -> Option<String> {
    None
}

/// The `O_DIRECT` open flag.
pub(crate) fn direct_io_flag() -> io::Result<libc::c_int> {
    Ok(libc::O_DIRECT)
}

/// A new nonblocking, close-on-exec eventfd with counter 0.
pub(crate) fn eventfd() -> io::Result<OwnedFd> {
    // SAFETY: eventfd has plain value arguments. Check its result before taking ownership.
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fd is a new, valid descriptor and has no other owner.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Drain one readable eventfd counter without blocking. A missing signal
/// (`WouldBlock`) is not an error; the caller has already observed readiness
/// or is clearing a stale wake.
pub(crate) fn consume_eventfd(fd: RawFd) -> io::Result<()> {
    let mut value = 0u64;
    // SAFETY: value is writable for eight bytes and fd is the caller's open
    // eventfd, kept open for the duration of this call.
    let read = unsafe { libc::read(fd, (&mut value as *mut u64).cast(), 8) };
    if read < 0 {
        let error = io::Error::last_os_error();
        if matches!(
            error.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
        ) {
            return Ok(());
        }
        return Err(error);
    }
    Ok(())
}

/// Add one to an eventfd's counter. `Interrupted` retries; a full counter
/// (`WouldBlock`) already reads as ready and is success; a short write is an
/// error so no caller treats a lost notification as delivered.
pub(crate) fn signal_eventfd(fd: RawFd) -> io::Result<()> {
    let one = 1u64;
    for _ in 0..64 {
        // SAFETY: fd is a live eventfd owned by the caller, and `one` is eight
        // readable bytes.
        let written = unsafe { libc::write(fd, (&raw const one).cast(), 8) };
        if written == 8 {
            return Ok(());
        }
        if written < 0 {
            let error = io::Error::last_os_error();
            match error.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => return Ok(()),
                _ => return Err(error),
            }
        }
        return Err(io::Error::other("short eventfd write"));
    }
    Err(io::ErrorKind::Interrupted.into())
}

/// The `major:minor` form sysfs uses for a device number.
pub(crate) fn device_number(rdev: u64) -> String {
    format!("{}:{}", libc::major(rdev), libc::minor(rdev))
}

/// `FS_NOATIME_FL` of `linux/fs.h`.
pub(crate) const NO_ACCESS_TIME: libc::c_int = 0x80;

/// The inode flags of `file`, those `chattr` changes.
pub(crate) fn inode_flags(file: &File) -> io::Result<libc::c_int> {
    let mut flags: libc::c_int = 0;
    // SAFETY: file retains its descriptor for the call. The kernel writes one
    // int into `flags`, whatever type the request number names.
    if unsafe { libc::ioctl(file.as_raw_fd(), libc::FS_IOC_GETFLAGS, &mut flags) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(flags)
}

/// Stop access time updates of the file for every opener, the kernel target
/// among them (`chattr +A`). Where writes keep moving the modification time,
/// a read otherwise starts a journal transaction and can wait for a commit. A
/// filesystem that refuses the flag keeps updating the time.
pub(crate) fn disable_access_time(file: &File) {
    let Ok(flags) = inode_flags(file) else {
        return;
    };
    let flags = flags | NO_ACCESS_TIME;
    // SAFETY: file retains its descriptor for the call and the kernel only
    // reads one int from `flags`.
    unsafe { libc::ioctl(file.as_raw_fd(), libc::FS_IOC_SETFLAGS, &flags) };
}

/// Allocate `len` bytes from offset 0, which must fit `off_t`.
pub(crate) fn allocate(file: &File, len: u64) -> io::Result<()> {
    let len = libc::off_t::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "allocation exceeds off_t"))?;
    // SAFETY: file retains its descriptor for the call and len is nonnegative.
    let result = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, len) };
    if result != 0 {
        return Err(io::Error::from_raw_os_error(result));
    }
    Ok(())
}

/// Give back the blocks of `len` bytes from `offset`; the file keeps its
/// length and reads zeros there. A file system without hole punching returns
/// `EOPNOTSUPP`.
pub(crate) fn punch_hole(file: &File, offset: u64, len: u64) -> io::Result<()> {
    let bounds = |value| {
        libc::off_t::try_from(value)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "hole exceeds off_t"))
    };
    let (offset, len) = (bounds(offset)?, bounds(len)?);
    // SAFETY: file retains its descriptor for the call, which reads and writes
    // no memory of this process; offset and len are nonnegative.
    let result = unsafe {
        libc::fallocate(
            file.as_raw_fd(),
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            offset,
            len,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Mark an entry as naming a registered file index instead of a descriptor.
fn with_fixed_file(entry: io_uring::squeue::Entry, fixed_file: bool) -> io_uring::squeue::Entry {
    if fixed_file {
        entry.flags(io_uring::squeue::Flags::FIXED_FILE)
    } else {
        entry
    }
}

/// One io_uring owned by a single queue thread, without SQPOLL.
pub(crate) struct Ring {
    ring: IoUring,
}

impl Ring {
    pub(crate) fn new(entries: u32) -> io::Result<Self> {
        let ring = IoUring::builder().dontfork().build(entries)?;
        Ok(Self { ring })
    }

    /// Register `files` for `IOSQE_FIXED_FILE` submissions.
    pub(crate) fn register_files(&self, files: &[RawFd]) -> io::Result<()> {
        self.ring.submitter().register_files(files)
    }

    /// Replace fixed-file slots starting at `offset`. A `-1` entry clears the
    /// slot; the kernel keeps an old file referenced until requests already
    /// using it complete.
    pub(crate) fn register_files_update(&self, offset: u32, files: &[RawFd]) -> io::Result<usize> {
        self.ring.submitter().register_files_update(offset, files)
    }

    pub(crate) fn register_eventfd(&self, fd: RawFd) -> io::Result<()> {
        self.ring.submitter().register_eventfd(fd)
    }

    /// Descriptor that polls readable while the completion queue holds an entry.
    pub(crate) fn as_raw_fd(&self) -> RawFd {
        self.ring.as_raw_fd()
    }

    pub(crate) fn completion_ready(&mut self) -> bool {
        !self.ring.completion().is_empty()
    }

    /// Queue every entry, or none (`false`: the submission queue is full).
    ///
    /// # Safety
    /// Every buffer and descriptor an entry names must stay valid until that
    /// entry's completion is harvested by [`Ring::next_completion`].
    pub(crate) unsafe fn push(&mut self, entries: &[(Sqe, u64)]) -> bool {
        let entries: SmallVec<[io_uring::squeue::Entry; 1]> = entries
            .iter()
            .map(|&(sqe, user_data)| {
                match sqe {
                    Sqe::Read {
                        fd,
                        buf,
                        len,
                        offset,
                        fixed_file,
                    } => with_fixed_file(
                        opcode::Read::new(types::Fd(fd), buf, len)
                            .offset(offset)
                            .build(),
                        fixed_file,
                    ),
                    Sqe::Write {
                        fd,
                        buf,
                        len,
                        offset,
                        fixed_file,
                    } => with_fixed_file(
                        opcode::Write::new(types::Fd(fd), buf, len)
                            .offset(offset)
                            .build(),
                        fixed_file,
                    ),
                    Sqe::PollAdd { fd } => {
                        opcode::PollAdd::new(types::Fd(fd), libc::POLLIN as u32).build()
                    }
                    Sqe::PollRemove { target } => opcode::PollRemove::new(target).build(),
                }
                .user_data(user_data)
            })
            .collect();
        // SAFETY: the caller keeps every named buffer and descriptor valid until
        // its completion. No SQPOLL observes SQEs before submit.
        // push_multiple is all-or-nothing.
        unsafe { self.ring.submission().push_multiple(&entries) }.is_ok()
    }

    /// Entries queued but not yet consumed by the kernel.
    pub(crate) fn queued(&mut self) -> usize {
        self.ring.submission().len()
    }

    /// Submit queued entries and wait for `wait_nr` completions with a
    /// timeout. Shared read rings use `wait_nr = 1`; a private ring submits
    /// every SQE of one read call and waits for all of them in one enter.
    pub(crate) fn submit_and_wait_n_timeout(
        &mut self,
        wait_nr: u32,
        timeout: Duration,
    ) -> io::Result<usize> {
        let timespec = types::Timespec::from(timeout);
        self.ring.submitter().submit_with_args(
            wait_nr as usize,
            &types::SubmitArgs::new().timespec(&timespec),
        )
    }

    /// Submit queued entries.
    pub(crate) fn submit(&mut self) -> io::Result<usize> {
        self.ring.submit()
    }

    /// The next completion as `(user_data, result)`.
    pub(crate) fn next_completion(&mut self) -> Option<(u64, i32)> {
        self.ring
            .completion()
            .next()
            .map(|cqe| (cqe.user_data(), cqe.result()))
    }
}
