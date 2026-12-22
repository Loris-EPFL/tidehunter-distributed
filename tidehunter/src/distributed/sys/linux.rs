//! Linux implementation of the live NVMe-oF system interface.
use super::Sqe;
use io_uring::{IoUring, opcode, types};
use smallvec::SmallVec;
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::time::Duration;

/// Whether the kernel reports `IORING_FEAT_EXT_ARG`.
///
/// This is a kernel property, not a ring option, so one probe serves every
/// ring, and it records what the kernel reports instead of a version test. The
/// read path does not rely on it for polled I/O: an IOPOLL enter ignores the
/// `EXT_ARG` timeout, so only interrupt-ring waits use a timed enter.
static TIMED_WAIT_SUPPORTED: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
    IoUring::new(2).is_ok_and(|ring| ring.params().is_feature_ext_arg())
});

pub(crate) fn timed_wait_supported() -> bool {
    *TIMED_WAIT_SUPPORTED
}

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

/// The io_uring features this ring was created with, as the kernel reports
/// them. A flag is present only when the kernel accepted it: no version test
/// decides it, because a vendor kernel can backport one flag and not another.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RingFeatures {
    /// `IORING_SETUP_IOPOLL` was requested and is in effect.
    pub(crate) iopoll: bool,
    /// The kernel reports `IORING_FEAT_EXT_ARG`. It is honored on interrupt
    /// rings only: an IOPOLL enter ignores the timeout.
    pub(crate) ext_arg: bool,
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
    features: RingFeatures,
}

impl Ring {
    /// `polled` requests IOPOLL; the ring never falls back to interrupt mode.
    /// The requested setup flags are read back from the built ring, so the
    /// feature set records what the kernel accepted.
    pub(crate) fn new(entries: u32, polled: bool) -> io::Result<Self> {
        let mut builder = IoUring::builder();
        builder.dontfork();
        let ring = if polled {
            builder.setup_iopoll().build(entries)?
        } else {
            // Linux 5.19: a completion runs at the thread's next kernel entry
            // instead of by an inter-processor interrupt, and TASKRUN_FLAG
            // tells a queue peek that one is waiting. An older kernel refuses
            // the flags with EINVAL and keeps the default.
            let mut cooperative = IoUring::builder();
            cooperative
                .dontfork()
                .setup_coop_taskrun()
                .setup_taskrun_flag();
            match cooperative.build(entries) {
                Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
                    builder.build(entries)?
                }
                built => built?,
            }
        };
        let features = RingFeatures {
            iopoll: ring.params().is_setup_iopoll(),
            ext_arg: timed_wait_supported(),
        };
        if polled && !features.iopoll {
            // The kernel accepted the ring but not polled completions: refuse
            // rather than serve this queue with interrupt completions.
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "IORING_SETUP_IOPOLL not in effect",
            ));
        }
        Ok(Self { ring, features })
    }

    pub(crate) fn features(&self) -> RingFeatures {
        self.features
    }

    /// Register `files` for `IOSQE_FIXED_FILE` submissions.
    pub(crate) fn register_files(&self, files: &[RawFd]) -> io::Result<()> {
        self.ring.submitter().register_files(files)
    }

    /// Register an empty sparse fixed-file table of `nr` slots once. The
    /// caller fills and clears individual slots with
    /// `register_files_update` while the ring stays active.
    pub(crate) fn register_files_sparse(&self, nr: u32) -> io::Result<()> {
        self.ring.submitter().register_files_sparse(nr)
    }

    /// Replace fixed-file slots starting at `offset`. A `-1` entry clears the
    /// slot; the kernel keeps an old file referenced until requests already
    /// using it complete.
    pub(crate) fn register_files_update(&self, offset: u32, files: &[RawFd]) -> io::Result<usize> {
        self.ring.submitter().register_files_update(offset, files)
    }

    /// Register `bufs` for fixed-buffer submissions.
    ///
    /// # Safety
    /// Every region must stay mapped and must not be released or handed to
    /// another owner until it is unregistered; the kernel pins and DMAs into
    /// it by address.
    #[expect(
        dead_code,
        reason = "fixed-buffer submissions await the Main decision on the fixed-buffer contract"
    )]
    pub(crate) unsafe fn register_buffers(&self, bufs: &[libc::iovec]) -> io::Result<()> {
        // SAFETY: the caller upholds the lifetime and ownership contract of
        // the registered regions; this wrapper adds no aliasing.
        unsafe { self.ring.submitter().register_buffers(bufs) }
    }

    #[expect(dead_code, reason = "pairs with `register_buffers`")]
    pub(crate) fn unregister_buffers(&self) -> io::Result<()> {
        self.ring.submitter().unregister_buffers()
    }

    pub(crate) fn register_eventfd(&self, fd: RawFd) -> io::Result<()> {
        self.ring.submitter().register_eventfd(fd)
    }

    /// Descriptor that polls readable while the completion queue holds an entry.
    pub(crate) fn as_raw_fd(&self) -> RawFd {
        self.ring.as_raw_fd()
    }

    pub(crate) fn completion_ready(&mut self) -> bool {
        if !self.ring.completion().is_empty() {
            return true;
        }
        self.run_task_work();
        !self.ring.completion().is_empty()
    }

    /// Enter the kernel once when it reports pending task work, so that a peek
    /// sees its completions. The flag stays clear on a ring built without
    /// `IORING_SETUP_TASKRUN_FLAG`.
    fn run_task_work(&mut self) {
        if !self.ring.submission().taskrun() {
            return;
        }
        // SAFETY: `to_submit` is zero and there is no argument, so the call
        // names no memory of this process; GETEVENTS with `min_complete` zero
        // does not wait. An error leaves the work pending for the next enter.
        let _ = unsafe {
            self.ring.submitter().enter::<libc::sigset_t>(
                0,
                0,
                io_uring::EnterFlags::GETEVENTS.bits(),
                None,
            )
        };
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
                    Sqe::DataSync { fd, fixed_file } => with_fixed_file(
                        opcode::Fsync::new(types::Fd(fd))
                            .flags(types::FsyncFlags::DATASYNC)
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

    /// Submit queued entries and wait up to `timeout` for one completion.
    pub(crate) fn submit_and_wait_timeout(&mut self, timeout: Duration) -> io::Result<usize> {
        let timespec = types::Timespec::from(timeout);
        self.ring
            .submitter()
            .submit_with_args(1, &types::SubmitArgs::new().timespec(&timespec))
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

    /// Submit queued entries; `reap` also enters the kernel with nothing
    /// queued, as an IOPOLL ring must to make progress.
    pub(crate) fn submit(&mut self, reap: bool) -> io::Result<usize> {
        if reap {
            self.ring.submit_and_wait(0)
        } else {
            self.ring.submit()
        }
    }

    /// The next completion as `(user_data, result)`.
    pub(crate) fn next_completion(&mut self) -> Option<(u64, i32)> {
        if self.ring.completion().is_empty() {
            self.run_task_work();
        }
        self.ring
            .completion()
            .next()
            .map(|cqe| (cqe.user_data(), cqe.result()))
    }
}
