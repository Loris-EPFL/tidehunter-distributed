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

/// Largest CPU index plus one that [`set_thread_affinity`] accepts.
pub(crate) fn affinity_cpu_limit() -> usize {
    libc::CPU_SETSIZE as usize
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

/// Wait until `fd` reports `POLLIN`, or `timeout` elapses.
///
/// `Ok(true)` means `POLLIN` was reported and the wake counter can be read;
/// `Ok(false)` is a timeout. An interrupted call returns an error, and the
/// caller decides whether to retry.
pub(crate) fn wait_readable(fd: RawFd, timeout: Duration) -> io::Result<bool> {
    let mut descriptor = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let timeout = libc::timespec {
        tv_sec: timeout.as_secs() as libc::time_t,
        tv_nsec: timeout.subsec_nanos() as libc::c_long,
    };
    // SAFETY: descriptor points to one valid pollfd and timeout to one valid
    // timespec; ppoll retains neither.
    let result = unsafe { libc::ppoll(&mut descriptor, 1, &timeout, std::ptr::null()) };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(super::poll_reported_readable(result, descriptor.revents))
}

/// Pin only the calling thread to `cpu`, which must be below
/// [`affinity_cpu_limit`]. Failure leaves its existing affinity unchanged.
pub(crate) fn set_thread_affinity(cpu: usize) -> io::Result<()> {
    if cpu >= affinity_cpu_limit() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CPU outside affinity mask",
        ));
    }
    // SAFETY: `cpu_set_t` is a plain integer bitset, so the all-zero value is
    // valid and initialized; it is the empty CPU set, so no `CPU_ZERO` is
    // needed.
    let mut mask: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: cpu is inside cpu_set_t's bounds (checked above), so `CPU_SET`
    // only flips one bit in the initialized mask.
    unsafe {
        libc::CPU_SET(cpu, &mut mask);
    }
    // SAFETY: the mask is initialized and lives for the whole syscall; pid 0
    // changes only the calling thread's affinity.
    let result = unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&mask), &mask) };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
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

/// Drop the page-cache pages of a written range. Callers pass only a range
/// that is already durable: a dirty page would be written back and stay
/// resident, so the drop would not free it.
pub(crate) fn drop_page_cache(file: &File, offset: u64, len: u64) -> io::Result<()> {
    let offset = libc::off_t::try_from(offset)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset exceeds off_t"))?;
    let len = libc::off_t::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "length exceeds off_t"))?;
    // SAFETY: the file retains its descriptor for the call, and offset and len
    // are nonnegative and within off_t.
    let result =
        unsafe { libc::posix_fadvise(file.as_raw_fd(), offset, len, libc::POSIX_FADV_DONTNEED) };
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
        if polled {
            builder.setup_iopoll();
        }
        let ring = builder.build(entries)?;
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
                        data_sync,
                        fixed_file,
                    } => with_fixed_file(
                        opcode::Write::new(types::Fd(fd), buf, len)
                            .offset(offset)
                            .rw_flags(if data_sync { libc::RWF_DSYNC } else { 0 })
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
        self.ring
            .completion()
            .next()
            .map(|cqe| (cqe.user_data(), cqe.result()))
    }
}
