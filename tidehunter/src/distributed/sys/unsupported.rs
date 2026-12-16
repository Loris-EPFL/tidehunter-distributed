//! Stand-in for targets without the Linux live NVMe-oF interfaces. Every
//! operation fails; remote and owner opens are refused before reaching it.
use super::Sqe;
use std::fs::File;
use std::io;
use std::os::fd::{OwnedFd, RawFd};
use std::time::Duration;

/// The named error of every remote or owner open on this target.
pub(crate) fn route_unavailable() -> Option<String> {
    Some(format!(
        "distributed route requires Linux (leased NVMe-oF): {}",
        std::env::consts::OS
    ))
}

fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "distributed route requires Linux (leased NVMe-oF)",
    )
}

pub(crate) fn direct_io_flag() -> io::Result<libc::c_int> {
    Err(unsupported())
}

/// No CPU can be pinned.
pub(crate) fn affinity_cpu_limit() -> usize {
    0
}

pub(crate) fn eventfd() -> io::Result<OwnedFd> {
    Err(unsupported())
}
<<<<<<< HEAD

pub(crate) fn consume_eventfd(_fd: RawFd) -> io::Result<()> {
    Err(unsupported())
}

=======
/// No eventfd exists on this target.
pub(crate) fn signal_eventfd(_fd: RawFd) -> io::Result<()> {
    Err(unsupported())
}
>>>>>>> ddcef141 (Fix live read retirement, inline batch fallback and pool wakeups)
/// No Linux wait exists here, so the wake is never polled.
pub(crate) fn wait_readable(_fd: RawFd, _timeout: Duration) -> io::Result<bool> {
    Err(unsupported())
}

/// No kernel io_uring exists here, so no timed wait is supported.
pub(crate) fn timed_wait_supported() -> bool {
    false
}

pub(crate) fn set_thread_affinity(_cpu: usize) -> io::Result<()> {
    Err(unsupported())
}

/// Empty: never equal to a sysfs `major:minor` value.
pub(crate) fn device_number(_rdev: u64) -> String {
    String::new()
}

pub(crate) fn allocate(_file: &File, _len: u64) -> io::Result<()> {
    Err(unsupported())
}

pub(crate) fn drop_page_cache(_file: &File, _offset: u64, _len: u64) -> io::Result<()> {
    Err(unsupported())
}

/// The io_uring features this ring was created with. No ring exists here, so
/// none is present.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct RingFeatures {
    pub(crate) iopoll: bool,
    pub(crate) ext_arg: bool,
}

/// Uninhabited: [`Ring::new`] always fails, so no other method can run.
pub(crate) enum Ring {}

impl Ring {
    pub(crate) fn new(_entries: u32, _polled: bool) -> io::Result<Self> {
        Err(unsupported())
    }

    pub(crate) fn features(&self) -> RingFeatures {
        match *self {}
    }

    pub(crate) fn register_files_sparse(&self, _nr: u32) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "io_uring unsupported",
        ))
    }

    pub(crate) fn register_files_update(
        &self,
        _offset: u32,
        _files: &[RawFd],
    ) -> io::Result<usize> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "io_uring unsupported",
        ))
    }

    pub(crate) fn register_files(&self, _files: &[RawFd]) -> io::Result<()> {
        match *self {}
    }

    /// # Safety
    /// Same contract as the Linux ring; this method cannot run.
    #[expect(dead_code, reason = "fixed-buffer submissions await the Main decision")]
    pub(crate) unsafe fn register_buffers(&self, _bufs: &[libc::iovec]) -> io::Result<()> {
        match *self {}
    }

    #[expect(dead_code, reason = "pairs with `register_buffers`")]
    pub(crate) fn unregister_buffers(&self) -> io::Result<()> {
        match *self {}
    }

    pub(crate) fn register_eventfd(&self, _fd: RawFd) -> io::Result<()> {
        match *self {}
    }

    pub(crate) fn as_raw_fd(&self) -> RawFd {
        match *self {}
    }

    pub(crate) fn completion_ready(&mut self) -> bool {
        match *self {}
    }

    /// # Safety
    /// Same contract as the Linux ring; this method cannot run.
    pub(crate) unsafe fn push(&mut self, _entries: &[(Sqe, u64)]) -> bool {
        match *self {}
    }

    pub(crate) fn queued(&mut self) -> usize {
        match *self {}
    }

    pub(crate) fn submit_and_wait_timeout(&mut self, _timeout: Duration) -> io::Result<usize> {
        match *self {}
    }

    pub(crate) fn submit(&mut self, _reap: bool) -> io::Result<usize> {
        match *self {}
    }

    pub(crate) fn next_completion(&mut self) -> Option<(u64, i32)> {
        match *self {}
    }
}
