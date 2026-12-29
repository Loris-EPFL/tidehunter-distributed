//! The transport error, its wire form and its classification.

use super::*;

#[derive(Debug)]
pub struct TcpError {
    pub(super) message: String,
    pub(super) kind: io::ErrorKind,
    pub(super) wait_unavailable: bool,
    /// The owner reported that its control owner stopped after a persistence
    /// failure. The request never ran and the owner cannot serve this epoch
    /// again; a caller must fail closed instead of retrying.
    pub(super) owner_failed: bool,
    /// A definitive NVMe fabrics connect rejection with proven controller
    /// absence. The read path retries it without poisoning; a generic
    /// `ConnectionReset` from a control exchange keeps its fatal verdict.
    pub(super) connect_rejected: bool,
    /// The owner refused a current-generation file because the per-owner cap
    /// would be exceeded. The request changed nothing.
    pub(super) current_file_cap: bool,
}

impl TcpError {
    pub(super) fn new(message: impl Into<String>) -> Self {
        Self::with_kind(io::ErrorKind::Other, message)
    }
    /// An error with a typed class that survives the wire (`WireError`).
    pub(crate) fn with_kind(kind: io::ErrorKind, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind,
            wait_unavailable: false,
            owner_failed: false,
            connect_rejected: false,
            current_file_cap: false,
        }
    }
    /// A definitive NVMe fabrics connect rejection with proven controller
    /// absence. Keeps `ConnectionReset` so the write resume sees a transient
    /// transport break, while the flag lets the read path distinguish it from a
    /// generic control-session reset.
    pub(crate) fn connect_rejected(message: impl Into<String>) -> Self {
        Self {
            connect_rejected: true,
            ..Self::with_kind(io::ErrorKind::ConnectionReset, message)
        }
    }
    pub(crate) fn duplicate(&self) -> Self {
        Self {
            message: self.message.clone(),
            kind: self.kind,
            wait_unavailable: self.wait_unavailable,
            owner_failed: self.owner_failed,
            connect_rejected: self.connect_rejected,
            current_file_cap: self.current_file_cap,
        }
    }
    pub(super) fn component(error: impl fmt::Display) -> Self {
        Self::new(error.to_string())
    }
    /// True only for a definitive controller connect rejection with proven
    /// absence, not every transport `ConnectionReset`.
    pub(crate) fn is_connect_rejected(&self) -> bool {
        self.connect_rejected
    }
    /// The owner refused a current-generation file because the per-owner cap
    /// would be exceeded. The request changed nothing.
    pub(crate) fn current_file_cap(
        error: crate::distributed::nvmeof::CurrentFileCapExhausted,
    ) -> Self {
        Self {
            current_file_cap: true,
            ..Self::with_kind(io::ErrorKind::OutOfMemory, error.to_string())
        }
    }
    /// Wire class code. Owner-failed and current-file-cap have distinct codes
    /// so the client restores the typed marker without confusing it with the
    /// RDMA budget's `OutOfMemory` class.
    pub(super) fn wire_code(&self) -> u8 {
        if self.owner_failed {
            8
        } else if self.current_file_cap {
            10
        } else {
            WireError::code_of(self.kind)
        }
    }
    /// Typed class: local I/O kind, or the remote error code of the owner.
    pub fn kind(&self) -> io::ErrorKind {
        self.kind
    }
    /// True when the owner answered that its control owner stopped after a
    /// persistence failure: the request never ran and no retry can succeed.
    pub(crate) fn is_owner_failed(&self) -> bool {
        self.owner_failed
    }

    /// The owner's control owner stopped (a failed persistence or a shutdown).
    /// The request changed nothing and the owner cannot serve it before a
    /// reopen.
    pub(crate) fn owner_stopped(message: impl Into<String>) -> Self {
        Self {
            owner_failed: true,
            ..Self::with_kind(io::ErrorKind::Other, message)
        }
    }
}

impl fmt::Display for TcpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}

impl std::error::Error for TcpError {}

impl From<io::Error> for TcpError {
    fn from(error: io::Error) -> Self {
        Self::with_kind(error.kind(), error.to_string())
    }
}

impl From<TcpError> for io::Error {
    fn from(error: TcpError) -> Self {
        io::Error::new(error.kind, error.message)
    }
}

/// Whether `error` is a transport break that a write resume may heal: a
/// lost session, or a data queue with no write outstanding.
///
/// Only transport classes qualify. A protocol error, a permission error and a
/// typed remote verdict are the owner's answer and must still fail-stop, as
/// must an error whose kind says the bytes may be on the device but unreadable
/// (`InvalidData`).
pub(crate) fn is_transient_break(error: &TcpError) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::NotConnected
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::TimedOut
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkDown
    )
}

/// Whether an errno reported by the NVMe-oF queue is a lost queue or link
/// rather than a rejected command: the write may be retried at the same offset.
pub(crate) fn is_transient_errno(errno: i32) -> bool {
    [
        libc::ENODEV,
        libc::ENXIO,
        libc::ENOTCONN,
        libc::ECONNRESET,
        libc::EPIPE,
        libc::ETIMEDOUT,
        libc::EHOSTUNREACH,
        libc::ENETDOWN,
        libc::ENETRESET,
    ]
    .contains(&errno)
}

/// Whether an errno is ambiguous between a device verdict and a controller the
/// kernel has already stopped. `EIO` is what a cancelled in-flight command and a
/// dead namespace gendisk return (`NVME_SC_HOST_ABORTED_CMD` and `GD_DEAD` both
/// map to `BLK_STS_IOERR`), and `EBADF` is a closed namespace descriptor. A
/// leased write adds `ENOSPC`: while the kernel tears a namespace down its
/// capacity reaches zero (`block nvmeXnY: no available path - failing I/O`), so
/// the write fails `-ENOSPC` before sysfs reflects the deletion. Such an errno
/// is a transient break only when the pinned controller is verified not live;
/// otherwise it stays that device's verdict, and a real `ENOSPC` is never
/// retried.
pub(crate) fn is_lost_io_errno(errno: i32) -> bool {
    matches!(errno, libc::EIO | libc::EBADF | libc::ENOSPC)
}

/// A namespace open that failed because the pinned controller is gone is the
/// same resumable break as an EIO on the queue, so the write and read paths
/// reconnect. Every other open failure keeps its own class.
///
/// The cause is carried by the typed `VerifyError` inside the `io::Error`
/// (`nvmeof::live_namespace::controller_lost`), never matched by message.
pub(crate) fn namespace_open_error(error: std::io::Error) -> TcpError {
    if crate::distributed::nvmeof::live_namespace::controller_lost(&error) {
        return TcpError::with_kind(
            std::io::ErrorKind::ConnectionAborted,
            format!("live namespace lost its controller: {error}"),
        );
    }
    if error.kind() == std::io::ErrorKind::TimedOut {
        return TcpError::with_kind(
            error.kind(),
            format!("live namespace open timed out: {error}"),
        );
    }
    TcpError::component(error)
}

impl From<&str> for WireError {
    fn from(message: &str) -> Self {
        Self::other(message)
    }
}

impl From<String> for WireError {
    fn from(message: String) -> Self {
        Self::other(message)
    }
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.message.fmt(f)
    }
}

/// `Response::Error` body: an explicit `u8` class and the message. Codes:
/// 0 Other, 1 InvalidInput, 2 InvalidData, 3 PermissionDenied, 4 NotFound,
/// 5 AlreadyExists, 6 WouldBlock, 7 TimedOut, 8 OwnerFailed, 9 OutOfMemory,
/// 10 CurrentFileCapExhausted. Unknown codes decode as Other.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct WireError {
    pub code: u8,
    pub message: String,
}

impl WireError {
    pub(crate) fn other(message: impl Into<String>) -> Self {
        Self {
            code: 0,
            message: message.into(),
        }
    }
    /// The owner's control owner stopped (a failed persistence or a shutdown).
    /// The request changed nothing and the owner cannot serve it before a
    /// reopen.
    pub(crate) fn owner_failed(message: impl Into<String>) -> Self {
        Self {
            code: 8,
            message: message.into(),
        }
    }
    pub(super) fn code_of(kind: io::ErrorKind) -> u8 {
        match kind {
            io::ErrorKind::InvalidInput => 1,
            io::ErrorKind::InvalidData => 2,
            io::ErrorKind::PermissionDenied => 3,
            io::ErrorKind::NotFound => 4,
            io::ErrorKind::AlreadyExists => 5,
            io::ErrorKind::WouldBlock => 6,
            io::ErrorKind::TimedOut => 7,
            io::ErrorKind::OutOfMemory => 9,
            _ => 0,
        }
    }
    pub(super) fn kind(&self) -> io::ErrorKind {
        match self.code {
            1 => io::ErrorKind::InvalidInput,
            2 => io::ErrorKind::InvalidData,
            3 => io::ErrorKind::PermissionDenied,
            4 => io::ErrorKind::NotFound,
            5 => io::ErrorKind::AlreadyExists,
            6 => io::ErrorKind::WouldBlock,
            7 => io::ErrorKind::TimedOut,
            9 | 10 => io::ErrorKind::OutOfMemory,
            // Code 8 (OwnerFailed) carries no distinct `ErrorKind`; the flag
            // on `TcpError` preserves it across the wire.
            _ => io::ErrorKind::Other,
        }
    }
}

impl From<&TcpError> for WireError {
    fn from(error: &TcpError) -> Self {
        Self {
            code: error.wire_code(),
            message: error.message.clone(),
        }
    }
}

impl From<TcpError> for WireError {
    fn from(error: TcpError) -> Self {
        Self {
            code: error.wire_code(),
            message: error.message,
        }
    }
}

impl From<WireError> for TcpError {
    fn from(error: WireError) -> Self {
        Self {
            wait_unavailable: error.message.starts_with(progress_wait::WAIT_UNAVAILABLE),
            owner_failed: error.code == 8,
            current_file_cap: error.code == 10,
            ..Self::with_kind(error.kind(), error.message)
        }
    }
}
