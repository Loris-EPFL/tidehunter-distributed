use super::*;

/// One failed operation with its path. The typed cause stays in the source
/// chain, so `controller_lost` still classifies a wrapped verify error.
#[derive(Debug)]
pub(super) struct ContextError {
    message: String,
    cause: io::Error,
}

impl std::fmt::Display for ContextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ContextError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

pub(super) fn with_context(operation: &str, path: &Path, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        ContextError {
            message: format!("{operation} {}: {error}", path.display()),
            cause: error,
        },
    )
}

/// What a connect worker that outlived its caller left behind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LateReturn {
    /// No controller and no intent remain.
    Gone,
    /// A controller may remain, named by its durable intent.
    MayRemain,
}

/// Set by the worker when it returns.
pub(crate) type LateConnect = Arc<OnceLock<LateReturn>>;

/// A connect whose worker may still create a controller after the caller
/// stopped waiting. Until the worker returns its durable intent must not be
/// cleared or reused: a late worker could otherwise create a controller no
/// reopen can retire.
#[derive(Debug)]
pub(crate) struct ConnectWorkerUncertain(LateConnect);

impl std::fmt::Display for ConnectWorkerUncertain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NVMe connect worker outcome is uncertain")
    }
}

impl std::error::Error for ConnectWorkerUncertain {}

pub(super) fn worker_uncertain_error(kind: io::ErrorKind, late: &LateConnect) -> io::Error {
    io::Error::new(kind, ConnectWorkerUncertain(Arc::clone(late)))
}

/// The return slot of a connect whose worker may still create a controller.
/// Walks the source chain, so a context wrapper still classifies; never
/// matches a message.
pub(crate) fn connect_worker_uncertain(error: &io::Error) -> Option<LateConnect> {
    let mut current: &(dyn std::error::Error + 'static) = error.get_ref()?;
    loop {
        if let Some(uncertain) = current.downcast_ref::<ConnectWorkerUncertain>() {
            return Some(Arc::clone(&uncertain.0));
        }
        current = current.source()?;
    }
}

/// A connect failure with its cleanup verdict. The primary error stays the
/// source, so a typed lost cause survives the cleanup note and the acquire
/// callers can still classify it.
pub(super) fn connect_error_after_cleanup(
    primary: io::Error,
    cleanup: io::Result<()>,
) -> io::Error {
    match cleanup {
        Ok(()) => primary,
        Err(error) => io::Error::new(
            primary.kind(),
            ContextError {
                message: format!("{primary}; controller cleanup failed: {error}"),
                cause: primary,
            },
        ),
    }
}

/// The kernel rejects a second controller for an identity it still tracks with
/// `-EALREADY` once `duplicate_connect` is no longer requested.
pub(super) fn already_connected(error: &io::Error) -> bool {
    error.raw_os_error() == Some(libc::EALREADY)
}

/// A fabrics control write the kernel answered with an error. The marker lets
/// the caller resolve a definitive rejection without matching message text.
#[derive(Debug)]
pub(super) struct FabricsWriteError {
    message: String,
    cause: io::Error,
}

impl std::fmt::Display for FabricsWriteError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for FabricsWriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

/// The fabrics control write is the call that returns `-EALREADY`. Keep that
/// errno so the bounded reconcile and the typed fail-stop can recognise it;
/// every other failure gets a typed control-write marker and path context.
pub(super) fn fabrics_connect_error(error: io::Error) -> io::Error {
    if already_connected(&error) {
        error
    } else {
        io::Error::new(
            error.kind(),
            FabricsWriteError {
                message: format!(
                    "connect fabrics control {}: {error}",
                    Path::new("/dev/nvme-fabrics").display()
                ),
                cause: error,
            },
        )
    }
}

/// Whether `error` is the fabrics control write the kernel answered with an
/// error, walking the source chain so a context wrapper still classifies it.
pub(super) fn fabrics_write_failed(error: &io::Error) -> bool {
    error_chain_contains::<FabricsWriteError>(error)
}

/// Marker for a definitive fabrics rejection with proven controller absence.
#[derive(Debug)]
pub(super) struct DefinitiveFabricsRejection {
    message: String,
    cause: io::Error,
}

impl std::fmt::Display for DefinitiveFabricsRejection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for DefinitiveFabricsRejection {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

pub(crate) fn error_chain_contains<T: 'static + std::error::Error>(error: &io::Error) -> bool {
    error_chain_find::<T>(error).is_some()
}

/// The first `T` in the source chain of `error`.
pub(super) fn error_chain_find<T: 'static + std::error::Error>(error: &io::Error) -> Option<&T> {
    let mut current: &(dyn std::error::Error + 'static) = error.get_ref()?;
    loop {
        if let Some(found) = current.downcast_ref::<T>() {
            return Some(found);
        }
        current = current.source()?;
    }
}

/// A definitive rejection (no controller was created, so no I/O was sent on
/// one) whose cause passes by itself: `ECONNRESET` (an RDMA connect the target
/// rejected, for example when it cannot allocate the queue pair; a TCP connect
/// it reset), `ECONNREFUSED` (TCP, no listener or a full backlog) and `ENOMEM`
/// (this host could not allocate the controller or its queues).
pub(crate) fn is_refused_connect(error: &io::Error) -> bool {
    matches!(
        rejection_errno(error),
        Some(libc::ECONNRESET | libc::ECONNREFUSED | libc::ENOMEM)
    )
}

/// The errno of the control write behind a definitive rejection.
pub(super) fn rejection_errno(error: &io::Error) -> Option<i32> {
    // Two walks: `source` of an `io::Error` skips the error it wraps, so one
    // walk from `error` would jump over the rejection's `FabricsWriteError`.
    error_chain_find::<DefinitiveFabricsRejection>(error)
        .and_then(|rejection| error_chain_find::<FabricsWriteError>(&rejection.cause))
        .and_then(|write| write.cause.raw_os_error())
}

/// What a write-protect connect tries again: every definitive rejection, also
/// `EIO` (a target that could not allocate a queue answers with it), `EBUSY`
/// and `ENODEV`. Giving up stops the owner for good, so only an errno that
/// cannot pass by itself fails at once. An error that does not prove the
/// controller absent is never tried again.
pub(crate) fn is_retryable_protect_connect(error: &io::Error) -> bool {
    is_transient_fabrics_rejection(error)
        && !matches!(
            rejection_errno(error),
            Some(libc::EINVAL | libc::EACCES | libc::EPERM)
        )
}

/// A definitive target rejection with no controller present is a bounded
/// transient condition: the caller may retry. The kind is always
/// `ConnectionReset` so `is_transient_break` and the write resume see it.
pub(super) fn transient_fabrics_rejection(error: io::Error) -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionReset,
        DefinitiveFabricsRejection {
            message: format!("transient fabrics connect failure; no controller present: {error}"),
            cause: error,
        },
    )
}

/// Whether `error` is the typed definitive fabrics rejection, walking the
/// source chain so a context wrapper still classifies it.
pub(crate) fn is_transient_fabrics_rejection(error: &io::Error) -> bool {
    error_chain_contains::<DefinitiveFabricsRejection>(error)
}

/// A fabrics rejection whose controller state is ambiguous keeps the durable
/// intent and stays a fail-stop: a non-transient kind so no retry can loop.
pub(super) fn ambiguous_fabrics_failure(error: io::Error) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        ContextError {
            message: format!(
                "fabrics connect failure with an ambiguous controller state; quarantine kept: {error}"
            ),
            cause: error,
        },
    )
}
