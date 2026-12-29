//! Readiness primitives of the durable-progress lane (`Request::DurableProgress`).
//!
//! Design: `checkpoint-work/research/DURABLE-PROGRESS-WAIT-DESIGN-2026-11-18.md`,
//! option A. The coordinator poller and the owner session thread each wait in one
//! `poll(2)` on a fixed set of descriptors instead of repeating empty sweeps:
//!
//! - transport readiness: the session socket;
//! - local wakes: an eventfd that the owner's control completion path signals
//!   after it publishes a reply, the listener's shutdown eventfd, or the
//!   coordinator poller's stop eventfd;
//! - the nearest existing deadline.
//!
//! A wake is never evidence of durability. It only makes the session sweep again.
//! No wire message or persisted format changes.

use super::*;
use std::fs::File;
use std::net::TcpStream;
use std::os::fd::{AsRawFd, RawFd};

mod hooks;
pub(super) use hooks::Probe;
use hooks::WaitProbe;
#[cfg(test)]
pub(super) use hooks::{HookEvent, SPIN_LIMIT, ScriptStep, WaitHook};
#[cfg(test)]
pub(super) mod tests;

/// Prefix of every error that reports a missing or lost readiness capability on
/// the progress lane. The owner sends it in its close notice (plain text, not a
/// wire field); the client classifies the notice with it, so a coordinator stops
/// selecting a route that cannot wait instead of reconnecting to it.
pub(super) const WAIT_UNAVAILABLE: &str = "durable progress wait unavailable";

/// A nonblocking Linux eventfd used as a coalescing wake. A saturated counter
/// already means readable, so `signal` never blocks and never fails on overflow.
pub(crate) struct WakeFd(File);

impl WakeFd {
    pub(super) fn new() -> io::Result<Self> {
        super::super::sys::eventfd().map(|fd| Self(File::from(fd)))
    }

    /// A wake of the progress lane for `purpose`. A failed allocation (for
    /// example EMFILE) is a missing readiness capability: the lane fails closed
    /// with the named error instead of running without the wake.
    pub(crate) fn for_progress(purpose: &str) -> Result<Self, TcpError> {
        Self::named(Self::new(), purpose)
    }

    pub(super) fn named(created: io::Result<Self>, purpose: &str) -> Result<Self, TcpError> {
        created.map_err(|error| TcpError::wait_unavailable(format!("{purpose} eventfd: {error}")))
    }

    /// Make the fd readable. Idempotent until `consume`.
    pub(crate) fn signal(&self) -> io::Result<()> {
        match (&self.0).write(&1u64.to_ne_bytes()) {
            Ok(_) => Ok(()),
            // The counter is at its maximum: the fd is already readable.
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Clear every coalesced signal. Returns whether one was pending.
    pub(super) fn consume(&self) -> io::Result<bool> {
        let mut counter = [0u8; 8];
        match (&self.0).read(&mut counter) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) fn raw(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

/// Wakes the owner session of one control request after its reply is
/// published. Owner: the request's `ControlWork`, then its hub `Waiter`. It is
/// dropped only after `control::deliver` sent the `WorkCompletion` to the bounded
/// session inbox (or after the reply was abandoned by a panic), so a session that
/// consumes the wake before it harvests the inbox either finds the reply or sees
/// the fd readable again. Every completion path (immediate result, nudge error,
/// worker panic, full or stopped hub, fence or seal retirement, hub stop) ends in
/// that drop. It holds no log reference and never blocks.
pub(super) struct CompletionNotify {
    wake: Arc<WakeFd>,
    probe: Probe,
}

impl CompletionNotify {
    /// The hub registered the poll that owns this notify.
    pub(super) fn parked(&self, id: u64) {
        self.probe.parked(id);
    }
}

impl Drop for CompletionNotify {
    fn drop(&mut self) {
        // An eventfd write fails only for a wrong buffer size or a full counter;
        // neither can occur (`signal` maps the full counter to success).
        let _ = self.wake.signal();
    }
}

/// What ended one parked wait. A caller always sweeps again afterwards.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Woke {
    /// Socket readiness (including peer close or socket error).
    Transport,
    /// The owner's durable-progress completion eventfd.
    Completion,
    /// The listener shutdown or coordinator stop eventfd.
    Stop,
    /// The wait deadline passed.
    Deadline,
    /// EINTR or readiness that the next sweep does not confirm.
    Spurious,
}

#[derive(Clone, Copy)]
enum Role {
    Socket,
    Completion,
    Stop,
}

/// Socket, completion wake, listener shutdown and database close.
const WAIT_FDS: usize = 4;

/// The fixed descriptor set of one parked wait, on the stack.
pub(super) struct WaitSet {
    fds: [libc::pollfd; WAIT_FDS],
    roles: [Role; WAIT_FDS],
    len: usize,
    deadline: Option<Instant>,
    probe: WaitProbe,
}

impl WaitSet {
    pub(super) fn new(deadline: Instant) -> Self {
        Self::new_until(Some(deadline))
    }

    /// A wait with an optional deadline. `None` waits until a descriptor is
    /// ready; it has no periodic timeout.
    pub(super) fn new_until(deadline: Option<Instant>) -> Self {
        Self {
            fds: [libc::pollfd {
                fd: -1,
                events: 0,
                revents: 0,
            }; WAIT_FDS],
            roles: [Role::Socket; WAIT_FDS],
            len: 0,
            deadline,
            probe: WaitProbe::default(),
        }
    }

    /// Report this wait, for the outstanding request `id`, to `probe`.
    pub(super) fn instrument(&mut self, probe: &Probe, id: u64) {
        self.probe.arm(probe, id);
    }

    fn add(&mut self, fd: RawFd, events: i16, role: Role) -> io::Result<()> {
        let (Some(slot), Some(slot_role)) =
            (self.fds.get_mut(self.len), self.roles.get_mut(self.len))
        else {
            return Err(io::Error::other("durable progress wait set is full"));
        };
        *slot = libc::pollfd {
            fd,
            events,
            revents: 0,
        };
        *slot_role = role;
        self.len += 1;
        Ok(())
    }

    pub(super) fn socket(&mut self, socket: &TcpStream) -> io::Result<()> {
        self.add(socket.as_raw_fd(), libc::POLLIN, Role::Socket)
    }

    /// Wait for an incoming connection on the listening socket.
    pub(super) fn listener(&mut self, listener: &TcpListener) -> io::Result<()> {
        self.add(listener.as_raw_fd(), libc::POLLIN, Role::Socket)
    }

    /// Wait until the socket accepts output (for a cold host response).
    pub(super) fn socket_write(&mut self, socket: &TcpStream) -> io::Result<()> {
        self.add(socket.as_raw_fd(), libc::POLLOUT, Role::Socket)
    }

    pub(super) fn completion(&mut self, wake: &WakeFd) -> io::Result<()> {
        self.add(wake.raw(), libc::POLLIN, Role::Completion)
    }

    pub(super) fn stop(&mut self, wake: &WakeFd) -> io::Result<()> {
        self.add(wake.raw(), libc::POLLIN, Role::Stop)
    }

    /// Adds a caller-owned level-triggered wake descriptor (for example an
    /// eventfd) whose readiness ends the wait as a local wake.
    pub(super) fn wake_fd(&mut self, fd: RawFd) -> io::Result<()> {
        self.add(fd, libc::POLLIN, Role::Completion)
    }

    /// One readiness wait. The timeout rounds up to whole milliseconds, so a
    /// timeout return is at or past the deadline and the caller never re-enters
    /// for a sub-millisecond remainder.
    /// # Errors
    /// A failed `poll`, an invalid descriptor, or an error condition on an
    /// eventfd: the readiness capability is lost. Socket errors and hangups are
    /// `Woke::Transport`, so ordinary progress reports the peer loss.
    pub(super) fn wait(&mut self) -> io::Result<Woke> {
        let mut probe = std::mem::take(&mut self.probe);
        let woke = match probe.enter() {
            Some(scripted) => scripted?,
            None => self.poll_once()?,
        };
        probe.woke(woke);
        Ok(woke)
    }

    fn poll_once(&mut self) -> io::Result<Woke> {
        let timeout = match self.deadline {
            Some(deadline) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Ok(Woke::Deadline);
                }
                libc::c_int::try_from(remaining.as_nanos().div_ceil(1_000_000))
                    .unwrap_or(libc::c_int::MAX)
            }
            // No deadline: block until a descriptor is ready.
            None => -1,
        };
        let fds = self
            .fds
            .get_mut(..self.len)
            .ok_or_else(|| io::Error::other("durable progress wait set is invalid"))?;
        let count = libc::nfds_t::try_from(fds.len())
            .map_err(|_| io::Error::other("durable progress wait set is too large"))?;
        // SAFETY: `fds` is an initialized, writable stack array of `count`
        // pollfd entries for the whole call. poll retains neither the pointer nor
        // the descriptors, which their owners keep open during this call.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), count, timeout) };
        if ready < 0 {
            let error = io::Error::last_os_error();
            return if error.kind() == io::ErrorKind::Interrupted {
                Ok(Woke::Spurious)
            } else {
                Err(error)
            };
        }
        if ready == 0 {
            return Ok(
                if self
                    .deadline
                    .is_some_and(|deadline| Instant::now() >= deadline)
                {
                    Woke::Deadline
                } else {
                    Woke::Spurious
                },
            );
        }
        let mut woke = Woke::Spurious;
        for (descriptor, role) in fds.iter().zip(self.roles) {
            if descriptor.revents == 0 {
                continue;
            }
            if descriptor.revents & libc::POLLNVAL != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "durable progress wait descriptor is invalid",
                ));
            }
            let failed = descriptor.revents & libc::POLLERR != 0;
            let next = match role {
                Role::Socket => Woke::Transport,
                Role::Completion | Role::Stop if failed => {
                    return Err(io::Error::other("durable progress wake fd failed"));
                }
                Role::Completion => Woke::Completion,
                Role::Stop => Woke::Stop,
            };
            // Stop wins, then a local completion, then transport readiness.
            woke = match (woke, next) {
                (Woke::Stop, _) | (_, Woke::Stop) => Woke::Stop,
                (Woke::Completion, _) | (_, Woke::Completion) => Woke::Completion,
                _ => next,
            };
        }
        Ok(woke)
    }
}

impl TcpError {
    /// A missing or lost readiness capability on the progress lane.
    pub(crate) fn wait_unavailable(detail: impl fmt::Display) -> Self {
        let mut error = Self::new(format!("{WAIT_UNAVAILABLE}: {detail}"));
        error.wait_unavailable = true;
        error
    }

    /// The owner's close notice, classified by its stable prefix.
    ///
    /// A request that outlived the owner's deadline is a timeout at its
    /// caller too. Treating the notice as an untyped failure would let a late
    /// read control request poison the read authority for every member.
    pub(super) fn owner_closed(reason: &str) -> Self {
        let timed_out = reason.starts_with("owner request deadline expired:");
        let kind = if timed_out {
            std::io::ErrorKind::TimedOut
        } else {
            std::io::ErrorKind::Other
        };
        let mut error = Self::with_kind(kind, format!("owner closed the session: {reason}"));
        error.wait_unavailable = reason.starts_with(WAIT_UNAVAILABLE);
        error
    }

    /// Whether the progress lane cannot wait without spinning on this route.
    /// A coordinator does not reconnect to such a route.
    pub(crate) fn is_wait_unavailable(&self) -> bool {
        self.wait_unavailable
    }
}

/// Owner side of the wake, kept by the session (lazily) and by its notifies.
pub(super) struct CompletionWake {
    wake: Option<Arc<WakeFd>>,
    pub(super) probe: Probe,
}

impl CompletionWake {
    pub(super) fn new(probe: Probe) -> Self {
        Self { wake: None, probe }
    }

    /// The session's eventfd, allocated at its first worker request.
    pub(super) fn fd(&self) -> Option<&WakeFd> {
        self.wake.as_deref()
    }

    pub(super) fn notify(&mut self) -> Result<CompletionNotify, TcpError> {
        let wake = match &self.wake {
            Some(wake) => wake.clone(),
            None => {
                let wake = Arc::new(WakeFd::for_progress("owner completion wake")?);
                self.wake = Some(wake.clone());
                wake
            }
        };
        Ok(CompletionNotify {
            wake,
            probe: self.probe.clone(),
        })
    }

    /// Consume the coalesced wake. Call at the start of a sweep, before the
    /// session harvests its completion inbox.
    pub(super) fn consume(&self) -> Result<(), TcpError> {
        if let Some(wake) = &self.wake {
            wake.consume().map_err(TcpError::wait_unavailable)?;
        }
        Ok(())
    }
}

/// Coordinator side: the dedicated progress client's opt-in state.
pub(super) struct ClientProgressWait {
    /// Level-triggered stop wake of the owning poller. Never drained here.
    pub(super) stop: Arc<WakeFd>,
    pub(super) probe: Probe,
}

impl ClientProgressWait {
    pub(super) fn new(stop: Arc<WakeFd>) -> Self {
        Self {
            stop,
            probe: Probe::default(),
        }
    }
}
