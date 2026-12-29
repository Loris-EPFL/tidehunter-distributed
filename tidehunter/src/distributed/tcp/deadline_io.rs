//! Absolute-deadline socket adapter for the blocking transport phases.
//!
//! One absolute deadline bounds the TCP connect, the transport-mode byte, the
//! TLS handshake and the setup probe. Each blocking I/O derives its socket
//! timeout from the remaining budget. The timeout rounds that budget down to
//! whole milliseconds, so an expiry that arrives before the deadline is
//! retried; once the deadline is spent the stage reports
//! `io::ErrorKind::TimedOut`. No step can renew the budget, and the phase
//! cannot outlive the deadline by more than one socket tick.

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

/// Absolute deadline checked for every underlying TLS socket operation, so a
/// trickling peer cannot renew the timeout for each byte of one frame.
pub(super) struct DeadlineIo {
    pub(super) socket: TcpStream,
    /// The absolute deadline of the blocking phase that owns this adapter.
    pub(super) deadline: Instant,
    read_timeout: Option<Duration>,
    write_timeout: Option<Duration>,
}

impl DeadlineIo {
    /// A deadline relative to now, for a stage whose whole budget starts here.
    pub(super) fn new(socket: TcpStream, timeout: Duration) -> io::Result<Self> {
        Self::new_until(socket, Instant::now() + timeout)
    }

    /// One absolute deadline shared by every stage of one setup.
    pub(super) fn new_until(socket: TcpStream, deadline: Instant) -> io::Result<Self> {
        socket.set_nodelay(true)?;
        Ok(Self {
            socket,
            deadline,
            read_timeout: None,
            write_timeout: None,
        })
    }

    fn expired() -> io::Error {
        io::Error::new(io::ErrorKind::TimedOut, "TLS frame deadline expired")
    }

    fn remaining(&self) -> io::Result<Duration> {
        self.deadline
            .checked_duration_since(Instant::now())
            .filter(|duration| !duration.is_zero())
            .ok_or_else(Self::expired)
    }

    fn prepare(&mut self, read: bool) -> io::Result<()> {
        let remaining = self.remaining()?;
        // A sub-microsecond timeout serializes as a zero `timeval`, which a
        // socket treats as no timeout at all. The deadline is spent for this
        // stage; report it instead of blocking without a bound.
        if remaining < Duration::from_micros(1) {
            return Err(Self::expired());
        }
        // Never round a timeout upwards: keep the absolute deadline and use
        // sub-millisecond precision for its final fraction. Reusing the same
        // millisecond avoids a setsockopt for every small TLS read/write.
        let timeout = if remaining >= Duration::from_millis(1) {
            Duration::from_millis(remaining.as_millis() as u64)
        } else {
            remaining
        };
        let cached = if read {
            &mut self.read_timeout
        } else {
            &mut self.write_timeout
        };
        if *cached != Some(timeout) {
            if read {
                self.socket.set_read_timeout(Some(timeout))?;
            } else {
                self.socket.set_write_timeout(Some(timeout))?;
            }
            *cached = Some(timeout);
        }
        Ok(())
    }

    /// One blocking socket operation under the absolute deadline. A blocking
    /// socket reports `WouldBlock` only when its timeout expired; the rounded
    /// timeout can fire before the deadline, so that case retries and the
    /// spent deadline ends the loop with the typed class. Blocking mode is
    /// required: a nonblocking socket would spin here.
    fn blocking<T>(
        &mut self,
        read: bool,
        mut operation: impl FnMut(&mut TcpStream) -> io::Result<T>,
    ) -> io::Result<T> {
        loop {
            self.prepare(read)?;
            match operation(&mut self.socket) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.remaining()?;
                }
                result => return result,
            }
        }
    }
}
impl Read for DeadlineIo {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.blocking(true, |socket| socket.read(&mut bytes[..]))
    }
}
impl Write for DeadlineIo {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.blocking(false, |socket| socket.write(bytes))
    }
    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
    fn write_vectored(&mut self, buffers: &[io::IoSlice<'_>]) -> io::Result<usize> {
        // rustls offers multiple encrypted records together. The default Write
        // implementation only uses the first slice and defeats that batching.
        self.blocking(false, |socket| socket.write_vectored(buffers))
    }
}

#[cfg(test)]
#[path = "deadline_io_tests.rs"]
mod tests;
