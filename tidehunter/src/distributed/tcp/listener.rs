//! Bounded accept loop and transport session setup shared by the owner host
//! and the protocol-test database server. The handler receives an
//! authenticated (or explicitly trusted) session before its first request.

use super::*;
use std::net::{SocketAddr, TcpStream};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd as _;
use std::sync::atomic::AtomicU64;
use std::sync::mpsc::Receiver;

mod hooks;
#[cfg(test)]
mod tests;

/// Pause after a failed accept or session spawn: an exhaustion that lasts must
/// not spin, and it logs at most ten lines a second.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/// Time between two lines about refused connections.
const REFUSAL_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// Keepalive probes of an accepted connection: the first after a minute of
/// silence, then every ten seconds, and six without an answer end it. A host
/// that died or was cut off sends nothing more, and until its sessions end the
/// owner keeps the files their reads pinned. The peer's kernel answers the
/// probes, so a stopped or paused process keeps its sessions.
#[cfg(target_os = "linux")]
const KEEPALIVE: [(libc::c_int, libc::c_int, libc::c_int); 4] = [
    (libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1),
    (libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, 60),
    (libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, 10),
    (libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 6),
];

/// Serves one accepted session to completion. Called on a bounded worker.
pub(super) type SessionHandler = Arc<
    dyn Fn(
            u64,
            reactor::Session,
            Option<&dyn rustls::server::danger::ClientCertVerifier>,
            &ServeShutdown,
        ) -> Result<(), TcpError>
        + Send
        + Sync,
>;

/// Bounded reusable session workers. Shutdown stops acceptance, drains the
/// bounded socket queue and joins workers; frame I/O has absolute deadlines.
/// The socket queue holds at most `limits.max_connections` sockets; a
/// connection above the limit is closed at accept (reject policy).
pub(super) fn serve_listener(
    listener: TcpListener,
    tls: TlsFiles,
    limits: TcpLimits,
    shutdown: Arc<ServeShutdown>,
    handler: SessionHandler,
) -> Result<(), TcpError> {
    let server = tls.server_config()?;
    let transport = tls.transport;
    listener.set_nonblocking(true)?;
    let connections = Arc::new(AtomicUsize::new(0));
    // One identity per accepted connection. Owner read pins are recorded under
    // it, so a disconnect can release them (`release_session_pins`).
    let sessions = Arc::new(AtomicU64::new(1));
    let worker_exited = Arc::new(AtomicBool::new(false));
    let worker_exit = Arc::new(WakeFd::for_progress("listener worker exit wake")?);
    let (accepted, sockets) =
        std::sync::mpsc::sync_channel::<(TcpStream, ConnectionPermit)>(limits.max_connections);
    let sockets = Arc::new(Mutex::new(sockets));
    let mut threads: Vec<thread::JoinHandle<()>> = Vec::new();
    let mut accept_error = None;
    let mut refusal_logged: Option<std::time::Instant> = None;
    // This service loop intentionally lives until shutdown. Workers grow
    // only to the admitted peak, never beyond max_connections. Do not join
    // individual sessions here: is_finished does not mean OS thread exit
    // has finished, including io_uring's kernel-task cleanup.
    while !shutdown.is_stopped() {
        if worker_exited.load(Ordering::Acquire) {
            accept_error = Some(io::Error::other("session worker exited unexpectedly"));
            break;
        }
        match hooks::accept(&listener) {
            Ok((socket, _)) => {
                let active = connections.load(Ordering::Acquire);
                if active >= limits.max_connections {
                    drop(socket);
                    if refusal_logged.is_none_or(|at| at.elapsed() >= REFUSAL_LOG_INTERVAL) {
                        eprintln!(
                            "refused a connection: all {} of limits.max_connections are open",
                            limits.max_connections
                        );
                        refusal_logged = Some(std::time::Instant::now());
                    }
                    continue;
                }
                if active >= threads.len() {
                    let worker = Worker {
                        handler: handler.clone(),
                        server: server.clone(),
                        sessions: Arc::clone(&sessions),
                        shutdown: shutdown.clone(),
                        sockets: sockets.clone(),
                        transport: transport.clone(),
                        limits,
                    };
                    let exit = (Arc::clone(&worker_exited), Arc::clone(&worker_exit));
                    let builder = thread::Builder::new().name("value-wal-session".into());
                    let body = move || {
                        // Built in the thread: a closure that never starts is
                        // dropped, and that is no worker exit.
                        let (exited, wake) = exit;
                        let _exit = WorkerExit { exited, wake };
                        worker.run();
                    };
                    match hooks::spawn(&listener, builder, body) {
                        Ok(handle) => threads.push(handle),
                        Err(error) => {
                            eprintln!(
                                "storage control connection refused, no session thread: {error}"
                            );
                            drop(socket);
                            if let Err(error) = pause_after_failure(&shutdown) {
                                accept_error = Some(error);
                                break;
                            }
                            continue;
                        }
                    }
                }
                connections.fetch_add(1, Ordering::AcqRel);
                if let Err(error) =
                    accepted.try_send((socket, ConnectionPermit(connections.clone())))
                {
                    accept_error = Some(io::Error::other(format!(
                        "bounded session queue failed: {error}"
                    )));
                    break;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if let Err(error) =
                    wait_for_connection(&listener, &shutdown, &worker_exit, &worker_exited)
                {
                    accept_error = Some(error);
                    break;
                }
            }
            Err(error) if listener_broken(&error) => {
                accept_error = Some(error);
                break;
            }
            // A pending network error of the new socket, or exhaustion that
            // ends when other connections close (accept(2), "Error handling").
            Err(error) => {
                eprintln!("storage control accept failed, retrying: {error}");
                if let Err(error) = pause_after_failure(&shutdown) {
                    accept_error = Some(error);
                    break;
                }
            }
        }
    }
    shutdown.stop();
    drop(accepted);
    drop(sockets);
    for handle in threads {
        if handle.join().is_err() && accept_error.is_none() {
            accept_error = Some(io::Error::other("session worker panicked"));
        }
    }
    match accept_error {
        Some(error) => Err(error.into()),
        None => Ok(()),
    }
}

/// One of the listener's connections, counted until its session ends.
struct ConnectionPermit(Arc<AtomicUsize>);

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Tells the accept loop that a worker thread ended.
struct WorkerExit {
    exited: Arc<AtomicBool>,
    wake: Arc<WakeFd>,
}

impl Drop for WorkerExit {
    fn drop(&mut self) {
        // Release publishes the exit before the wake makes it visible.
        self.exited.store(true, Ordering::Release);
        let _ = self.wake.signal();
    }
}

/// What one session worker takes from its listener.
struct Worker {
    handler: SessionHandler,
    server: ServerTlsConfig,
    sessions: Arc<AtomicU64>,
    shutdown: Arc<ServeShutdown>,
    sockets: Arc<Mutex<Receiver<(TcpStream, ConnectionPermit)>>>,
    transport: Transport,
    limits: TcpLimits,
}

impl Worker {
    /// Serve one connection after another until the listener closes the
    /// bounded socket channel.
    fn run(self) {
        loop {
            let work = self.sockets.lock().recv();
            let Ok((socket, _permit)) = work else {
                break;
            };
            if self.shutdown.is_stopped() {
                continue;
            }
            let session_id = self.sessions.fetch_add(1, Ordering::Relaxed);
            let result = accept_session(socket, &self.server, self.limits, &self.transport)
                .and_then(|(session, verifier)| {
                    (self.handler)(session_id, session, verifier.as_deref(), &self.shutdown)
                });
            if let Err(error) = result {
                eprintln!("storage control connection closed: {error}");
            }
        }
    }
}

/// Whether an accept error says that the listening socket itself is unusable.
fn listener_broken(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EBADF | libc::EFAULT | libc::EINVAL | libc::ENOTSOCK)
    )
}

/// Wait `ACCEPT_RETRY_DELAY`, or less if the server stops.
fn pause_after_failure(shutdown: &ServeShutdown) -> io::Result<()> {
    let mut set = progress_wait::WaitSet::new(Instant::now() + ACCEPT_RETRY_DELAY);
    set.stop(shutdown.wake())?;
    if !shutdown.is_stopped() {
        set.wait()?;
    }
    Ok(())
}

/// Wait for a connection, shutdown, or a worker exit. Arm the descriptors,
/// then check both flags, then wait: a stop or exit after the check signals
/// its armed fd, and one before it is seen by the check.
fn wait_for_connection(
    listener: &TcpListener,
    shutdown: &ServeShutdown,
    worker_exit: &WakeFd,
    worker_exited: &AtomicBool,
) -> io::Result<()> {
    let mut set = progress_wait::WaitSet::new_until(None);
    set.listener(listener)?;
    set.stop(shutdown.wake())?;
    set.wake_fd(worker_exit.raw())?;
    if shutdown.is_stopped() || worker_exited.load(Ordering::Acquire) {
        return Ok(());
    }
    let _ = set.wait()?;
    Ok(())
}

type Verifier = Arc<dyn rustls::server::danger::ClientCertVerifier>;

#[cfg(target_os = "linux")]
fn keep_alive(socket: &TcpStream) -> io::Result<()> {
    for (level, option, value) in KEEPALIVE {
        // SAFETY: `socket` is borrowed, so its descriptor is open for the call.
        // The pointer and the length name one `c_int` that outlives it, which
        // the kernel only reads.
        let result = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                level,
                option,
                std::ptr::from_ref(&value).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if result != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Storage owners run on Linux; other systems only build them.
#[cfg(not(target_os = "linux"))]
fn keep_alive(_: &TcpStream) -> io::Result<()> {
    Ok(())
}

/// Transport handshake of one accepted socket: mode preface for the trusted
/// transport, otherwise the TLS handshake with client authentication.
fn accept_session(
    socket: TcpStream,
    config: &ServerTlsConfig,
    limits: TcpLimits,
    transport: &Transport,
) -> Result<(reactor::Session, Option<Verifier>), TcpError> {
    keep_alive(&socket)?;
    let mut io = DeadlineIo::new(socket, limits.io_timeout)?;
    if transport.is_native() {
        read_transport_mode(&mut io, transport)?;
        return Ok((reactor::Session::new_plain(io)?, None));
    }
    let server_config = config
        .config
        .as_ref()
        .ok_or_else(|| TcpError::new("TLS transport has no server credentials"))?;
    let verifier = config
        .verifier
        .as_ref()
        .ok_or_else(|| TcpError::new("TLS transport has no peer verifier"))?;
    let mut conn = ServerConnection::new(Arc::clone(server_config)).map_err(TcpError::component)?;
    conn.set_buffer_limit(Some(reactor::TLS_BUFFER_BYTES));
    while conn.is_handshaking() {
        conn.complete_io(&mut io)?;
    }
    if conn.alpn_protocol() != Some(transport.alpn().as_slice()) {
        return Err(TcpError::new("unsupported authenticated protocol"));
    }
    let stream = StreamOwned::new(conn, io);
    Ok((
        reactor::Session::new(stream.conn.into(), stream.sock)?,
        Some(Arc::clone(verifier)),
    ))
}

/// Connect and run the transport handshake of `tls.transport` against one
/// numeric endpoint. Shared by database and host-scope clients.
pub(super) fn open_client_session(
    endpoint: &str,
    tls: &TlsFiles,
    client_config: ClientTlsConfig,
    deadline: Instant,
) -> Result<reactor::Session, TcpError> {
    let address: SocketAddr = endpoint.parse().map_err(|_| {
        TcpError::new("endpoint must be numeric IP:port; set TLS server_name separately")
    })?;
    let budget = deadline.saturating_duration_since(Instant::now());
    if budget.is_zero() {
        return Err(TcpError::with_kind(
            std::io::ErrorKind::TimedOut,
            "client connect deadline expired",
        ));
    }
    let socket = TcpStream::connect_timeout(&address, budget)?;
    let mut io = DeadlineIo::new_until(socket, deadline)?;
    if tls.transport.is_native() {
        write_transport_mode(&mut io, &tls.transport)?;
        reactor::Session::new_plain(io)
    } else {
        let name = ServerName::try_from(tls.server_name.clone()).map_err(TcpError::component)?;
        let client_tls_config = client_config
            .config
            .ok_or_else(|| TcpError::new("TLS transport has no client credentials"))?;
        let mut conn =
            ClientConnection::new(client_tls_config, name).map_err(TcpError::component)?;
        conn.set_buffer_limit(Some(reactor::TLS_BUFFER_BYTES));
        while conn.is_handshaking() {
            conn.complete_io(&mut io)?;
        }
        if conn.alpn_protocol() != Some(tls.transport.alpn().as_slice()) {
            return Err(TcpError::new(
                "required authenticated transport was not negotiated",
            ));
        }
        let stream = StreamOwned::new(conn, io);
        reactor::Session::new(stream.conn.into(), stream.sock)
    }
}
