//! Injected accept and spawn errors, keyed by the port of the listener so that
//! tests running in parallel do not see each other's.

use parking_lot::Mutex;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::LazyLock;
use std::thread;

static FAILURES: LazyLock<Mutex<HashMap<u16, VecDeque<i32>>>> = LazyLock::new(Mutex::default);
static SPAWN_FAILURES: LazyLock<Mutex<HashSet<u16>>> = LazyLock::new(Mutex::default);

/// The next session worker of the listener on `port` does not start.
pub(in crate::distributed::tcp) fn fail_next_spawn(port: u16) {
    SPAWN_FAILURES.lock().insert(port);
}

pub(in crate::distributed::tcp) fn spawn(
    listener: &TcpListener,
    builder: thread::Builder,
    worker: impl FnOnce() + Send + 'static,
) -> io::Result<thread::JoinHandle<()>> {
    if SPAWN_FAILURES.lock().remove(&listener.local_addr()?.port()) {
        return Err(io::Error::from_raw_os_error(libc::EAGAIN));
    }
    builder.spawn(worker)
}

/// The next accepts of the listener on `port` fail with these error numbers.
pub(in crate::distributed::tcp) fn fail_accepts(port: u16, errnos: impl IntoIterator<Item = i32>) {
    FAILURES.lock().entry(port).or_default().extend(errnos);
}

pub(in crate::distributed::tcp) fn accept(
    listener: &TcpListener,
) -> io::Result<(TcpStream, SocketAddr)> {
    let port = listener.local_addr()?.port();
    let injected = FAILURES.lock().get_mut(&port).and_then(VecDeque::pop_front);
    match injected {
        Some(errno) => Err(io::Error::from_raw_os_error(errno)),
        None => listener.accept(),
    }
}
