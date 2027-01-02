use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::thread;

pub(in crate::distributed::tcp) fn accept(
    listener: &TcpListener,
) -> io::Result<(TcpStream, SocketAddr)> {
    listener.accept()
}

/// Start a session worker of `listener`.
pub(in crate::distributed::tcp) fn spawn(
    _listener: &TcpListener,
    builder: thread::Builder,
    worker: impl FnOnce() + Send + 'static,
) -> io::Result<thread::JoinHandle<()>> {
    builder.spawn(worker)
}
