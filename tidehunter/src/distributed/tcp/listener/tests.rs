use super::hooks::{fail_accepts, fail_next_spawn};
use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;
use std::sync::mpsc;

fn trusted() -> TlsFiles {
    TlsFiles {
        transport: Transport::TcpTrusted,
        ca: Default::default(),
        cert: Default::default(),
        key: Default::default(),
        server_name: String::new(),
    }
}

/// Serve `listener` until one of `connections` clients has a session, and
/// require that session and a clean stop.
fn expect_a_session(listener: TcpListener, connections: usize) {
    let address = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(ServeShutdown::new().unwrap());
    let (served, sessions) = mpsc::sync_channel(1);
    let handler: SessionHandler = Arc::new(move |id, _session, _verifier, _shutdown| {
        served.send(id).unwrap();
        Ok(())
    });
    let stop = shutdown.clone();
    let server = thread::spawn(move || {
        serve_listener(listener, trusted(), TcpLimits::default(), stop, handler)
    });
    let tls = trusted();
    let _clients: Vec<_> = (0..connections)
        .map(|_| {
            open_client_session(
                &address,
                &tls,
                tls.client_config_with_identity().unwrap(),
                Instant::now() + PROGRESS_CAP,
            )
        })
        .collect();
    let session = sessions.recv_timeout(PROGRESS_CAP);
    shutdown.stop();
    let result = server.join().unwrap();
    assert!(
        session.is_ok(),
        "a connection after the failure is served: {result:?}"
    );
    result.unwrap();
}

/// accept(2) reports the pending network errors of one new socket, and
/// descriptor or memory exhaustion, which end when other connections close.
/// None of them is a reason to stop serving every database.
#[test]
fn accept_errors_of_one_connection_or_of_exhaustion_do_not_stop_the_server() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    fail_accepts(
        listener.local_addr().unwrap().port(),
        [libc::EMFILE, libc::ENETUNREACH, libc::ECONNABORTED],
    );
    expect_a_session(listener, 1);
}

/// A thread that cannot start refuses its connection, not the server.
#[test]
fn a_failed_session_spawn_refuses_only_that_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    fail_next_spawn(listener.local_addr().unwrap().port());
    expect_a_session(listener, 2);
}
