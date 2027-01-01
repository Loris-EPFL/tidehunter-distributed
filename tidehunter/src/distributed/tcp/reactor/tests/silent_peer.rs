//! An accepted session against a peer that is silent and against one whose
//! packets are gone, as those of a host that died are.

use super::super::listener::{self, SessionHandler};
use super::super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;
use std::os::unix::fs::MetadataExt;
use std::process::Command;
use std::sync::mpsc;

const INSIDE: &str = "TH_SILENT_PEER";

fn run(program: &str, arguments: &str) {
    let status = Command::new(program)
        .args(arguments.split(' '))
        .status()
        .unwrap_or_else(|error| panic!("{program}: {error}"));
    assert!(status.success(), "{program} {arguments}: {status}");
}

/// Needs root or user namespaces, and `nft`, and takes four minutes, so it runs
/// with `--ignored` only. It runs itself in a network namespace of its own, where
/// it may drop every packet.
#[test]
#[ignore = "needs root or user namespaces, and nft; takes four minutes"]
fn a_silent_peer_keeps_its_session_and_a_lost_one_does_not() {
    if std::env::var_os(INSIDE).is_none() {
        let (_, module) = module_path!().split_once("::").expect("a crate path");
        // Root takes the network namespace alone: a user namespace maps only
        // uid 0, so root could no longer reach a binary in another user's
        // directory.
        let root = std::fs::metadata("/proc/self").expect("this process").uid() == 0;
        let status = Command::new("unshare")
            .arg(if root { "-n" } else { "-rn" })
            .arg(std::env::current_exe().expect("this test binary"))
            .arg(format!(
                "{module}::a_silent_peer_keeps_its_session_and_a_lost_one_does_not"
            ))
            .args(["--exact", "--ignored", "--nocapture"])
            .env(INSIDE, "1")
            .status()
            .expect("unshare runs");
        assert!(status.success(), "the test in its namespace: {status}");
        return;
    }
    run("ip", "link set lo up");
    let tls = TlsFiles {
        transport: Transport::TcpTrusted,
        ca: Default::default(),
        cert: Default::default(),
        key: Default::default(),
        server_name: String::new(),
    };
    let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let address = listener.local_addr().expect("a bound port").to_string();
    let shutdown = Arc::new(ServeShutdown::new().expect("a shutdown"));
    let (started, sessions) = mpsc::sync_channel(1);
    let (ended, ends) = mpsc::sync_channel(1);
    let handler: SessionHandler = Arc::new(move |_, mut session, _, shutdown| {
        started.send(()).expect("the test listens");
        while !shutdown.is_stopped() {
            if let Err(error) = session.receive(1 << 16) {
                ended.send(error.to_string()).expect("the test listens");
                break;
            }
            thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    });
    let (stop, serve_tls) = (shutdown.clone(), tls.clone());
    let server = thread::spawn(move || {
        listener::serve_listener(listener, serve_tls, TcpLimits::default(), stop, handler)
    });
    let _client = listener::open_client_session(
        &address,
        &tls,
        tls.client_config_with_identity().expect("no credentials"),
        Instant::now() + PROGRESS_CAP,
    )
    .expect("a client session");
    sessions.recv_timeout(PROGRESS_CAP).expect("a session");

    // Past the first probe: a peer that only says nothing answers it.
    let silent = ends.recv_timeout(Duration::from_secs(90));
    assert_eq!(silent, Err(mpsc::RecvTimeoutError::Timeout));

    run("nft", "add table ip cut");
    run(
        "nft",
        "add chain ip cut every { type filter hook input priority 0 ; policy drop ; }",
    );
    // Two minutes of unanswered probes, and a margin.
    let lost = ends
        .recv_timeout(Duration::from_secs(180))
        .expect("the session of a lost peer ends");
    assert!(lost.contains("timed out"), "{lost}");
    shutdown.stop();
    server.join().expect("the server").expect("a clean stop");
}
