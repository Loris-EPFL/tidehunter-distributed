//! Process behaviour of `tidehunter-storage-node` that needs no kernel target:
//! startup, the ready line, the stop signals and the exit codes.

use std::io::{BufRead, BufReader, Read};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(60);

/// A node that is killed if the test ends without waiting for it.
struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Node {
    fn start(args: &[&Path]) -> Self {
        let child = Command::new(env!("CARGO_BIN_EXE_tidehunter-storage-node"))
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start the storage node");
        Self(child)
    }

    /// The exit status with everything the node printed after `start`.
    fn wait(&mut self) -> (ExitStatus, String, String) {
        let deadline = Instant::now() + DEADLINE;
        let status = loop {
            if let Some(status) = self.0.try_wait().expect("wait for the node") {
                break status;
            }
            assert!(Instant::now() < deadline, "the node did not exit");
            thread::sleep(Duration::from_millis(10));
        };
        let (mut stdout, mut stderr) = (String::new(), String::new());
        if let Some(mut pipe) = self.0.stdout.take() {
            pipe.read_to_string(&mut stdout).expect("read stdout");
        }
        if let Some(mut pipe) = self.0.stderr.take() {
            pipe.read_to_string(&mut stderr).expect("read stderr");
        }
        (status, stdout, stderr)
    }

    /// Waits for the ready line and returns the address it names.
    fn ready(&mut self) -> SocketAddr {
        let stdout = self.0.stdout.take().expect("piped stdout");
        let (send, receive) = mpsc::channel();
        thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let read = reader.read_line(&mut line);
            let _ = send.send((read.map(|_| line), reader.into_inner()));
        });
        let (line, stdout) = receive.recv_timeout(DEADLINE).expect("no ready line");
        self.0.stdout = Some(stdout);
        let line = line.expect("read the ready line");
        line.strip_prefix("listening on ")
            .and_then(|address| address.trim_end().parse().ok())
            .unwrap_or_else(|| panic!("unexpected first line: {line:?}"))
    }

    fn signal(&self, signal: libc::c_int) {
        let pid = libc::pid_t::try_from(self.0.id()).expect("process id");
        // SAFETY: `kill` takes two integers; the child is not yet waited for, so
        // the id still names it.
        assert_eq!(unsafe { libc::kill(pid, signal) }, 0, "signal the node");
    }
}

fn config(directory: &Path) -> std::path::PathBuf {
    let path = directory.join("node.yaml");
    let config = format!(
        "listen: 127.0.0.1:0
tls:
  transport:
    kind: tcp-trusted
host:
  root: {root}
  trusted_coordinator_id: {id:?}
  live_target_pool:
    address: 127.0.0.1
    transport: tcp
    public_port_base: 1
    public_service_base: 4420
    commissioning_port_base: 17
    commissioning_service_base: 4436
",
        root = directory.join("storage").display(),
        id = [0x7d_u8; 32],
    );
    std::fs::write(&path, config).expect("write the configuration");
    path
}

#[test]
fn serves_until_a_stop_signal_and_exits_cleanly() {
    for signal in [libc::SIGTERM, libc::SIGINT] {
        let directory = tempdir::TempDir::new("storage-node").expect("scratch directory");
        let mut node = Node::start(&[&config(directory.path())]);
        let address = node.ready();
        TcpStream::connect(address).expect("the node accepts sessions");
        node.signal(signal);
        let (status, stdout, stderr) = node.wait();
        assert!(status.success(), "signal {signal}: {status}, {stderr}");
        assert_eq!((stdout.as_str(), stderr.as_str()), ("", ""));
    }
}

#[test]
fn wrong_arguments_exit_with_2() {
    for args in [&[][..], &[Path::new("a"), Path::new("b")][..]] {
        let (status, _, stderr) = Node::start(args).wait();
        assert_eq!(status.code(), Some(2), "{stderr}");
        assert!(stderr.starts_with("usage:"), "{stderr}");
    }
}

#[test]
fn an_unknown_setting_is_refused_with_the_file_name() {
    let directory = tempdir::TempDir::new("storage-node").expect("scratch directory");
    let path = config(directory.path());
    let mut text = std::fs::read_to_string(&path).expect("read the configuration");
    text.push_str("ready_file: ready\n");
    std::fs::write(&path, text).expect("write the configuration");
    let (status, stdout, stderr) = Node::start(&[&path]).wait();
    assert_eq!(status.code(), Some(1), "{stderr}");
    assert_eq!(stdout, "");
    assert!(
        stderr.contains("node.yaml") && stderr.contains("ready_file"),
        "{stderr}"
    );
}
