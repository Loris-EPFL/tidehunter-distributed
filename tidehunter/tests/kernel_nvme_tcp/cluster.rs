//! Storage nodes and coordinator processes on this host, over kernel NVMe/TCP.

use crate::coordinator::{COORDINATOR_ENV, COORDINATOR_TEST, REPLY};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

/// Bound on every step: startup, one command, shutdown.
const DEADLINE: Duration = Duration::from_secs(120);
/// Prefix of every subsystem the engine publishes.
pub const SUBSYSTEM_PREFIX: &str = "nqn.2026-01.local.tidehunter:";

/// A child process that is stopped when the test ends.
struct Process(Child);

impl Process {
    fn signal(&self, signal: libc::c_int) {
        let pid = libc::pid_t::try_from(self.0.id()).expect("process id");
        // SAFETY: `kill` takes two integers; the child is not yet waited for,
        // so the id still names it.
        assert_eq!(unsafe { libc::kill(pid, signal) }, 0, "signal a child");
    }

    /// Whether the child ended with success before the deadline.
    fn wait(&mut self) -> Option<bool> {
        let deadline = Instant::now() + DEADLINE;
        while Instant::now() < deadline {
            if let Some(status) = self.0.try_wait().expect("wait for a child") {
                return Some(status.success());
            }
            thread::sleep(Duration::from_millis(10));
        }
        None
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            // A failed test still revokes the exports of its nodes.
            self.signal(libc::SIGTERM);
            if self.wait().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }
}

/// The lines a child prints, read on a thread so that every wait is bounded.
fn lines(child: &mut Child) -> Receiver<String> {
    let stdout = child.stdout.take().expect("piped stdout");
    let (send, receive) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if send.send(line).is_err() {
                break;
            }
        }
    });
    receive
}

/// One `tidehunter-storage-node`. Its target pool is `slot`, so two nodes with
/// the same slot would publish on the same ports.
pub struct Node {
    config: PathBuf,
    address: String,
    process: Option<Process>,
}

impl Node {
    pub fn start(directory: &Path, name: &str, slot: u16) -> Self {
        let address = free_address();
        let base = 32 * slot;
        let config = directory.join(format!("{name}.yaml"));
        let document = format!(
            "listen: {address}
tls:
  transport:
    kind: tcp-trusted
host:
  root: {root}
  trusted_coordinator_id: {id:?}
  live_target_pool:
    address: 127.0.0.1
    transport: tcp
    public_port_base: {public_port}
    public_service_base: {public_service}
    commissioning_port_base: {commissioning_port}
    commissioning_service_base: {commissioning_service}
",
            root = directory.join(name).display(),
            id = [0x7d_u8; 32],
            public_port = 1 + base,
            public_service = 4420 + base,
            commissioning_port = 17 + base,
            commissioning_service = 4436 + base,
        );
        std::fs::write(&config, document).expect("write the node configuration");
        let mut node = Self {
            config,
            address,
            process: None,
        };
        node.restart();
        node
    }

    /// Starts the node on its root and address, after [`Self::kill`] or
    /// [`Self::stop`].
    pub fn restart(&mut self) {
        assert!(self.process.is_none(), "the node is running");
        let mut child = Command::new(env!("CARGO_BIN_EXE_tidehunter-storage-node"))
            .arg(&self.config)
            .stdout(Stdio::piped())
            .spawn()
            .expect("start a storage node");
        let output = lines(&mut child);
        let process = Process(child);
        let ready = output.recv_timeout(DEADLINE).expect("no ready line");
        assert_eq!(ready, format!("listening on {}", self.address));
        self.process = Some(process);
    }

    /// Ends the process without any cleanup, as a crash does.
    pub fn kill(&mut self) {
        let mut process = self.process.take().expect("the node is running");
        process.0.kill().expect("kill a node");
        process.wait().expect("the killed node did not end");
    }

    /// SIGTERM: the node revokes its targets and exits with success.
    pub fn stop(&mut self) {
        let mut process = self.process.take().expect("the node is running");
        process.signal(libc::SIGTERM);
        assert_eq!(process.wait(), Some(true), "the node did not stop cleanly");
    }
}

fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a free port");
    listener.local_addr().expect("local address").to_string()
}

/// The configuration of one database with one WAL partition per node, in the
/// order of `nodes`. `database` gives each database its own host identity.
pub fn database_config(directory: &Path, database: u8, nodes: &[&Node]) -> PathBuf {
    // 8 MiB WAL files of 4 MiB fragments, so that replay crosses both.
    let fragment: u64 = 4 << 20;
    let partitions: Vec<usize> = (0..nodes.len()).collect();
    let endpoints: String = nodes
        .iter()
        .enumerate()
        .map(|(partition, node)| {
            format!(
                "  - {{partition: {partition}, address: \"{}\", server_name: node}}\n",
                node.address
            )
        })
        .collect();
    let byte = format!("{database:02x}");
    let uuid = format!(
        "{0}-{1}-{1}-{1}-{2}",
        byte.repeat(4),
        byte.repeat(2),
        byte.repeat(6)
    );
    let document = format!(
        "storage:
  partitions: {partitions:?}
  batch_limits: {{max_operations: 32, max_encoded_bytes: {batch}}}
  group_limits: {{max_batches: 32, max_encoded_bytes: {group}}}
  fragment_bytes: {fragment}
  wal_file_bytes: {wal_file}
  max_batches_per_partition: 1000000
  max_reference_metadata_bytes: 268435456
endpoints:
{endpoints}tls:
  transport:
    kind: tcp-trusted
timeout: {{secs: 30, nanos: 0}}
max_pending_batches: 128
max_pending_bytes: 67108864
# Every read reaches the owners.
read_cache_bytes: 0
live_nvme:
  host_nqn: nqn.2014-08.org.nvmexpress:uuid:{uuid}
  host_id: {host_id:?}
  max_inflight_requests: 64
  max_inflight_bytes: 16777216
  connect_timeout_ms: 30000
  io_timeout_ms: 30000
  queue_geometry: {{io_queues: 4, queue_size: 128}}
",
        batch = 3 << 20,
        group = fragment - 8,
        wal_file = 2 * fragment,
        host_id = [database; 16],
    );
    let path = directory.join(format!("database-{database}.yaml"));
    std::fs::write(&path, document).expect("write the database configuration");
    path
}

/// One coordinator process, driven line by line (see `coordinator`).
pub struct Coordinator {
    process: Process,
    stdin: ChildStdin,
    output: Receiver<String>,
}

impl Coordinator {
    /// Starts the process. The first reply reports the open.
    pub fn start(config: &Path) -> (Self, Result<String, String>) {
        let mut child = Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", COORDINATOR_TEST, "--ignored", "--nocapture"])
            .env(COORDINATOR_ENV, config)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start a coordinator");
        let stdin = child.stdin.take().expect("piped stdin");
        let output = lines(&mut child);
        let coordinator = Self {
            process: Process(child),
            stdin,
            output,
        };
        let opened = coordinator.reply();
        (coordinator, opened)
    }

    pub fn open(config: &Path) -> Self {
        let (coordinator, opened) = Self::start(config);
        opened.expect("open the database");
        coordinator
    }

    pub fn signal(&self, signal: libc::c_int) {
        self.process.signal(signal);
    }

    /// Sends a command without waiting for its [`Self::reply`].
    pub fn send(&mut self, command: &str) {
        writeln!(self.stdin, "{command}").expect("send a command");
    }

    pub fn reply(&self) -> Result<String, String> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = self.output.recv_timeout(left).expect("no reply");
            // The test runner prints its own lines around the replies.
            if let Some((_, reply)) = line.split_once(REPLY) {
                return match reply.split_once(' ') {
                    Some(("error", error)) => Err(error.to_owned()),
                    Some(("ok", value)) => Ok(value.to_owned()),
                    _ => Ok(String::new()),
                };
            }
        }
    }

    pub fn command(&mut self, command: &str) -> Result<String, String> {
        self.send(command);
        self.reply()
    }

    pub fn run(&mut self, command: &str) -> String {
        self.command(command)
            .unwrap_or_else(|error| panic!("{command}: {error}"))
    }

    /// Ends the process without closing the database, as a crash does.
    pub fn kill(mut self) {
        self.process.0.kill().expect("kill a coordinator");
        self.process
            .wait()
            .expect("the killed coordinator did not end");
    }

    /// Closes the database and exits.
    pub fn close(mut self) {
        self.run("exit");
        assert_eq!(
            self.process.wait(),
            Some(true),
            "the coordinator did not exit cleanly"
        );
    }
}

/// Fails if a subsystem of the engine is still published on this host.
pub fn assert_no_subsystem_is_published() {
    let subsystems = std::fs::read_dir("/sys/kernel/config/nvmet/subsystems")
        .expect("list the published subsystems");
    for subsystem in subsystems {
        let name = subsystem.expect("subsystem entry").file_name();
        assert!(
            !name.to_string_lossy().starts_with(SUBSYSTEM_PREFIX),
            "still published: {name:?}"
        );
    }
}

/// A directory on a disk file system, because the targets open their WAL files
/// with direct I/O, and below directories that only root can write, because an
/// owner publishes no other path.
pub fn scratch_directory() -> tempdir::TempDir {
    tempdir::TempDir::new_in("/var/lib", "tidehunter-kernel").expect("scratch directory")
}
