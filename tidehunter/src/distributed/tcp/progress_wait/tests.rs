//! Durable-progress lane readiness: the actual coordinator
//! client and owner session loops over loopback mTLS, instrumented by test-only
//! wait hooks, plus scripted CQ-arm fixtures. Every assertion follows an issued
//! event; the watchdog only detects a hang.
use super::super::inventory::NodeInventory;
use super::super::tests::{batch, certificates, config, metrics};
use super::super::*;
use super::{HookEvent, SPIN_LIMIT, ScriptStep, WAIT_UNAVAILABLE, WaitHook, WaitSet, WakeFd, Woke};
use crate::distributed::storage::live_append::append_frame;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc;

/// The owner hub never ends a parked poll by time in these tests (except where a
/// test lowers it).
const LONG_CAP: Duration = Duration::from_secs(3600);
/// Only a hang reaches this bound.
const WATCHDOG: Duration = Duration::from_secs(120);
/// Data timeout of both ends; above the watchdog, so a hang is reported by it.
const IO_TIMEOUT: Duration = Duration::from_secs(150);

/// Point `config` at a journal-only live target under `root` and return its
/// configfs tree. The logs an owner fences with it are live.
pub(in crate::distributed::tcp) fn live_fixture(config: &mut NodeConfig, root: &Path) -> PathBuf {
    let configfs = root.join("configfs");
    for name in ["hosts", "ports", "subsystems"] {
        std::fs::create_dir_all(configfs.join(name)).unwrap();
    }
    let state_dir = root.join("target");
    std::fs::create_dir_all(&state_dir).unwrap();
    config.live_target = Some(super::super::tests::live_fixture_target_config(
        &config.partition,
        state_dir,
    ));
    configfs
}

/// An owner with the live target of [`live_fixture`].
pub(in crate::distributed::tcp) fn open_live_node(
    config: &mut NodeConfig,
    root: &Path,
) -> Arc<StorageNode> {
    let configfs = live_fixture(config, root);
    StorageNode::bench_open_live_fixture(config.clone(), metrics(), configfs).unwrap()
}

/// Fence a live owner through its lifecycle gate.
pub(in crate::distributed::tcp) fn fence_live(node: &StorageNode, epoch: u64) {
    node.with_lifecycle(|inventory, slot| {
        NodeInventory::fence(inventory, slot, epoch, &[], false, |_| Ok(()))
    })
    .unwrap();
}

fn submit(
    node: &StorageNode,
    id: u64,
    request: Request,
    completed: &mpsc::SyncSender<reactor::WorkCompletion>,
) {
    let admitted = node.control.try_submit(control::ControlWork {
        id,
        session: 0,
        request,
        limits: TcpLimits::default(),
        queued: None,
        charge: 1,
        completed: completed.clone(),
        progress: None,
    });
    assert!(
        matches!(admitted, control::Submit::Accepted),
        "control queue rejected request {id}"
    );
}

fn receive(
    completions: &mpsc::Receiver<reactor::WorkCompletion>,
    id: u64,
) -> Result<Response, TcpError> {
    let completion = completions
        .recv_timeout(WATCHDOG)
        .expect("watchdog: control reply");
    assert_eq!(completion.id, id);
    completion.response
}

/// A separate control path: one fence of the owner, answered after the hub
/// failed (and therefore published and woke) every parked poll.
fn fence(node: &StorageNode, epoch: u64) {
    let (completed, completions) = mpsc::sync_channel(4);
    submit(
        node,
        u64::MAX - 1,
        Request::Fence {
            epoch,
            holder: Default::default(),
            starts: Vec::new(),
            unsynced_bytes: 0,
        },
        &completed,
    );
    assert!(matches!(
        receive(&completions, u64::MAX - 1),
        Ok(Response::Status(_))
    ));
}

fn parked_poll(after: u64) -> Request {
    Request::DurableProgress {
        authority_epoch: 1,
        epoch: 1,
        after,
        max_wait_ms: u32::MAX,
        sync: false,
    }
}

type Exchange = thread::JoinHandle<(Client, Result<Response, TcpError>)>;

fn park(mut client: Client, after: u64) -> Exchange {
    thread::spawn(move || {
        let response = client.request(parked_poll(after));
        (client, response)
    })
}

/// Collect hook events until `done` holds for everything collected so far.
fn until(
    events: &mpsc::Receiver<HookEvent>,
    mut done: impl FnMut(&[HookEvent]) -> bool,
) -> Vec<HookEvent> {
    let mut seen = Vec::new();
    while !done(seen.as_slice()) {
        seen.push(events.recv_timeout(WATCHDOG).expect("watchdog: hook event"));
    }
    seen
}

fn waiting(seen: &[HookEvent], entry: u64) -> Option<u64> {
    seen.iter().find_map(|event| match *event {
        HookEvent::Waiting { entry: at, id } if at == entry => Some(id),
        _ => None,
    })
}

fn parked(seen: &[HookEvent]) -> Option<u64> {
    seen.iter().find_map(|event| match *event {
        HookEvent::Parked(id) => Some(id),
        _ => None,
    })
}

fn drain(events: &mpsc::Receiver<HookEvent>, seen: &mut Vec<HookEvent>) {
    seen.extend(events.try_iter());
}

fn report(response: Result<Response, TcpError>) -> DurableProgressReport {
    match response {
        Ok(Response::DurableProgress(report)) => report,
        Ok(response) => panic!("expected DurableProgress, received {}", response.as_ref()),
        Err(error) => panic!("expected DurableProgress, received error {error}"),
    }
}

/// One instrumented progress lane: owner node, listener and owner hook.
struct Lane {
    _temp: tempdir::TempDir,
    config: NodeConfig,
    node: Arc<StorageNode>,
    tls: TlsFiles,
    endpoint: String,
    shutdown: Arc<ServeShutdown>,
    server: Option<thread::JoinHandle<()>>,
    owner: Arc<WaitHook>,
    owner_events: mpsc::Receiver<HookEvent>,
    control: (
        mpsc::SyncSender<reactor::WorkCompletion>,
        mpsc::Receiver<reactor::WorkCompletion>,
    ),
    next_control: u64,
    next_sequence: u64,
}

struct ProgressClient {
    client: Client,
    stop: Arc<WakeFd>,
    hook: Arc<WaitHook>,
    events: mpsc::Receiver<HookEvent>,
}

impl Lane {
    /// A Native-tier owner with active stream 1 at a nonzero generation.
    fn start(name: &str) -> Self {
        let temp = tempdir::TempDir::new(name).unwrap();
        let tls = certificates(temp.path());
        let mut config = config(&temp.path().join("node"));
        let node = open_live_node(&mut config, temp.path());
        node.set_durable_progress_cap_for_test(LONG_CAP);
        fence_live(&node, 1);
        let (owner, owner_events) = WaitHook::new();
        *node.progress_wait_hook.lock() = Some(owner.clone());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(ServeShutdown::new().unwrap());
        let limits = TcpLimits {
            io_timeout: IO_TIMEOUT,
            max_connections: 64,
            ..TcpLimits::default()
        };
        let server = {
            let node = node.clone();
            let tls = tls.clone();
            let stop = shutdown.clone();
            thread::spawn(move || node.serve(listener, tls, limits, stop).unwrap())
        };
        let mut lane = Self {
            _temp: temp,
            config,
            node,
            tls,
            endpoint,
            shutdown,
            server: Some(server),
            owner,
            owner_events,
            control: mpsc::sync_channel(8),
            next_control: 1_000_000,
            next_sequence: 0,
        };
        lane.advance();
        lane
    }

    fn connect(&self) -> ProgressClient {
        let stop = Arc::new(WakeFd::new().unwrap());
        let shape = KeyShape::from_yaml(&self.config.shape_yaml).unwrap();
        let mut client = Client::connect_progress_shared(
            &self.endpoint,
            &self.tls,
            self.tls.client_config_with_identity().unwrap(),
            IO_TIMEOUT,
            IO_TIMEOUT,
            self.config.partition.clone(),
            &shape,
            stop.clone(),
        )
        .unwrap();
        let (hook, events) = WaitHook::new();
        client.instrument_progress_wait(hook.clone());
        ProgressClient {
            client,
            stop,
            hook,
            events,
        }
    }

    fn control(&mut self, request: Request) -> Result<Response, TcpError> {
        self.next_control += 1;
        let id = self.next_control;
        submit(&self.node, id, request, &self.control.0);
        receive(&self.control.1, id)
    }

    /// One durable advance from a separate control path: append a batch, then
    /// nudge its sync. The generation grows by exactly one.
    fn advance(&mut self) {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        append_frame(
            &self.node.stream_log_for_test(1),
            crate::distributed::types::RequestAuthority { epoch: 1 },
            vec![batch(&self.config, 1, sequence)],
        )
        .unwrap();
        let nudge = Request::DurableProgress {
            authority_epoch: 1,
            epoch: 1,
            after: 0,
            max_wait_ms: u32::MAX,
            sync: true,
        };
        assert!(matches!(
            self.control(nudge),
            Ok(Response::DurableProgress(_))
        ));
    }

    fn generation(&self) -> u64 {
        self.node
            .durable_progress_for_test(1, 1)
            .unwrap()
            .generation
    }

    /// Stop the listener; joined under the watchdog so a session that ignores
    /// its shutdown wake fails the test instead of hanging it.
    fn stop_server(&mut self) {
        self.shutdown.stop();
        if let Some(server) = self.server.take() {
            let (joined, done) = mpsc::sync_channel(1);
            thread::spawn(move || {
                let _ = joined.send(server.join().is_ok());
            });
            assert!(
                done.recv_timeout(WATCHDOG)
                    .expect("watchdog: listener join")
            );
        }
    }
}

impl Drop for Lane {
    fn drop(&mut self) {
        self.shutdown.stop();
        if let Some(server) = self.server.take() {
            let _ = server.join();
        }
    }
}

/// The two sides parked on request `id`: owner registered and waiting once,
/// client waiting once.
fn both_parked(
    lane: &Lane,
    client: &mpsc::Receiver<HookEvent>,
) -> (Vec<HookEvent>, Vec<HookEvent>, u64) {
    let owner = until(&lane.owner_events, |seen| {
        parked(seen).is_some() && waiting(seen, 1).is_some()
    });
    let side = until(client, |seen| waiting(seen, 1).is_some());
    let id = parked(&owner).unwrap();
    assert_eq!(waiting(&owner, 1), Some(id));
    assert_eq!(
        waiting(&side, 1),
        Some(id),
        "client parked on another request"
    );
    (owner, side, id)
}

fn loopback_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    (client, server)
}

fn far() -> Instant {
    Instant::now() + WATCHDOG
}
