use super::*;
use crate::distributed::tcp::reactor::Envelope;
use crate::distributed::test_bounds::PROGRESS_CAP;
use std::sync::mpsc;

pub(in crate::distributed::tcp) struct Running {
    pub(in crate::distributed::tcp) config: NodeConfig,
    tls: TlsFiles,
    pub(in crate::distributed::tcp) node: Arc<StorageNode>,
    endpoint: String,
    shutdown: Arc<ServeShutdown>,
    worker: Option<thread::JoinHandle<()>>,
    // Fields drop in declaration order. The directory must outlive `node`:
    // the WAL mapper thread of the node can still create the next WAL file.
    _temp: tempdir::TempDir,
}
impl Running {
    pub(in crate::distributed::tcp) fn new(transport: Transport) -> Self {
        Self::with_limits(
            transport,
            TcpLimits {
                io_timeout: Duration::from_secs(3),
                max_frame_bytes: 2 * 1024 * 1024,
                ..TcpLimits::default()
            },
        )
    }
    pub(in crate::distributed::tcp) fn with_limits(
        transport: Transport,
        limits: TcpLimits,
    ) -> Self {
        Self::with_config(transport, limits, |_| {})
    }
    fn with_config(
        transport: Transport,
        limits: TcpLimits,
        configure: impl FnOnce(&mut NodeConfig),
    ) -> Self {
        let temp = tempdir::TempDir::new("multiplexed-session").unwrap();
        let tls = if transport.is_native() {
            TlsFiles {
                transport,
                ca: PathBuf::new(),
                cert: PathBuf::new(),
                key: PathBuf::new(),
                server_name: "trusted-test-cluster".to_owned(),
            }
        } else {
            let mut tls = certificates(temp.path());
            tls.transport = transport;
            tls
        };
        let mut config = config(&temp.path().join("node"));
        configure(&mut config);
        let node = StorageNode::open(config.clone(), metrics()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(ServeShutdown::new().unwrap());
        let server = node.clone();
        let stop = shutdown.clone();
        let server_tls = tls.clone();
        let worker =
            thread::spawn(move || server.serve(listener, server_tls, limits, stop).unwrap());
        Self {
            _temp: temp,
            config,
            tls,
            node,
            endpoint,
            shutdown,
            worker: Some(worker),
        }
    }
    pub(in crate::distributed::tcp) fn client(&self) -> Client {
        Client::connect(
            &self.endpoint,
            &self.tls,
            PROGRESS_CAP,
            self.config.partition.clone(),
            &shape(),
        )
        .unwrap()
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.shutdown.stop();
        if let Some(worker) = self.worker.take() {
            let result = worker.join();
            assert!(
                std::thread::panicking() || result.is_ok(),
                "server worker panicked"
            );
        }
    }
}

/// An idle owner parks on readiness: it does not sweep again and again.
fn observe_idle_readiness_wait(server: &Running, client: &mut Client) {
    client.status().unwrap();
    let before = server.node.paused_sweeps.load(Ordering::Relaxed);
    // A session that polls while idle pauses thousands of times in this window.
    thread::sleep(Duration::from_millis(100));
    client.status().unwrap();
    let paused = server.node.paused_sweeps.load(Ordering::Relaxed) - before;
    assert!(paused < 100, "idle owner did not park: {paused} pauses");
}

fn adaptive_idle_controls_and_shutdown(transport: Transport) {
    let server = Running::new(transport);
    let mut client = server.client();
    client.fence_to(1, Default::default(), Vec::new()).unwrap();
    for _ in 0..3 {
        observe_idle_readiness_wait(&server, &mut client);
        assert_eq!(client.status().unwrap().active_epoch, Some(1));
    }
    observe_idle_readiness_wait(&server, &mut client);
    drop(server);
    assert!(client.status().is_err());
}

fn established_connection_survives_idle_timeout(transport: Transport) {
    let limits = TcpLimits {
        io_timeout: Duration::from_millis(300),
        max_frame_bytes: 2 * 1024 * 1024,
        ..TcpLimits::default()
    };
    let server = Running::with_limits(transport, limits);
    // Fencing persists the fixture. Do that before opening the timed session:
    // this regression tests idle reuse, not an fsync deadline under
    // contention from other tests on the same disk.
    server
        .node
        .handle(
            Request::Fence {
                epoch: 1,
                holder: Default::default(),
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
            limits,
        )
        .unwrap();
    let mut client = server.client();
    thread::sleep(limits.io_timeout + Duration::from_millis(100));
    assert_eq!(
        client.status().unwrap().active_epoch,
        Some(1),
        "an authenticated established connection remains usable after an idle interval",
    );
}

#[derive(Clone, Copy)]
enum Fault {
    BadId,
    StaleProtocol,
    Truncated,
    Deadline,
    PartialValid,
}
/// A scripted owner answers the client's first correlated control request
/// (a Fence) with a real Fence reply, damaged as `fault` selects.
fn faulty_peer(fault: Fault) {
    let temp = tempdir::TempDir::new("correlated-reply-fault").unwrap();
    let tls = certificates(temp.path());
    let config = config(&temp.path().join("node"));
    let node = StorageNode::open(config.clone(), metrics()).unwrap();
    let status = node
        .handle(
            Request::Status {
                protocol: PROTOCOL,
                database: Some(node.database()),
            },
            TcpLimits::default(),
        )
        .unwrap();
    let response = node
        .handle(
            Request::Fence {
                epoch: 1,
                holder: Default::default(),
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
            TcpLimits::default(),
        )
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let server_config = tls.server_config().unwrap().config;
    let (finished, completed) = mpsc::sync_channel(1);
    let worker = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let mut io = DeadlineIo::new(socket, PROGRESS_CAP).unwrap();
        let mut conn = ServerConnection::new(server_config.unwrap()).unwrap();
        while conn.is_handshaking() {
            conn.complete_io(&mut io).unwrap();
        }
        let mut stream = StreamOwned::new(conn, io);
        let hello: Envelope<Request> = read_frame(&mut stream, HARD_FRAME_LIMIT).unwrap();
        write_frame(
            &mut stream,
            &Envelope {
                protocol: PROTOCOL,
                id: hello.id,
                body: status,
            },
            HARD_FRAME_LIMIT,
        )
        .unwrap();
        let request: Envelope<Request> = read_frame(&mut stream, HARD_FRAME_LIMIT).unwrap();
        let reply = Envelope {
            protocol: if matches!(fault, Fault::StaleProtocol) {
                2
            } else {
                PROTOCOL
            },
            id: request.id + u64::from(matches!(fault, Fault::BadId)),
            body: response,
        };
        let encoded = encode_frame(&reply, HARD_FRAME_LIMIT).unwrap();
        match fault {
            Fault::BadId | Fault::StaleProtocol => {
                write_frame(&mut stream, &reply, HARD_FRAME_LIMIT).unwrap();
            }
            Fault::Truncated => {
                stream.write_all(&encoded[..encoded.len() - 1]).unwrap();
                stream.flush().unwrap();
            }
            Fault::Deadline => {}
            Fault::PartialValid => {
                for byte in encoded {
                    stream.write_all(&[byte]).unwrap();
                    stream.flush().unwrap();
                }
            }
        }
        if !matches!(fault, Fault::Truncated) {
            // Keep the peer live until the client accepts/rejects the actual
            // reply. EOF must not make an integrity failure appear to pass.
            completed.recv_timeout(PROGRESS_CAP).unwrap();
        }
    });
    let mut client =
        Client::connect(&endpoint, &tls, PROGRESS_CAP, config.partition, &shape()).unwrap();
    let timeout = if matches!(fault, Fault::Deadline) {
        Duration::from_millis(40)
    } else {
        PROGRESS_CAP
    };
    let request = Request::Fence {
        epoch: 1,
        holder: Default::default(),
        starts: Vec::new(),
        unsynced_bytes: 0,
    };
    assert!(
        client
            .submit_control(&request, Instant::now() + timeout)
            .unwrap()
    );
    let deadline = Instant::now() + PROGRESS_CAP;
    loop {
        if client.progress_session().is_err() {
            assert!(!matches!(fault, Fault::PartialValid));
            assert!(client.status().is_err());
            break;
        }
        if let Some(result) = client.take_control() {
            assert!(matches!(fault, Fault::PartialValid));
            assert!(matches!(
                result.unwrap(),
                Response::Status(StatusReply::Database(status)) if status.active_epoch == Some(1)
            ));
            break;
        }
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    if !matches!(fault, Fault::Truncated) {
        finished.send(()).unwrap();
    }
    worker.join().unwrap();
}
