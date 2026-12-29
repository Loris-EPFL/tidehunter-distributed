//! Coordinator lease lapse end to end over two fixture owners: the renewer of
//! one owner stops, the coordinator fail-stops the database, the owner
//! write-protects that epoch's exports, and its write grants are refused.
//!
//! Every wait follows an observable event (the fail-stop flag, the fixture
//! write-protect attribute) under a bounded cap; nothing here is a sleep or a
//! latency premise.

use parking_lot::{Condvar, Mutex};
use std::io::{Read as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use super::super::pipeline_tests::Fixture;
use super::super::write_core::write::owner_pin::on_owner;
use super::super::{ConcurrentRemoteDatabase, RemoteDatabase, authority_lifecycle};
use super::SendHook;
use crate::distributed::codec::Mutation;
use crate::distributed::tcp::Client;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::{KeyShape, KeySpace, KeyType};

mod holder;

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

/// Count the namespaces of `configfs` whose fixture `write_protect` is set.
fn protected_namespaces(configfs: &Path) -> usize {
    let Ok(subsystems) = std::fs::read_dir(configfs.join("subsystems")) else {
        return 0;
    };
    let mut protected = 0;
    for subsystem in subsystems.flatten() {
        let Ok(namespaces) = std::fs::read_dir(subsystem.path().join("namespaces")) else {
            continue;
        };
        for namespace in namespaces.flatten() {
            let attribute = namespace.path().join("write_protect");
            if std::fs::read_to_string(&attribute).is_ok_and(|value| value.trim() == "1") {
                protected += 1;
            }
        }
    }
    protected
}

/// Wait for `ready` under the shared cap. The test passes because the event
/// happened, never because time passed.
fn wait_until(deadline: Instant, what: &str, mut ready: impl FnMut() -> bool) {
    while !ready() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::yield_now();
    }
}

#[test]
fn lease_lapse_fail_stops_the_database_and_write_protects_the_owner() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("coordinator-lease-lapse").expect("a temp directory"),
        2,
        64,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| config.coordinator_lease_ms = 1_000,
        |_| {},
    );
    // One switch per owner: `false` drops that owner's renewal requests.
    let renewals: Arc<Vec<AtomicBool>> = Arc::new((0..2).map(|_| AtomicBool::new(true)).collect());
    let switched = renewals.clone();
    let hook: SendHook = Arc::new(move |owner| switched[owner].load(Ordering::Acquire));
    let path = fixture.temp.path().join("authority");
    let db = RemoteDatabase::open_local_live_fixture_with_lease_hook(
        &path,
        &fixture.shape,
        fixture.config.clone(),
        hook,
    )
    .expect("the database opens once every first grant succeeds");
    for partition in 0..2u32 {
        on_owner(partition, || db.write_batch(vec![put(partition, 1)]))
            .expect("a write before the lapse lands");
    }
    let deadline = Instant::now() + PROGRESS_CAP;
    assert!(
        !db.core.concurrent_failure.load(Ordering::Acquire),
        "the database is healthy while every owner renews"
    );
    renewals[1].store(false, Ordering::Release);
    wait_until(deadline, "the lease of partition 1 to lapse", || {
        db.core.concurrent_failure.load(Ordering::Acquire)
    });
    let error = on_owner(1, || db.write_batch(vec![put(3, 2)]))
        .expect_err("a write after the lapse must fail-stop");
    assert!(
        error
            .to_string()
            .contains("coordinator lease lapsed on owner partition 1"),
        "the write names the lapsed owner partition: {error}"
    );
    // The owner protects its exports on its own clock, from the last grant it
    // gave; the coordinator's deadline ends earlier by the owner margin.
    let protected_owner = fixture.host_configs[1].root.with_extension("configfs");
    let healthy_owner = fixture.host_configs[0].root.with_extension("configfs");
    wait_until(
        deadline,
        "partition 1 to write-protect its namespaces",
        || protected_namespaces(&protected_owner) > 0,
    );
    assert_eq!(
        protected_namespaces(&healthy_owner),
        0,
        "the owner of partition 0 keeps its lease and its writable exports"
    );
    // A write grant on the lapsed owner is refused before any file work.
    let endpoint = &fixture.config.endpoints[1];
    let mut tls = fixture.config.tls.clone();
    tls.server_name = endpoint.server_name.clone();
    let mut client = Client::connect(
        &endpoint.address,
        &tls,
        Duration::from_secs(10),
        fixture.config.partition_config(1, 1),
        &fixture.shape,
    )
    .expect("the lapsed owner still serves sessions");
    let error = client
        .lease_live_extent(db.epoch())
        .expect_err("a lapsed owner refuses write grants");
    assert!(
        error.to_string().contains("coordinator lease lapsed"),
        "the refused grant names the lapse: {error}"
    );
}

/// A clean shutdown that outlasts the lease never write-protects before its
/// seal. The shutdown is held at its check-point (the existing shutdown hook,
/// before the seal sweep) and the owner's renewals must continue while it is
/// held, so the owner neither lapses nor protects the epoch's exports.
#[test]
fn a_shutdown_slower_than_the_lease_keeps_the_owner_leased_until_the_seal() {
    let fixture = Fixture::new_with_root(
        tempdir::TempDir::new("coordinator-lease-slow-shutdown").expect("a temp directory"),
        2,
        64,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |config| config.coordinator_lease_ms = 1_000,
        |_| {},
    );
    let path = fixture.temp.path().join("authority");
    let db = RemoteDatabase::open_local_live_fixture(&path, &fixture.shape, fixture.config.clone())
        .expect("the database opens once every first grant succeeds");
    let epoch = db.epoch();
    for partition in 0..2u32 {
        on_owner(partition, || db.write_batch(vec![put(partition, 1)]))
            .expect("a write before the shutdown lands");
    }
    let (checkpointing_tx, checkpointing_rx) = std::sync::mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = std::sync::mpsc::sync_channel(1);
    db.core.test_hooks.lock().checkpoint_pause = Some((checkpointing_tx, resume_rx));
    // Drive the Sui close path: the concurrent facade's shutdown owns it.
    let concurrent = ConcurrentRemoteDatabase::new(db).expect("the concurrent facade opens");
    let shutdown = std::thread::spawn(move || concurrent.shutdown());
    checkpointing_rx
        .recv_timeout(PROGRESS_CAP)
        .expect("the shutdown never reached its check-point");
    let owner = Arc::clone(&fixture.nodes[0]);
    let configfs = fixture.host_configs[0].root.with_extension("configfs");
    let before = owner.coordinator_lease_state_for_test().0;
    let deadline = Instant::now() + PROGRESS_CAP;
    // Renewals are cadence-spaced at a fifth of the 1 s lease, so eleven of
    // them prove the held shutdown has outlasted the lease plus the margin.
    wait_until(
        deadline,
        "renewals to continue through the held shutdown",
        || owner.coordinator_lease_state_for_test().0 >= before + 11,
    );
    assert!(
        !owner.coordinator_lease_state_for_test().1,
        "the owner must not lapse while the coordinator renews"
    );
    assert_eq!(
        protected_namespaces(&configfs),
        0,
        "no export is write-protected before the Seal"
    );
    resume_tx.send(()).expect("the shutdown thread is live");
    shutdown
        .join()
        .expect("the shutdown thread panicked")
        .expect("the shutdown completes");
    assert!(
        !owner.coordinator_lease_state_for_test().1,
        "the sealed epoch is not lapsed"
    );
    assert!(
        protected_namespaces(&configfs) > 0,
        "the Seal itself write-protects the exports"
    );
    assert!(epoch > 0, "the fixture opened a fenced epoch");
}

/// The connections a [`Proxy`] holds back, by their order of arrival, and the
/// wake of their release.
type Held = Arc<(Mutex<Range<usize>>, Condvar)>;

/// Forwards each connection to `owner` and counts what the client sends. The
/// first connection after `stall` is set is accepted and never answered.
/// Nothing a client sends on a held connection reaches the owner.
struct Proxy {
    address: String,
    stall: Arc<AtomicBool>,
    held: Held,
    links: Arc<Mutex<Vec<Link>>>,
}

struct Link {
    client: TcpStream,
    server: TcpStream,
    sent: Arc<AtomicU64>,
}

impl Proxy {
    fn start(owner: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a proxy port");
        let address = listener.local_addr().expect("a bound proxy").to_string();
        let stall = Arc::new(AtomicBool::new(false));
        let held: Held = Arc::new((Mutex::new(0..0), Condvar::new()));
        let links = Arc::new(Mutex::new(Vec::new()));
        let (stalled, forwarded) = (Arc::clone(&stall), Arc::clone(&links));
        let gate = Arc::clone(&held);
        std::thread::spawn(move || {
            let mut unanswered = Vec::new();
            for client in listener.incoming() {
                let Ok(client) = client else { break };
                if stalled.swap(false, Ordering::SeqCst) {
                    unanswered.push(client);
                    continue;
                }
                let server = TcpStream::connect(&owner).expect("the owner listens");
                let sent = Arc::new(AtomicU64::new(0));
                let link = {
                    let mut links = forwarded.lock();
                    links.push(Link {
                        client: client.try_clone().expect("a socket handle"),
                        server: server.try_clone().expect("a socket handle"),
                        sent: Arc::clone(&sent),
                    });
                    links.len() - 1
                };
                let mut from = client.try_clone().expect("a socket handle");
                let mut to = server.try_clone().expect("a socket handle");
                let gate = Arc::clone(&gate);
                std::thread::spawn(move || {
                    let mut bytes = [0; 4096];
                    while let Ok(read @ 1..) = from.read(&mut bytes) {
                        sent.fetch_add(read as u64, Ordering::SeqCst);
                        let (held, released) = &*gate;
                        released.wait_while(&mut held.lock(), |held| held.contains(&link));
                        if to.write_all(&bytes[..read]).is_err() {
                            break;
                        }
                    }
                    let _ = to.shutdown(Shutdown::Both);
                });
                let (mut from, mut to) = (server, client);
                std::thread::spawn(move || {
                    let _ = std::io::copy(&mut from, &mut to);
                    let _ = to.shutdown(Shutdown::Both);
                });
            }
        });
        Self {
            address,
            stall,
            held,
            links,
        }
    }

    /// How many connections arrived so far.
    fn arrived(&self) -> usize {
        self.links.lock().len()
    }

    /// Hold exactly `links`; an empty range releases every connection.
    fn hold(&self, links: Range<usize>) {
        let (held, released) = &*self.held;
        *held.lock() = links;
        released.notify_all();
    }

    /// Cuts every connection that sends while `during` runs, and leaves the
    /// next new one unanswered. Returns how many it cut.
    fn cut_the_senders(&self, during: impl FnOnce()) -> usize {
        let sent = |link: &Link| link.sent.load(Ordering::SeqCst);
        let before: Vec<u64> = self.links.lock().iter().map(sent).collect();
        during();
        self.stall.store(true, Ordering::SeqCst);
        let links = self.links.lock();
        let senders = links
            .iter()
            .zip(before)
            .filter(|(link, before)| sent(link) != *before);
        senders
            .map(|(link, _)| {
                let _ = link.client.shutdown(Shutdown::Both);
                let _ = link.server.shutdown(Shutdown::Both);
            })
            .count()
    }
}

/// One lost renewal session, then one new connection that gets no answer, must
/// not lapse the lease: the renewer gives that connect a part of what is left
/// and reaches the owner on the next one.
#[test]
fn one_unanswered_reconnect_does_not_lapse_the_lease() {
    let mut fixture = Fixture::new_with_root(
        tempdir::TempDir::new("coordinator-lease-reconnect").expect("a temp directory"),
        1,
        64,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        1,
        |config| config.coordinator_lease_ms = 3_000,
        |_| {},
    );
    // A second database of the same owner, whose authority names the proxy.
    let proxy = Proxy::start(fixture.config.endpoints[0].address.clone());
    fixture.config.endpoints[0].address = proxy.address.clone();
    fixture.config.storage.database = [0; 16];
    let path = fixture.temp.path().join("authority-proxied");
    authority_lifecycle::provision_for_test(&path, &fixture.shape, &mut fixture.config)
        .expect("the owner provisions the database");
    let db = RemoteDatabase::open_local_live_fixture(&path, &fixture.shape, fixture.config.clone())
        .expect("the database opens");
    let owner = fixture.hosts[0]
        .database(&fixture.config.storage.database)
        .expect("the owner serves the database");
    let grants = || owner.coordinator_lease_state_for_test().0;
    let deadline = Instant::now() + PROGRESS_CAP;
    // On an idle database only the renewal session sends.
    let cut = proxy.cut_the_senders(|| {
        let seen = grants();
        wait_until(deadline, "two renewals", || grants() >= seen + 2);
    });
    assert_eq!(cut, 1, "premise: the renewal session is cut");
    let seen = grants();
    wait_until(deadline, "renewals on a new session, or a lapse", || {
        grants() >= seen + 4 || owner.coordinator_lease_state_for_test().1
    });
    assert!(
        !owner.coordinator_lease_state_for_test().1,
        "the owner lapsed the lease"
    );
    db.ensure_healthy().expect("the database serves");
}

#[test]
fn open_asks_every_owner_for_its_first_grant_at_once() {
    let fixture = Fixture::new();
    let path = fixture.temp.path().join("authority");
    let db = RemoteDatabase::open_local_live_fixture(&path, &fixture.shape, fixture.config.clone())
        .expect("the database opens");
    let tls = fixture.config.tls.client_config_with_identity().unwrap();
    let mut targets = super::targets(&fixture.config, &tls, &fixture.shape);
    // Each session waits until the other owner's session has started. A serial
    // sweep reports the missing partner instead of the owner's refusal.
    let (first, first_started) = std::sync::mpsc::sync_channel(1);
    let (second, second_started) = std::sync::mpsc::sync_channel(1);
    for (target, (started, other)) in targets
        .iter_mut()
        .zip([(first, second_started), (second, first_started)])
    {
        let connect = std::mem::replace(
            &mut target.connect,
            Box::new(|_, _| unreachable!("replaced below")),
        );
        target.connect = Box::new(move |stop, within| {
            started.send(()).expect("the other session listens");
            other.recv_timeout(PROGRESS_CAP).map_err(|_| {
                crate::distributed::tcp::TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "no partner session",
                )
            })?;
            connect(stop, within)
        });
    }
    // Another holder is refused while the database renews: every owner fails,
    // and the first one in endpoint order names the error.
    let error = super::CoordinatorLease::start(
        targets,
        db.epoch(),
        [9; 16],
        fixture.config.coordinator_lease_ms,
        db.core.clone(),
        None,
    )
    .err()
    .expect("a second holder is refused");
    assert!(
        error
            .to_string()
            .contains("coordinator lease renewal to partition 0 at open"),
        "{error}"
    );
    assert!(error.to_string().contains("held by another"), "{error}");
}
