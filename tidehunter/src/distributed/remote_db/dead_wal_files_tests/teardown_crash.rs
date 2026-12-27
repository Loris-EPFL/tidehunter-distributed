//! Crash rounds: reads lease exported files while the deferred teardown runs
//! and cleanup retires older files, writes go on, and first the coordinator,
//! then the owner, dies.
//!
//! A cut overlaps when at that instant (1) superseded namespaces still wait for
//! the teardown (they have no port link), (2) the owner holds read pins and
//! (3) this phase has removed older files.
//!
//! The test that always runs holds the overlap still: the teardown parks after
//! its first removal, every key is read, and the cut is taken while the first
//! older-stream retirement is parked between its unlink and its reply. Every
//! cut of its fixed seeds must overlap.
//!
//! The seeded test cuts at a seeded step of the target instead, so where a cut
//! falls is the machine's. It runs only with `TH_TEARDOWN_CRASH_ROUNDS` set to
//! a number of rounds, `TH_TEARDOWN_CRASH_SEED` choosing the first seed. In two
//! of three cuts of each kind the step is armed only after cleanup has removed
//! an older file, and each kind of death must overlap at least once.
use super::*;
use crate::distributed::storage::LivePausePoint;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;

const DEFAULT_SEED: u64 = 0x7ea7_d04e;
/// Rounds of the held test: each has one coordinator and one owner death.
const HELD_SEEDS: [u64; 2] = [DEFAULT_SEED, DEFAULT_SEED + 1];
const READERS: usize = 3;
/// Keys the writer keeps rewriting. The others stay in older files until
/// cleanup moves them, so reads cover old and new files.
const HOT: usize = KEYS / 2;
/// Whole key space rewrites before each reopen of the setup.
const SETUP_PASSES: usize = 5;

fn env_number(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|raw| {
        raw.parse()
            .unwrap_or_else(|error| panic!("{name} must be an integer: {error}"))
    })
}

/// A value that names its key and version, so a foreign or torn read shows.
fn versioned(index: usize, version: u64) -> Vec<u8> {
    let mut value = vec![(version % 251) as u8; VALUE];
    value[..8].copy_from_slice(&(index as u64).to_be_bytes());
    value[8..16].copy_from_slice(&version.to_be_bytes());
    value
}

/// What every key may hold: nothing older than the last acknowledged write and
/// nothing newer than the last submitted one.
struct Model {
    acknowledged: Vec<AtomicU64>,
    submitted: Vec<AtomicU64>,
    next: AtomicU64,
}

impl Model {
    fn new() -> Self {
        Self {
            acknowledged: (0..KEYS).map(|_| AtomicU64::new(0)).collect(),
            submitted: (0..KEYS).map(|_| AtomicU64::new(0)).collect(),
            next: AtomicU64::new(1),
        }
    }

    /// One writer at a time per key.
    fn write(&self, db: &ConcurrentRemoteDatabase, index: usize) -> Result<(), LocalDbError> {
        let version = self.next.fetch_add(1, Ordering::SeqCst);
        self.submitted[index].store(version, Ordering::SeqCst);
        db.write_batch(vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: key(index).into(),
            value: versioned(index, version).into(),
        }])?;
        self.acknowledged[index].store(version, Ordering::SeqCst);
        Ok(())
    }

    /// Read `index` and check the value against the bounds around the read;
    /// `floor` overrides the lower bound after a crash. Returns the version.
    fn read(
        &self,
        db: &ConcurrentRemoteDatabase,
        index: usize,
        floor: Option<u64>,
    ) -> Result<u64, LocalDbError> {
        let low = floor.unwrap_or_else(|| self.acknowledged[index].load(Ordering::SeqCst));
        let value = db.get(KeySpace(0), &key(index))?;
        let high = self.submitted[index].load(Ordering::SeqCst);
        let value = value.unwrap_or_else(|| panic!("key {index} is gone, written as {low}"));
        let version = u64::from_be_bytes(value[8..16].try_into().unwrap());
        assert!(
            value.as_ref() == versioned(index, version),
            "key {index} read a foreign or torn value (version field {version})"
        );
        assert!(
            (low..=high).contains(&version),
            "key {index} read version {version}, outside {low}..={high}"
        );
        Ok(version)
    }

    fn acknowledged(&self) -> Vec<u64> {
        self.acknowledged
            .iter()
            .map(|version| version.load(Ordering::SeqCst))
            .collect()
    }

    /// Check every key after a crash. What recovered is the new truth: a write
    /// that was lost must not come back.
    fn recovered(&self, db: &ConcurrentRemoteDatabase, floor: &[u64]) {
        for (index, &low) in floor.iter().enumerate() {
            let version = self
                .read(db, index, Some(low))
                .unwrap_or_else(|error| panic!("key {index} after recovery: {error:?}"));
            self.acknowledged[index].store(version, Ordering::SeqCst);
            self.submitted[index].store(version, Ordering::SeqCst);
        }
    }
}

/// The network between the coordinator and the owner. A killed coordinator
/// sends nothing more, so the link is severed before it is dropped: its pins
/// can only go with its sessions.
struct Link {
    address: String,
    severed: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
    sockets: Arc<Mutex<Vec<TcpStream>>>,
    accept: Option<JoinHandle<()>>,
}

impl Link {
    /// Forward the fixture's recorded owner address to the owner, which moves
    /// to a port of its own.
    fn before_owner_of(fixture: &mut Fixture) -> Self {
        drop(fixture.owner.take());
        let address = fixture.address.clone();
        fixture.address = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string();
        fixture.start_owner();
        Self::between(address, fixture.address.clone())
    }

    fn between(address: String, owner: String) -> Self {
        let listener = TcpListener::bind(&address).unwrap();
        let severed = Arc::new(AtomicBool::new(false));
        let stopped = Arc::new(AtomicBool::new(false));
        let sockets = Arc::new(Mutex::new(Vec::new()));
        let (cut, stop, open) = (severed.clone(), stopped.clone(), sockets.clone());
        let accept = thread::spawn(move || {
            let mut pumps = Vec::new();
            for inbound in listener.incoming() {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                // A severed link, or an owner that is down: the dial is dropped.
                let Ok(inbound) = inbound else { continue };
                let Ok(outbound) = TcpStream::connect(&owner) else {
                    continue;
                };
                // Held across the check and the registration: a sever in
                // between cannot miss this connection.
                let mut sockets = open.lock();
                if cut.load(Ordering::SeqCst) {
                    continue;
                }
                for (from, to) in [(&inbound, &outbound), (&outbound, &inbound)] {
                    let mut from = from.try_clone().unwrap();
                    let mut to = to.try_clone().unwrap();
                    pumps.push(thread::spawn(move || {
                        let _ = std::io::copy(&mut from, &mut to);
                        let _ = to.shutdown(Shutdown::Both);
                    }));
                }
                sockets.extend([inbound, outbound]);
            }
            for socket in open.lock().drain(..) {
                let _ = socket.shutdown(Shutdown::Both);
            }
            for pump in pumps {
                pump.join().unwrap();
            }
        });
        Self {
            address,
            severed,
            stopped,
            sockets,
            accept: Some(accept),
        }
    }

    fn sever(&self) {
        let mut sockets = self.sockets.lock();
        self.severed.store(true, Ordering::SeqCst);
        for socket in sockets.drain(..) {
            let _ = socket.shutdown(Shutdown::Both);
        }
    }

    fn mend(&self) {
        self.severed.store(false, Ordering::SeqCst);
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        // Unblocks the accept loop.
        let _ = TcpStream::connect(&self.address);
        if let Some(accept) = self.accept.take() {
            let _ = accept.join();
        }
    }
}

/// Slows the teardown of the owner's target, and parks the thread that takes
/// the armed step until resumed.
struct Target {
    /// Target steps left before the cut; zero is disarmed.
    cut: Arc<AtomicUsize>,
    parked: mpsc::Receiver<()>,
    resume: mpsc::SyncSender<()>,
}

fn slow_target(fixture: &Fixture, delay: Duration) -> Target {
    let cut = Arc::new(AtomicUsize::new(0));
    let (entered, parked) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    let armed = cut.clone();
    fixture.node().with_live_target(|target| {
        target.set_configfs_hook(Box::new(move |_| {
            if thread::current().name() == Some("archive-revoker") {
                thread::sleep(delay);
            }
            let last = armed.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            }) == Ok(1);
            if last {
                let _ = entered.send(());
                let _ = resumed.recv_timeout(PROGRESS_CAP);
            }
            Ok(())
        }));
    });
    Target {
        cut,
        parked,
        resume,
    }
}

/// Namespaces of subsystems that have no port link: superseded, not yet removed.
fn waiting_namespaces(fixture: &Fixture) -> usize {
    let configfs = fixture.host_config.root.with_extension("configfs");
    let ports: Vec<_> = fs::read_dir(configfs.join("ports"))
        .unwrap()
        .flatten()
        .map(|port| port.path().join("subsystems"))
        .collect();
    fs::read_dir(configfs.join("subsystems"))
        .unwrap()
        .flatten()
        .filter(|subsystem| {
            !ports
                .iter()
                .any(|port| fs::symlink_metadata(port.join(subsystem.file_name())).is_ok())
        })
        .filter_map(|subsystem| fs::read_dir(subsystem.path().join("namespaces")).ok())
        .map(Iterator::count)
        .sum()
}

/// WAL files of the generations before `current`.
fn older_files(fixture: &Fixture, current: u64) -> usize {
    (1..current)
        .filter(|&epoch| fixture.generation_directory(epoch).exists())
        .map(|epoch| fixture.wal_files(epoch).len())
        .sum()
}

struct Cut {
    /// Acknowledged versions at the cut.
    floor: Vec<u64>,
    waiting: usize,
    pins: usize,
    retired: usize,
    parked: bool,
}

impl Cut {
    fn overlaps(&self) -> bool {
        self.waiting > 0 && self.pins > 0 && self.retired > 0
    }
}

/// Ends the client loops when the scope's body returns or unwinds: the scope
/// joins them either way.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Where a phase is cut: at the `step`th target step from the start, or from
/// the first older file that cleanup removed.
#[derive(Clone, Copy)]
struct Plan {
    step: usize,
    after_retirement: bool,
}

/// Readers, one writer and cleanup run until `reach` returns, which says
/// whether the owner is parked; there the coordinator fail-stops, `at_cut`
/// sees the state and `release` lets the owner go on.
fn run_to_cut(
    fixture: &Fixture,
    db: &ConcurrentRemoteDatabase,
    model: &Model,
    seed: u64,
    reach: impl FnOnce(usize) -> bool,
    at_cut: impl FnOnce(),
    release: impl FnOnce(),
) -> Cut {
    let stop = AtomicBool::new(false);
    let current = db.epoch;
    let older = older_files(fixture, current);
    // A failure before the cut is a failure of the test; after it, expected.
    let failed = |what: &str, error: LocalDbError| {
        assert!(
            stop.load(Ordering::SeqCst),
            "seed {seed}: {what} failed before the cut: {error:?}"
        );
    };
    thread::scope(|scope| {
        let _stop = StopOnDrop(&stop);
        scope.spawn(|| {
            let mut rng = StdRng::seed_from_u64(seed);
            while !stop.load(Ordering::SeqCst) {
                if let Err(error) = model.write(db, rng.gen_range(0..HOT)) {
                    failed("a write", error);
                }
            }
        });
        for reader in 0..READERS {
            let (stop, failed) = (&stop, &failed);
            scope.spawn(move || {
                let mut rng = StdRng::seed_from_u64(seed ^ (reader as u64 + 1) << 32);
                while !stop.load(Ordering::SeqCst) {
                    if let Err(error) = model.read(db, rng.gen_range(0..KEYS), None) {
                        failed("a read", error);
                    }
                }
            });
        }
        scope.spawn(|| {
            while !stop.load(Ordering::SeqCst) {
                if let Err(error) = retire(db) {
                    failed("cleanup", error);
                }
            }
        });

        let parked = reach(older);
        let cut = Cut {
            floor: model.acknowledged(),
            waiting: waiting_namespaces(fixture),
            pins: fixture.node().live_pins_for_test(),
            retired: older.saturating_sub(older_files(fixture, current)),
            parked,
        };
        stop.store(true, Ordering::SeqCst);
        db.poison(&LocalDbError::new("injected coordinator crash"));
        at_cut();
        release();
        cut
    })
}

/// A cut at the planned step of the target.
fn seeded_cut(
    fixture: &Fixture,
    db: &ConcurrentRemoteDatabase,
    model: &Model,
    target: &Target,
    plan: Plan,
    seed: u64,
    at_cut: impl FnOnce(),
) -> Cut {
    let current = db.epoch;
    let reach = |older| {
        if plan.after_retirement {
            let deadline = Instant::now() + Duration::from_secs(20);
            while older_files(fixture, current) >= older && Instant::now() < deadline {
                thread::yield_now();
            }
        }
        target.cut.store(plan.step, Ordering::SeqCst);
        // Fewer target steps than planned cut by time instead.
        target.parked.recv_timeout(Duration::from_secs(5)).is_ok()
    };
    let release = || {
        target.cut.store(0, Ordering::SeqCst);
        let _ = target.resume.try_send(());
    };
    run_to_cut(fixture, db, model, seed, reach, at_cut, release)
}

/// The owner's background teardown, parked after its first removal with no
/// gate held.
struct HeldTeardown {
    parked: mpsc::Receiver<()>,
    resume: mpsc::SyncSender<()>,
}

/// Before the open that supersedes the exports: the teardown it starts takes
/// the hook.
fn hold_teardown(fixture: &Fixture) -> HeldTeardown {
    // None in flight, so the next one is spawned at once, not deferred.
    fixture.node().join_archive_revoker_for_test().unwrap();
    let (entered, parked) = mpsc::sync_channel(1);
    let (resume, resumed) = mpsc::sync_channel(1);
    fixture
        .node()
        .set_after_first_teardown_step_hook(Box::new(move || {
            let _ = entered.send(());
            let _ = resumed.recv_timeout(2 * PROGRESS_CAP);
        }));
    HeldTeardown { parked, resume }
}

/// With the teardown parked: pins on every file a key lives in, then a cut
/// while the first older-stream retirement is parked after its unlink.
fn held_cut(
    fixture: &Fixture,
    db: &ConcurrentRemoteDatabase,
    model: &Model,
    teardown: &HeldTeardown,
    seed: u64,
    at_cut: impl FnOnce(),
) -> Cut {
    teardown
        .parked
        .recv_timeout(PROGRESS_CAP)
        .unwrap_or_else(|error| panic!("seed {seed}: no teardown removed a namespace: {error}"));
    for index in 0..KEYS {
        model.read(db, index, None).unwrap();
    }
    let current = db.epoch;
    let retirements: Vec<_> = (1..current)
        .filter(|&epoch| fixture.generation_directory(epoch).exists())
        .map(|epoch| {
            fixture
                .node()
                .source_log_for_test(current, epoch)
                .pause_live(LivePausePoint::RetirementAfterUnlink)
        })
        .collect();
    let reach = |_| {
        let deadline = Instant::now() + PROGRESS_CAP;
        while !retirements
            .iter()
            .any(|(entered, _)| entered.try_recv().is_ok())
        {
            assert!(
                Instant::now() < deadline,
                "seed {seed}: no older-stream retirement unlinked a file"
            );
            thread::yield_now();
        }
        true
    };
    let release = || {
        for (_, resume) in &retirements {
            let _ = resume.try_send(());
        }
        let _ = teardown.resume.try_send(());
    };
    let cut = run_to_cut(fixture, db, model, seed, reach, at_cut, release);
    assert!(
        cut.overlaps(),
        "seed {seed}: the held cut has {} waiting namespaces, {} pins, {} retired files",
        cut.waiting,
        cut.pins,
        cut.retired
    );
    cut
}

/// The coordinator dies without a checkpoint or a seal; the owner runs on.
fn kill_coordinator(db: ConcurrentRemoteDatabase) {
    db.write_core().test_hooks.lock().skip_shutdown_checkpoint = true;
    drop(db);
}

/// Where a round cuts each of its two phases.
#[derive(Clone, Copy)]
enum Mode {
    Held,
    /// The round's number, which spreads the cut kinds over the rounds.
    Seeded(u64),
}

/// One round: two reopens pile up superseded exports, then the two cuts.
/// Returns whether the coordinator's and the owner's cut overlapped.
fn round(mode: Mode, seed: u64) -> [bool; 2] {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut fixture = Fixture::new();
    let link = Link::before_owner_of(&mut fixture);
    fixture.config.resume_transient_writes = false;
    let model = Model::new();
    let fill = |db: &ConcurrentRemoteDatabase| {
        for write in 0..SETUP_PASSES * KEYS {
            model.write(db, write % KEYS).unwrap();
        }
    };
    let mut db = fixture.open();
    for _ in 0..2 {
        fill(&db);
        db.shutdown().unwrap();
        db = fixture.open();
    }
    fill(&db);
    db.shutdown().unwrap();
    // Slow enough that superseded namespaces are left after the first
    // retirement.
    let mut delay = || Duration::from_millis(rng.gen_range(40..=80));
    let (first_delay, second_delay) = (delay(), delay());
    let mut plan = |death: u64| {
        let index = match mode {
            Mode::Seeded(index) => index,
            Mode::Held => 0,
        };
        let after_retirement = (index + death) % 3 != 2;
        Plan {
            // After a retirement only a few steps: the teardown ends.
            step: rng.gen_range(1..=if after_retirement { 8 } else { 60 }),
            after_retirement,
        }
    };
    let (first_plan, second_plan) = (plan(0), plan(1));

    // The coordinator dies; the owner's teardown goes on into the next open.
    // Severed before the owner is released: no reply reaches the dead one.
    let first = match mode {
        Mode::Held => {
            let teardown = hold_teardown(&fixture);
            let db = fixture.open();
            let cut = held_cut(&fixture, &db, &model, &teardown, seed, || link.sever());
            kill_coordinator(db);
            cut
        }
        Mode::Seeded(_) => {
            let target = slow_target(&fixture, first_delay);
            let db = fixture.open();
            let cut = seeded_cut(&fixture, &db, &model, &target, first_plan, seed, || {});
            link.sever();
            kill_coordinator(db);
            cut
        }
    };
    // Its sessions are closed: none of its pins stays.
    wait_for_no_pins(&fixture, seed);
    link.mend();
    let db = fixture.open();
    model.recovered(&db, &first.floor);
    // A clean reopen gives the second cut a whole teardown of its own.
    fill(&db);
    db.shutdown().unwrap();

    // The owner dies: its state is frozen while it is parked.
    let image = fixture.root.path().join("crash-image");
    fs::create_dir(&image).unwrap();
    let root = fixture.root.path().to_path_buf();
    let freeze_owner = || {
        for name in CRASH_STATE {
            freeze(&root.join(name), &image.join(name));
        }
    };
    let owner_seed = seed.rotate_left(17);
    let (db, second) = match mode {
        Mode::Held => {
            let teardown = hold_teardown(&fixture);
            let db = fixture.open();
            let cut = held_cut(&fixture, &db, &model, &teardown, owner_seed, freeze_owner);
            (db, cut)
        }
        Mode::Seeded(_) => {
            let target = slow_target(&fixture, second_delay);
            let db = fixture.open();
            let cut = seeded_cut(
                &fixture,
                &db,
                &model,
                &target,
                second_plan,
                owner_seed,
                freeze_owner,
            );
            (db, cut)
        }
    };
    let mut owner = fixture.owner.take().unwrap();
    owner.stop_serving();
    owner.node.stop_file_preparers_for_test();
    kill_coordinator(db);
    drop(owner);
    for name in CRASH_STATE {
        restore(&image.join(name), &fixture.root.path().join(name));
    }
    fs::remove_dir_all(&image).unwrap();
    fixture.start_owner();
    let db = fixture.open();
    model.recovered(&db, &second.floor);

    // No pin is left over: every older generation gives up its first file.
    for index in 0..KEYS {
        model.write(&db, index).unwrap();
    }
    let deadline = Instant::now() + PROGRESS_CAP;
    while (1..db.epoch).any(|epoch| {
        fixture.generation_directory(epoch).exists() && fixture.wal_files(epoch).contains(&0)
    }) {
        assert!(
            Instant::now() < deadline,
            "seed {seed}: an older file is never retired, {} pins held",
            fixture.node().live_pins_for_test()
        );
        retire(&db).unwrap();
    }
    model.recovered(&db, &model.acknowledged());
    db.shutdown().unwrap();
    wait_for_no_pins(&fixture, seed);
    let db = fixture.open();
    model.recovered(&db, &model.acknowledged());
    db.shutdown().unwrap();

    for (death, cut) in [("coordinator", &first), ("owner", &second)] {
        eprintln!(
            "teardown-crash seed={seed} death={death} parked={} waiting_namespaces={} pins={} \
             retired_files={} overlap={}",
            cut.parked,
            cut.waiting,
            cut.pins,
            cut.retired,
            cut.overlaps()
        );
    }
    [first.overlaps(), second.overlaps()]
}

/// A closed control session releases its pins on the owner's side.
fn wait_for_no_pins(fixture: &Fixture, seed: u64) {
    let deadline = Instant::now() + PROGRESS_CAP;
    while fixture.node().live_pins_for_test() != 0 {
        assert!(
            Instant::now() < deadline,
            "seed {seed}: {} pins outlive the coordinator",
            fixture.node().live_pins_for_test()
        );
        thread::yield_now();
    }
}

#[test]
fn reads_during_a_held_teardown_and_retirement_survive_coordinator_and_owner_crashes() {
    for seed in HELD_SEEDS {
        assert_eq!(round(Mode::Held, seed), [true, true], "seed {seed}");
    }
}

#[test]
fn reads_during_teardown_and_retirement_survive_coordinator_and_owner_crashes() {
    let Some(rounds) = env_number("TH_TEARDOWN_CRASH_ROUNDS") else {
        eprintln!("teardown-crash: seeded rounds need TH_TEARDOWN_CRASH_ROUNDS");
        return;
    };
    let base = env_number("TH_TEARDOWN_CRASH_SEED").unwrap_or(DEFAULT_SEED);
    let mut overlaps = [0; 2];
    let mut run = 0;
    // Whether a cut overlaps depends on the machine's speed, so a kind that
    // never did gets further seeds, up to four times the rounds asked for.
    while run < rounds || (overlaps.contains(&0) && run < 4 * rounds) {
        for (count, overlapped) in overlaps
            .iter_mut()
            .zip(round(Mode::Seeded(run), base + run))
        {
            *count += usize::from(overlapped);
        }
        run += 1;
    }
    let [coordinator, owner] = overlaps;
    eprintln!(
        "teardown-crash rounds={run} overlapping_coordinator_cuts={coordinator} \
         overlapping_owner_cuts={owner}"
    );
    assert!(
        coordinator > 0 && owner > 0,
        "a kind of death never met teardown, pins and retirement in {run} rounds from {base}"
    );
}
