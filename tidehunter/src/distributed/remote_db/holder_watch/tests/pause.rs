//! Process pauses: a coordinator or a storage process stopped with SIGSTOP and
//! continued goes on without loss, and a coordinator superseded while it was
//! stopped writes nothing more once it learns of it.
//!
//! The test binary runs itself as the paused process. `TH_PAUSE_SECS` sets the
//! pause (default 10 s).

use std::io::{BufRead, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use super::super::super::write_core::write::owner_pin::on_owner;
use super::super::super::{RemoteDatabase, RemoteDatabaseConfig};
use super::{CHECK_PAUSE, copy_dir, fixture, put};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::{KeyShape, KeySpace};

const ROLE: &str = "TH_PAUSE_ROLE";
const DIR: &str = "TH_PAUSE_DIR";
/// Marks the lines of a child among those of its test harness.
const CHILD: &str = "child: ";

fn pause() -> Duration {
    let seconds = std::env::var("TH_PAUSE_SECS").ok();
    Duration::from_secs(seconds.and_then(|text| text.parse().ok()).unwrap_or(10))
}

fn byte(key: u32) -> u8 {
    (key % 200) as u8 + 1
}

/// Hand a database to the other process through `dir`.
fn share(dir: &Path, authority: &Path, shape: &KeyShape, config: &RemoteDatabaseConfig) {
    let config = serde_yaml::to_string(config).expect("a serializable configuration");
    std::fs::write(dir.join("config.yaml"), config).expect("the configuration file");
    let shape = shape.to_yaml().expect("a serializable key shape");
    std::fs::write(dir.join("shape.yaml"), shape).expect("the key shape file");
    let authority = authority.to_str().expect("a UTF-8 path");
    std::fs::write(dir.join("authority-path"), authority).expect("the authority path file");
}

fn shared(dir: &Path) -> (PathBuf, KeyShape, RemoteDatabaseConfig) {
    let read = |name: &str| std::fs::read_to_string(dir.join(name)).expect("a shared file");
    (
        PathBuf::from(read("authority-path")),
        KeyShape::from_yaml(&read("shape.yaml")).expect("a key shape"),
        serde_yaml::from_str(&read("config.yaml")).expect("a configuration"),
    )
}

fn value(db: &mut RemoteDatabase, key: u32) -> Result<Option<u8>, String> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .map(|value| value.map(|value| value[0]))
        .map_err(|error| error.to_string())
}

fn write(db: &RemoteDatabase, key: u32) -> Result<(), String> {
    on_owner(key % 2, || db.write_batch(vec![put(key, byte(key))]))
        .map(drop)
        .map_err(|error| error.to_string())
}

/// Another process of this test binary and its line protocol.
struct Peer {
    child: Child,
    input: Option<ChildStdin>,
    replies: mpsc::Receiver<String>,
}

impl Peer {
    fn spawn(role: &str, dir: &Path) -> Self {
        let (_, module) = module_path!().split_once("::").expect("a crate path");
        let mut child = Command::new(std::env::current_exe().expect("this test binary"))
            .arg(format!("{module}::child_process"))
            .args(["--exact", "--ignored", "--nocapture", "--test-threads=1"])
            .env(ROLE, role)
            .env(DIR, dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("the child process starts");
        let input = child.stdin.take();
        let output = BufReader::new(child.stdout.take().expect("a piped output"));
        // A bounded queue keeps the pipe's back-pressure on the child.
        let (sender, replies) = mpsc::sync_channel(64);
        std::thread::spawn(move || {
            for line in output.lines().map_while(Result::ok) {
                if let Some((_, reply)) = line.split_once(CHILD)
                    && sender.send(reply.to_owned()).is_err()
                {
                    break;
                }
            }
        });
        Self {
            child,
            input,
            replies,
        }
    }

    fn reply(&mut self) -> String {
        self.replies
            .recv_timeout(pause() + PROGRESS_CAP)
            .expect("the child answers")
    }

    fn send(&mut self, command: &str) {
        let input = self.input.as_mut().expect("an open input");
        writeln!(input, "{command}").expect("the child reads commands");
    }

    fn signal(&self, signal: &str) {
        let status = Command::new("kill")
            .args([signal, &self.child.id().to_string()])
            .status()
            .expect("kill runs");
        assert!(status.success(), "kill {signal} failed: {status}");
    }

    /// Close the child's input, which ends its command loop.
    fn close(&mut self) {
        self.input = None;
    }

    fn wait(&mut self) {
        let status = self.child.wait().expect("the child exits");
        assert!(status.success(), "the child failed: {status}");
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        // Already reaped after `wait`; a failed test leaves no process behind.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn say(reply: &str) {
    println!("{CHILD}{reply}");
}

/// A coordinator that writes and reads on command.
fn coordinator(dir: &Path) {
    let (path, shape, config) = shared(dir);
    let mut db = RemoteDatabase::open_local_live_fixture(&path, &shape, config)
        .expect("the child opens the database");
    say("ready");
    for command in std::io::stdin().lock().lines() {
        let command = command.expect("a command");
        let mut words = command.split(' ');
        let operation = words.next();
        let mut number = || {
            let word = words.next().expect("an argument");
            word.parse::<u32>().expect("a number")
        };
        match operation {
            Some("write") => {
                let from = number();
                for key in from..from + number() {
                    match write(&db, key) {
                        Ok(()) => say(&format!("ok {key}")),
                        Err(error) => {
                            say(&format!("err {key} {error}"));
                            break;
                        }
                    }
                }
                say("done");
            }
            Some("read") => match value(&mut db, number()) {
                Ok(Some(value)) => say(&format!("val {value}")),
                Ok(None) => say("none"),
                Err(error) => say(&format!("err {error}")),
            },
            other => panic!("unknown command {other:?}"),
        }
    }
    say(match db.shutdown() {
        Ok(()) => "closed",
        Err(_) => "close failed",
    });
}

/// The storage owners of one database, until the input closes.
fn owners(dir: &Path) {
    // A write in flight waits out the pause within this bound.
    let fixture = fixture("holder-pause-owners", 2, |config| {
        config.timeout = pause() + Duration::from_secs(60);
    });
    let authority = fixture.temp.path().join("authority");
    share(dir, &authority, &fixture.shape, &fixture.config);
    say("ready");
    std::io::stdin().lock().lines().for_each(drop);
}

/// The other process of a pause test; does nothing unless one asks for a role.
#[test]
#[ignore = "run by the pause tests as their second process"]
fn child_process() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    let dir = PathBuf::from(std::env::var_os(DIR).expect("the shared directory"));
    match role.as_str() {
        "coordinator" => coordinator(&dir),
        "owners" => owners(&dir),
        other => panic!("unknown role {other}"),
    }
}

/// The coordinator is stopped while it writes; after it continues, every write
/// is confirmed and reads back.
#[test]
fn a_paused_coordinator_goes_on_without_loss() {
    const WRITES: u32 = 6_000;
    let fixture = fixture("holder-pause-coordinator", 2, |_| {});
    let dir = fixture.temp.path();
    share(dir, &dir.join("authority"), &fixture.shape, &fixture.config);
    let mut coordinator = Peer::spawn("coordinator", dir);
    assert_eq!(coordinator.reply(), "ready");
    coordinator.send(&format!("write 0 {WRITES}"));
    for key in 0..100 {
        assert_eq!(coordinator.reply(), format!("ok {key}"));
    }
    coordinator.signal("-STOP");
    std::thread::sleep(pause());
    coordinator.signal("-CONT");
    for key in 100..WRITES {
        assert_eq!(coordinator.reply(), format!("ok {key}"));
    }
    assert_eq!(coordinator.reply(), "done");
    for key in [0, 99, 100, WRITES - 1] {
        coordinator.send(&format!("read {key}"));
        assert_eq!(coordinator.reply(), format!("val {}", byte(key)));
    }
    coordinator.close();
    assert_eq!(coordinator.reply(), "closed");
    coordinator.wait();
}

/// A copy of the directory takes over while the coordinator is stopped. The new
/// open sees every confirmed write; the old one, continued, serves nothing and
/// writes nothing. Writes it sends before its first check are refused by the
/// owners' write protection, which the file-backed fixture does not enforce.
#[test]
fn a_coordinator_superseded_while_paused_writes_nothing_more() {
    let fixture = fixture("holder-pause-takeover", 2, |_| {});
    let dir = fixture.temp.path();
    let authority = dir.join("authority");
    share(dir, &authority, &fixture.shape, &fixture.config);
    let mut coordinator = Peer::spawn("coordinator", dir);
    assert_eq!(coordinator.reply(), "ready");
    coordinator.send("write 0 200");
    for key in 0..200 {
        assert_eq!(coordinator.reply(), format!("ok {key}"));
    }
    assert_eq!(coordinator.reply(), "done");

    coordinator.signal("-STOP");
    let copy = dir.join("authority-copy");
    copy_dir(&authority, &copy);
    let mut successor =
        RemoteDatabase::open_local_live_fixture(&copy, &fixture.shape, fixture.config.clone())
            .expect("a copy takes over a paused open");
    for key in 0..200 {
        assert_eq!(value(&mut successor, key), Ok(Some(byte(key))), "key {key}");
    }
    on_owner(0, || successor.write_batch(vec![put(1_000, 7)])).expect("a write");
    on_owner(1, || successor.write_batch(vec![put(0, 9)])).expect("an overwrite");
    std::thread::sleep(pause());
    coordinator.signal("-CONT");
    // Longer than the pause between checks: it has asked since it continued.
    std::thread::sleep(CHECK_PAUSE * 3);

    coordinator.send("write 2000 5");
    let refused = coordinator.reply();
    assert!(refused.starts_with("err 2000 "), "{refused}");
    assert_eq!(coordinator.reply(), "done");
    coordinator.send("read 0");
    let read = coordinator.reply();
    assert!(read.starts_with("err "), "a superseded open served {read}");
    coordinator.close();
    assert_eq!(coordinator.reply(), "close failed");
    coordinator.wait();

    assert_eq!(value(&mut successor, 0), Ok(Some(9)));
    assert_eq!(value(&mut successor, 1_000), Ok(Some(7)));
    assert_eq!(value(&mut successor, 2_000), Ok(None));
    on_owner(0, || successor.write_batch(vec![put(1_001, 8)])).expect("the successor writes");
    successor.shutdown().expect("a clean close");
}

/// The storage process is stopped while the coordinator writes; after it
/// continues, every write is confirmed and reads back.
#[test]
fn a_paused_storage_process_goes_on_without_loss() {
    let temp = tempdir::TempDir::new("holder-pause-storage").expect("a temp directory");
    let mut owners = Peer::spawn("owners", temp.path());
    assert_eq!(owners.reply(), "ready");
    let (path, shape, config) = shared(temp.path());
    let mut db =
        RemoteDatabase::open_local_live_fixture(&path, &shape, config).expect("the database opens");
    for key in 0..100 {
        write(&db, key).expect("a write before the pause");
    }
    owners.signal("-STOP");
    std::thread::scope(|scope| {
        let db = &db;
        let writer = scope.spawn(move || {
            for key in 100..300 {
                write(db, key).expect("a write across the pause");
            }
        });
        std::thread::sleep(pause());
        owners.signal("-CONT");
        writer.join().expect("the writer");
    });
    for key in 0..300 {
        assert_eq!(value(&mut db, key), Ok(Some(byte(key))), "key {key}");
    }
    db.shutdown().expect("a clean close");
    owners.close();
    owners.wait();
}
