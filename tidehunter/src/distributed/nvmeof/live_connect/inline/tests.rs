use super::*;

impl InlineGate {
    /// The gate of a fixture controller, which has no block device.
    pub(in crate::distributed::nvmeof::live_connect) fn admit_double(
        &self,
        nqn: &str,
    ) -> io::Result<()> {
        let mut double = self.double.lock().map_err(poisoned)?;
        match double.as_mut() {
            Some(target) => self.admit_writer(nqn, target.as_mut()),
            None => Ok(()),
        }
    }
}

const NQN: &str = "nqn.2026-01.test:wal";

#[test]
fn a_controller_lost_before_the_probe_write_keeps_the_lost_cause() {
    let (mut fake, _) = Fake::new(Reply::Status(0));
    fake.lost = true;
    let error = InlineGate::default()
        .admit_writer(NQN, &mut fake)
        .unwrap_err();
    assert!(
        crate::distributed::nvmeof::live_namespace::controller_lost(&error),
        "{error}"
    );
}
/// Blocks of the fixture namespace.
const BLOCKS: u64 = 1024;

#[derive(Clone, Copy)]
enum Reply {
    Status(u32),
    /// The controller dies and the command is aborted.
    Dies,
}

/// Records what the proof did to the namespace.
struct Fake {
    advertised: u32,
    reply: Reply,
    limit_fails: bool,
    lost: bool,
    log: Arc<Mutex<Vec<String>>>,
}

impl Fake {
    fn new(reply: Reply) -> (Self, Arc<Mutex<Vec<String>>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let fake = Self {
            advertised: INLINE_BYTES,
            reply,
            limit_fails: false,
            lost: false,
            log: log.clone(),
        };
        (fake, log)
    }
}

impl ProbeTarget for Fake {
    fn advertised_bytes(&mut self) -> io::Result<u32> {
        if self.lost {
            return Err(io::Error::from_raw_os_error(libc::EINTR));
        }
        Ok(self.advertised)
    }

    fn blocks(&mut self) -> io::Result<(u64, u32)> {
        Ok((BLOCKS, 4096))
    }

    fn write(&mut self, start: u64, blocks: u32, bytes: u32) -> io::Result<u32> {
        self.log
            .lock()
            .unwrap()
            .push(format!("write {start}+{blocks} {bytes}"));
        match self.reply {
            Reply::Status(status) => Ok(status),
            Reply::Dies => {
                self.lost = true;
                Err(io::Error::from_raw_os_error(libc::EINTR))
            }
        }
    }

    fn lost(&self) -> bool {
        self.lost
    }

    fn limit_request(&mut self, kib: u32) -> io::Result<()> {
        if self.limit_fails {
            return Err(io::Error::other("the limit reads 128 KiB, not 4"));
        }
        self.log.lock().unwrap().push(format!("limit {kib}"));
        Ok(())
    }
}

fn entries(log: &Mutex<Vec<String>>) -> Vec<String> {
    log.lock().unwrap().clone()
}

fn is_lost(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::ConnectionAborted
}

/// A refused range, with the retry flags of a completion, proves the advertised
/// size once: the write lies wholly past the end and later namespaces of the
/// controller are admitted without another one.
#[test]
fn a_refused_range_admits_writers_after_one_probe() {
    let gate = InlineGate::default();
    let (mut fake, log) = Fake::new(Reply::Status(0x6081));
    gate.admit_writer(NQN, &mut fake).unwrap();
    gate.admit_writer(NQN, &mut fake).unwrap();
    assert_eq!(entries(&log), [format!("write {BLOCKS}+4 16384")]);
}

#[test]
fn the_probe_sends_no_more_than_the_port_advertises() {
    let (mut fake, log) = Fake::new(Reply::Status(CAPACITY_EXCEEDED));
    fake.advertised = 8192;
    InlineGate::default().admit_writer(NQN, &mut fake).unwrap();
    assert_eq!(entries(&log), [format!("write {BLOCKS}+2 8192")]);
    // Nothing of a whole block in the capsule: no write at all.
    let (mut fake, log) = Fake::new(Reply::Status(CAPACITY_EXCEEDED));
    fake.advertised = 0;
    InlineGate::default().admit_writer(NQN, &mut fake).unwrap();
    assert!(entries(&log).is_empty());
}

/// Success means bytes may lie past the end of the backing file; every other
/// status of a live controller proves nothing.
#[test]
fn any_other_status_fails_the_open() {
    for (status, text) in [
        (
            0,
            "ACCEPTED a write of 16384 bytes at block 1024, past the end of fixture",
        ),
        (0x4080, "unexpected NVMe status 0x4080"),
    ] {
        let gate = InlineGate::default();
        let (mut fake, _) = Fake::new(Reply::Status(status));
        let error = gate.admit_writer(NQN, &mut fake).unwrap_err();
        assert!(error.to_string().contains(text), "{error}");
        assert!(error.to_string().contains(NQN));
        assert!(!is_lost(&error));
        assert!(gate.capped.lock().unwrap().is_empty());
        // Not remembered as proven.
        assert!(gate.admit_writer(NQN, &mut fake).is_err());
    }
}

/// A death in the probe: nothing more passes on this controller, and the next
/// one of the subsystem proves 4 KiB and has its limit before a writer passes.
#[test]
fn a_death_in_the_probe_limits_the_next_controller() {
    let capped = Arc::new(Mutex::new(HashSet::new()));
    let first = InlineGate::new(capped.clone());
    let (mut dying, _) = Fake::new(Reply::Dies);
    assert!(is_lost(&first.admit_writer(NQN, &mut dying).unwrap_err()));
    let (mut other_member, log) = Fake::new(Reply::Status(CAPACITY_EXCEEDED));
    assert!(is_lost(
        &first.admit_writer(NQN, &mut other_member).unwrap_err()
    ));
    assert!(entries(&log).is_empty());

    let second = InlineGate::new(capped.clone());
    let (mut fake, log) = Fake::new(Reply::Status(CAPACITY_EXCEEDED));
    second.admit_writer(NQN, &mut fake).unwrap();
    // A further namespace of the controller gets its own limit.
    second.admit_writer(NQN, &mut fake).unwrap();
    assert_eq!(
        entries(&log),
        [
            format!("write {BLOCKS}+1 4096"),
            "limit 4".to_owned(),
            "limit 4".to_owned()
        ]
    );
    // The mark capped that controller only.
    assert!(capped.lock().unwrap().is_empty());
}

/// A link loss or an owner restart during the capped probe stays resumable, and
/// the mark is gone: the controller after it tries the full size.
#[test]
fn a_loss_in_the_capped_probe_is_resumable_and_the_mark_is_used_once() {
    let capped = Arc::new(Mutex::new(HashSet::from([NQN.to_owned()])));
    let (mut dying, log) = Fake::new(Reply::Dies);
    let error = InlineGate::new(capped.clone())
        .admit_writer(NQN, &mut dying)
        .unwrap_err();
    assert!(is_lost(&error));
    assert_eq!(entries(&log), [format!("write {BLOCKS}+1 4096")]);

    let (mut fake, log) = Fake::new(Reply::Status(CAPACITY_EXCEEDED));
    InlineGate::new(capped)
        .admit_writer(NQN, &mut fake)
        .unwrap();
    assert_eq!(entries(&log), [format!("write {BLOCKS}+4 16384")]);
}

#[test]
fn a_capped_controller_that_takes_no_limit_fails_the_open() {
    let capped = Arc::new(Mutex::new(HashSet::from([NQN.to_owned()])));
    let (mut unlimited, _) = Fake::new(Reply::Status(CAPACITY_EXCEEDED));
    unlimited.limit_fails = true;
    let error = InlineGate::new(capped)
        .admit_writer(NQN, &mut unlimited)
        .unwrap_err();
    assert!(!is_lost(&error), "{error}");
}

/// The cap goes to the namespace disk and to each of its path disks, not to
/// another namespace's; one that cannot take it fails the whole.
#[test]
fn the_cap_covers_the_disk_and_every_path_disk() {
    let root = tempdir::TempDir::new("inline-cap").unwrap();
    for disk in [
        "nvme3n1",
        "nvme3c4n1",
        "nvme3c17n1",
        "nvme3c4n2",
        "nvme13c4n1",
        "nvme3c4n11",
    ] {
        let queue = root.path().join(disk).join("queue");
        std::fs::create_dir_all(&queue).unwrap();
        std::fs::write(queue.join("max_sectors_kb"), "1024").unwrap();
    }
    let limit = |disk: &str| {
        std::fs::read_to_string(root.path().join(disk).join("queue/max_sectors_kb")).unwrap()
    };
    limit_disks(root.path(), "nvme3n1", 4).unwrap();
    for disk in ["nvme3n1", "nvme3c4n1", "nvme3c17n1"] {
        assert_eq!(limit(disk), "4", "{disk}");
    }
    for disk in ["nvme3c4n2", "nvme13c4n1", "nvme3c4n11"] {
        assert_eq!(limit(disk), "1024", "{disk}");
    }
    // A path disk that is listed and gone before its write is skipped.
    std::os::unix::fs::symlink(root.path().join("removed"), root.path().join("nvme3c5n1")).unwrap();
    std::fs::write(root.path().join("nvme3n1/queue/max_sectors_kb"), "1024").unwrap();
    limit_disks(root.path(), "nvme3n1", 4).unwrap();
    assert_eq!(limit("nvme3n1"), "4");
    // A disk that is still there and takes no limit fails the whole.
    std::fs::remove_dir_all(root.path().join("nvme3c4n1/queue")).unwrap();
    let error = limit_disks(root.path(), "nvme3n1", 4).unwrap_err();
    assert!(!is_lost(&error), "{error}");
    // A gone head is the loss of the controller, not a fatal error.
    let error = limit_disks(root.path(), "nvme5n1", 4).unwrap_err();
    assert!(is_lost(&error), "{error}");
}
