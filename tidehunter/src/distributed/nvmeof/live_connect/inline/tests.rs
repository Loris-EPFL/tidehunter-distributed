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
