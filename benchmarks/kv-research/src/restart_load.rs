//! The application of the recovery test: a paced load of versioned values that
//! logs every acknowledged write, and the check of that log after a crash.
//!
//! `--restart-load PLAN DIR` opens the store and runs until a line `stop` or
//! the end of standard input. It appends to `DIR`: `acks.bin` (one record per
//! acknowledged write), `timeline.jsonl` (calls per second) and `events.jsonl`
//! (when a probe key stops or starts being readable). It is meant to be killed.
//!
//! `--restart-verify PLAN DIR SINCE_NS KILL_NS` reads every key with an
//! acknowledged write since `SINCE_NS` and writes `DIR/verify.json`.
//!
//! The keys and the fill values are those of the comparison's data set, so the
//! check tells a key that still holds its fill value from one that holds a
//! wrong value.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prometheus::Registry;
use serde::Deserialize;
use serde_json::json;
use tidehunter::minibytes::Bytes;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;

use crate::backend::{BackendResult, KvBackend};
use crate::backends;
use crate::config::BackendSpec;
use crate::workload::{key_bytes, value_bytes};

const MAGIC: [u8; 8] = *b"THRECOV1";
/// Magic, key id, version.
const HEADER: usize = 24;
/// Key id, version, nanoseconds since the epoch.
const RECORD: usize = 24;
/// Calls that run at once; one that finds no place is counted as not sent.
const MAX_IN_FLIGHT: u32 = 2048;
/// A probe read slower than this counts as an interruption of that key.
const SLOW_PROBE: Duration = Duration::from_secs(1);
const DRAIN: Duration = Duration::from_secs(15);
const VERIFY_CALLERS: usize = 64;
const VERIFY_TRIES: usize = 10;
const MAX_ERROR_TEXTS: usize = 20;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub backend: BackendSpec,
    pub key_namespace_hex: String,
    pub seed: u64,
    pub value_size: usize,
    /// The fill wrote the ids `0..keys`; uniform reads go over all of them.
    pub keys: u64,
    /// The ids this run of the application writes, one after the other.
    pub write_ids: (u64, u64),
    /// Keys that are only read, each again and again.
    pub probe_ids: (u64, u64),
    /// The upper part of every version this run writes.
    pub epoch: u32,
    pub write_rate: u64,
    pub read_rate: u64,
    pub probe_rate: u64,
    /// Every Nth write is not sent but logged as acknowledged: the check must
    /// then report it. Zero in a measurement.
    #[serde(default)]
    pub drop_every: u64,
}

impl Plan {
    fn namespace(&self) -> BackendResult<[u8; 16]> {
        let text = self.key_namespace_hex.as_bytes();
        if text.len() != 32 {
            return Err("key_namespace_hex needs 32 digits".into());
        }
        let mut namespace = [0; 16];
        for (byte, pair) in namespace.iter_mut().zip(text.chunks_exact(2)) {
            *byte = u8::from_str_radix(std::str::from_utf8(pair)?, 16)?;
        }
        Ok(namespace)
    }

    fn check(&self) -> BackendResult<()> {
        let inside = |(low, high): (u64, u64)| low < high && high <= self.keys;
        if !inside(self.write_ids) || !inside(self.probe_ids) {
            return Err("write_ids and probe_ids must be ranges of the filled keys".into());
        }
        if self.write_ids.0 < self.probe_ids.1 && self.probe_ids.0 < self.write_ids.1 {
            return Err("probe keys must not be written".into());
        }
        if self.value_size < HEADER {
            return Err("value_size is below the version header".into());
        }
        Ok(())
    }
}

/// The bytes of one version of one key: both are in the head and every other
/// byte depends on them.
fn versioned_value(id: u64, version: u64, size: usize) -> Bytes {
    let mut bytes = Vec::with_capacity(size + 8);
    bytes.extend_from_slice(&MAGIC);
    bytes.extend_from_slice(&id.to_le_bytes());
    bytes.extend_from_slice(&version.to_le_bytes());
    let mut state = (id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ version) | 1;
    while bytes.len() < size {
        state = xorshift(state);
        bytes.extend_from_slice(&state.to_le_bytes());
    }
    bytes.truncate(size);
    Bytes::from(bytes)
}

fn xorshift(mut state: u64) -> u64 {
    state ^= state << 13;
    state ^= state >> 7;
    state ^ (state << 17)
}

fn word(bytes: &[u8], at: usize) -> Option<u64> {
    let found = bytes.get(at..at + 8)?;
    Some(u64::from_le_bytes(<[u8; 8]>::try_from(found).ok()?))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// The acknowledged version or a later one.
    Current,
    Missing,
    /// An earlier version, the fill's value included.
    Old,
    /// Bytes this key never had.
    Wrong,
}

fn judge(found: Option<&[u8]>, id: u64, acknowledged: u64, fill: &[u8]) -> Verdict {
    let Some(found) = found else {
        return Verdict::Missing;
    };
    if found == fill {
        return Verdict::Old;
    }
    match (word(found, 8), word(found, 16)) {
        (Some(of), Some(version))
            if of == id && found == versioned_value(id, version, fill.len()).as_ref() =>
        {
            if version >= acknowledged {
                Verdict::Current
            } else {
                Verdict::Old
            }
        }
        _ => Verdict::Wrong,
    }
}

/// The last acknowledged write of one key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Acked {
    version: u64,
    at_ns: u64,
}

/// The keys with a write acknowledged at or after `since_ns`, with their last
/// acknowledged write. A record cut off by the kill is left out: its write was
/// not known to be acknowledged.
fn to_check(log: &[u8], since_ns: u64) -> BTreeMap<u64, Acked> {
    let mut last = BTreeMap::<u64, Acked>::new();
    let mut recent = BTreeSet::new();
    for record in log.chunks_exact(RECORD) {
        let (Some(id), Some(version), Some(at_ns)) =
            (word(record, 0), word(record, 8), word(record, 16))
        else {
            continue;
        };
        if at_ns >= since_ns {
            recent.insert(id);
        }
        let entry = last.entry(id).or_insert(Acked { version, at_ns });
        if version >= entry.version {
            *entry = Acked { version, at_ns };
        }
    }
    last.retain(|id, _| recent.contains(id));
    last
}

fn unix_ns() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    )
    .unwrap_or(u64::MAX)
}

#[allow(clippy::cast_precision_loss)] // a time stamp for reports, to the millisecond
fn unix_s() -> f64 {
    (unix_ns() / 1_000_000) as f64 / 1e3
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn append(path: &Path) -> std::io::Result<File> {
    File::options().create(true).append(true).open(path)
}

/// Calls since the last line of the timeline. Counters only: nothing is read
/// through them.
#[derive(Default)]
struct Counters {
    reads_ok: AtomicU64,
    reads_failed: AtomicU64,
    writes_ok: AtomicU64,
    writes_failed: AtomicU64,
    not_sent: AtomicU64,
}

#[derive(Default)]
struct Probe {
    /// Whether the last read of the key failed or was slow; `None` before the
    /// first read, so that a new run of the application logs every key once.
    down: Option<bool>,
}

struct Load<B> {
    backend: B,
    plan: Plan,
    namespace: [u8; 16],
    counters: Counters,
    probes: Vec<Mutex<Probe>>,
    /// The three logs are opened for appending; each line or record is one
    /// write, so calls need no lock between them.
    acks: File,
    events: File,
    errors: File,
    /// The error texts already logged.
    seen_errors: Mutex<BTreeSet<String>>,
    read_once: AtomicBool,
    /// Set when the log of acknowledged writes cannot be appended to: the check
    /// would then miss writes, so the run ends.
    broken: AtomicBool,
}

#[derive(Clone, Copy)]
enum Call {
    /// The nth write of this run.
    Write(u64),
    Read(u64),
    /// An index into the probe keys.
    Probe(usize),
}

impl<B: KvBackend> Load<B> {
    fn event(&self, event: &serde_json::Value) {
        let mut line = event.to_string();
        line.push('\n');
        // A lost event shows as a gap in the report; the ack log is what counts.
        if let Err(error) = (&self.events).write_all(line.as_bytes()) {
            eprintln!("restart-load: event log: {error}");
        }
    }

    /// Log each different error once, up to a bound.
    fn failed(&self, error: &str) {
        let text: String = error.chars().take(300).collect();
        let new = {
            let mut seen = locked(&self.seen_errors);
            seen.len() < MAX_ERROR_TEXTS && seen.insert(text.clone())
        };
        if new {
            let line = format!("{:.3} {text}\n", unix_s());
            if let Err(error) = (&self.errors).write_all(line.as_bytes()) {
                eprintln!("restart-load: error log: {error}");
            }
        }
    }

    /// Whether the key was read with a value of the right size.
    async fn read(&self, id: u64) -> bool {
        let key = key_bytes(&self.namespace, self.plan.seed, id);
        let found = self.backend.get(key.as_ref()).await;
        let ok = match &found {
            Ok(Some(value)) if value.len() == self.plan.value_size => true,
            Ok(Some(_)) => {
                self.failed("read: a value of another size");
                false
            }
            Ok(None) => {
                self.failed("read: a filled key was not found");
                false
            }
            Err(error) => {
                self.failed(&format!("read: {error}"));
                false
            }
        };
        if ok {
            self.counters.reads_ok.fetch_add(1, Ordering::Relaxed);
            if !self.read_once.swap(true, Ordering::Relaxed) {
                self.event(&json!({"first_read": unix_s()}));
            }
        } else {
            self.counters.reads_failed.fetch_add(1, Ordering::Relaxed);
        }
        ok
    }

    async fn write(&self, number: u64) {
        let (low, high) = self.plan.write_ids;
        let id = low + number % (high - low);
        let version = (u64::from(self.plan.epoch) << 40) | number;
        let dropped =
            self.plan.drop_every > 0 && number % self.plan.drop_every == self.plan.drop_every - 1;
        let result = if dropped {
            Ok(())
        } else {
            let key = key_bytes(&self.namespace, self.plan.seed, id);
            let value = versioned_value(id, version, self.plan.value_size);
            self.backend.put(key, value).await
        };
        match result {
            Ok(()) => {
                let mut record = [0; RECORD];
                record[..8].copy_from_slice(&id.to_le_bytes());
                record[8..16].copy_from_slice(&version.to_le_bytes());
                record[16..].copy_from_slice(&unix_ns().to_le_bytes());
                // One append per record: the page cache keeps it when this
                // process is killed.
                if let Err(error) = (&self.acks).write_all(&record) {
                    eprintln!("restart-load: ack log: {error}");
                    self.broken.store(true, Ordering::Relaxed);
                }
                self.counters.writes_ok.fetch_add(1, Ordering::Relaxed);
            }
            Err(error) => {
                self.failed(&format!("write: {error}"));
                self.counters.writes_failed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Runs on a blocking thread: it keeps the probe's lock while it reads.
    fn probe(&self, runtime: &Handle, index: usize) {
        // One read of a probe key at a time, so its changes stay in order. A
        // key still being read is skipped, not waited for.
        let Ok(mut probe) = self.probes[index].try_lock() else {
            return;
        };
        let started_at = unix_s();
        let started = Instant::now();
        let ok = runtime.block_on(self.read(self.plan.probe_ids.0 + index as u64));
        let slow = started.elapsed() > SLOW_PROBE;
        if (!ok || slow) && probe.down != Some(true) {
            probe.down = Some(true);
            self.event(&json!({"probe": index, "down": started_at}));
        }
        if ok && probe.down != Some(false) {
            probe.down = Some(false);
            self.event(&json!({"probe": index, "up": unix_s()}));
        }
    }
}

/// Issue one call on a thread of its own: an engine call may block, and a call
/// to a dead server must not hold up the others.
fn dispatch<B: KvBackend>(load: &Arc<Load<B>>, places: &Arc<Semaphore>, call: Call) {
    let Ok(place) = Arc::clone(places).try_acquire_owned() else {
        load.counters.not_sent.fetch_add(1, Ordering::Relaxed);
        return;
    };
    let load = Arc::clone(load);
    let runtime = Handle::current();
    // A panic in a call aborts the process (see `main`), so the handle holds
    // nothing to check.
    drop(tokio::task::spawn_blocking(move || {
        // Declared in this order, `load` is dropped before the place is free:
        // whoever takes all places then holds the last reference.
        let (_place, load) = (place, load);
        match call {
            Call::Write(number) => runtime.block_on(load.write(number)),
            Call::Read(id) => {
                runtime.block_on(load.read(id));
            }
            Call::Probe(index) => load.probe(&runtime, index),
        }
    }));
}

/// How many calls of a stream are due. A stall is not caught up with a burst:
/// at most a twentieth of a second of calls is due at once.
struct Pace {
    rate: u64,
    counted: u64,
}

impl Pace {
    /// `(calls to issue now, calls given up)` after `elapsed`.
    fn due(&mut self, elapsed: Duration) -> (u64, u64) {
        let target = u64::try_from(elapsed.as_micros() * u128::from(self.rate) / 1_000_000)
            .unwrap_or(u64::MAX);
        let due = target.saturating_sub(self.counted);
        self.counted = target;
        let most = (self.rate / 20).max(1);
        (due.min(most), due.saturating_sub(most))
    }
}

async fn run<B: KvBackend>(backend: B, plan: Plan, directory: PathBuf) -> BackendResult<()> {
    let namespace = plan.namespace()?;
    let probes = usize::try_from(plan.probe_ids.1 - plan.probe_ids.0)?;
    let load = Arc::new(Load {
        backend,
        namespace,
        counters: Counters::default(),
        probes: (0..probes).map(|_| Mutex::default()).collect(),
        acks: append(&directory.join("acks.bin"))?,
        events: append(&directory.join("events.jsonl"))?,
        errors: append(&directory.join("errors.log"))?,
        seen_errors: Mutex::default(),
        read_once: AtomicBool::new(false),
        broken: AtomicBool::new(false),
        plan,
    });
    let mut timeline = append(&directory.join("timeline.jsonl"))?;
    let stop = Arc::new(AtomicBool::new(false));
    let asked = Arc::clone(&stop);
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            if !matches!(line.as_deref().map(str::trim), Ok("")) {
                break;
            }
        }
        // The flag says nothing about other memory.
        asked.store(true, Ordering::Relaxed);
    });
    println!("restart-load ready {:.3}", unix_s());
    std::io::stdout().flush()?;
    let places = Arc::new(Semaphore::new(MAX_IN_FLIGHT as usize));
    let mut writes = Pace {
        rate: load.plan.write_rate,
        counted: 0,
    };
    let mut reads = Pace {
        rate: load.plan.read_rate,
        counted: 0,
    };
    let mut probe_reads = Pace {
        rate: load.plan.probe_rate,
        counted: 0,
    };
    let (mut written, mut probed) = (0_u64, 0_u64);
    let mut random = 0x2545_f491_4f6c_dd1d_u64 ^ u64::from(load.plan.epoch);
    let started = Instant::now();
    let mut reported = Instant::now();
    let mut ticks = tokio::time::interval(Duration::from_millis(1));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Runs until the driver asks it to stop or kills it.
    while !stop.load(Ordering::Relaxed) && !load.broken.load(Ordering::Relaxed) {
        ticks.tick().await;
        let elapsed = started.elapsed();
        let mut given_up = 0;
        let (due, lost) = writes.due(elapsed);
        given_up += lost;
        for _ in 0..due {
            dispatch(&load, &places, Call::Write(written));
            written += 1;
        }
        let (due, lost) = reads.due(elapsed);
        given_up += lost;
        for _ in 0..due {
            random = xorshift(random);
            dispatch(&load, &places, Call::Read(random % load.plan.keys));
        }
        let (due, lost) = probe_reads.due(elapsed);
        given_up += lost;
        for _ in 0..due {
            let index = usize::try_from(probed % probes as u64)?;
            dispatch(&load, &places, Call::Probe(index));
            probed += 1;
        }
        load.counters
            .not_sent
            .fetch_add(given_up, Ordering::Relaxed);
        if reported.elapsed() >= Duration::from_secs(1) {
            report_second(&load, &places, &mut timeline, reported.elapsed())?;
            reported = Instant::now();
        }
    }
    let drained = tokio::time::timeout(DRAIN, places.acquire_many(MAX_IN_FLIGHT))
        .await
        .is_ok();
    report_second(&load, &places, &mut timeline, reported.elapsed())?;
    if load.broken.load(Ordering::Relaxed) {
        return Err("the log of acknowledged writes could not be written".into());
    }
    if drained && let Some(load) = Arc::into_inner(load) {
        // The embedded engine releases its leases and controllers.
        load.backend.shutdown().await?;
    }
    Ok(())
}

fn report_second<B>(
    load: &Load<B>,
    places: &Semaphore,
    timeline: &mut File,
    span: Duration,
) -> std::io::Result<()> {
    let take = |counter: &AtomicU64| counter.swap(0, Ordering::Relaxed);
    let counters = &load.counters;
    let line = format!(
        "{}\n",
        json!({
            "t": unix_s(),
            "seconds": span.as_secs_f64(),
            "reads_ok": take(&counters.reads_ok),
            "reads_failed": take(&counters.reads_failed),
            "writes_ok": take(&counters.writes_ok),
            "writes_failed": take(&counters.writes_failed),
            "not_sent": take(&counters.not_sent),
            "in_flight": MAX_IN_FLIGHT as usize - places.available_permits(),
        })
    );
    timeline.write_all(line.as_bytes())
}

/// The verdict of one key, or `None` when it could not be read.
async fn read_back<B: KvBackend>(
    backend: &B,
    plan: &Plan,
    namespace: &[u8; 16],
    id: u64,
    acked: Acked,
) -> Option<Verdict> {
    let key = key_bytes(namespace, plan.seed, id);
    for attempt in 1..=VERIFY_TRIES {
        match backend.get(key.as_ref()).await {
            Ok(found) => {
                let fill = value_bytes(namespace, plan.seed, id, plan.value_size, 1.0);
                return Some(judge(found.as_deref(), id, acked.version, &fill));
            }
            Err(error) if attempt == VERIFY_TRIES => {
                eprintln!("restart-load: key {id}: {error}");
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
    None
}

async fn verify<B: KvBackend>(
    backend: B,
    plan: Plan,
    directory: PathBuf,
    since_ns: u64,
    kill_ns: u64,
) -> BackendResult<()> {
    let namespace = plan.namespace()?;
    let log = std::fs::read(directory.join("acks.bin"))?;
    let keys: Vec<(u64, Acked)> = to_check(&log, since_ns).into_iter().collect();
    let checked = keys.len();
    let (backend, plan, keys) = (Arc::new(backend), Arc::new(plan), Arc::new(keys));
    let next = Arc::new(AtomicU64::new(0));
    let callers: Vec<_> = (0..VERIFY_CALLERS)
        .map(|_| {
            let (backend, plan, keys, next) = (
                Arc::clone(&backend),
                Arc::clone(&plan),
                Arc::clone(&keys),
                Arc::clone(&next),
            );
            let runtime = Handle::current();
            tokio::task::spawn_blocking(move || {
                let mut found = Vec::new();
                loop {
                    // Only hands out places in `keys`, which no one changes.
                    let Ok(at) = usize::try_from(next.fetch_add(1, Ordering::Relaxed)) else {
                        break;
                    };
                    let Some(&(id, acked)) = keys.get(at) else {
                        break;
                    };
                    let verdict =
                        runtime.block_on(read_back(backend.as_ref(), &plan, &namespace, id, acked));
                    if verdict != Some(Verdict::Current) {
                        found.push((id, acked, verdict));
                    }
                }
                found
            })
        })
        .collect();
    let mut lost = Vec::new();
    for caller in callers {
        lost.extend(caller.await?);
    }
    lost.sort_by_key(|(id, ..)| *id);
    let report = verify_report(checked, &lost, kill_ns);
    println!("restart-load verify {report}");
    std::io::stdout().flush()?;
    std::fs::write(
        directory.join("verify.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

/// `lost` holds every key that is not current, `None` for one not read.
#[allow(clippy::cast_precision_loss)] // seconds for a report
fn verify_report(
    checked: usize,
    lost: &[(u64, Acked, Option<Verdict>)],
    kill_ns: u64,
) -> serde_json::Value {
    let count =
        |wanted: Option<Verdict>| lost.iter().filter(|(.., found)| *found == wanted).count();
    // Seconds from the acknowledgement to the kill; negative after the kill.
    let before_kill = |acked: &Acked| (kill_ns as f64 - acked.at_ns as f64) / 1e9;
    let gone: Vec<f64> = lost
        .iter()
        .filter(|(.., found)| found.is_some())
        .map(|(_, acked, _)| before_kill(acked))
        .collect();
    let before: Vec<f64> = gone.iter().copied().filter(|age| *age >= 0.0).collect();
    let after: Vec<f64> = gone.iter().copied().filter(|age| *age < 0.0).collect();
    let examples: Vec<_> = lost
        .iter()
        .take(10)
        .map(|(id, acked, found)| {
            json!({"id": id, "version": acked.version, "acknowledged_s_before_kill": before_kill(acked),
                   "found": found.map_or("not read".to_owned(), |found| format!("{found:?}"))})
        })
        .collect();
    json!({
        "keys_checked": checked,
        "missing": count(Some(Verdict::Missing)),
        "old": count(Some(Verdict::Old)),
        "wrong": count(Some(Verdict::Wrong)),
        "unread_with_error": count(None),
        "lost_acknowledged_before_kill": before.len(),
        "lost_acknowledged_before_kill_oldest_s": before.iter().copied().reduce(f64::max),
        "lost_acknowledged_after_kill": after.len(),
        "lost_acknowledged_after_kill_first_s": after.iter().copied().reduce(f64::max).map(|age| -age),
        "lost_acknowledged_after_kill_latest_s": after.iter().copied().reduce(f64::min).map(|age| -age),
        "examples": examples,
    })
}

#[derive(Clone)]
enum Mode {
    Run,
    Verify { since_ns: u64, kill_ns: u64 },
}

async fn serve<B: KvBackend>(
    backend: B,
    plan: Plan,
    directory: PathBuf,
    mode: Mode,
) -> BackendResult<()> {
    match mode {
        Mode::Run => run(backend, plan, directory).await,
        Mode::Verify { since_ns, kill_ns } => {
            verify(backend, plan, directory, since_ns, kill_ns).await
        }
    }
}

/// Open the store as the comparison's client does, then run `mode`.
async fn open(plan: Plan, directory: PathBuf, mode: Mode) -> BackendResult<()> {
    let registry = Registry::new();
    let options = plan.backend.options.clone();
    match plan.backend.kind.as_str() {
        "tidehunter" => {
            let backend = backends::tidehunter::open(&options, &registry).await?;
            serve(backend, plan, directory, mode).await
        }
        // The single-node engine, in this process: its restart is this
        // client's.
        "native" => {
            let backend = backends::native::open(&options, &registry).await?;
            serve(backend, plan, directory, mode).await
        }
        #[cfg(feature = "tikv")]
        "tikv" => {
            let backend = backends::tikv::open(&options, &registry).await?;
            serve(backend, plan, directory, mode).await
        }
        #[cfg(feature = "aerospike")]
        "aerospike" => {
            let backend = backends::aerospike::AerospikeBackend::open(&options).await?;
            serve(backend, plan, directory, mode).await
        }
        #[cfg(feature = "garnet")]
        "garnet" => {
            let store = backends::industry::Store::Garnet;
            let backend = backends::industry::IndustryBackend::open(&options, store).await?;
            serve(backend, plan, directory, mode).await
        }
        #[cfg(feature = "kvrocks")]
        "kvrocks" => {
            let store = backends::industry::Store::Kvrocks;
            let backend = backends::industry::IndustryBackend::open(&options, store).await?;
            serve(backend, plan, directory, mode).await
        }
        #[cfg(feature = "valkey-rdma")]
        "valkey_rdma" => {
            let backend =
                backends::valkey_rdma::ValkeyRdmaBackend::open(&options, &registry).await?;
            serve(backend, plan, directory, mode).await
        }
        // The Valkey cases over TCP use the library of the RDMA case.
        #[cfg(feature = "valkey-rdma")]
        "valkey_tcp" => {
            let backend =
                backends::valkey_rdma::ValkeyRdmaBackend::open_tcp(&options, &registry).await?;
            serve(backend, plan, directory, mode).await
        }
        kind => Err(format!("no backend {kind} in this build").into()),
    }
}

/// The `--restart-load` and `--restart-verify` entries of the client.
pub fn main(arguments: &[String]) -> BackendResult<()> {
    let (plan, directory, mode) = match arguments {
        [flag, plan, directory] if flag == "--restart-load" => (plan, directory, Mode::Run),
        [flag, plan, directory, since, kill] if flag == "--restart-verify" => (
            plan,
            directory,
            Mode::Verify {
                since_ns: since.parse()?,
                kill_ns: kill.parse()?,
            },
        ),
        _ => {
            return Err(
                "usage: --restart-load PLAN DIR | --restart-verify PLAN DIR SINCE_NS KILL_NS"
                    .into(),
            );
        }
    };
    let plan: Plan = serde_json::from_slice(&std::fs::read(plan)?)?;
    plan.check()?;
    let directory = PathBuf::from(directory);
    std::fs::create_dir_all(&directory)?;
    // A call that panics would otherwise vanish with its thread.
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        previous(info);
        std::process::abort();
    }));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(MAX_IN_FLIGHT as usize + VERIFY_CALLERS)
        .build()?;
    let result = runtime.block_on(open(plan, directory, mode));
    // A call to a dead server may never return.
    runtime.shutdown_background();
    result
}

#[cfg(test)]
mod tests;
