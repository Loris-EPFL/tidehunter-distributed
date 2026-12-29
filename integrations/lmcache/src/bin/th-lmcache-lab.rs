//! Desktop lab program for large values on the distributed engine over real
//! NVMe-oF. Correctness only; it compares every byte.
//!
//! `prepare <case> <port>`: configuration of three storage processes and one
//! coordinator on 127.0.0.1. `--experimental-storage-node <launch.yaml>`: one
//! storage process. `crud`, `writer`, `verify`, `relocate`: see each function.

#[allow(dead_code)]
#[path = "../../../../tidehunter/examples/support/tcp_cluster.rs"]
mod tcp_cluster;

use blake2::digest::consts::U32;
use blake2::{Blake2b, Digest};
use std::collections::BTreeMap;
use std::error::Error;
use std::io::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tidehunter::distributed::durability::DurabilityConfig;
use tidehunter::distributed::remote_db::RemoteDatabaseConfig;
use tidehunter::distributed::sui::Db;
use tidehunter::distributed::tcp::{
    LiveClientConfig, LiveInitiatorIdentity, PollingPolicy, Transport,
};
use tidehunter::key_shape::KeySpace;
use tidehunter::minibytes::Bytes;
use tidehunter_lmcache::profile::{self, MAX_BATCH_BYTES, MAX_VALUE_BYTES};
use tidehunter_lmcache::{KEY_BYTES, key_shape};

type Result<T, E = Box<dyn Error>> = std::result::Result<T, E>;

const KIB: usize = 1024;
const MIB: usize = 1024 * 1024;
const OWNERS: u32 = 3;
const SIZES: [usize; 5] = [64 * KIB, MIB, 8 * MIB, 32 * MIB, 80 * MIB];

fn main() -> Result<()> {
    if tcp_cluster::maybe_run_storage_node()? {
        return Ok(());
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["prepare", case, port] => prepare(Path::new(case), port.parse()?),
        ["crud", case] => crud(Path::new(case)),
        ["writer", case, log, batches] => {
            writer(Path::new(case), Path::new(log), batches.parse()?, false)
        }
        ["writer", case, log, batches, "hold"] => {
            writer(Path::new(case), Path::new(log), batches.parse()?, true)
        }
        ["verify", case, log] => verify(Path::new(case), Path::new(log)),
        ["relocate", case] => relocate(Path::new(case)),
        ["reread", case] => reread(Path::new(case)),
        _ => Err("usage: th-lmcache-lab prepare|crud|writer|verify|relocate|reread ...".into()),
    }
}

fn uuid_nqn() -> ([u8; 16], String) {
    let mut id: [u8; 16] = rand::random();
    id[6] = (id[6] & 0x0f) | 0x40;
    id[8] = (id[8] & 0x3f) | 0x80;
    let hex: String = id.iter().map(|byte| format!("{byte:02x}")).collect();
    let nqn = format!(
        "nqn.2014-08.org.nvmexpress:uuid:{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    );
    (id, nqn)
}

fn prepare(case: &Path, port: u16) -> Result<()> {
    let addresses = (0..OWNERS)
        .map(|owner| {
            let port = port + u16::try_from(owner)?;
            Ok(format!("127.0.0.1:{port}").parse()?)
        })
        .collect::<Result<Vec<_>>>()?;
    let identities: Vec<_> = (0..OWNERS).map(|_| uuid_nqn()).collect();
    let live = LiveClientConfig {
        host_nqn: identities[0].1.clone(),
        host_id: identities[0].0,
        owner_identities: identities
            .iter()
            .zip(0u32..)
            .map(|((id, nqn), partition)| {
                (
                    partition,
                    LiveInitiatorIdentity {
                        host_id: *id,
                        host_nqn: nqn.clone(),
                    },
                )
            })
            .collect(),
        max_inflight_requests: 32,
        leased_write_window: None,
        // Replaced by the profile below.
        max_inflight_bytes: 0,
        connect_timeout_ms: 0,
        io_timeout_ms: 0,
        queue_geometry: Default::default(),
        archive_io_queues: None,
        archive_queue_size: None,
        archive_read_io_cap: None,
    };
    tcp_cluster::prepare_external_case(
        case,
        case,
        &addresses,
        &key_shape(),
        profile::storage(OWNERS),
        Transport::TcpTrusted,
        &vec![Transport::TcpTrusted; OWNERS as usize],
        Default::default(),
        PollingPolicy::Adaptive,
        DurabilityConfig::default(),
        live,
    )?;
    let path = case.join("remote.yaml");
    let mut config: RemoteDatabaseConfig = serde_yaml::from_slice(&std::fs::read(&path)?)?;
    profile::apply(&mut config);
    // Reclaim every whole file a pass can, so that the relocation case is
    // observable (the engine's default is 5 % of the log per pass).
    config.index.relocation_max_reclaim_pct = 100;
    config.validate().map_err(|error| format!("{error:?}"))?;
    std::fs::write(&path, serde_yaml::to_string(&config)?)?;
    Ok(())
}

fn open(case: &Path) -> Result<Arc<Db>> {
    let config: RemoteDatabaseConfig =
        serde_yaml::from_slice(&std::fs::read(case.join("remote.yaml"))?)?;
    let started = Instant::now();
    let db = Db::open_remote(&case.join("authority"), key_shape(), config).map_err(debug)?;
    println!("open_ms={}", started.elapsed().as_millis());
    Ok(db)
}

fn close(db: Arc<Db>) -> Result<()> {
    let started = Instant::now();
    db.wait_for_background_threads_to_finish().map_err(debug)?;
    println!("close_ms={}", started.elapsed().as_millis());
    Ok(())
}

fn debug(error: impl std::fmt::Debug) -> Box<dyn Error> {
    format!("{error:?}").into()
}

fn memory(phase: &str) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .map_or("?", str::trim)
    };
    println!(
        "memory phase={phase} VmHWM={} VmRSS={}",
        field("VmHWM:"),
        field("VmRSS:")
    );
}

fn key(id: u64) -> [u8; KEY_BYTES] {
    Blake2b::<U32>::digest(id.to_le_bytes()).into()
}

/// The content of version `version` of value `id`: a pseudo random stream, so
/// that a shifted, mixed or stale read cannot match.
fn words(id: u64, version: u64) -> impl Iterator<Item = [u8; 8]> {
    let mut state =
        id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ version.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    std::iter::repeat_with(move || {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut word = state;
        word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (word ^ (word >> 31)).to_le_bytes()
    })
}

fn value(id: u64, version: u64, len: usize) -> Bytes {
    let mut bytes = vec![0; len];
    for (chunk, word) in bytes.chunks_mut(8).zip(words(id, version)) {
        chunk.copy_from_slice(&word[..chunk.len()]);
    }
    bytes.into()
}

fn check_bytes(found: &[u8], id: u64, version: u64, len: usize) -> Result<()> {
    if found.len() != len {
        return Err(format!("id {id} v{version}: {} bytes, expected {len}", found.len()).into());
    }
    let mut offset = 0;
    for (chunk, word) in found.chunks(8).zip(words(id, version)) {
        if chunk != &word[..chunk.len()] {
            return Err(format!("id {id} v{version} of {len} bytes differs at {offset}").into());
        }
        offset += chunk.len();
    }
    Ok(())
}

/// What the database must hold: `Some((version, length))` or deleted.
type State = BTreeMap<u64, Option<(u64, usize)>>;

fn check_one(db: &Db, ks: KeySpace, id: u64, expected: Option<(u64, usize)>) -> Result<()> {
    let found = db.get(ks, &key(id)).map_err(debug)?;
    let exists = db.exists(ks, &key(id)).map_err(debug)?;
    match (found, expected) {
        (Some(found), Some((version, len))) if exists => check_bytes(&found, id, version, len),
        (None, None) if !exists => Ok(()),
        (found, expected) => Err(format!(
            "id {id}: get {:?} bytes, exists {exists}, expected {expected:?}",
            found.map(|bytes| bytes.len())
        )
        .into()),
    }
}

/// Every key by `get` and `exists`, then by `multi_get` and `multi_exists` in
/// calls of about 512 MiB.
fn check_all(db: &Db, ks: KeySpace, state: &State, label: &str) -> Result<()> {
    let started = Instant::now();
    for (&id, &expected) in state {
        check_one(db, ks, id, expected)?;
    }
    println!(
        "check={label} get keys={} ms={}",
        state.len(),
        started.elapsed().as_millis()
    );
    let started = Instant::now();
    let entries: Vec<_> = state.iter().collect();
    let mut start = 0;
    let mut calls = 0;
    while start < entries.len() {
        let mut bytes = 0;
        let mut end = start;
        while end < entries.len() && bytes < 512 * MIB {
            bytes += entries[end].1.map_or(0, |(_, len)| len);
            end += 1;
        }
        let chunk = &entries[start..end];
        let keys: Vec<Vec<u8>> = chunk.iter().map(|(id, _)| key(**id).to_vec()).collect();
        let values = db.multi_get(ks, &keys);
        let exists = db.multi_exists(ks, &keys);
        if values.len() != chunk.len() || exists.len() != chunk.len() {
            return Err("multi_get or multi_exists returned a wrong count".into());
        }
        for ((&(&id, &expected), found), exists) in chunk.iter().zip(values).zip(exists) {
            let exists = exists.map_err(debug)?;
            match (found.map_err(debug)?, expected) {
                (Some(found), Some((version, len))) if exists => {
                    check_bytes(&found, id, version, len)?
                }
                (None, None) if !exists => {}
                (found, expected) => {
                    return Err(format!(
                        "multi id {id}: get {:?} bytes, exists {exists}, expected {expected:?}",
                        found.map(|bytes| bytes.len())
                    )
                    .into());
                }
            }
        }
        calls += 1;
        start = end;
    }
    println!(
        "check={label} multi_get keys={} calls={calls} ms={}",
        state.len(),
        started.elapsed().as_millis()
    );
    Ok(())
}

fn put(db: &Arc<Db>, ks: KeySpace, id: u64, version: u64, len: usize) -> Result<()> {
    db.insert(ks, key(id).to_vec(), value(id, version, len))
        .map_err(debug)
}

fn save_state(case: &Path, state: &State) -> Result<()> {
    let mut text = String::new();
    for (id, expected) in state {
        match expected {
            Some((version, len)) => text.push_str(&format!("{id} {version} {len}\n")),
            None => text.push_str(&format!("{id} -\n")),
        }
    }
    std::fs::write(case.join("state.txt"), text)?;
    Ok(())
}

fn load_state(case: &Path) -> Result<State> {
    let mut state = State::new();
    for line in std::fs::read_to_string(case.join("state.txt"))?.lines() {
        let fields: Vec<_> = line.split(' ').collect();
        let entry = match fields.as_slice() {
            [_, "-"] => None,
            [_, version, len] => Some((version.parse()?, len.parse()?)),
            _ => return Err("bad state line".into()),
        };
        state.insert(fields[0].parse()?, entry);
    }
    Ok(state)
}

/// put, get, multi-get, exists, overwrite, delete, batches, over-limit writes
/// and a close and reopen, for every size.
fn crud(case: &Path) -> Result<()> {
    let db = open(case)?;
    let ks = db.ks("root");
    let mut state = State::new();
    memory("open");
    for (class, &len) in SIZES.iter().enumerate() {
        let base = class as u64 * 100;
        let started = Instant::now();
        for id in base..base + 4 {
            put(&db, ks, id, 1, len)?;
            state.insert(id, Some((1, len)));
        }
        println!(
            "put size={len} count=4 ms={}",
            started.elapsed().as_millis()
        );
    }
    memory("put");
    check_all(&db, ks, &state, "after_put")?;
    memory("read");
    for (class, &len) in SIZES.iter().enumerate() {
        let base = class as u64 * 100;
        put(&db, ks, base, 2, len)?;
        state.insert(base, Some((2, len)));
        db.remove(ks, key(base + 1).to_vec()).map_err(debug)?;
        state.insert(base + 1, None);
    }
    check_all(&db, ks, &state, "after_overwrite_delete")?;
    // One atomic batch per size, as large as the batch limit admits, with a
    // delete of one older value in it.
    for (class, &len) in SIZES.iter().enumerate() {
        let base = class as u64 * 100 + 10;
        let count = ((MAX_BATCH_BYTES - MIB) / len).clamp(1, 16) as u64;
        let mut batch = db.write_batch();
        for id in base..base + count {
            batch.write(ks, key(id).to_vec(), value(id, 1, len));
            state.insert(id, Some((1, len)));
        }
        batch.delete(ks, key(class as u64 * 100 + 2).to_vec());
        state.insert(class as u64 * 100 + 2, None);
        let started = Instant::now();
        batch.commit().map_err(debug)?;
        println!(
            "batch size={len} count={count} ms={}",
            started.elapsed().as_millis()
        );
    }
    check_all(&db, ks, &state, "after_batch")?;
    memory("batch");

    // Over the limits: an error, nothing written, and the database goes on.
    let too_large = MAX_BATCH_BYTES;
    match put(&db, ks, 900, 1, too_large) {
        Ok(()) => return Err("a value above the batch limit was accepted".into()),
        Err(error) => println!("over_limit value={too_large} error={error}"),
    }
    state.insert(900, None);
    let mut batch = db.write_batch();
    for id in [901, 902] {
        batch.write(ks, key(id).to_vec(), value(id, 1, MAX_VALUE_BYTES));
        state.insert(id, None);
    }
    match batch.commit() {
        Ok(()) => return Err("a batch above the batch limit was accepted".into()),
        Err(error) => println!("over_limit batch=2x{MAX_VALUE_BYTES} error={error:?}"),
    }
    // The largest single value that fits, found by halving the gap.
    let (mut fits, mut fails) = (MAX_VALUE_BYTES, MAX_BATCH_BYTES);
    while fails - fits > 1 {
        let middle = fits + (fails - fits) / 2;
        match put(&db, ks, 903, 1, middle) {
            Ok(()) => fits = middle,
            Err(_) => fails = middle,
        }
    }
    put(&db, ks, 903, 2, fits)?;
    state.insert(903, Some((2, fits)));
    println!("largest_value={fits} batch_limit={MAX_BATCH_BYTES}");
    check_all(&db, ks, &state, "after_limits")?;
    memory("limits");
    let stats = db.owner_storage_stats().map_err(debug)?;
    println!("owner_stats={stats:?}");
    close(db)?;
    save_state(case, &state)?;

    let db = open(case)?;
    let ks = db.ks("root");
    memory("reopen");
    check_all(&db, ks, &state, "after_reopen")?;
    memory("reopen_read");
    close(db)?;
    println!("crud=ok keys={}", state.len());
    Ok(())
}

/// Reopen and check what `crud` or `relocate` left.
fn reread(case: &Path) -> Result<()> {
    let state = load_state(case)?;
    let db = open(case)?;
    let ks = db.ks("root");
    check_all(&db, ks, &state, "reread")?;
    put(&db, ks, 999_999, 1, 8 * MIB)?;
    check_one(&db, ks, 999_999, Some((1, 8 * MIB)))?;
    close(db)?;
    println!("reread=ok keys={}", state.len());
    Ok(())
}

const WRITERS: u64 = 4;

/// The two values of writer batch `n`.
fn batch_sizes(n: u64) -> [usize; 2] {
    match n % 5 {
        0 => [64 * KIB, 64 * KIB],
        1 => [MIB, MIB],
        2 => [8 * MIB, 8 * MIB],
        3 => [32 * MIB, 32 * MIB],
        _ => [MAX_VALUE_BYTES, 64 * KIB],
    }
}

fn batch_ids(n: u64) -> [u64; 2] {
    [1_000_000 + 2 * n, 1_000_000 + 2 * n + 1]
}

/// Four threads commit batches of two values until `batches` are done or a
/// commit fails. `log` gets `S n` before a commit, `A n` after its
/// acknowledgement and `E n error` after its failure; a killed process leaves
/// these lines in the page cache. With `hold`, the process then gets `D` into
/// the log and keeps the database open until it is killed.
fn writer(case: &Path, log: &Path, batches: u64, hold: bool) -> Result<()> {
    let db = open(case)?;
    let ks = db.ks("root");
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)?;
    // Both counters carry no data with them: `next` only hands out unique
    // numbers, and `failed` is read after the scope has joined every thread,
    // which already orders it. `Relaxed` is enough for both.
    let next = AtomicU64::new(0);
    let failed = AtomicU64::new(0);
    std::thread::scope(|scope| {
        for _ in 0..WRITERS {
            scope.spawn(|| {
                loop {
                    let n = next.fetch_add(1, Ordering::Relaxed);
                    if n >= batches {
                        return;
                    }
                    let mut batch = db.write_batch();
                    for (id, len) in batch_ids(n).into_iter().zip(batch_sizes(n)) {
                        batch.write(ks, key(id).to_vec(), value(id, 1, len));
                    }
                    let note = |line: String| {
                        (&log)
                            .write_all(line.as_bytes())
                            .expect("the lab log is writable");
                    };
                    note(format!("S {n}\n"));
                    let started = Instant::now();
                    match batch.commit() {
                        Ok(()) => note(format!("A {n}\n")),
                        Err(error) => {
                            failed.fetch_add(1, Ordering::Relaxed);
                            println!(
                                "writer batch={n} failed after {} ms: {error:?}",
                                started.elapsed().as_millis()
                            );
                            note(format!("E {n}\n"));
                            return;
                        }
                    }
                }
            });
        }
    });
    memory("writer");
    if hold {
        (&log).write_all(b"D\n")?;
        // Idle with the database open: the next write or the kill ends this.
        std::thread::sleep(Duration::from_secs(5));
        let after = put(&db, ks, 999_997, 1, MIB);
        println!("write_after_hold={after:?}");
        (&log).write_all(b"H\n")?;
        loop {
            std::thread::park();
        }
    }
    let failed = failed.load(Ordering::Relaxed);
    if failed > 0 {
        // The database is failed; a close may report that and must return.
        let closed = close(db);
        println!("close_after_failure={closed:?}");
        return Ok(());
    }
    close(db)
}

/// The log lines of one writer batch: line numbers of its `S` and `A`.
#[derive(Clone, Copy)]
struct Logged {
    started: usize,
    acked: Option<usize>,
}

/// After a kill. Every started batch is there whole and byte for byte, or not
/// at all. An acknowledged batch may be missing only under the engine's
/// documented rule, which is single-node's: recovery keeps a prefix of the
/// write order, so a missing batch that was still unfinished when this one was
/// acknowledged explains it (`docs/distributed/DURABILITY_TIERS.md`). The
/// database then takes writes again.
fn verify(case: &Path, log: &Path) -> Result<()> {
    let mut batches: BTreeMap<u64, Logged> = BTreeMap::new();
    for (line_number, line) in std::fs::read_to_string(log)?.lines().enumerate() {
        match line.split_once(' ') {
            Some(("S", n)) => {
                batches.insert(
                    n.parse()?,
                    Logged {
                        started: line_number,
                        acked: None,
                    },
                );
            }
            Some(("A", n)) => {
                batches
                    .get_mut(&n.parse()?)
                    .ok_or("an acknowledged batch was never started")?
                    .acked = Some(line_number);
            }
            _ => {}
        }
    }
    let db = open(case)?;
    let ks = db.ks("root");
    let (mut acked, mut unacked_present, mut unacked_absent) = (0, 0, 0);
    let mut missing: Vec<(u64, Logged)> = Vec::new();
    let began = Instant::now();
    for (&n, &logged) in &batches {
        let ids = batch_ids(n);
        let found = [
            db.get(ks, &key(ids[0])).map_err(debug)?,
            db.get(ks, &key(ids[1])).map_err(debug)?,
        ];
        match found {
            [Some(first), Some(second)] => {
                for ((id, len), found) in ids.into_iter().zip(batch_sizes(n)).zip([first, second]) {
                    check_bytes(&found, id, 1, len)?;
                }
                if logged.acked.is_some() {
                    acked += 1;
                } else {
                    unacked_present += 1;
                }
            }
            [None, None] => {
                if logged.acked.is_none() {
                    unacked_absent += 1;
                }
                missing.push((n, logged));
            }
            found => {
                return Err(format!(
                    "batch {n} is torn: values present {:?}",
                    found.map(|value| value.is_some())
                )
                .into());
            }
        }
    }
    let mut acked_lost = Vec::new();
    for &(n, logged) in &missing {
        let Some(acknowledged) = logged.acked else {
            continue;
        };
        let explained = missing.iter().any(|&(m, earlier)| {
            m != n
                && earlier.started < acknowledged
                && earlier.acked.is_none_or(|line| line > logged.started)
        });
        if !explained {
            return Err(format!(
                "batch {n} was acknowledged and is missing with no unfinished earlier batch"
            )
            .into());
        }
        acked_lost.push(n);
    }
    println!(
        "verify=ok acked_present={acked} acked_lost_behind_an_unfinished_write={acked_lost:?} \
         unacked_present={unacked_present} unacked_absent={unacked_absent} ms={}",
        began.elapsed().as_millis()
    );
    put(&db, ks, 999_998, 1, 8 * MIB)?;
    check_one(&db, ks, 999_998, Some((1, 8 * MIB)))?;
    memory("verify");
    close(db)
}

/// Large live values across a relocation: write about 5.4 GiB, delete three of
/// four, relocate, check the survivors before and after a reopen.
fn relocate(case: &Path) -> Result<()> {
    let db = open(case)?;
    let ks = db.ks("root");
    let mut state = State::new();
    for i in 0..248u64 {
        // 200 values of 8 MiB with a value of 80 MiB after every fourth.
        let len = if i % 31 >= 25 {
            MAX_VALUE_BYTES
        } else {
            8 * MIB
        };
        let id = 2_000_000 + i;
        put(&db, ks, id, 1, len)?;
        state.insert(id, Some((1, len)));
    }
    for (index, (&id, expected)) in state.iter_mut().enumerate() {
        if index % 4 != 0 {
            db.remove(ks, key(id).to_vec()).map_err(debug)?;
            *expected = None;
        }
    }
    let live: usize = state.values().flatten().map(|(_, len)| len).sum();
    println!("relocate_live_bytes={live}");
    db.force_rebuild_control_region().map_err(debug)?;
    println!("disk_before={}", disk(case)?);
    // As native, a pass moves nothing unless a write lands above its cut while
    // it scans, so small writes go on during the passes.
    let stop = AtomicBool::new(false);
    let written = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut written = 0u64;
            // Relaxed: only a request to stop; the join below orders the rest.
            while !stop.load(Ordering::Relaxed) {
                put(&db, ks, 3_000_000 + written, 1, 64 * KIB)
                    .map_err(|error| error.to_string())?;
                written += 1;
                std::thread::sleep(Duration::from_millis(2));
            }
            Ok::<u64, String>(written)
        });
        let passes = (0..3).try_for_each(|pass| {
            let started = Instant::now();
            let (observation, receipt) = db
                .start_relocation_for_test(Instant::now() + Duration::from_secs(600))
                .map_err(debug)?;
            println!(
                "relocation pass={pass} ms={} gate={:?} receipt={receipt:?}",
                started.elapsed().as_millis(),
                observation.gate
            );
            Ok::<(), Box<dyn Error>>(())
        });
        stop.store(true, Ordering::Relaxed);
        let written = writer.join().map_err(|_| "the writer panicked")?;
        passes?;
        Ok::<u64, Box<dyn Error>>(written?)
    })?;
    for i in 0..written {
        state.insert(3_000_000 + i, Some((1, 64 * KIB)));
    }
    println!("disk_after={}", disk(case)?);
    memory("relocation");
    check_all(&db, ks, &state, "after_relocation")?;
    close(db)?;
    save_state(case, &state)?;
    let db = open(case)?;
    let ks = db.ks("root");
    check_all(&db, ks, &state, "after_relocation_reopen")?;
    memory("relocation_reopen");
    close(db)?;
    println!("relocate=ok");
    Ok(())
}

/// Bytes allocated on disk below the storage directories of the three owners.
fn disk(case: &Path) -> Result<String> {
    fn allocated(path: &Path) -> std::io::Result<u64> {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::symlink_metadata(path)?;
        let mut bytes = meta.blocks() * 512;
        if meta.is_dir() {
            for entry in std::fs::read_dir(path)? {
                bytes += allocated(&entry?.path())?;
            }
        }
        Ok(bytes)
    }
    let owners = (0..OWNERS)
        .map(|owner| allocated(&case.join(format!("node-{owner}/storage"))))
        .collect::<std::io::Result<Vec<_>>>()?;
    Ok(format!("{owners:?}"))
}
