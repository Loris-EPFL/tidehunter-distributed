//! Checks of one Walrus storage node's store against storage processes
//! (`tidehunter-storage-node`) over kernel NVMe-oF: every byte is compared.
//! Root and `nvmet`; see `lab/run.sh`. No speed is measured.
//!
//! usage: walrus-store-lab prepare <case> <full|small> <tcp|rdma> <node root> <ip:port>...
//!        walrus-store-lab write|verify|reclaim <case>
//!        walrus-store-lab writer|check-acks <case> <ack log>
//!        walrus-store-lab native-config <file>
//!
//! `prepare` writes `<case>/store.json`, the file of a Walrus node, and for
//! the storage process at each address `<case>/node-<i>.yaml`, whose data goes
//! below `<node root>/n<i>` on its machine. `reclaim` reads those data
//! directories, so its storage processes run with `<case>/nodes` as node root.

use std::error::Error;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tidehunter::config::Config;
use walrus_store::{
    Axis, BlobId, NativeStoreConfig, RemoteDatabaseConfig, SliverKey, Store, StoreConfig,
};

type Result<T, E = Box<dyn Error>> = std::result::Result<T, E>;

const MIB: usize = 1024 * 1024;
/// The coordinator id every storage process of a case accepts; the control
/// sessions are trusted TCP, on an isolated network only.
const COORDINATOR: [u8; 32] = [0x7d; 32];
const SERVER_NAME: &str = "node";
const SHARDS: [u16; 3] = [0, 7, 999];
/// The shard that `write` drops at its end.
const DROPPED_SHARD: u16 = 7;
/// Blobs of `write`; the second half goes through the bulk write.
const BLOBS: u32 = 40;
/// Its pair is the largest Walrus has with 1,000 shards.
const LARGEST_BLOB: u32 = 500;
const METADATA_BYTES: usize = 66_012;
/// First blob of `writer`.
const WRITER_BLOBS: u32 = 1000;
/// About 150 MiB per storage process: several log files of 16 MiB each.
const RECLAIM_BLOBS: u32 = 1200;
const RECLAIM_BYTES: usize = 64 * 1024;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        [
            "prepare",
            case,
            size @ ("full" | "small"),
            transport @ ("tcp" | "rdma"),
            root,
            addresses @ ..,
        ] if !addresses.is_empty() => prepare(
            Path::new(case),
            *size == "small",
            transport,
            Path::new(root),
            addresses,
        ),
        ["native-config", file] => native_config(Path::new(file)),
        ["write", case] => write(Path::new(case)),
        ["verify", case] => verify(Path::new(case)),
        ["writer", case, log] => writer(Path::new(case), Path::new(log)),
        ["check-acks", case, log] => check_acks(Path::new(case), Path::new(log)),
        ["reclaim", case] => reclaim(Path::new(case)),
        _ => Err("usage: walrus-store-lab prepare|write|verify|writer|check-acks|reclaim".into()),
    }
}

/// A host NQN and id of this case; the NQN names its NVMe controllers.
fn identity() -> Result<([u8; 16], String)> {
    let uuid = std::fs::read_to_string("/proc/sys/kernel/random/uuid")?;
    let hex: String = uuid.chars().filter(char::is_ascii_hexdigit).collect();
    let mut id = [0; 16];
    for (byte, pair) in id.iter_mut().zip(hex.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair)?, 16)?;
    }
    Ok((
        id,
        format!("nqn.2014-08.org.nvmexpress:uuid:{}", uuid.trim()),
    ))
}

/// Single-node TideHunter with log files of the same size as the storage
/// processes have, 256 MiB.
fn native_config(file: &Path) -> Result<()> {
    let database = Config {
        wal_file_size: 256 * MIB as u64,
        ..Config::default()
    };
    let config = NativeStoreConfig {
        database,
        relocation_interval_secs: 60,
        sync_every_write: false,
    };
    std::fs::write(file, serde_json::to_vec_pretty(&config)?)?;
    Ok(())
}

/// `small` has log files of 16 MiB, so that the reclaim case fills many.
fn prepare(
    case: &Path,
    small: bool,
    transport: &str,
    root: &Path,
    addresses: &[&str],
) -> Result<()> {
    std::fs::create_dir_all(case)?;
    let (host_id, host_nqn) = identity()?;
    let mut endpoints = Vec::new();
    for (partition, address) in addresses.iter().enumerate() {
        let (ip, _) = address.rsplit_once(':').ok_or("address without a port")?;
        endpoints.push(json!(
            {"partition": partition, "address": address, "server_name": SERVER_NAME}
        ));
        // Port ids and service ids of NVMe-oF targets; each process its range.
        let base = 32 * u16::try_from(partition)?;
        let node = json!({
            "listen": address,
            "tls": trusted_tls(),
            "host": {
                "root": root.join(format!("n{partition}")),
                "trusted_coordinator_id": COORDINATOR,
                "live_target_pool": {
                    "address": ip,
                    "transport": transport,
                    "public_port_base": 101 + base,
                    "public_service_base": 4520 + base,
                    "commissioning_port_base": 117 + base,
                    "commissioning_service_base": 4536 + base,
                },
            },
        });
        // The node reads YAML, of which JSON is a part.
        let file = case.join(format!("node-{partition}.yaml"));
        std::fs::write(file, serde_json::to_vec_pretty(&node)?)?;
    }
    let (batch, fragment) = if small {
        (4 * MIB, 8 * MIB)
    } else {
        (48 * MIB, 128 * MIB)
    };
    let database: RemoteDatabaseConfig = serde_json::from_value(json!({
        "storage": {
            "partitions": (0..addresses.len()).collect::<Vec<_>>(),
            "batch_limits": {"max_operations": 4096, "max_encoded_bytes": batch},
            "group_limits": {"max_batches": 32, "max_encoded_bytes": batch + 64 * 1024},
            "fragment_bytes": fragment,
            "wal_file_bytes": 2 * fragment,
            "max_batches_per_partition": 4096,
            "max_reference_metadata_bytes": 64 * MIB,
        },
        "endpoints": endpoints,
        "tls": trusted_tls(),
        "timeout": {"secs": 30, "nanos": 0},
        "max_pending_batches": 128,
        "max_pending_bytes": 256 * MIB,
        "read_cache_bytes": 0,
        "live_nvme": {
            "host_nqn": host_nqn,
            "host_id": host_id,
            "max_inflight_requests": 32,
            "max_inflight_bytes": 128 * MIB,
            "connect_timeout_ms": 30_000,
            "io_timeout_ms": 30_000,
        },
        // Few passes with `small`, so that the reclaim case ends soon.
        "index": {
            "frag_size": 128 * MIB,
            "wal_file_size": 1024 * MIB,
            "relocation_max_reclaim_pct": 50,
        },
    }))?;
    database.validate().map_err(|error| format!("{error:?}"))?;
    let mut config = StoreConfig::from(database);
    config.relocation_interval_secs = 2;
    // The file a Walrus node reads.
    std::fs::write(case.join("store.json"), serde_json::to_vec_pretty(&config)?)?;
    Ok(())
}

fn trusted_tls() -> Value {
    json!({"transport": {"kind": "tcp-trusted"}})
}

fn open(case: &Path) -> Result<Store> {
    let config: StoreConfig = serde_json::from_slice(&std::fs::read(case.join("store.json"))?)?;
    Ok(Store::open(&case.join("authority"), config)?)
}

fn blob(index: u32) -> BlobId {
    let mut id = [0; 32];
    // Spread over the cells, as hashes are.
    id[..4].copy_from_slice(&index.wrapping_mul(0x9E37_79B9).to_be_bytes());
    id[28..].copy_from_slice(&index.to_be_bytes());
    id
}

/// Bytes that no other key and length gives.
fn value(seed: u32, len: usize) -> Vec<u8> {
    let mut state = u64::from(seed).wrapping_mul(0x2545_F491_4F6C_DD1D) | 1;
    let mut out = vec![0; len.next_multiple_of(8)];
    for word in out.chunks_exact_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        word.copy_from_slice(&state.to_le_bytes());
    }
    out.truncate(len);
    out
}

fn seed(key: SliverKey) -> u32 {
    let index = u32::from_be_bytes([
        key.blob_id[28],
        key.blob_id[29],
        key.blob_id[30],
        key.blob_id[31],
    ]);
    index * 8192 + u32::from(key.shard) * 2 + key.axis as u32
}

/// The sliver sizes of a blob: the smallest Walrus has, then larger ones.
fn sliver_len(index: u32, axis: Axis) -> usize {
    let primary = match index % 4 {
        0 => 1_334,
        1 => 11_000,
        2 => 256 * 1024,
        _ => 2 * MIB,
    };
    let primary = if index == LARGEST_BLOB {
        667 * 65_534
    } else {
        primary
    };
    match axis {
        Axis::Primary => primary,
        Axis::Secondary => primary * 334 / 667,
    }
}

fn pairs(index: u32, shards: &[u16]) -> impl Iterator<Item = (SliverKey, Vec<u8>)> {
    shards.iter().flat_map(move |&shard| {
        [Axis::Primary, Axis::Secondary]
            .into_iter()
            .map(move |axis| {
                let key = SliverKey {
                    shard,
                    axis,
                    blob_id: blob(index),
                };
                (key, value(seed(key), sliver_len(index, axis)))
            })
    })
}

fn metadata(index: u32) -> Vec<u8> {
    value(index, METADATA_BYTES)
}

fn expired(index: u32) -> bool {
    index % 5 == 3
}

fn write(case: &Path) -> Result<()> {
    let store = open(case)?;
    for index in 0..BLOBS / 2 {
        for (key, value) in pairs(index, &SHARDS) {
            store.put_sliver(key, value)?;
        }
    }
    store.put_slivers((BLOBS / 2..BLOBS).flat_map(|index| pairs(index, &SHARDS)))?;
    for (key, value) in pairs(LARGEST_BLOB, &SHARDS[..1]) {
        store.put_sliver(key, value)?;
    }
    for index in (0..BLOBS).chain([LARGEST_BLOB]) {
        store.put_metadata(&blob(index), metadata(index))?;
    }
    for index in (0..BLOBS).filter(|&index| expired(index)) {
        store.delete_blob(&blob(index), &SHARDS)?;
    }
    store.drop_shard(DROPPED_SHARD)?;
    store.close()?;
    println!("write=ok");
    Ok(())
}

fn expect(store: &Store, key: SliverKey, len: Option<usize>) -> Result<()> {
    let found = store.sliver(key)?;
    match (found, len) {
        (None, None) => Ok(()),
        (Some(found), Some(len)) if found[..] == value(seed(key), len)[..] => Ok(()),
        (found, len) => Err(format!(
            "{key:?}: found {:?} bytes, expected {len:?}",
            found.map(|found| found.len())
        )
        .into()),
    }
}

/// What `write` left, byte for byte.
fn verify_written(store: &Store) -> Result<usize> {
    let mut checked = 0;
    for index in (0..BLOBS).chain([LARGEST_BLOB]) {
        let gone = index < BLOBS && expired(index);
        let shards: &[u16] = if index == LARGEST_BLOB {
            &SHARDS[..1]
        } else {
            &SHARDS
        };
        for &shard in shards {
            for axis in [Axis::Primary, Axis::Secondary] {
                let key = SliverKey {
                    shard,
                    axis,
                    blob_id: blob(index),
                };
                let present = !gone && shard != DROPPED_SHARD;
                expect(store, key, present.then(|| sliver_len(index, axis)))?;
                checked += 1;
            }
        }
        match (store.metadata(&blob(index))?, gone) {
            (None, true) => {}
            (Some(found), false) if found[..] == metadata(index)[..] => {}
            _ => return Err(format!("metadata of blob {index} is wrong").into()),
        }
        checked += 1;
    }
    Ok(checked)
}

fn verify(case: &Path) -> Result<()> {
    let store = open(case)?;
    let checked = verify_written(&store)?;
    store.close()?;
    println!("verify=ok checked={checked}");
    Ok(())
}

/// Writes blob after blob until a write fails or the process is killed. `S n`
/// is logged before blob n, `A n` after all of it was confirmed.
fn writer(case: &Path, log: &Path) -> Result<()> {
    let store = open(case)?;
    let mut log = std::fs::File::options()
        .append(true)
        .create(true)
        .open(log)?;
    for index in WRITER_BLOBS..WRITER_BLOBS + 2000 {
        writeln!(log, "S {index}")?;
        let written = pairs(index, &[0, 999])
            .try_for_each(|(key, value)| store.put_sliver(key, value))
            .and_then(|()| store.put_metadata(&blob(index), metadata(index)));
        if let Err(error) = written {
            writeln!(log, "E {index}")?;
            return Err(format!("write of blob {index} failed: {error}").into());
        }
        writeln!(log, "A {index}")?;
    }
    Ok(())
}

/// Every confirmed blob is there; the one that was being written is there in
/// part or not, never wrong; nothing of `write` changed.
fn check_acks(case: &Path, log: &Path) -> Result<()> {
    let log = std::fs::read_to_string(log)?;
    let ids = |mark: &str| -> Result<Vec<u32>> {
        log.lines()
            .filter_map(|line| line.strip_prefix(mark))
            .map(|id| Ok(id.parse()?))
            .collect()
    };
    let (started, confirmed) = (ids("S ")?, ids("A ")?);
    let store = open(case)?;
    let mut partial = 0;
    for &index in &started {
        let all = confirmed.binary_search(&index).is_ok();
        for &shard in &[0, 999] {
            for axis in [Axis::Primary, Axis::Secondary] {
                let key = SliverKey {
                    shard,
                    axis,
                    blob_id: blob(index),
                };
                let present = all || store.contains_sliver(key)?;
                expect(&store, key, present.then(|| sliver_len(index, axis)))?;
                partial += usize::from(!all && present);
            }
        }
        match store.metadata(&blob(index))? {
            Some(found) if found[..] == metadata(index)[..] => {}
            None if !all => {}
            _ => return Err(format!("metadata of blob {index} is wrong or lost").into()),
        }
    }
    let written = verify_written(&store)?;
    store.close()?;
    println!(
        "check-acks=ok confirmed={} started={} unconfirmed_present={partial} written={written}",
        confirmed.len(),
        started.len()
    );
    Ok(())
}

/// Bytes allocated on disk below the storage processes' directories.
fn server_bytes(case: &Path) -> Result<u64> {
    fn allocated(path: &Path) -> std::io::Result<u64> {
        let meta = match std::fs::symlink_metadata(path) {
            Ok(meta) => meta,
            // Deleted between the listing and here.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(error),
        };
        let mut bytes = meta.blocks() * 512;
        if meta.is_dir() {
            for entry in std::fs::read_dir(path)? {
                bytes += allocated(&entry?.path())?;
            }
        }
        Ok(bytes)
    }
    Ok(allocated(&case.join("nodes"))?)
}

fn reclaim_key(index: u32, shard: u16, axis: Axis) -> SliverKey {
    SliverKey {
        shard,
        axis,
        blob_id: blob(index),
    }
}

/// Three of four blobs expire on a node that is otherwise quiet: the storage
/// processes give the space back, and what stays is unchanged.
fn reclaim(case: &Path) -> Result<()> {
    let axes = [Axis::Primary, Axis::Secondary];
    let store = open(case)?;
    store.put_slivers((0..RECLAIM_BLOBS).flat_map(|index| {
        SHARDS.into_iter().flat_map(move |shard| {
            axes.into_iter().map(move |axis| {
                let key = reclaim_key(index, shard, axis);
                (key, value(seed(key), RECLAIM_BYTES))
            })
        })
    }))?;
    let full = server_bytes(case)?;
    let gone = |index: u32| !index.is_multiple_of(4);
    for index in (0..RECLAIM_BLOBS).filter(|&index| gone(index)) {
        store.delete_blob(&blob(index), &SHARDS)?;
    }
    let deadline = Instant::now() + Duration::from_secs(300);
    let mut uploads = 0;
    let deleted = (0..RECLAIM_BLOBS).filter(|&index| gone(index)).count()
        * SHARDS.len()
        * axes.len()
        * RECLAIM_BYTES;
    // At least half of the deleted bytes; a share of the whole would also count
    // the files allocated ahead.
    let target = full - deleted as u64 / 2;
    let mut now = full;
    while now > target && Instant::now() < deadline {
        let key = reclaim_key(RECLAIM_BLOBS + uploads, 5, Axis::Primary);
        store.put_sliver(key, value(seed(key), 4096))?;
        uploads += 1;
        std::thread::sleep(Duration::from_millis(500));
        now = server_bytes(case)?;
    }
    println!("reclaim server_bytes {full} -> {now} uploads={uploads} deleted={deleted}");
    if now > target {
        return Err("the space did not come back".into());
    }
    let check = |store: &Store| -> Result<()> {
        for index in 0..RECLAIM_BLOBS {
            for shard in SHARDS {
                for axis in axes {
                    let present = !gone(index);
                    let key = reclaim_key(index, shard, axis);
                    expect(store, key, present.then_some(RECLAIM_BYTES))?;
                }
            }
        }
        for index in 0..uploads {
            let key = reclaim_key(RECLAIM_BLOBS + index, 5, Axis::Primary);
            expect(store, key, Some(4096))?;
        }
        Ok(())
    };
    check(&store)?;
    store.close()?;
    let store = open(case)?;
    check(&store)?;
    store.close()?;
    println!("reclaim=ok");
    Ok(())
}
