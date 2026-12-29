//! Does a store keep the last acknowledged version of every key?
//!
//! The comparison's workload writes the same bytes for a key every time, so a
//! dropped or stale overwrite cannot be seen there. Here every put writes a new
//! version, each key has one writer, and after a few minutes of single and
//! batched overwrites every key is read back.
//!
//! `version_check --config FILE --output DIR`, with the config of a
//! `kv-research` run (only its `backend` part is used). `VC_SECONDS`, `VC_KEYS`
//! and `VC_DROP` (every Nth put call is not sent but counted as acknowledged:
//! the check must then fail) come from the environment.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kv_research::backend::{BackendResult, KvBackend};
use kv_research::backends;
use kv_research::config::RunConfig;
use kv_research::workload::key_bytes;
use prometheus::Registry;
use tidehunter::minibytes::Bytes;

const CALLERS: u64 = 16;
const VALUE_SIZE: usize = 4096;
const NAMESPACE: [u8; 16] = [0x76; 16];

fn key(id: u64) -> Bytes {
    key_bytes(&NAMESPACE, 1, id)
}

/// The bytes of one version of one key: both are in the head, and every other
/// byte depends on them.
fn value(id: u64, version: u64) -> Bytes {
    let mut bytes = Vec::with_capacity(VALUE_SIZE);
    bytes.extend_from_slice(&id.to_le_bytes());
    bytes.extend_from_slice(&version.to_le_bytes());
    let mut state = id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ version;
    while bytes.len() < VALUE_SIZE {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        bytes.extend_from_slice(&state.to_le_bytes());
    }
    Bytes::from(bytes)
}

fn environment(name: &str, default: u64) -> BackendResult<u64> {
    Ok(match std::env::var(name) {
        Ok(text) => text.parse()?,
        Err(_) => default,
    })
}

/// What one caller knows of its keys, `id % CALLERS == caller`.
struct Caller {
    number: u64,
    /// The last version a successful call wrote; zero before the first.
    acknowledged: Vec<u64>,
    /// The last version any call sent.
    sent: Vec<u64>,
    state: u64,
    calls: u64,
    single_keys: u64,
    batched_keys: u64,
    failed_calls: u64,
    dropped_calls: u64,
    first_error: Option<String>,
}

impl Caller {
    fn id(&self, slot: usize) -> u64 {
        slot as u64 * CALLERS + self.number
    }

    fn random(&mut self) -> u64 {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        self.state
    }

    /// Put the next version of the keys in `slots`, in one call.
    async fn put<B: KvBackend>(&mut self, backend: &B, slots: &[usize], drop_every: u64) {
        let entries: Vec<(Bytes, Bytes)> = slots
            .iter()
            .map(|&slot| {
                self.sent[slot] += 1;
                let id = self.id(slot);
                (key(id), value(id, self.sent[slot]))
            })
            .collect();
        self.calls += 1;
        let result = if drop_every > 0 && self.calls.is_multiple_of(drop_every) {
            self.dropped_calls += 1;
            Ok(())
        } else if let [(key, value)] = entries.as_slice() {
            backend.put(key.clone(), value.clone()).await
        } else {
            backend.put_batch(&entries).await
        };
        match result {
            Ok(()) => {
                for &slot in slots {
                    self.acknowledged[slot] = self.sent[slot];
                }
                if slots.len() == 1 {
                    self.single_keys += 1;
                } else {
                    self.batched_keys += slots.len() as u64;
                }
            }
            Err(error) => {
                self.failed_calls += 1;
                self.first_error.get_or_insert_with(|| error.to_string());
            }
        }
    }

    async fn write<B: KvBackend>(mut self, backend: Arc<B>, end: Instant, drop_every: u64) -> Self {
        let keys = self.sent.len();
        for first in (0..keys).step_by(64) {
            let slots: Vec<usize> = (first..keys.min(first + 64)).collect();
            self.put(backend.as_ref(), &slots, 0).await;
        }
        while Instant::now() < end {
            let size = [1, 16, 64][(self.random() % 3) as usize];
            let mut slots = Vec::with_capacity(size);
            while slots.len() < size {
                let slot = (self.random() % keys as u64) as usize;
                if !slots.contains(&slot) {
                    slots.push(slot);
                }
            }
            self.put(backend.as_ref(), &slots, drop_every).await;
        }
        self
    }
}

#[derive(Default)]
struct Found {
    missing: u64,
    stale: u64,
    wrong: u64,
    unread: u64,
}

async fn read_back<B: KvBackend>(backend: Arc<B>, caller: Caller) -> (Caller, Found) {
    let mut found = Found::default();
    for slot in 0..caller.sent.len() {
        let (id, acknowledged, sent) = (
            caller.id(slot),
            caller.acknowledged[slot],
            caller.sent[slot],
        );
        match backend.get(key(id).as_ref()).await {
            Ok(None) => found.missing += u64::from(acknowledged > 0),
            Ok(Some(bytes)) => {
                let version = bytes
                    .get(8..16)
                    .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
                    .map(u64::from_le_bytes);
                match version {
                    Some(version) if version < acknowledged => found.stale += 1,
                    // A later version than the last acknowledged one is a call
                    // that failed after it was applied.
                    Some(version) if version <= sent && bytes == value(id, version) => {}
                    _ => found.wrong += 1,
                }
            }
            Err(_) => found.unread += 1,
        }
    }
    (caller, found)
}

async fn check<B: KvBackend>(backend: B, output: PathBuf) -> BackendResult<()> {
    let seconds = environment("VC_SECONDS", 180)?;
    let keys = environment("VC_KEYS", 200_000)?;
    let drop_every = environment("VC_DROP", 0)?;
    let store = backend.info().name;
    let backend = Arc::new(backend);
    let end = Instant::now() + Duration::from_secs(seconds);
    let writers: Vec<_> = (0..CALLERS)
        .map(|number| {
            let slots = (keys / CALLERS) as usize;
            let caller = Caller {
                number,
                acknowledged: vec![0; slots],
                sent: vec![0; slots],
                state: 0x2545_f491_4f6c_dd1d ^ (number + 1),
                calls: 0,
                single_keys: 0,
                batched_keys: 0,
                failed_calls: 0,
                dropped_calls: 0,
                first_error: None,
            };
            tokio::spawn(caller.write(Arc::clone(&backend), end, drop_every))
        })
        .collect();
    let mut callers = Vec::new();
    for writer in writers {
        callers.push(writer.await?);
    }
    tokio::time::sleep(Duration::from_secs(30)).await;
    let readers: Vec<_> = callers
        .into_iter()
        .map(|caller| tokio::spawn(read_back(Arc::clone(&backend), caller)))
        .collect();
    let mut total = Found::default();
    let (mut single, mut batched, mut failed, mut dropped, mut read) = (0, 0, 0, 0, 0);
    let mut first_error = None;
    for reader in readers {
        let (caller, found) = reader.await?;
        total.missing += found.missing;
        total.stale += found.stale;
        total.wrong += found.wrong;
        total.unread += found.unread;
        single += caller.single_keys;
        batched += caller.batched_keys;
        failed += caller.failed_calls;
        dropped += caller.dropped_calls;
        read += caller.sent.len();
        first_error = first_error.or(caller.first_error);
    }
    let report = serde_json::json!({
        "store": store, "seconds": seconds, "keys_read_back": read,
        "single_puts": single, "batched_keys": batched, "failed_calls": failed,
        "injected_drops": dropped, "missing": total.missing, "stale": total.stale,
        "wrong": total.wrong, "unread": total.unread, "first_error": first_error,
    });
    println!("version-check {report}");
    std::fs::create_dir_all(&output)?;
    std::fs::write(
        output.join("version-check.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    if total.missing + total.stale + total.wrong + total.unread > 0 {
        return Err("acknowledged versions were not read back".into());
    }
    Ok(())
}

fn main() -> BackendResult<()> {
    let arguments: Vec<String> = std::env::args().collect();
    let [_, config_flag, config, output_flag, output] = arguments.as_slice() else {
        return Err("usage: version_check --config FILE --output DIR".into());
    };
    if config_flag != "--config" || output_flag != "--output" {
        return Err("usage: version_check --config FILE --output DIR".into());
    }
    let config: RunConfig = serde_json::from_slice(&std::fs::read(config)?)?;
    let output = PathBuf::from(output);
    let options = config.backend.options;
    let kind = config.backend.kind;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let registry = Registry::new();
        match kind.as_str() {
            "native" => {
                let mut backend = backends::native::open(&options, &registry).await?;
                backend.set_read_width(CALLERS as usize)?;
                check(backend, output).await
            }
            "tidehunter" => {
                check(
                    backends::tidehunter::open(&options, &registry).await?,
                    output,
                )
                .await
            }
            #[cfg(feature = "tikv")]
            "tikv" => check(backends::tikv::open(&options, &registry).await?, output).await,
            #[cfg(feature = "aerospike")]
            "aerospike" => {
                check(
                    backends::aerospike::AerospikeBackend::open(&options).await?,
                    output,
                )
                .await
            }
            #[cfg(feature = "garnet")]
            "garnet" => {
                let store = backends::industry::Store::Garnet;
                check(
                    backends::industry::IndustryBackend::open(&options, store).await?,
                    output,
                )
                .await
            }
            #[cfg(feature = "kvrocks")]
            "kvrocks" => {
                let store = backends::industry::Store::Kvrocks;
                check(
                    backends::industry::IndustryBackend::open(&options, store).await?,
                    output,
                )
                .await
            }
            #[cfg(feature = "valkey-rdma")]
            "valkey_tcp" => {
                check(
                    backends::valkey_rdma::ValkeyRdmaBackend::open_tcp(&options, &registry).await?,
                    output,
                )
                .await
            }
            _ => Err(format!("no backend {kind} in this build").into()),
        }
    })
}
