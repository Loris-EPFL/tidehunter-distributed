//! Determinism gate for the E7 digest. `run_digest` is a pure function of the
//! stored data and the query parameters: the same input always hashes to the
//! same sha256, and different stored data hashes to a different one. An
//! in-memory `Storage` double keeps the gate hermetic (no database, no fleet).

use super::{Report, pos_to_key_value, run_digest};
use crate::configs::{KeyLayout, StressClientParameters};
use crate::storage::Storage;
use minibytes::Bytes;
use std::collections::BTreeMap;
use std::fs;
use std::sync::{Arc, Mutex};

/// A sorted-map Storage double: deterministic Get/Exists/Lt answers with no
/// database. `insert`/`delete` take `Bytes`; the lookups take `&[u8]`.
struct MemoryStorage {
    map: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
}

impl Storage for MemoryStorage {
    fn insert(&self, k: Bytes, v: Bytes) {
        self.map.lock().unwrap().insert(k.to_vec(), v.to_vec());
    }
    fn get(&self, k: &[u8]) -> Option<Bytes> {
        self.map.lock().unwrap().get(k).cloned().map(Bytes::from)
    }
    fn get_lt(&self, k: &[u8], iterations: usize) -> Vec<Bytes> {
        let map = self.map.lock().unwrap();
        map.range(..k.to_vec())
            .rev()
            .take(iterations)
            .map(|(_, v)| Bytes::from(v.clone()))
            .collect()
    }
    fn exists(&self, k: &[u8]) -> bool {
        self.map.lock().unwrap().contains_key(k)
    }
    fn delete(&self, k: Bytes) {
        self.map.lock().unwrap().remove(&k.to_vec());
    }
    fn name(&self) -> &'static str {
        "memory"
    }
}

fn stress_params(writes: usize, write_threads: usize, write_size: usize) -> StressClientParameters {
    StressClientParameters {
        writes,
        write_threads,
        write_size,
        key_len: 32,
        key_layout: KeyLayout::Uniform,
        ..Default::default()
    }
}

/// Fill the storage with the keys and values `run_digest` queries, so the
/// filled range answers present and the 64 probes beyond it answer absent.
fn fill(storage: &MemoryStorage, params: &StressClientParameters) {
    let total = (params.writes as u64) * (params.write_threads as u64);
    for pos in 0..total {
        let (k, v) = pos_to_key_value(pos, params.key_len, params.write_size, &params.key_layout);
        storage.insert(Bytes::from(k), Bytes::from(v));
    }
}

fn digest_hex(storage: &Arc<dyn Storage>, params: &StressClientParameters) -> String {
    let dir = tempdir::TempDir::new("paper-digest").expect("temp directory");
    let mut report = Report::default();
    run_digest(
        storage,
        params,
        dir.path().to_str().expect("utf-8 path"),
        &mut report,
    )
    .expect("digest written");
    fs::read_to_string(dir.path().join("digest.sha256")).expect("digest written")
}

#[test]
fn run_digest_is_deterministic() {
    let params = stress_params(100, 4, 64);
    let mem = Arc::new(MemoryStorage {
        map: Mutex::new(BTreeMap::new()),
    });
    fill(&mem, &params);
    let storage: Arc<dyn Storage> = mem;
    let first = digest_hex(&storage, &params);
    let second = digest_hex(&storage, &params);
    assert_eq!(first, second, "the same input must give the same digest");
    assert!(!first.is_empty(), "the digest must be written");
}

#[test]
fn run_digest_changes_with_the_input() {
    // The keys are fixed (key_len is constant); write_size drives the stored
    // value bytes, which the digest hashes. Different data must differ.
    let params_a = stress_params(100, 4, 64);
    let mem_a = Arc::new(MemoryStorage {
        map: Mutex::new(BTreeMap::new()),
    });
    fill(&mem_a, &params_a);
    let storage_a: Arc<dyn Storage> = mem_a;

    let params_b = stress_params(100, 4, 128);
    let mem_b = Arc::new(MemoryStorage {
        map: Mutex::new(BTreeMap::new()),
    });
    fill(&mem_b, &params_b);
    let storage_b: Arc<dyn Storage> = mem_b;

    let a = digest_hex(&storage_a, &params_a);
    let b = digest_hex(&storage_b, &params_b);
    assert_ne!(a, b, "different stored data must give a different digest");
}
