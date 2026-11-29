//! Kernel crash-proof coordinator child for the leased adoption window.
//!
//! The child is spawned by `experiments/kv-comparison/kernel_owner_adoption_crash_proof.py`.
//! It owns the coordinator side of one prepared external database:
//!
//! * `write` opens the coordinator at `coordinator_path` and writes
//!   `operations` deterministic two-member batches, starting at
//!   `start_operation`. After each commit it publishes a status record with the
//!   coordinator's durable-cut position, so the driver can bound what the
//!   owner may have adopted.
//! * `audit` reopens the same coordinator root, reports the recovery and
//!   durable-cut evidence, iterates the whole keyspace, and compares the visible
//!   rows with the deterministic set the same operation range would produce.
//!   It publishes the observed and expected canonical row digests; with
//!   `expect_full`, the digests must be equal and every row must be present.
//!
//! Linux and `test-utils` only: the owner side of the proof needs the
//! `TIDEHUNTER_TEST_ADOPTION_PAUSE` rendezvous that `test-utils` adds to the
//! storage log.
#![cfg(all(feature = "test-utils", target_os = "linux"))]

use crate::backend::BackendResult;
use crate::workload::{key_bytes, value_bytes};
use ring::digest;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use tidehunter::distributed::remote_db::RemoteDatabaseConfig;
use tidehunter::distributed::sui;
use tidehunter::key_shape::{KeyShape, KeyType};

const KEYS_PER_OPERATION: u64 = 2;
const KEY_SEED: u64 = 17;
const VALUE_SEED: u64 = 29;

#[derive(Deserialize)]
struct Input {
    remote_config: RemoteDatabaseConfig,
    coordinator_path: PathBuf,
    namespace: [u8; 16],
    value_bytes: usize,
    operations: u64,
    #[serde(default)]
    start_operation: u64,
    #[serde(default)]
    expect_full: bool,
    role: String,
    #[serde(default)]
    status: Option<PathBuf>,
}

#[derive(Serialize)]
struct RowDigest {
    rows: u64,
    sha256: String,
}

fn publish(path: &Path, value: &serde_json::Value) -> BackendResult<()> {
    let temporary = path.with_extension(format!("tmp-{}", std::process::id()));
    fs::write(&temporary, serde_json::to_vec_pretty(value)?)?;
    fs::rename(&temporary, path)?;
    Ok(())
}

fn row_digest(rows: &BTreeMap<Vec<u8>, Vec<u8>>) -> String {
    let mut hasher = digest::Context::new(&digest::SHA256);
    for (key, value) in rows {
        hasher.update(&(key.len() as u64).to_be_bytes());
        hasher.update(key);
        hasher.update(&(value.len() as u64).to_be_bytes());
        hasher.update(value);
    }
    let finished = hasher.finish();
    let mut out = String::with_capacity(64);
    for byte in finished.as_ref() {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn expected_rows(input: &Input) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut rows = BTreeMap::new();
    for operation in 0..input.operations {
        for slot in 0..KEYS_PER_OPERATION {
            let id = operation * KEYS_PER_OPERATION + slot;
            rows.insert(
                key_bytes(&input.namespace, KEY_SEED, id).as_ref().to_vec(),
                value_bytes(&input.namespace, VALUE_SEED, id, input.value_bytes, 1.0)
                    .as_ref()
                    .to_vec(),
            );
        }
    }
    rows
}

fn shape() -> KeyShape {
    KeyShape::new_single(32, 16, KeyType::uniform(64))
}

fn open(input: &Input) -> BackendResult<std::sync::Arc<sui::Db>> {
    sui::Db::open_remote(
        &input.coordinator_path,
        shape(),
        input.remote_config.clone(),
    )
    .map_err(|error| format!("open remote coordinator: {error:?}").into())
}

fn write(input: &Input) -> BackendResult<()> {
    if input.start_operation > input.operations {
        return Err("start_operation exceeds operations".into());
    }
    let db = open(input)?;
    let ks = db.ks("root");
    for operation in input.start_operation..input.operations {
        let mut batch = db.write_batch();
        for slot in 0..KEYS_PER_OPERATION {
            let id = operation * KEYS_PER_OPERATION + slot;
            batch.write(
                ks,
                key_bytes(&input.namespace, KEY_SEED, id),
                value_bytes(&input.namespace, VALUE_SEED, id, input.value_bytes, 1.0),
            );
        }
        batch
            .commit()
            .map_err(|error| format!("commit operation {operation}: {error:?}"))?;
        if let Some(status) = &input.status {
            let durable = db.durable_cut_stats().map(|stats| stats.persisted_next);
            publish(
                status,
                &json!({
                    "completed": operation + 1,
                    "operations": input.operations,
                    "durable_persisted_next": durable,
                }),
            )?;
        }
    }
    db.flush()
        .map_err(|error| format!("flush the written prefix: {error:?}"))?;
    if let Some(status) = &input.status {
        publish(
            status,
            &json!({
                "completed": input.operations,
                "operations": input.operations,
                "durable_persisted_next": db.durable_cut_stats().map(|stats| stats.persisted_next),
                "done": true,
            }),
        )?;
    }
    Ok(())
}

fn audit(input: &Input) -> BackendResult<()> {
    let db = open(input)?;
    let recovery = db.remote_recovery_stats();
    let durable = db.durable_cut_stats();
    let storage = db
        .owner_storage_stats()
        .map_err(|error| format!("owner storage stats: {error:?}"))?;
    let expected = expected_rows(input);
    let ks = db.ks("root");
    let mut observed = BTreeMap::new();
    for row in db.iterator(ks) {
        let (key, value) =
            row.map_err(|error| format!("iterate the recovered keyspace: {error:?}"))?;
        observed.insert(key.as_ref().to_vec(), value.as_ref().to_vec());
    }
    let mut wrong = 0u64;
    let mut first_wrong: Option<String> = None;
    for (key, value) in &observed {
        match expected.get(key) {
            Some(wanted) if wanted == value => {}
            _ => {
                wrong += 1;
                if first_wrong.is_none() {
                    first_wrong = Some(hex(key));
                }
            }
        }
    }
    let missing = expected
        .keys()
        .filter(|key| !observed.contains_key(*key))
        .count() as u64;
    let extra = observed
        .keys()
        .filter(|key| !expected.contains_key(*key))
        .count() as u64;
    let observed_digest = row_digest(&observed);
    let expected_digest = row_digest(&expected);
    let digests_equal = observed_digest == expected_digest;
    let complete = wrong == 0 && missing == 0 && extra == 0 && digests_equal;
    let evidence = json!({
        "schema": 1,
        "kind": "adoption_crash_audit",
        "role": input.role,
        "operations": input.operations,
        "start_operation": input.start_operation,
        "recovery": recovery.map(|stats| json!({
            "checkpoint_loaded": stats.checkpoint_loaded,
            "tail_batches": stats.tail_batches,
            "tail_bytes": stats.tail_bytes,
            "below_cut_skipped": stats.below_cut_skipped,
            "retired_leftover_controllers": stats.retired_leftover_controllers,
        })),
        "durable_cut": durable.map(|stats| json!({
            "enabled": stats.enabled,
            "epoch": stats.epoch,
            "persisted_next": stats.persisted_next,
            "reports": stats.reports,
            "nudges": stats.nudges,
            "certifications": stats.certifications,
        })),
        "owner": storage.map(|stats| json!({
            "appended_groups": stats.appended_groups,
            "persistence_barriers": stats.persistence_barriers,
            "live_frontier_installs": stats.live_frontier_installs,
        })),
        "rows": {
            "expected": RowDigest { rows: expected.len() as u64, sha256: expected_digest.clone() },
            "observed": RowDigest { rows: observed.len() as u64, sha256: observed_digest.clone() },
        },
        "wrong": wrong,
        "missing": missing,
        "extra": extra,
        "first_wrong": first_wrong,
        "digests_equal": digests_equal,
        "complete": complete,
    });
    if let Some(status) = &input.status {
        publish(status, &evidence)?;
    }
    if input.expect_full && !complete {
        return Err(format!(
            "audit is not the crash-free state: wrong {wrong}, missing {missing}, extra {extra}, digests equal {digests_equal}"
        )
        .into());
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// Run the child mode; returns `false` when the argument vector is not this mode.
pub fn maybe_run(arguments: &[String]) -> BackendResult<bool> {
    if arguments.first().map(String::as_str) != Some("--experimental-adoption-crash-child") {
        return Ok(false);
    }
    if arguments.len() != 4 || arguments[2] != "--output" {
        return Err(
            "usage: kv-research --experimental-adoption-crash-child INPUT.json --output FRESH_DIR"
                .into(),
        );
    }
    let input: Input = serde_json::from_slice(&fs::read(&arguments[1])?)?;
    let output = Path::new(&arguments[3]);
    if output.exists() {
        return Err("adoption crash child output must be fresh".into());
    }
    fs::create_dir(output)?;
    let result = match input.role.as_str() {
        "write" => write(&input),
        "audit" => audit(&input),
        other => Err(format!("unknown adoption crash child role {other:?}").into()),
    };
    result?;
    Ok(true)
}
