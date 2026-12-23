//! Bounded end-to-end qualification against already running owners.
use super::*;
use crate::workload::{key_bytes, value_bytes};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tidehunter::distributed::nvmeof::live_storage::{
    FILES_PER_SUBSYSTEM, parse_archive_shard_epoch, wal_export_name,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    #[serde(default)]
    remote_config: Option<RemoteDatabaseConfig>,
    coordinator_path: PathBuf,
    namespace: [u8; 16],
    expected_route: String,
    value_bytes: usize,
    /// Ask the external kernel supervisor to delete the active read and write
    /// controllers, and prove the read resume and the write fail-stop. Off for
    /// every caller that does not supervise the injection.
    #[serde(default)]
    controller_loss: bool,
}
// This is diagnostic state, never a successful qualification receipt. Updating
// it is best-effort so an evidence I/O error cannot replace the actual failure.
struct QualificationProgress {
    directory: PathBuf,
    file_name: &'static str,
    started: Instant,
    events: Vec<serde_json::Value>,
}

impl QualificationProgress {
    fn mark(&mut self, phase: &'static str, db: Option<&sui::Db>) {
        let snapshot = db
            .and_then(|db| db.live_nvmeof_stats())
            .and_then(|stats| serde_json::to_value(stats).ok());
        self.mark_value(phase, snapshot);
    }

    fn mark_value(&mut self, phase: &'static str, snapshot: Option<serde_json::Value>) {
        self.record(phase, snapshot, serde_json::Value::Null);
    }

    /// An event inside a phase; `detail` locates it, for example a write count.
    fn mark_detail(&mut self, phase: &'static str, db: &sui::Db, detail: serde_json::Value) {
        let snapshot = db
            .live_nvmeof_stats()
            .and_then(|stats| serde_json::to_value(stats).ok());
        self.record(phase, snapshot, detail);
    }

    fn record(
        &mut self,
        phase: &'static str,
        snapshot: Option<serde_json::Value>,
        detail: serde_json::Value,
    ) {
        trace_phase(phase);
        self.events.push(serde_json::json!({
            "phase": phase,
            "elapsed_ms": u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "detail": detail,
            "live_nvmeof": snapshot,
        }));
        let document = serde_json::json!({
            "schema_version": 1,
            "kind": "live_nvmeof_qualification_progress",
            "status": "partial_not_qualification_proof",
            "events": self.events,
        });
        let result = serde_json::to_vec_pretty(&document)
            .map_err(std::io::Error::other)
            .and_then(|bytes| {
                fs::write(
                    self.directory.join(format!(".{}.tmp", self.file_name)),
                    bytes,
                )
            })
            .and_then(|()| {
                fs::rename(
                    self.directory.join(format!(".{}.tmp", self.file_name)),
                    self.directory.join(self.file_name),
                )
            });
        if let Err(error) = result {
            eprintln!("qualification progress at {phase}: {error}");
        }
    }
}

fn check(
    condition: bool,
    message: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> BackendResult<()> {
    if condition {
        Ok(())
    } else {
        Err(message.into())
    }
}

/// Put a client phase on the kernel clock when the CI job armed the nvmet
/// trace. Best-effort and absent on local, non-root runs.
fn trace_phase(phase: &str) {
    if let Ok(mut marker) = std::fs::OpenOptions::new()
        .append(true)
        .open("/sys/kernel/tracing/trace_marker")
    {
        let _ = writeln!(marker, "{phase}");
    }
}

fn stats(db: &sui::Db) -> BackendResult<serde_json::Value> {
    let sample = db
        .live_nvmeof_stats()
        .ok_or("live NVMe-oF stats unavailable")?;
    Ok(serde_json::to_value(sample)?)
}

fn count(sample: &serde_json::Value, field: &str) -> BackendResult<u64> {
    sample
        .get(field)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| format!("live NVMe-oF counter missing: {field}").into())
}

fn delta(start: &serde_json::Value, end: &serde_json::Value, field: &str) -> BackendResult<u64> {
    count(end, field)?
        .checked_sub(count(start, field)?)
        .ok_or_else(|| format!("live NVMe-oF counter decreased: {field}").into())
}

/// The controller instance and pinned sysfs inode that served each subsystem's
/// observed namespace route, keyed by subsystem NQN.
fn controller_identities(
    sample: &serde_json::Value,
) -> BackendResult<BTreeMap<String, (u64, u64)>> {
    let routes = sample
        .get("routes")
        .and_then(serde_json::Value::as_array)
        .ok_or("observed live namespace routes unavailable")?;
    let mut identities = BTreeMap::new();
    for route in routes {
        let identity = route
            .get("namespace_identity")
            .and_then(serde_json::Value::as_object)
            .ok_or("observed live namespace identity unavailable")?;
        let nqn = identity
            .get("nqn")
            .and_then(serde_json::Value::as_str)
            .ok_or("observed live namespace NQN unavailable")?
            .to_owned();
        let instance = identity
            .get("controller_instance")
            .and_then(serde_json::Value::as_u64)
            .ok_or("observed live controller instance unavailable")?;
        let inode = identity
            .get("controller")
            .and_then(serde_json::Value::as_object)
            .and_then(|controller| controller.get("sysfs_inode"))
            .and_then(serde_json::Value::as_u64)
            .ok_or("observed live controller inode unavailable")?;
        identities.insert(nqn, (instance, inode));
    }
    Ok(identities)
}

/// Controller identity evidence for the abrupt-exit adoption window. The check
/// scopes kernel-log churn to the child's own subsystems and initiator, so an
/// owner commissioning controller for the same subsystem can neither mask nor
/// fake a host controller recreate.
struct AdoptionWindow {
    nqns: BTreeSet<String>,
    host_nqns: BTreeSet<String>,
    /// `addr <ip>:<port>` as the host connect line prints it.
    services: BTreeSet<String>,
    /// Host controller names, e.g. `nvme3`.
    instances: BTreeSet<String>,
}

impl AdoptionWindow {
    fn from_child(sample: &serde_json::Value) -> BackendResult<Self> {
        let routes = sample["routes"]
            .as_array()
            .ok_or("abrupt child routes unavailable")?;
        check(!routes.is_empty(), "abrupt child observed no controllers")?;
        let mut window = Self {
            nqns: BTreeSet::new(),
            host_nqns: BTreeSet::new(),
            services: BTreeSet::new(),
            instances: BTreeSet::new(),
        };
        for route in routes {
            let identity = route["namespace_identity"]
                .as_object()
                .ok_or("abrupt child namespace identity unavailable")?;
            let nqn = identity["nqn"]
                .as_str()
                .ok_or("abrupt child subsystem NQN unavailable")?;
            let instance = identity["controller_instance"]
                .as_u64()
                .ok_or("abrupt child controller instance unavailable")?;
            let address = route["address"]
                .as_str()
                .ok_or("abrupt child controller address unavailable")?;
            let service = route["service"]
                .as_u64()
                .ok_or("abrupt child controller service unavailable")?;
            window.nqns.insert(nqn.to_owned());
            window.instances.insert(format!("nvme{instance}"));
            window.services.insert(format!("addr {address}:{service}"));
            let host_path = format!("/sys/class/nvme/nvme{instance}/hostnqn");
            match std::fs::read_to_string(&host_path) {
                Ok(host_nqn) => {
                    window.host_nqns.insert(host_nqn.trim().to_owned());
                }
                // A route whose controller was already retired is not an
                // adoption candidate; the secondary identity check covers it.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(format!("read {host_path}: {error}").into()),
            }
        }
        Ok(window)
    }

    /// A host or target line that creates or removes one of the child's own
    /// public controllers. Commissioning controllers use a different host NQN,
    /// service and host instance, so they are not counted.
    fn churn(&self, line: &str) -> Option<(String, ChurnKind)> {
        let nqn = self.nqns.iter().find(|nqn| line.contains(nqn.as_str()))?;
        if line.contains("Created nvm controller") {
            return self
                .host_nqns
                .iter()
                .any(|host| line.contains(host))
                .then(|| (nqn.clone(), ChurnKind::Created));
        }
        if line.contains("new ctrl:") {
            return self
                .services
                .iter()
                .any(|service| line.contains(service))
                .then(|| (nqn.clone(), ChurnKind::Created));
        }
        if line.contains("Removing ctrl") || line.contains("Removing controller") {
            return self
                .instances
                .iter()
                .any(|instance| line.contains(&format!("nvme {instance}:")))
                .then(|| (nqn.clone(), ChurnKind::Removed));
        }
        None
    }

    #[cfg(test)]
    fn is_churn(&self, line: &str) -> bool {
        self.churn(line).is_some()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ChurnKind {
    Created,
    Removed,
}

/// The kernel log, from `dmesg` or `journalctl -k`. The CI kernel job runs as
/// root; a non-root local live run reports the missing evidence instead of
/// silently passing.
fn kernel_log() -> Option<String> {
    for (program, args) in [
        ("dmesg", Vec::new()),
        (
            "journalctl",
            vec!["-k", "--no-pager", "-o", "short-monotonic"],
        ),
    ] {
        if let Ok(output) = std::process::Command::new(program).args(args).output()
            && output.status.success()
        {
            return Some(String::from_utf8_lossy(&output.stdout).into_owned());
        }
    }
    None
}

/// Parse the kernel monotonic `[seconds.micros]` prefix shared by `dmesg` and
/// `journalctl -k -o short-monotonic` into microseconds.
fn kernel_line_timestamp(line: &str) -> Option<u64> {
    let rest = line.strip_prefix('[')?;
    let (seconds, _) = rest.split_once(']')?;
    let seconds = seconds.trim();
    let (whole, frac) = match seconds.split_once('.') {
        Some((whole, frac)) => (whole, frac),
        None => (seconds, ""),
    };
    let whole: u64 = whole.parse().ok()?;
    let mut micros = 0u64;
    let mut scale = 100_000u64;
    for byte in frac.bytes().take(6) {
        if !byte.is_ascii_digit() {
            return None;
        }
        micros += u64::from(byte - b'0') * scale;
        scale /= 10;
    }
    Some(whole * 1_000_000 + micros)
}

/// Kernel monotonic timestamp at the child exit. Churn checks count only lines
/// after this cursor, so the child's own controller creations and the
/// commissioning controllers that ran during its lifetime are not churn. A
/// timestamp cursor survives journald lag and ring rotation, unlike a line
/// count.
fn kernel_log_cursor() -> BackendResult<u64> {
    let log = kernel_log().ok_or(
        "kernel log unavailable for the abrupt-adoption proof; run the live qualification as root",
    )?;
    log.lines()
        .filter_map(kernel_line_timestamp)
        .max()
        .ok_or_else(|| "kernel log has no monotonic timestamp".into())
}

/// Filter lines after `cursor` into churn removals (all NQNs) and creations
/// (only NQNs not owned by the child). The child's own controller creation can
/// settle asynchronously after the child exit cursor; it is not churn.
fn split_churn_since(
    window: &AdoptionWindow,
    cursor: u64,
    child_controllers: &BTreeMap<String, (u64, u64)>,
    log: &str,
) -> (usize, BTreeSet<String>, BTreeSet<String>) {
    let mut churn = 0usize;
    let mut removed = BTreeSet::new();
    let mut created = BTreeSet::new();
    for line in log.lines() {
        if kernel_line_timestamp(line).is_none_or(|timestamp| timestamp <= cursor) {
            continue;
        }
        if let Some((nqn, kind)) = window.churn(line) {
            match kind {
                ChurnKind::Created => {
                    if !child_controllers.contains_key(&nqn) {
                        created.insert(nqn);
                        churn += 1;
                    }
                }
                ChurnKind::Removed => {
                    removed.insert(nqn);
                    churn += 1;
                }
            }
        }
    }
    (churn, removed, created)
}

fn controller_churn_since(
    window: &AdoptionWindow,
    cursor: u64,
    child_controllers: &BTreeMap<String, (u64, u64)>,
) -> BackendResult<usize> {
    let log = kernel_log().ok_or(
        "kernel log unavailable for the abrupt-adoption proof; run the live qualification as root",
    )?;
    Ok(split_churn_since(window, cursor, child_controllers, &log).0)
}

/// Per-NQN controller churn after the child exit cursor: NQNs whose controller
/// was removed, and NQNs whose controller was created, by the child's initiator.
/// Asynchronous creations of the child's own controllers are not churn.
fn churn_by_nqn_since(
    window: &AdoptionWindow,
    cursor: u64,
    child_controllers: &BTreeMap<String, (u64, u64)>,
) -> BackendResult<(BTreeSet<String>, BTreeSet<String>)> {
    let log = kernel_log().ok_or(
        "kernel log unavailable for the abrupt-adoption proof; run the live qualification as root",
    )?;
    let (_, removed, created) = split_churn_since(window, cursor, child_controllers, &log);
    Ok((removed, created))
}

/// All controllers currently attached to the host initiator, keyed by
/// subsystem NQN with the host controller instance.
fn attached_controllers() -> BackendResult<BTreeMap<String, u64>> {
    let mut attached = BTreeMap::new();
    let entries = fs::read_dir("/sys/class/nvme")
        .map_err(|error| format!("read /sys/class/nvme: {error}"))?;
    for entry in entries {
        let entry = entry.map_err(|error| format!("read /sys/class/nvme entry: {error}"))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(instance) = name
            .strip_prefix("nvme")
            .and_then(|number| number.parse::<u64>().ok())
        else {
            continue;
        };
        let nqn_path = entry.path().join("subsysnqn");
        let nqn = match fs::read_to_string(&nqn_path) {
            Ok(nqn) => nqn.trim().to_owned(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("read {}: {error}", nqn_path.display()).into()),
        };
        attached.insert(nqn, instance);
    }
    Ok(attached)
}

/// Classification of the child's controllers and the reopen's controllers.
#[derive(Debug, Default, PartialEq, Eq)]
struct AdoptionClassification {
    adopted: BTreeSet<String>,
    retired: BTreeSet<String>,
    expected_new: BTreeSet<String>,
    recreated: BTreeSet<String>,
    leaked: BTreeSet<String>,
    unexpected_created: BTreeSet<String>,
}

/// Classify every controller the crashed child left behind and every
/// controller the reopen observed. A child controller is adopted when the
/// reopen holds the same NQN with the same instance and sysfs inode, retired
/// when the kernel log shows its removal in the window, and leaked otherwise.
/// A reopen controller is adopted, recreated (same NQN, different identity),
/// expected-new (a new-epoch archive shard or the new current-generation
/// controller), or unexpected.
fn classify_adoption(
    child: &BTreeMap<String, (u64, u64)>,
    reopened: &BTreeMap<String, (u64, u64)>,
    attached: &BTreeMap<String, u64>,
    removed: &BTreeSet<String>,
    created: &BTreeSet<String>,
    scope_prefix: &str,
    expected_new: &dyn Fn(&str) -> bool,
) -> AdoptionClassification {
    let mut classification = AdoptionClassification::default();
    for (nqn, identity) in child {
        if created.contains(nqn) {
            classification.recreated.insert(nqn.clone());
            continue;
        }
        match reopened.get(nqn) {
            Some(reopened_identity) if reopened_identity == identity => {
                classification.adopted.insert(nqn.clone());
            }
            Some(_) => {
                classification.recreated.insert(nqn.clone());
            }
            None => match attached.get(nqn) {
                Some(&instance) if instance == identity.0 => {
                    classification.leaked.insert(nqn.clone());
                }
                Some(_) => {
                    classification.recreated.insert(nqn.clone());
                }
                None if removed.contains(nqn) => {
                    classification.retired.insert(nqn.clone());
                }
                None => {
                    classification.leaked.insert(nqn.clone());
                }
            },
        }
    }
    for (nqn, identity) in reopened {
        if child.get(nqn) == Some(identity) {
            classification.adopted.insert(nqn.clone());
        } else if child.contains_key(nqn) {
            classification.recreated.insert(nqn.clone());
        } else if expected_new(nqn) {
            classification.expected_new.insert(nqn.clone());
        } else {
            classification.unexpected_created.insert(nqn.clone());
        }
    }
    for (nqn, instance) in attached {
        if !nqn.starts_with(scope_prefix) {
            continue;
        }
        if reopened.contains_key(nqn) {
            continue;
        }
        if let Some((child_instance, _)) = child.get(nqn) {
            if child_instance == instance {
                classification.leaked.insert(nqn.clone());
            } else {
                classification.recreated.insert(nqn.clone());
            }
        } else if expected_new(nqn) {
            classification.expected_new.insert(nqn.clone());
        } else {
            classification.unexpected_created.insert(nqn.clone());
        }
    }
    classification
}

// A single 64 KiB sentinel/filler or tombstone frame must fit this charge.
// Check the observed completion too, so an unexpected frame geometry fails
// rather than silently weakening the qualification's byte bound.
fn transition_write(
    db: &sui::Db,
    start: &serde_json::Value,
    last: &mut serde_json::Value,
    deadline: Instant,
    acknowledged: &mut u64,
    operation: impl FnOnce() -> BackendResult<()>,
) -> BackendResult<()> {
    const BYTE_LIMIT: u64 = 2 * 1024 * 1024 * 1024;
    const FRAME_CHARGE: u64 = 128 * 1024;
    let used = delta(start, last, "completed_write_bytes")?;
    check(
        Instant::now() < deadline
            && *acknowledged < 65536
            && used
                .checked_add(FRAME_CHARGE)
                .is_some_and(|n| n <= BYTE_LIMIT),
        "member transition exceeded its admission bounds",
    )?;
    operation()?;
    *acknowledged += 1;
    let next = stats(db)?;
    check(
        Instant::now() < deadline
            && delta(last, &next, "completed_write_bytes")? <= FRAME_CHARGE
            && delta(start, &next, "completed_write_bytes")? <= BYTE_LIMIT,
        "member transition exceeded its completion bounds",
    )?;
    *last = next;
    Ok(())
}

fn verify_routes(sample: &serde_json::Value, expected: &str) -> BackendResult<()> {
    let routes = sample
        .get("routes")
        .and_then(serde_json::Value::as_array)
        .ok_or("observed live namespace routes unavailable")?;
    check(
        count(sample, "route_evidence_dropped")? == 0,
        "live namespace evidence was dropped",
    )?;
    check(!routes.is_empty(), "no observed live namespace route")?;
    for route in routes {
        check(
            route.get("transport").and_then(serde_json::Value::as_str) == Some(expected),
            "observed live namespace transport differs from requested qualification",
        )?;
        let identity = route
            .get("namespace_identity")
            .and_then(serde_json::Value::as_object)
            .ok_or("observed live namespace identity unavailable")?;
        check(
            identity
                .get("namespace_path")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| s.starts_with("/dev/"))
                && identity
                    .get("nqn")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| s.starts_with("nqn."))
                && identity
                    .get("nsid")
                    .and_then(serde_json::Value::as_u64)
                    .is_some_and(|n| n > 0)
                && identity
                    .get("bytes")
                    .and_then(serde_json::Value::as_u64)
                    .is_some_and(|n| n > 0)
                && identity
                    .get("controller_instance")
                    .and_then(serde_json::Value::as_u64)
                    .is_some()
                && identity
                    .get("controller")
                    .and_then(serde_json::Value::as_object)
                    .is_some_and(|controller| {
                        ["queue_count", "sqsize", "sysfs_device", "sysfs_inode"]
                            .iter()
                            .all(|key| {
                                controller
                                    .get(*key)
                                    .and_then(serde_json::Value::as_u64)
                                    .is_some_and(|n| n > 0)
                            })
                    })
                && identity
                    .get("block_size")
                    .and_then(serde_json::Value::as_u64)
                    .is_some_and(|n| n >= 512 && n.is_power_of_two())
                && identity
                    .get("uuid")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|id| {
                        id.len() == 16
                            && id.iter().all(|b| b.as_u64().is_some_and(|v| v <= 255))
                            && id.iter().any(|b| b.as_u64().is_some_and(|v| v != 0))
                    })
                && route
                    .get("address")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| s.parse::<std::net::IpAddr>().is_ok())
                && route
                    .get("service")
                    .and_then(serde_json::Value::as_u64)
                    .is_some_and(|n| n > 0),
            "incomplete observed live namespace identity",
        )?;
    }
    Ok(())
}
fn verify_fences(sample: &serde_json::Value, partitions: &[u32]) -> BackendResult<()> {
    check(
        count(sample, "fence_evidence_dropped")? == 0,
        "live fence evidence was dropped",
    )?;
    let fences = sample
        .get("fences")
        .and_then(serde_json::Value::as_array)
        .ok_or("live fence evidence unavailable")?;
    for partition in partitions {
        check(
            fences.iter().any(|f| {
                f.get("partition").and_then(serde_json::Value::as_u64)
                    == Some(u64::from(*partition))
                    && f.get("authority_epoch")
                        .and_then(serde_json::Value::as_u64)
                        .is_some_and(|epoch| epoch >= 2)
                    && f["target"]["fixture_only"] == false
                    && f["target"]["fence_count"].as_u64().is_some_and(|n| n > 0)
                    && f["target"]["write_protect_successes"]
                        .as_u64()
                        .is_some_and(|n| n > 0)
                    && f["target"]["errors"].as_u64() == Some(0)
            }),
            "missing observed target namespace fence/write-protect",
        )?;
    }
    Ok(())
}
fn shutdown_targets(
    config: &RemoteDatabaseConfig,
    database: [u8; 16],
    shape: &KeyShape,
) -> BackendResult<Vec<serde_json::Value>> {
    use tidehunter::distributed::storage::{PartitionConfig, StaticInventory};
    use tidehunter::distributed::tcp::Client;
    let mut receipts = Vec::with_capacity(config.endpoints.len());
    for endpoint in &config.endpoints {
        let storage = &config.storage;
        let mut tls = config.tls.clone();
        tls.server_name.clone_from(&endpoint.server_name);
        let partition = PartitionConfig {
            inventory: StaticInventory {
                database,
                epoch: 1,
                segment_generation: 1,
                partitions: storage.partitions.clone(),
            },
            partition: endpoint.partition,
            batch_limits: storage.batch_limits,
            group_limits: storage.group_limits,
            fragment_bytes: storage.fragment_bytes,
            wal_file_bytes: storage.wal_file_bytes,
            max_batches: storage.max_batches_per_partition,
            max_reference_metadata_bytes: storage.max_reference_metadata_bytes,
        };
        let mut client =
            Client::connect(&endpoint.address, &tls, config.timeout, partition, shape)?;
        let status = client.status()?;
        check(status.live_nvmeof, "owner does not report live target")?;
        let epoch = status.highest_fenced_generation;
        check(epoch != 0, "owner has no authority epoch")?;
        if status.active_epoch == Some(epoch) {
            client.seal(epoch)?;
        } else {
            check(
                status.active_epoch.is_none(),
                "owner authority not in expected latest epoch",
            )?;
        }
        let stats = client.shutdown_live_target(epoch)?;
        check(
            !stats.fixture_only && stats.owned_namespace_count == 0 && stats.errors == 0,
            "owner target shutdown did not prove matching namespace cleanup",
        )?;
        receipts.push(serde_json::json!({
            "partition": endpoint.partition, "endpoint": endpoint.address,
            "database": database, "epoch": epoch, "stats": stats
        }));
    }
    Ok(receipts)
}

fn read_expected(
    db: &sui::Db,
    ks: tidehunter::key_shape::KeySpace,
    key: &Bytes,
    expected: Option<&Bytes>,
) -> BackendResult<()> {
    let actual = db.get(ks, key).map_err(native_error)?;
    check(
        actual.as_ref() == expected,
        "live qualification value mismatch",
    )
}

fn read_expected_live(
    db: &sui::Db,
    ks: tidehunter::key_shape::KeySpace,
    key: &Bytes,
    expected: &Bytes,
) -> BackendResult<()> {
    let before = stats(db)?;
    read_expected(db, ks, key, Some(expected))?;
    let after = stats(db)?;
    check(
        delta(&before, &after, "completed_read_ops")? > 0
            && delta(&before, &after, "completed_read_bytes")? > 0,
        "member sentinel read did not complete live namespace I/O",
    )
}
fn run_local_file(input: &Input, output: &Path) -> BackendResult<()> {
    use std::os::unix::fs::FileExt;
    use tidehunter::distributed::{
        codec::{BatchLimits, CompleteBatch, Mutation, Stream},
        group::{CompleteGroup, GroupLimits},
        nvmeof::live_storage::LiveGroupDescriptor,
        storage::{PartitionConfig, PartitionLog, StaticInventory},
        types::{BatchVersion, RequestAuthority},
    };
    let shape = KeyShape::new_single(32, 16, KeyType::uniform(64));
    let ks = shape.iter_ks().next().ok_or("missing keyspace")?.id();
    let config = PartitionConfig {
        inventory: StaticInventory {
            database: input.namespace,
            epoch: 1,
            segment_generation: 1,
            partitions: vec![0],
        },
        partition: 0,
        batch_limits: BatchLimits {
            max_operations: 4,
            max_encoded_bytes: 512 * 1024,
        },
        group_limits: GroupLimits {
            max_batches: 4,
            max_encoded_bytes: 1024 * 1024 - 8,
        },
        fragment_bytes: 1024 * 1024,
        wal_file_bytes: 2 * 1024 * 1024,
        max_batches: 64,
        max_reference_metadata_bytes: 1024 * 1024,
    };
    let metrics =
        || tidehunter::metrics::Metrics::new_in_enabled(&prometheus::Registry::new(), false);
    let log =
        PartitionLog::create_live(&input.coordinator_path, config.clone(), &shape, metrics())?;
    let authority = RequestAuthority { epoch: 1 };
    let mut receipts = Vec::new();
    let mut batches = Vec::new();
    for n in 0..3u64 {
        let key = key_bytes(&input.namespace, 17, n);
        let value = value_bytes(&input.namespace, 29, n, input.value_bytes, 1.0);
        let version = BatchVersion {
            epoch: 1,
            sequence: n + 1,
        };
        let batch = CompleteBatch::new(
            &shape,
            input.namespace,
            version,
            vec![
                Mutation::Put {
                    keyspace: ks,
                    key,
                    value,
                },
                Mutation::Delete {
                    keyspace: ks,
                    key: key_bytes(&input.namespace, 31, n),
                },
            ],
            config.batch_limits,
        )?;
        let group = CompleteGroup::new(
            &shape,
            vec![batch.clone()],
            config.batch_limits,
            config.group_limits,
        )?;
        let (extent, _) = log.lease_live_extent(authority)?;
        let stream = Stream {
            database: input.namespace,
            partition: config.partition,
            epoch: 1,
        };
        let (_, frame) = LiveGroupDescriptor::from_group(&group, &stream, extent.start)?;
        let file = fs::OpenOptions::new()
            .write(true)
            .open(&extent.segment.path)?;
        file.write_all_at(&frame, extent.start % extent.segment.bytes)?;
        let through = extent.start + frame.len() as u64;
        // Close the extent behind a skip marker at the next page boundary, or
        // at the frame end in the last page, unless the frame fills it.
        if through < extent.end {
            let mut marker = through.next_multiple_of(4096);
            if marker >= extent.end {
                marker = through;
            }
            let mut skip = vec![0; (extent.end - marker).min(4096) as usize];
            skip[..8].copy_from_slice(tidehunter::crc::CrcFrame::skip_marker().as_ref());
            file.write_all_at(&skip, marker % extent.segment.bytes)?;
        }
        let (adoption, _) = log.adopt_live_extent(authority, extent.token, through, true)?;
        check(
            adoption.closed && adoption.receipt_count == 1,
            "local leased frame adoption mismatch",
        )?;
        let appended = log.receipt_page(log.receipt_count() - 1, 1)?;
        log.persist_many(&appended)?;
        check(
            log.adopt_live_extent(authority, extent.token, through, true)?
                .0
                == adoption,
            "local adoption retry mismatch",
        )?;
        check(
            log.read_batch(appended[0])?.encoded() == batch.encoded(),
            "local persisted batch mismatch",
        )?;
        receipts.push(appended[0]);
        batches.push(batch);
    }
    drop(log);
    // No target or initiator namespace was created by this positional-file path.
    let recovered =
        PartitionLog::recover_live_sealed(&input.coordinator_path, &config, metrics(), || Ok(()))?;
    for (receipt, batch) in receipts.iter().zip(&batches) {
        check(
            recovered.read_batch(*receipt)?.encoded() == batch.encoded(),
            "local recovered batch mismatch",
        )?;
    }
    drop(recovered);
    let proof = serde_json::json!({
        "schema_version": 1, "kind": "live_nvmeof_file_component_qualification",
        "scope": "local positional file protocol on the leased route; not kernel NVMe-oF, RDMA, or hardware performance",
        "frame_count": receipts.len(), "mixed_put_delete": true,
        "owner_validate_persist_retry_recovery": true
    });
    fs::write(
        output.join("qualification.json"),
        serde_json::to_vec_pretty(&proof)?,
    )?;
    Ok(())
}
fn read_input(input_path: &Path) -> BackendResult<(Input, Vec<u8>)> {
    use std::io::Read;
    const MAX_INPUT_BYTES: usize = 1024 * 1024;
    let mut bytes = Vec::new();
    fs::File::open(input_path)?
        .take((MAX_INPUT_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    check(
        bytes.len() <= MAX_INPUT_BYTES,
        "qualification input exceeds 1 MiB",
    )?;
    Ok((serde_json::from_slice(&bytes)?, bytes))
}

pub(super) fn run_abrupt_child(input_path: &Path, ready: &Path) -> BackendResult<()> {
    use std::io::Write;
    let (input, _) = read_input(input_path)?;
    let remote = input
        .remote_config
        .ok_or("child requires remote configuration")?;
    check(
        matches!(input.expected_route.as_str(), "tcp" | "rdma"),
        "child requires a live Linux initiator route",
    )?;
    let mut progress = QualificationProgress {
        directory: ready.parent().ok_or("missing ready parent")?.to_path_buf(),
        file_name: "qualification-child-progress.json",
        started: Instant::now(),
        events: Vec::new(),
    };
    progress.mark("child_open", None);
    let shape = KeyShape::new_single(32, 16, KeyType::uniform(64));
    let db = sui::Db::open_remote(&input.coordinator_path, shape, remote).map_err(native_error)?;
    progress.mark("child_open_complete", Some(&db));
    let ks = db.ks("root");
    let start = stats(&db)?;
    check(
        count(&start, "errors")? == 0 && count(&start, "unknown_writes")? == 0,
        "abrupt child opened with live I/O errors or unknown writes",
    )?;
    progress.mark("child_mixed_write", Some(&db));
    let mut batch = db.write_batch();
    batch.delete(ks, key_bytes(&input.namespace, 17, 3));
    batch.write(
        ks,
        key_bytes(&input.namespace, 17, 5),
        value_bytes(&input.namespace, 29, 5, input.value_bytes, 1.0),
    );
    batch.commit().map_err(native_error)?;
    progress.mark("child_mixed_write_complete", Some(&db));
    let end = stats(&db)?;
    check(
        delta(&start, &end, "completed_write_ops")? > 0
            && delta(&start, &end, "completed_write_bytes")? > 0,
        "abrupt child did not complete a live payload write",
    )?;
    check(
        delta(&start, &end, "errors")? == 0 && delta(&start, &end, "unknown_writes")? == 0,
        "abrupt child encountered live I/O errors or unknown writes",
    )?;
    verify_routes(&end, &input.expected_route)?;
    progress.mark("child_ready_write", Some(&db));
    let evidence = serde_json::json!({
        "schema_version": 1, "kind": "acknowledged_unrooted_mixed_batch",
        "exit_model": "process_exit_without_db_drop_or_checkpoint",
        "start": start, "end": end
    });
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(ready)?;
    file.write_all(&serde_json::to_vec_pretty(&evidence)?)?;
    file.sync_all()?;
    fs::File::open(ready.parent().ok_or("missing ready parent")?)?.sync_all()?;
    progress.mark("child_ready_synced", Some(&db));
    // Deliberately skip Rust destructors: a graceful Db shutdown checkpoints the tail.
    std::process::exit(0)
}

/// The initial database's writer routes, one per partition, as observed.
fn writer_routes(sample: &serde_json::Value) -> BackendResult<Vec<serde_json::Value>> {
    Ok(sample["routes"]
        .as_array()
        .ok_or("live namespace routes unavailable")?
        .iter()
        .filter(|route| !route["writer"].is_null())
        .cloned()
        .collect())
}

/// Effective initiator identity of `database` on every partition, as the
/// owner host derives it (`tcp::host::identity`).
fn effective_initiators(
    remote: &RemoteDatabaseConfig,
    database: [u8; 16],
) -> BackendResult<Vec<serde_json::Value>> {
    use tidehunter::distributed::tcp::host::identity;
    let live = &remote.live_nvme;
    remote
        .storage
        .partitions
        .iter()
        .map(|&partition| {
            let configured = live
                .owner_identities
                .get(&partition)
                .map_or(live.host_id, |owner| owner.host_id);
            Ok(serde_json::json!({
                "partition": partition,
                "database": identity::database_hex(&database),
                "host_nqn": identity::effective_host_nqn(&database, partition),
                "host_id": identity::effective_host_id(&configured, &database, partition),
            }))
        })
        .collect()
}

/// Drop the qualified database through the owner host and reopen the same
/// path: the host reuses the freed target slot (same port and service) for a
/// new identity whose subsystem and effective initiator NQNs differ, and new
/// live I/O completes on it. With one host slot (`max_databases = 1`) the
/// reprovision succeeds only after the drop has released the slot.
fn qualify_target_reuse(
    input: &Input,
    remote: &RemoteDatabaseConfig,
    shape: &KeyShape,
    dropped: [u8; 16],
    dropped_sample: &serde_json::Value,
    progress: &mut QualificationProgress,
) -> BackendResult<(serde_json::Value, [u8; 16])> {
    use tidehunter::distributed::tcp::host::identity;
    let before = writer_routes(dropped_sample)?;
    check(!before.is_empty(), "no writer route before the drop")?;
    progress.mark("target_reuse_drop", None);
    sui::Db::drop_db(&input.coordinator_path)?;
    check(
        !input.coordinator_path.exists(),
        "dropped coordinator directory remains",
    )?;
    progress.mark("target_reuse_reprovision", None);
    // Fresh reads must reach the reused namespace, not the coordinator cache.
    let mut fresh_remote = remote.clone();
    fresh_remote.read_cache_bytes = 0;
    let db = sui::Db::open_remote(&input.coordinator_path, shape.clone(), fresh_remote)
        .map_err(native_error)?;
    let database = db
        .remote_database_id()
        .ok_or("reprovisioned database is not remote")?;
    check(
        database != dropped,
        "reprovision reused the dropped identity",
    )?;
    progress.mark("target_reuse_io", Some(&db));
    let ks = db.ks("root");
    let start = stats(&db)?;
    let key = key_bytes(&input.namespace, 23, 1);
    let value = value_bytes(&input.namespace, 31, 1, 65536, 1.0);
    db.insert(ks, key.clone(), value.clone())
        .map_err(native_error)?;
    read_expected_live(&db, ks, &key, &value)?;
    let end = stats(&db)?;
    check(
        delta(&start, &end, "completed_write_ops")? > 0
            && delta(&start, &end, "errors")? == 0
            && delta(&start, &end, "unknown_writes")? == 0,
        "reused target did not complete live I/O",
    )?;
    verify_routes(&end, &input.expected_route)?;
    let after = writer_routes(&end)?;
    check(!after.is_empty(), "no writer route after the reprovision")?;
    // One owner (checked by `run`): every route of either database names the
    // same target slot. The subsystem and the effective initiator are scoped
    // to each database, so they differ.
    let partition = *remote
        .storage
        .partitions
        .first()
        .ok_or("qualification has no partition")?;
    let scope = |database: &[u8; 16]| format!("db-{}-p", identity::database_hex(database));
    let scoped = |routes: &[serde_json::Value], database: &[u8; 16]| {
        routes.iter().all(|route| {
            route["namespace_identity"]["nqn"]
                .as_str()
                .is_some_and(|nqn| nqn.contains(&scope(database)))
                && route["host_nqn"].as_str()
                    == Some(identity::effective_host_nqn(database, partition).as_str())
        })
    };
    for (old, new) in before
        .iter()
        .flat_map(|old| after.iter().map(move |new| (old, new)))
    {
        check(
            new["address"] == old["address"]
                && new["service"] == old["service"]
                && new["transport"] == old["transport"],
            "reprovisioned database did not reuse the dropped target slot",
        )?;
    }
    check(
        scoped(&before, &dropped) && scoped(&after, &database),
        "target subsystem or initiator is not scoped to its database",
    )?;
    progress.mark("target_reuse_close", Some(&db));
    db.wait_for_background_threads_to_finish()
        .map_err(native_error)?;
    Ok((
        serde_json::json!({
            "dropped_database": identity::database_hex(&dropped),
            "database": identity::database_hex(&database),
            "dropped_initiators": effective_initiators(remote, dropped)?,
            "initiators": effective_initiators(remote, database)?,
            "routes_before_drop": before,
            "routes_after_reprovision": after,
            "start": start,
            "end": end,
        }),
        database,
    ))
}

/// Sentinels retained for the graceful and abrupt recovery checks.
struct MemberTransition {
    before_key: Bytes,
    before_value: Bytes,
    after_key: Bytes,
    after_value: Bytes,
    delete_key: Bytes,
    evidence: serde_json::Value,
}

fn qualify_member_transition(
    db: &std::sync::Arc<sui::Db>,
    ks: tidehunter::key_shape::KeySpace,
    remote: &RemoteDatabaseConfig,
    input: &Input,
    early_key: &Bytes,
    early_value: &Bytes,
    progress: &mut QualificationProgress,
) -> BackendResult<MemberTransition> {
    // Bounded in-phase evidence: a stall stays within eight writes of an event.
    const MILESTONE_WRITES: u64 = 8;
    const MAX_MILESTONES: u64 = 64;
    check(
        remote.storage.wal_file_bytes > 0
            && remote.storage.wal_file_bytes <= 1024 * 1024 * 1024
            && remote.storage.fragment_bytes >= 128 * 1024,
        "member transition qualification geometry is outside its bounded fixture",
    )?;
    let transition_start = stats(db)?;
    verify_routes(&transition_start, &input.expected_route)?;
    let initial_routes = transition_start["routes"]
        .as_array()
        .ok_or("member transition routes unavailable")?;
    let initial_writer = initial_routes
        .iter()
        .find(|route| !route["writer"].is_null())
        .ok_or("initial writable member evidence unavailable")?;
    let initial_epoch = initial_writer["writer"]["epoch"]
        .as_u64()
        .ok_or("initial writable epoch unavailable")?;
    let initial_file = initial_writer["writer"]["file_index"]
        .as_u64()
        .ok_or("initial writable file index unavailable")?;
    let initial_uuid = &initial_writer["namespace_identity"]["uuid"];
    check(
        initial_epoch == 1 && initial_file == 0,
        "qualification did not start in the first member",
    )?;
    let before_key = key_bytes(&input.namespace, 17, 6);
    let filler_key = key_bytes(&input.namespace, 17, 7);
    let delete_key = key_bytes(&input.namespace, 17, 8);
    let after_key = key_bytes(&input.namespace, 17, 9);
    let before_value = value_bytes(&input.namespace, 29, 6, 65536, 1.0);
    let filler_value = value_bytes(&input.namespace, 29, 7, 65536, 1.0);
    let delete_value = value_bytes(&input.namespace, 29, 8, 65536, 1.0);
    let after_value = value_bytes(&input.namespace, 29, 9, 65536, 1.0);
    check(
        before_value != filler_value
            && before_value != delete_value
            && before_value != after_value
            && filler_value != delete_value
            && filler_value != after_value
            && delete_value != after_value,
        "member sentinel payloads are not distinct",
    )?;
    let deadline = Instant::now() + Duration::from_secs(300);
    let mut writes_acknowledged = 0u64;
    let mut transition_end = transition_start.clone();
    transition_write(
        db,
        &transition_start,
        &mut transition_end,
        deadline,
        &mut writes_acknowledged,
        || {
            db.insert(ks, before_key.clone(), before_value.clone())
                .map_err(native_error)
        },
    )?;
    transition_write(
        db,
        &transition_start,
        &mut transition_end,
        deadline,
        &mut writes_acknowledged,
        || {
            db.insert(ks, delete_key.clone(), delete_value)
                .map_err(native_error)
        },
    )?;
    loop {
        transition_write(
            db,
            &transition_start,
            &mut transition_end,
            deadline,
            &mut writes_acknowledged,
            || {
                db.insert(ks, filler_key.clone(), filler_value.clone())
                    .map_err(native_error)
            },
        )?;
        if writes_acknowledged.is_multiple_of(MILESTONE_WRITES)
            && writes_acknowledged / MILESTONE_WRITES <= MAX_MILESTONES
        {
            progress.mark_detail(
                "member_transition_writes",
                db,
                serde_json::json!({ "writes_acknowledged": writes_acknowledged }),
            );
        }
        if !writes_acknowledged.is_multiple_of(32) {
            continue;
        }
        let sample = &transition_end;
        let routes = sample["routes"]
            .as_array()
            .ok_or("member transition routes unavailable")?;
        if delta(&transition_start, sample, "completed_write_bytes")?
            > remote.storage.wal_file_bytes
            && routes.iter().any(|route| {
                route["writer"]["epoch"].as_u64() == Some(initial_epoch)
                    && route["writer"]["file_index"]
                        .as_u64()
                        .is_some_and(|file| file > initial_file)
                    && &route["namespace_identity"]["uuid"] != initial_uuid
            })
        {
            verify_routes(sample, &input.expected_route)?;
            break;
        }
    }
    transition_write(
        db,
        &transition_start,
        &mut transition_end,
        deadline,
        &mut writes_acknowledged,
        || {
            db.insert(ks, after_key.clone(), after_value.clone())
                .map_err(native_error)
        },
    )?;
    transition_write(
        db,
        &transition_start,
        &mut transition_end,
        deadline,
        &mut writes_acknowledged,
        || db.remove(ks, delete_key.clone()).map_err(native_error),
    )?;
    progress.mark_detail(
        "member_transition_reads",
        db,
        serde_json::json!({ "writes_acknowledged": writes_acknowledged }),
    );
    read_expected(db, ks, &delete_key, None)?;
    read_expected_live(db, ks, &before_key, &before_value)?;
    read_expected_live(db, ks, &after_key, &after_value)?;
    read_expected(db, ks, early_key, Some(early_value))?;
    check(
        Instant::now() < deadline,
        "member transition reads exceeded time bound",
    )?;
    let transition_checked = stats(db)?;
    check(
        delta(&transition_start, &transition_checked, "errors")? == 0
            && delta(&transition_start, &transition_checked, "unknown_writes")? == 0,
        "member transition encountered live I/O errors or unknown writes",
    )?;
    let member_transition = serde_json::json!({
        "wal_file_bytes": remote.storage.wal_file_bytes,
        "completed_write_bytes": delta(&transition_start, &transition_end, "completed_write_bytes")?,
        "completed_write_ops": delta(&transition_start, &transition_end, "completed_write_ops")?,
        "writes_acknowledged": writes_acknowledged,
        "writer_routes": transition_end["routes"].as_array()
            .ok_or("member transition routes unavailable")?
            .iter().filter(|route| route["writer"]["epoch"].as_u64() == Some(initial_epoch))
            .collect::<Vec<_>>(),
        "before_key_read": true,
        "after_key_read": true,
        "early_key_read": true,
        "post_transition_delete": true
    });
    Ok(MemberTransition {
        before_key,
        before_value,
        after_key,
        after_value,
        delete_key,
        evidence: member_transition,
    })
}

fn qualify_abrupt_child(
    input: &Input,
    input_bytes: &[u8],
    output: &Path,
    progress: &mut QualificationProgress,
) -> BackendResult<(serde_json::Value, u64)> {
    let frozen_input = output.join("abrupt-child-input.json");
    let child_ready = output.join("abrupt-child-ready.json");
    fs::write(&frozen_input, input_bytes)?;
    let mut child = std::process::Command::new(std::env::current_exe()?)
        .arg("--experimental-live-nvmeof-qualification-child")
        .arg(&frozen_input)
        .arg(&child_ready)
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(300);
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            return Err("abrupt qualification child exceeded its 300-second deadline".into());
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    check(status.success(), "abrupt qualification child failed")?;
    let cursor = kernel_log_cursor()?;
    let child_evidence: serde_json::Value = serde_json::from_slice(&fs::read(&child_ready)?)?;
    progress.mark_value("abrupt_child_complete", child_evidence.get("end").cloned());
    check(
        child_evidence["kind"] == "acknowledged_unrooted_mixed_batch"
            && child_evidence["exit_model"] == "process_exit_without_db_drop_or_checkpoint",
        "invalid abrupt child evidence",
    )?;
    check(
        delta(
            &child_evidence["start"],
            &child_evidence["end"],
            "completed_write_ops",
        )? > 0
            && delta(
                &child_evidence["start"],
                &child_evidence["end"],
                "completed_write_bytes",
            )? > 0,
        "abrupt child evidence did not prove live payload write",
    )?;
    verify_routes(&child_evidence["end"], &input.expected_route)?;
    Ok((child_evidence, cursor))
}

/// The controller of the database's active write queue, as the engine's own
/// route evidence names it, with the namespace descriptor this process holds.
struct ActiveWriteController {
    nqn: String,
    controller: String,
    instance: u64,
    sysfs_inode: u64,
    namespace_path: PathBuf,
    namespace_descriptors: usize,
}

impl ActiveWriteController {
    fn from_route(route: &serde_json::Value) -> BackendResult<Self> {
        let identity = route["namespace_identity"]
            .as_object()
            .ok_or("active write namespace identity unavailable")?;
        let nqn = identity["nqn"]
            .as_str()
            .ok_or("active write NQN unavailable")?;
        let instance = identity["controller_instance"]
            .as_u64()
            .ok_or("active write controller instance unavailable")?;
        let sysfs_inode = identity["controller"]["sysfs_inode"]
            .as_u64()
            .ok_or("active write controller inode unavailable")?;
        let namespace_path = PathBuf::from(
            identity["namespace_path"]
                .as_str()
                .ok_or("active write namespace path unavailable")?,
        );
        Ok(Self {
            nqn: nqn.to_owned(),
            controller: format!("nvme{instance}"),
            instance,
            sysfs_inode,
            namespace_descriptors: open_descriptors(&namespace_path)?,
            namespace_path,
        })
    }

    /// The kernel state of the pinned controller, or `None` once its sysfs
    /// entry is gone.
    fn state(&self) -> Option<String> {
        std::fs::read_to_string(format!("/sys/class/nvme/{}/state", self.controller))
            .ok()
            .map(|state| state.trim().to_owned())
    }

    fn sysfs_matches(&self) -> bool {
        use std::os::unix::fs::MetadataExt as _;
        std::fs::metadata(format!("/sys/class/nvme/{}", self.controller))
            .is_ok_and(|meta| meta.ino() == self.sysfs_inode)
    }

    fn evidence(&self) -> serde_json::Value {
        serde_json::json!({
            "nqn": self.nqn,
            "controller": self.controller,
            "controller_instance": self.instance,
            "sysfs_inode": self.sysfs_inode,
            "namespace_path": self.namespace_path,
            "namespace_descriptors": self.namespace_descriptors,
            "state": self.state(),
        })
    }
}

/// The number of this process's open descriptors that name `path`.
fn open_descriptors(path: &Path) -> BackendResult<usize> {
    let mut count = 0;
    for entry in std::fs::read_dir("/proc/self/fd")? {
        let entry = entry?;
        match std::fs::read_link(entry.path()) {
            Ok(target) if target == path => count += 1,
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!("read {}: {error}", entry.path().display()).into());
            }
        }
    }
    Ok(count)
}

/// The writer route the engine opened last, from one evidence snapshot.
///
/// Routes are appended when a queue opens, and `LiveNvmeMetrics::record_route`
/// drops nothing until its 1024-entry bound. `verify_routes` refuses a snapshot
/// whose `route_evidence_dropped` is nonzero, and this repeats that check, so
/// the last writer route is the member the write path uses now — also after the
/// member transition added a second writer route on another file and UUID.
fn current_write_route(sample: &serde_json::Value) -> BackendResult<serde_json::Value> {
    check(
        count(sample, "route_evidence_dropped")? == 0,
        "the live namespace route evidence was dropped",
    )?;
    writer_routes(sample)?
        .pop()
        .ok_or_else(|| "controller loss requires an active write route".into())
}

/// Keys the read-loss phase writes before the loss and reads after it, and the
/// members of one `multi_get` page. The keys are never read before the loss, so
/// every post-loss read is the first one and cannot be answered by the
/// coordinator's value cache.
const READ_LOSS_KEYS: u64 = 256;
const READ_LOSS_PAGE: usize = 32;

/// Per-key digest of a warm value, as evidence that the post-loss reads
/// returned the identical bytes.
fn read_digest(value: &[u8]) -> String {
    use blake2::{Blake2b512, Digest};
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hasher = Blake2b512::new();
    hasher.update(value);
    let digest = hasher.finalize();
    let mut text = String::with_capacity(digest.len() * 2);
    for byte in digest {
        text.push(char::from(HEX[usize::from(byte >> 4)]));
        text.push(char::from(HEX[usize::from(byte & 0xf)]));
    }
    text
}

/// The read route the engine opened last, from one evidence snapshot.
///
/// A read grant records no writer, so the newest such route names the
/// controller the read path used last. `verify_routes` and this selection
/// refuse a snapshot whose route evidence was dropped, so "last" is exact.
fn current_read_route(sample: &serde_json::Value) -> BackendResult<serde_json::Value> {
    check(
        count(sample, "route_evidence_dropped")? == 0,
        "the live namespace route evidence was dropped",
    )?;
    sample["routes"]
        .as_array()
        .ok_or("live namespace routes unavailable")?
        .iter()
        .filter(|route| route["writer"].is_null())
        .next_back()
        .cloned()
        .ok_or_else(|| "controller loss requires an active read route".into())
}

/// The newest read route appended after `prior` routes of an earlier snapshot.
///
/// A resumed read must be proved from its own route: a writer route recorded
/// for the same NQN describes another grant and can carry a new inode while the
/// read route is still stale. Route evidence is append-ordered and never
/// dropped (`route_evidence_dropped == 0`), so routes at or after `prior` are
/// exactly the ones the loss produced.
fn resumed_read_route(
    sample: &serde_json::Value,
    prior: usize,
) -> BackendResult<serde_json::Value> {
    check(
        count(sample, "route_evidence_dropped")? == 0,
        "the live namespace route evidence was dropped",
    )?;
    let routes = sample["routes"]
        .as_array()
        .ok_or("live namespace routes unavailable")?;
    routes
        .get(prior..)
        .ok_or("the read-loss snapshot lost routes it had before the loss")?
        .iter()
        .filter(|route| route["writer"].is_null())
        .next_back()
        .cloned()
        .ok_or_else(|| "the read path appended no read route after the loss".into())
}

/// The keys the read-loss phase reads, written by the database before the one
/// that runs the phase.
///
/// Reads and writes of one owner share a controller, so deleting the read
/// controller under an open write queue stops the database like any write
/// controller loss. A reopened database opens no write queue before its first
/// write.
struct ReadLossSet {
    keys: Vec<Bytes>,
    values: Vec<Bytes>,
    /// Its read creates the read route the supervisor deletes.
    sentinel: Bytes,
    sentinel_value: Bytes,
}

impl ReadLossSet {
    fn write(
        namespace: &[u8; 16],
        db: &std::sync::Arc<sui::Db>,
        ks: tidehunter::key_shape::KeySpace,
    ) -> BackendResult<Self> {
        let mut keys = Vec::new();
        let mut values = Vec::new();
        for id in 0..READ_LOSS_KEYS {
            let key = key_bytes(namespace, 47, id);
            let value = value_bytes(namespace, 53, id, 1024, 1.0);
            db.insert(ks, key.clone(), value.clone())
                .map_err(native_error)?;
            keys.push(key);
            values.push(value);
        }
        let sentinel = key_bytes(namespace, 59, 1);
        let sentinel_value = value_bytes(namespace, 61, 1, 1024, 1.0);
        db.insert(ks, sentinel.clone(), sentinel_value.clone())
            .map_err(native_error)?;
        Ok(Self {
            keys,
            values,
            sentinel,
            sentinel_value,
        })
    }
}

/// Delete the controller that serves the read route and require the read path
/// to resume on a new one.
///
/// `db` has written nothing since its open, and the post-loss reads are its
/// first reads of the set. Every value must match, the engine must count a read
/// controller resume, no data-plane error may appear, the read route must come
/// back on the same NQN with a different sysfs inode in a route appended after
/// the loss, and the first put and get must then work.
fn qualify_read_controller_loss(
    input: &Input,
    db: &std::sync::Arc<sui::Db>,
    ks: tidehunter::key_shape::KeySpace,
    set: &ReadLossSet,
    output: &Path,
    progress: &mut QualificationProgress,
) -> BackendResult<serde_json::Value> {
    let ReadLossSet {
        keys,
        values,
        sentinel,
        sentinel_value,
    } = set;
    read_expected(db, ks, sentinel, Some(sentinel_value))?;
    let before = stats(db)?;
    let prior_routes = before["routes"].as_array().map_or(0, Vec::len);
    let route = current_read_route(&before)?;
    let controller = ActiveWriteController::from_route(&route)?;
    check(
        controller.state().as_deref() == Some("live"),
        "the read controller is not live before the loss",
    )?;
    check(
        controller.sysfs_matches(),
        "the read controller inode differs from the route evidence",
    )?;
    check(
        controller.namespace_descriptors > 0,
        "the coordinator holds no descriptor on the read namespace",
    )?;
    let request = serde_json::json!({
        "schema": 1, "kind": "w1_controller_loss_request",
        "phase": "controller_loss", "role": "read",
        "pid": std::process::id(),
        "host_nqn": route["host_nqn"],
        "address": route["address"],
        "service": route["service"],
        "target": controller.evidence(),
    });
    let request_path = output.join("read-controller-loss-ready.json");
    fs::write(&request_path, serde_json::to_vec_pretty(&request)?)?;
    fs::File::open(output)?.sync_all()?;
    progress.mark("read_controller_loss_requested", Some(db));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let state = controller.state();
        if !controller.sysfs_matches() || state.as_deref().is_some_and(|state| state != "live") {
            break;
        }
        check(
            Instant::now() < deadline,
            "the read controller was not deleted before the deadline",
        )?;
        std::thread::sleep(Duration::from_millis(10));
    }
    progress.mark("read_controller_loss_observed", Some(db));
    // The warm set, read for the first time inside one local deadline.
    for (key, value) in keys.iter().zip(values) {
        read_expected(db, ks, key, Some(value))?;
    }
    let mut pages = 0u64;
    for (index, page) in keys.chunks(READ_LOSS_PAGE).enumerate() {
        let observed = db.multi_get(ks, page);
        check(
            observed.len() == page.len(),
            "read-loss multi_get length mismatch",
        )?;
        let expected = &values[index * READ_LOSS_PAGE..index * READ_LOSS_PAGE + page.len()];
        for (actual, expected) in observed.into_iter().zip(expected) {
            check(
                actual.map_err(native_error)?.as_ref() == Some(expected),
                "read-loss multi_get value mismatch",
            )?;
        }
        pages += 1;
    }
    let after = stats(db)?;
    check(
        delta(&before, &after, "read_controller_resumes")? >= 1,
        "the read loss did not resume a read controller",
    )?;
    check(
        delta(&before, &after, "errors")? == 0,
        "the read-loss resume recorded a data-plane error",
    )?;
    // The inode and the NQN must come from the same route the read path
    // appended after the loss: a writer route for the same NQN is another grant.
    let resumed = resumed_read_route(&after, prior_routes)?;
    let identity = resumed["namespace_identity"]
        .as_object()
        .ok_or("the resumed read route names no namespace identity")?;
    check(
        identity["nqn"].as_str() == Some(controller.nqn.as_str()),
        "the resumed read route names another NQN",
    )?;
    let instance = identity["controller_instance"]
        .as_u64()
        .ok_or("the resumed read route records no controller instance")?;
    let inode = identity["controller"]["sysfs_inode"]
        .as_u64()
        .ok_or("the resumed read route records no controller inode")?;
    check(
        inode != controller.sysfs_inode,
        "the resumed read route reused the deleted controller's sysfs inode",
    )?;
    verify_routes(&after, &input.expected_route)?;
    // The authority must still acknowledge a write after the healed read.
    // This write opens the database's first write queue.
    let after_key = key_bytes(&input.namespace, 67, 1);
    let after_value = value_bytes(&input.namespace, 71, 1, 4096, 1.0);
    db.insert(ks, after_key.clone(), after_value.clone())
        .map_err(native_error)?;
    read_expected(db, ks, &after_key, Some(&after_value))?;
    Ok(serde_json::json!({
        "kind": "read_controller_loss",
        "role": "read",
        "deleted": controller.evidence(),
        "resumed": {
            "controller_instance": instance,
            "sysfs_inode": inode,
            "read_controller_resumes": delta(&before, &after, "read_controller_resumes")?,
            "namespace_connects": delta(&before, &after, "namespace_connects")?,
            "resume_attempts": delta(&before, &after, "resume_attempts")?,
        },
        "reads": keys.len(),
        "pages": pages,
        "digest": read_digest(
            values
                .iter()
                .map(|value| read_digest(value))
                .collect::<Vec<_>>()
                .join("\n")
                .as_bytes(),
        ),
        "after": after,
    }))
}

/// Writers, keys per writer, value size and per-writer write bound of the load
/// that runs while the write controller is deleted.
const LOSS_WRITERS: u64 = 4;
const LOSS_KEYS: u64 = 8;
const LOSS_VALUE_BYTES: usize = 4096;
const LOSS_WRITES: u64 = 16 * 1024;

/// What the writers of the write-loss load share.
struct LossLoad<'a> {
    namespace: &'a [u8; 16],
    db: &'a std::sync::Arc<sui::Db>,
    ks: tidehunter::key_shape::KeySpace,
    /// Set by the first writer that sees an error.
    stopped: AtomicBool,
    /// Writes confirmed so far.
    written: AtomicU64,
    deadline: Instant,
}

/// What one writer of the write-loss load saw.
struct LossWriter {
    keys: Vec<Bytes>,
    /// The last confirmed value of each key.
    confirmed: Vec<Bytes>,
    writes: u64,
    /// The one write whose outcome is unknown: key slot and value.
    unknown: Option<(usize, Bytes)>,
    /// Writes that started after a writer saw an error and still succeeded.
    acknowledged_after_stop: u64,
}

impl LossWriter {
    /// Confirm the first value of every key, before the loss.
    fn prepare(
        namespace: &[u8; 16],
        writer: u64,
        db: &std::sync::Arc<sui::Db>,
        ks: tidehunter::key_shape::KeySpace,
    ) -> BackendResult<Self> {
        let mut keys = Vec::new();
        let mut confirmed = Vec::new();
        for slot in 0..LOSS_KEYS {
            let id = writer * LOSS_KEYS + slot;
            let key = key_bytes(namespace, 41, id);
            let value = value_bytes(namespace, 43, id, LOSS_VALUE_BYTES, 1.0);
            db.insert(ks, key.clone(), value.clone())
                .map_err(native_error)?;
            keys.push(key);
            confirmed.push(value);
        }
        Ok(Self {
            keys,
            confirmed,
            writes: 0,
            unknown: None,
            acknowledged_after_stop: 0,
        })
    }

    /// Overwrite the keys in turn until the first error.
    fn run(&mut self, load: &LossLoad<'_>, writer: u64) {
        for (number, slot) in (0..LOSS_WRITES).zip((0..self.keys.len()).cycle()) {
            if Instant::now() >= load.deadline {
                return;
            }
            let after_stop = load.stopped.load(Ordering::SeqCst);
            // Unique per writer and write, above the prepared values.
            let id = (writer + 1) * LOSS_WRITES + number;
            let value = value_bytes(load.namespace, 43, id, LOSS_VALUE_BYTES, 1.0);
            match load
                .db
                .insert(load.ks, self.keys[slot].clone(), value.clone())
            {
                Ok(()) => {
                    self.confirmed[slot] = value;
                    self.writes += 1;
                    self.acknowledged_after_stop += u64::from(after_stop);
                    load.written.fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {
                    load.stopped.store(true, Ordering::SeqCst);
                    self.unknown = Some((slot, value));
                    return;
                }
            }
        }
    }
}

/// Delete the active write controller while writes are in flight and require
/// the fail-stop of a data break, then prove the read controller loss on the
/// reopened database.
///
/// The request file names the controller, its sysfs inode, its namespace and
/// this process, so an external supervisor deletes exactly the controller that
/// serves the writes. This proof asserts the pre-delete facts itself: the pin
/// is `live`, its sysfs inode matches the route evidence, and this process
/// holds an open descriptor on the namespace. Writes the lost queue admitted
/// may still land, so the engine must not resume: the database stops with an
/// error that asks for a reopen, no write succeeds after that, and a reopen
/// serves every confirmed value. A write with an unknown outcome reads as its
/// old or its new value. Returns the reopened database.
fn qualify_controller_loss(
    input: &Input,
    db: std::sync::Arc<sui::Db>,
    remote: &RemoteDatabaseConfig,
    shape: &KeyShape,
    output: &Path,
    progress: &mut QualificationProgress,
) -> BackendResult<(std::sync::Arc<sui::Db>, serde_json::Value)> {
    let ks = db.ks("root");
    let read_set = ReadLossSet::write(&input.namespace, &db, ks)?;
    let mut writers = (0..LOSS_WRITERS)
        .map(|writer| LossWriter::prepare(&input.namespace, writer, &db, ks))
        .collect::<BackendResult<Vec<_>>>()?;
    let before = stats(&db)?;
    let route = current_write_route(&before)?;
    let controller = ActiveWriteController::from_route(&route)?;
    check(
        controller.state().as_deref() == Some("live"),
        "the active write controller is not live before the loss",
    )?;
    check(
        controller.sysfs_matches(),
        "the active write controller inode differs from the route evidence",
    )?;
    check(
        controller.namespace_descriptors > 0,
        "the coordinator holds no descriptor on the active write namespace",
    )?;
    let request = serde_json::json!({
        "schema": 1, "kind": "w1_controller_loss_request",
        "phase": "controller_loss", "role": "write",
        "pid": std::process::id(),
        "host_nqn": route["host_nqn"],
        "address": route["address"],
        "service": route["service"],
        "target": controller.evidence(),
    });
    let load = LossLoad {
        namespace: &input.namespace,
        db: &db,
        ks,
        stopped: AtomicBool::new(false),
        written: AtomicU64::new(0),
        deadline: Instant::now() + Duration::from_secs(30),
    };
    std::thread::scope(|scope| -> BackendResult<()> {
        for (number, writer) in (0u64..).zip(&mut writers) {
            let load = &load;
            scope.spawn(move || writer.run(load, number));
        }
        // Ask for the deletion only once the load runs.
        while load.written.load(Ordering::Relaxed) < LOSS_WRITERS * LOSS_KEYS {
            check(
                !load.stopped.load(Ordering::SeqCst) && Instant::now() < load.deadline,
                "the write load did not start before the controller loss",
            )?;
            std::thread::sleep(Duration::from_millis(1));
        }
        fs::write(
            output.join("controller-loss-ready.json"),
            serde_json::to_vec_pretty(&request)?,
        )?;
        fs::File::open(output)?.sync_all()?;
        progress.mark("controller_loss_requested", Some(&db));
        // The supervisor deletes the controller it was told about. The kernel's
        // own sysfs state is the signal: the pinned entry is gone, or no longer
        // live.
        loop {
            let state = controller.state();
            if !controller.sysfs_matches() || state.as_deref().is_some_and(|state| state != "live")
            {
                return Ok(());
            }
            check(
                Instant::now() < load.deadline,
                "the active write controller was not deleted before the deadline",
            )?;
            std::thread::sleep(Duration::from_millis(10));
        }
    })?;
    progress.mark("controller_loss_observed", Some(&db));
    check(
        writers.iter().all(|writer| writer.unknown.is_some()),
        "the write controller loss did not stop every writer",
    )?;
    let acknowledged_after_stop: u64 = writers
        .iter()
        .map(|writer| writer.acknowledged_after_stop)
        .sum();
    check(
        acknowledged_after_stop == 0,
        format!("{acknowledged_after_stop} writes succeeded after the stop"),
    )?;
    let rejected_key = key_bytes(&input.namespace, 67, 2);
    let rejected_value = value_bytes(&input.namespace, 71, 2, LOSS_VALUE_BYTES, 1.0);
    let stop_error = match db.insert(ks, rejected_key.clone(), rejected_value) {
        Ok(()) => return Err("a write succeeded on the stopped database".into()),
        Err(error) => native_error(error).to_string(),
    };
    // Every later write names the first cause of the stop.
    let cause = stop_error
        .split_once("first causal failure: ")
        .map_or(stop_error.as_str(), |(_, cause)| cause);
    check(
        cause.contains("reopen required"),
        format!("the stop does not ask for a reopen: {stop_error}"),
    )?;
    let after_loss = stats(&db)?;
    let resume_refused = delta(&before, &after_loss, "resume_refused")?;
    check(
        resume_refused >= 1,
        "the engine refused no resume of the lost write queue",
    )?;
    // The close of a stopped database reports the stop.
    check(
        db.wait_for_background_threads_to_finish().is_err(),
        "the stopped database closed cleanly",
    )?;
    progress.mark("controller_loss_reopen", None);
    let db = sui::Db::open_remote(&input.coordinator_path, shape.clone(), remote.clone())
        .map_err(native_error)?;
    progress.mark("controller_loss_reopen_complete", Some(&db));
    let ks = db.ks("root");
    let (mut unknown_old, mut unknown_new) = (0u64, 0u64);
    for writer in &writers {
        for (slot, (key, confirmed)) in writer.keys.iter().zip(&writer.confirmed).enumerate() {
            let actual = db.get(ks, key).map_err(native_error)?;
            match &writer.unknown {
                Some((unknown, value)) if *unknown == slot => {
                    if actual.as_ref() == Some(value) {
                        unknown_new += 1;
                    } else {
                        check(
                            actual.as_ref() == Some(confirmed),
                            "an unknown write reads as neither its old nor its new value",
                        )?;
                        unknown_old += 1;
                    }
                }
                _ => check(
                    actual.as_ref() == Some(confirmed),
                    "a confirmed write was lost by the controller loss",
                )?,
            }
        }
    }
    read_expected(&db, ks, &rejected_key, None)?;
    // Its write installs the writer route of the reopened database.
    let read = qualify_read_controller_loss(input, &db, ks, &read_set, output, progress)?;
    let after = stats(&db)?;
    check(
        count(&after, "errors")? == 0,
        "the reopened database recorded a data-plane error",
    )?;
    verify_routes(&after, &input.expected_route)?;
    let reopened = ActiveWriteController::from_route(&current_write_route(&after)?)?;
    check(
        reopened.sysfs_inode != controller.sysfs_inode,
        "the reopened write path reused the deleted controller's sysfs inode",
    )?;
    let evidence = serde_json::json!({
        "kind": "w1_controller_loss",
        "deleted": controller.evidence(),
        "fail_stop": {
            "cause": cause,
            "resume_refused": resume_refused,
            "writes_before_stop": writers.iter().map(|writer| writer.writes).sum::<u64>(),
            "unknown_writes": writers.len(),
            "writes_acknowledged_after_stop": acknowledged_after_stop,
        },
        "reopened": {
            "controller_instance": reopened.instance,
            "sysfs_inode": reopened.sysfs_inode,
            "confirmed_keys": LOSS_WRITERS * LOSS_KEYS - unknown_new,
            "unknown_old": unknown_old,
            "unknown_new": unknown_new,
        },
        "read": read,
        "after": after,
    });
    Ok((db, evidence))
}

pub(super) fn run(input_path: &Path, output: &Path) -> BackendResult<()> {
    let (input, input_bytes) = read_input(input_path)?;
    check(
        input.coordinator_path.is_absolute() && !input.coordinator_path.exists(),
        "coordinator_path must be an absolute fresh path",
    )?;
    check(
        input.namespace != [0; 16] && (1..=65536).contains(&input.value_bytes),
        "invalid bounded qualification data",
    )?;
    if input.expected_route == "local_file" {
        check(
            input.remote_config.is_none(),
            "local file qualification must not configure a remote backend",
        )?;
        fs::create_dir(output)?;
        return run_local_file(&input, output);
    }
    check(
        matches!(input.expected_route.as_str(), "tcp" | "rdma"),
        "live Linux initiator qualification requires tcp or rdma",
    )?;
    let remote = input
        .remote_config
        .as_ref()
        .ok_or("remote_config required for live qualification")?;
    let live = &remote.live_nvme;
    check(
        (1..=60_000).contains(&live.connect_timeout_ms)
            && (1..=60_000).contains(&live.io_timeout_ms)
            && !remote.timeout.is_zero()
            && remote.timeout <= Duration::from_secs(60),
        "qualification timeouts must be positive and at most 60 seconds",
    )?;
    check(
        remote.read_cache_bytes > 0,
        "qualification requires enabled coordinator cache",
    )?;
    check(
        remote.endpoints.len() == 1 && remote.storage.partitions.len() == 1,
        "two-host qualification requires one owner",
    )?;
    let partitions = &remote.storage.partitions;
    fs::create_dir(output)?;
    let mut progress = QualificationProgress {
        directory: output.to_path_buf(),
        file_name: "qualification-progress.json",
        started: Instant::now(),
        events: Vec::new(),
    };
    progress.mark("initial_open", None);
    let shape = KeyShape::new_single(32, 16, KeyType::uniform(64));
    // Writes may warm the coordinator cache. Disable it for the initial
    // boundary sentinels; the original configuration tests cache hits on reopen.
    let mut initial_remote = remote.clone();
    initial_remote.read_cache_bytes = 0;
    let db = sui::Db::open_remote(&input.coordinator_path, shape.clone(), initial_remote)
        .map_err(native_error)?;
    progress.mark("initial_open_complete", Some(&db));
    let ks = db.ks("root");
    let keys: Vec<_> = (0..6).map(|i| key_bytes(&input.namespace, 17, i)).collect();
    let values: Vec<_> = (0..6)
        .map(|i| value_bytes(&input.namespace, 29, i, input.value_bytes, 1.0))
        .collect();
    let start = stats(&db)?;
    check(
        count(&start, "errors")? == 0 && count(&start, "unknown_writes")? == 0,
        "initial open encountered live I/O errors or unknown writes",
    )?;
    progress.mark("scalar_write_read", Some(&db));
    db.insert(ks, keys[0].clone(), values[0].clone())
        .map_err(native_error)?;
    read_expected(&db, ks, &keys[0], Some(&values[0]))?;
    db.insert(ks, keys[1].clone(), values[1].clone())
        .map_err(native_error)?;
    db.remove(ks, keys[1].clone()).map_err(native_error)?;
    read_expected(&db, ks, &keys[1], None)?;
    progress.mark("scalar_write_read_complete", Some(&db));
    progress.mark("batch_write", Some(&db));
    let mut batch = db.write_batch();
    batch.write(ks, keys[1].clone(), values[1].clone());
    batch.write(ks, keys[2].clone(), values[2].clone());
    batch.write(ks, keys[3].clone(), values[3].clone());
    batch.commit().map_err(native_error)?;
    progress.mark("batch_write_complete", Some(&db));
    progress.mark("mixed_write", Some(&db));
    let checkpoint = db.checkpoint();
    let mut mixed = db.write_batch();
    mixed.delete(ks, keys[1].clone());
    mixed.write(ks, keys[2].clone(), values[4].clone());
    mixed.write(ks, keys[4].clone(), values[4].clone());
    mixed.commit().map_err(native_error)?;
    progress.mark("mixed_write_complete", Some(&db));
    progress.mark("ordered_reads_and_iteration", Some(&db));
    let expected = [
        Some(&values[4]),
        None,
        Some(&values[0]),
        None,
        Some(&values[3]),
        Some(&values[4]),
        Some(&values[4]),
        None,
    ];
    let order = [2, 1, 0, 5, 3, 4, 2, 5];
    let query: Vec<_> = order.iter().map(|&i| keys[i].clone()).collect();
    let observed = db.multi_get(ks, &query);
    check(
        observed.len() == expected.len(),
        "ordered multi_get length mismatch",
    )?;
    for (actual, expected) in observed.into_iter().zip(expected) {
        check(
            actual.map_err(native_error)?.as_ref() == expected,
            "ordered multi_get mismatch",
        )?;
    }
    check(
        db.exists(ks, &keys[2]).map_err(native_error)?
            && !db.exists(ks, &keys[1]).map_err(native_error)?,
        "exists mismatch",
    )?;
    let old: BTreeMap<_, _> = checkpoint
        .iterator(ks)
        .map(|row| row.map_err(native_error))
        .collect::<Result<_, _>>()?;
    check(
        old.get(&keys[1]) == Some(&values[1]) && old.get(&keys[2]) == Some(&values[2]),
        "checkpoint did not retain pre-batch values",
    )?;
    let current: BTreeMap<_, _> = db
        .iterator(ks)
        .map(|row| row.map_err(native_error))
        .collect::<Result<_, _>>()?;
    check(
        current.len() == 4
            && current.get(&keys[2]) == Some(&values[4])
            && !current.contains_key(&keys[1]),
        "iteration mismatch",
    )?;
    progress.mark("ordered_reads_and_iteration_complete", Some(&db));
    // Keep this in one authority epoch: a second verified writer namespace
    // then demonstrates a file transition, not an epoch-recovery export.
    progress.mark("member_transition", Some(&db));
    let MemberTransition {
        before_key,
        before_value,
        after_key,
        after_value,
        delete_key,
        evidence: member_transition,
    } = qualify_member_transition(&db, ks, remote, &input, &keys[0], &values[0], &mut progress)
        .inspect_err(|error| {
            // Record before the database drop, which can block after a failed write.
            eprintln!("member transition failed: {error}");
            progress.mark_detail(
                "member_transition_failed",
                &db,
                serde_json::json!({ "error": error.to_string() }),
            );
        })?;
    progress.mark("member_transition_complete", Some(&db));
    progress.mark("flush", Some(&db));
    db.flush().map_err(native_error)?;
    let before_close = stats(&db)?;
    check(
        delta(&start, &before_close, "completed_write_ops")? > 0
            && delta(&start, &before_close, "completed_write_bytes")? > 0,
        "no completed live payload writes",
    )?;
    check(
        delta(&start, &before_close, "errors")? == 0
            && delta(&start, &before_close, "unknown_writes")? == 0,
        "live I/O errors or unknown writes",
    )?;
    verify_routes(&before_close, &input.expected_route)?;
    // The external supervisor deletes the controllers the engine's own routes
    // name. The write loss stops the database, so the run goes on with the
    // database it reopens. It runs after every clean-state check and before
    // the graceful close.
    let (db, controller_loss) = if input.controller_loss {
        let (db, evidence) =
            qualify_controller_loss(&input, db, remote, &shape, output, &mut progress)?;
        (db, Some(evidence))
    } else {
        (db, None)
    };
    progress.mark("before_graceful_close", Some(&db));
    db.wait_for_background_threads_to_finish()
        .map_err(native_error)?;
    progress.mark("graceful_reopen", None);
    let reopened = sui::Db::open_remote(&input.coordinator_path, shape.clone(), remote.clone())
        .map_err(native_error)?;
    let ks = reopened.ks("root");
    let recovery = stats(&reopened)?;
    progress.mark("graceful_reopen_complete", Some(&reopened));
    verify_fences(&recovery, partitions)?;
    check(count(&recovery, "errors")? == 0, "recovery failed")?;
    progress.mark("cache_miss_read", Some(&reopened));
    let cache_before = reopened
        .remote_counters()
        .ok_or("coordinator counters unavailable")?
        .0;
    read_expected(&reopened, ks, &keys[2], Some(&values[4]))?;
    let after_miss = stats(&reopened)?;
    let cache_miss = reopened
        .remote_counters()
        .ok_or("coordinator counters unavailable")?
        .0;
    check(
        cache_miss.misses > cache_before.misses
            && delta(&recovery, &after_miss, "completed_read_ops")? > 0
            && delta(&recovery, &after_miss, "completed_read_bytes")? > 0,
        "cache miss did not complete live namespace read",
    )?;
    progress.mark("cache_hit_read", Some(&reopened));
    read_expected(&reopened, ks, &keys[2], Some(&values[4]))?;
    let cache_hit = reopened
        .remote_counters()
        .ok_or("coordinator counters unavailable")?
        .0;
    let after_hit = stats(&reopened)?;
    check(
        cache_hit.hits > cache_miss.hits
            && delta(&after_miss, &after_hit, "completed_read_ops")? == 0,
        "repeat read did not use coordinator cache",
    )?;
    read_expected_live(&reopened, ks, &before_key, &before_value)?;
    read_expected_live(&reopened, ks, &after_key, &after_value)?;
    read_expected(&reopened, ks, &delete_key, None)?;
    read_expected(&reopened, ks, &keys[0], Some(&values[0]))?;
    read_expected(&reopened, ks, &keys[1], None)?;
    let after_reopen_reads = stats(&reopened)?;
    verify_routes(&after_reopen_reads, &input.expected_route)?;
    check(
        delta(&recovery, &after_reopen_reads, "errors")? == 0,
        "reopened live reads failed",
    )?;
    progress.mark("cache_checks_complete", Some(&reopened));
    progress.mark("before_second_graceful_close", Some(&reopened));
    reopened
        .wait_for_background_threads_to_finish()
        .map_err(native_error)?;
    progress.mark("abrupt_child_start", None);
    let (child_evidence, cursor) =
        qualify_abrupt_child(&input, &input_bytes, output, &mut progress)?;
    let child_controllers = controller_identities(&child_evidence["end"])?;
    check(
        !child_controllers.is_empty(),
        "abrupt child observed no controllers",
    )?;
    // The kernel log window between the child exit and the first replay read
    // must not create or remove a controller of the child's own initiator. This
    // is the primary, non-recyclable evidence; the instance/inode comparison
    // below is secondary because both allocators can reuse their values.
    let window = AdoptionWindow::from_child(&child_evidence["end"])?;
    let churn_after_child = controller_churn_since(&window, cursor, &child_controllers)?;
    check(
        churn_after_child == 0,
        "controller churn occurred between the child exit and the abrupt reopen",
    )?;
    progress.mark("abrupt_recovery_open", None);
    let crash_reopened =
        sui::Db::open_remote(&input.coordinator_path, shape.clone(), remote.clone())
            .map_err(native_error)?;
    let crash_recovery = stats(&crash_reopened)?;
    progress.mark("abrupt_recovery_open_complete", Some(&crash_reopened));
    let recovery_controllers = controller_identities(&crash_recovery)?;
    check(
        !recovery_controllers.is_empty(),
        "abrupt reopen observed no controllers",
    )?;
    let (removed, created) = churn_by_nqn_since(&window, cursor, &child_controllers)?;
    let attached = attached_controllers()?;
    let database = crash_reopened
        .remote_database_id()
        .ok_or("reopen database id unavailable")?;
    let partition = remote.storage.partitions[0];
    let current_epoch = crash_recovery["fences"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|fence| fence["authority_epoch"].as_u64())
        .max()
        .ok_or("reopen authority epoch unavailable")?;
    let current_generation =
        wal_export_name(FILES_PER_SUBSYSTEM, database, partition, current_epoch, 0).nqn;
    let scope_prefix = format!(
        "nqn.2026-01.local.tidehunter:{}",
        tidehunter::distributed::tcp::host::identity::subsystem_scope(&database, partition)
    );
    let expected_new = |nqn: &str| {
        parse_archive_shard_epoch(nqn, database, partition) == Some(current_epoch)
            || nqn == current_generation
    };
    let classification = classify_adoption(
        &child_controllers,
        &recovery_controllers,
        &attached,
        &removed,
        &created,
        &scope_prefix,
        &expected_new,
    );
    check(
        classification.recreated.is_empty(),
        format!(
            "abrupt reopen recreated a child controller: {:?}",
            classification.recreated
        ),
    )?;
    check(
        classification.leaked.is_empty(),
        format!(
            "abrupt reopen leaked a child controller: {:?}",
            classification.leaked
        ),
    )?;
    check(
        classification.unexpected_created.is_empty(),
        format!(
            "abrupt reopen created an unexpected controller: {:?}",
            classification.unexpected_created
        ),
    )?;
    check(
        classification.adopted.len() + classification.retired.len() == child_controllers.len(),
        format!(
            "abrupt reopen did not account for every child controller: adopted={:?} retired={:?}",
            classification.adopted, classification.retired
        ),
    )?;
    check(
        classification.adopted.len() + classification.expected_new.len()
            == recovery_controllers.len(),
        format!(
            "abrupt reopen did not account for every controller: adopted={:?} expected_new={:?}",
            classification.adopted, classification.expected_new
        ),
    )?;
    verify_fences(&crash_recovery, partitions)?;
    check(
        count(&crash_recovery, "recovery_read_ops")? > 0
            && count(&crash_recovery, "recovery_read_bytes")? > 0
            && count(&crash_recovery, "errors")? == 0,
        "abrupt reopen did not prove live payload recovery",
    )?;
    verify_routes(&crash_recovery, &input.expected_route)?;
    let crash_ks = crash_reopened.ks("root");
    read_expected(&crash_reopened, crash_ks, &keys[3], None)?;
    read_expected(&crash_reopened, crash_ks, &keys[5], Some(&values[5]))?;
    read_expected(&crash_reopened, crash_ks, &keys[2], Some(&values[4]))?;
    read_expected_live(&crash_reopened, crash_ks, &before_key, &before_value)?;
    read_expected_live(&crash_reopened, crash_ks, &after_key, &after_value)?;
    read_expected(&crash_reopened, crash_ks, &delete_key, None)?;
    read_expected(&crash_reopened, crash_ks, &keys[0], Some(&values[0]))?;
    // Reads never open a leased writer queue, so one live write after the
    // abrupt reopen installs the writer route that the drop check compares.
    let recovered_key = key_bytes(&input.namespace, 23, 2);
    let recovered_value = value_bytes(&input.namespace, 31, 2, 65536, 1.0);
    crash_reopened
        .insert(crash_ks, recovered_key, recovered_value)
        .map_err(native_error)?;
    let after_crash_reads = stats(&crash_reopened)?;
    verify_routes(&after_crash_reads, &input.expected_route)?;
    check(
        count(&after_crash_reads, "errors")? == 0,
        "crash-reopened live reads failed",
    )?;
    progress.mark("abrupt_recovery_checks_complete", Some(&crash_reopened));
    progress.mark("before_final_close", Some(&crash_reopened));
    let first_database = crash_reopened
        .remote_database_id()
        .ok_or("qualified database is not remote")?;
    crash_reopened
        .wait_for_background_threads_to_finish()
        .map_err(native_error)?;
    let (target_reuse, database) = qualify_target_reuse(
        &input,
        remote,
        &shape,
        first_database,
        &after_crash_reads,
        &mut progress,
    )?;
    progress.mark("target_shutdown", None);
    let target_shutdown = shutdown_targets(remote, database, &shape)?;
    progress.mark("target_shutdown_complete", None);
    let scope = "verified_kernel_namespace_not_physical_media_performance";
    let proof = serde_json::json!({
        "schema_version": 2, "kind": "live_nvmeof_qualification",
        "expected_route": input.expected_route,
        "scope": scope, "start": start, "before_close": before_close,
        "member_transition": member_transition, "recovery": recovery,
        "after_miss": after_miss, "after_hit": after_hit, "after_reopen_reads": after_reopen_reads,
        "abrupt_child": child_evidence, "abrupt_recovery": crash_recovery,
        "abrupt_adoption": {
            "child_controllers": child_controllers,
            "recovery_controllers": recovery_controllers,
            "adopted": classification.adopted,
            "retired": classification.retired,
            "expected_new": classification.expected_new,
            "recreated": classification.recreated,
            "leaked": classification.leaked,
            "unexpected_created": classification.unexpected_created,
            "kernel_churn": {
                "after_child": churn_after_child,
                "removed": removed,
                "created": created,
            },
        },
        "after_crash_reads": after_crash_reads, "target_reuse": target_reuse,
        "target_shutdown": target_shutdown,
        "controller_loss": controller_loss,
        "controller_loss_requested": input.controller_loss,
        "checks": {"scalar_write_delete":true,"mixed_batch":true,"ordered_batch_missing_exists":true,"checkpoint_iteration":true,"flush_reopen":true,"abrupt_tail_recovery":true,"fence_write_protect":true,"cache_miss_hit":true,"target_reuse":true,"abrupt_controller_adoption":true,"w1_controller_loss":controller_loss.is_some()}
    });
    fs::write(
        output.join("qualification.json"),
        serde_json::to_vec_pretty(&proof)?,
    )?;
    progress.mark("qualification_proof_written", None);
    Ok(())
}

#[cfg(test)]
#[path = "live_qualification_tests.rs"]
mod tests;
