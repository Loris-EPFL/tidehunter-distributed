//! Aerospike Community Edition through the official Rust client.
//!
//! One record per key in one set, the value in one bin. Community Edition has
//! no multi-record transaction: a batch is one request per node, sent in
//! parallel, and each record succeeds or fails by itself.
//!
//! The client makes no retry, so a failed command is an error of the call and
//! is never counted as an operation. The one exception is a write refused with
//! `DeviceOverload`, which the server did not apply: it is repeated with backoff
//! within the call's time (see `refused`). The client enforces its own deadline,
//! so no call is cancelled from outside while a connection is in use.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::time::Duration;

use ::aerospike as client;
use client::operations;
use client::{
    AdminPolicy, BatchOperation, BatchPolicy, BatchReadPolicy, BatchWritePolicy, Bin, Bins,
    ClientPolicy, IndexMap, Key, ReadPolicy, RecordExistsAction, ResultCode, Value, WritePolicy,
};

use super::refused::Refusals;
use serde::Deserialize;
use serde_json::json;
use tidehunter::minibytes::Bytes;
use tokio::time::{Instant, sleep, timeout};

use crate::backend::{BackendInfo, BackendResult, BatchAtomicity, KvBackend, RefusalCounts};

pub const SERVER_VERSION: &str = "8.2.0.2";
const CLIENT_VERSION: &str = "aerospike 3.1.0 (Apache-2.0)";
const SET: &str = "kv";
const BIN: &str = "v";
/// The client's advice for hosts with many processors: several small pools per
/// node instead of one contended pool.
const CONNECTION_POOLS_PER_NODE: u8 = 8;
/// How long the open keeps trying to reach the cluster. A connect has once
/// failed on a healthy cluster for unknown reasons; a cluster that stays
/// unreachable must still fail the case soon.
const OPEN_WAIT: Duration = Duration::from_secs(60);
const OPEN_PAUSE: Duration = Duration::from_secs(1);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    nodes: Vec<String>,
    namespace: String,
    required_replication_factor: usize,
    request_timeout_ms: u32,
}

impl Options {
    fn parse(value: &serde_json::Value) -> BackendResult<Self> {
        let options = Self::deserialize(value)?;
        let distinct: BTreeSet<&str> = options.nodes.iter().map(String::as_str).collect();
        if options.nodes.is_empty()
            || distinct.len() != options.nodes.len()
            || options.nodes.iter().any(|node| {
                node.rsplit_once(':')
                    .is_none_or(|(host, port)| host.is_empty() || port.parse::<u16>().is_err())
            })
        {
            return Err(invalid("nodes must be distinct host:port endpoints"));
        }
        if options.namespace.is_empty()
            || !options
                .namespace
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(invalid("namespace must be a plain name"));
        }
        if options.required_replication_factor != 1 {
            return Err(invalid("required_replication_factor must be 1"));
        }
        if options.request_timeout_ms == 0 {
            return Err(invalid("request_timeout_ms must be positive"));
        }
        Ok(options)
    }
}

pub fn validate_options(value: &serde_json::Value) -> BackendResult<()> {
    Options::parse(value).map(|_| ())
}

fn invalid(message: &str) -> Box<dyn std::error::Error + Send + Sync> {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned()).into()
}

/// Timeouts stay recognizable as `io::ErrorKind::TimedOut`, cause retained.
fn client_error(error: client::Error) -> Box<dyn std::error::Error + Send + Sync> {
    // A refusal that outlasted its retries is reported as what it is.
    if !refused_unapplied(&error)
        && (error.is_client_timeout() || error.server_result_code() == Some(ResultCode::Timeout))
    {
        io::Error::new(io::ErrorKind::TimedOut, error).into()
    } else {
        error.into()
    }
}

/// A batch row that did not succeed; a missing response is a failure too.
fn row_error(
    code: Option<ResultCode>,
    detail: Option<&client::Error>,
) -> Box<dyn std::error::Error + Send + Sync> {
    let kind = if code == Some(ResultCode::Timeout) {
        io::ErrorKind::TimedOut
    } else {
        io::ErrorKind::Other
    };
    let cause = match detail {
        Some(error) => error.to_string(),
        None => format!("{code:?}"),
    };
    io::Error::new(kind, format!("batch row failed: {cause}")).into()
}

/// Repeat `attempt` until it succeeds or `wait` has passed, and count the tries.
/// The error returned is that of the last one.
async fn within<T, F>(
    wait: Duration,
    pause: Duration,
    mut attempt: impl FnMut() -> F,
) -> BackendResult<(T, u32)>
where
    F: Future<Output = BackendResult<T>>,
{
    let started = Instant::now();
    let mut attempts = 1;
    loop {
        match attempt().await {
            Ok(value) => return Ok((value, attempts)),
            Err(error) if started.elapsed() >= wait => {
                return Err(invalid(&format!(
                    "no cluster connection after {attempts} attempts: {error}"
                )));
            }
            Err(_) => sleep(pause).await,
        }
        attempts += 1;
    }
}

/// The value bin of a record that the server returned.
fn value_of(mut bins: IndexMap<String, Value>) -> BackendResult<Bytes> {
    match bins.swap_remove(BIN) {
        Some(Value::Blob(value)) => Ok(Bytes::from(value)),
        _ => Err(invalid("record has no blob value bin")),
    }
}

/// The server's definite "not applied": its queue to the device is full, or a
/// key already has as many writes waiting as the namespace allows
/// (`transaction-pending-limit`, "hot key").
const NOT_APPLIED: [ResultCode; 2] = [ResultCode::DeviceOverload, ResultCode::KeyBusy];

/// Whether `error` is one of `NOT_APPLIED`. With no client retry the answer
/// arrives wrapped as "retries exceeded", so the whole cause chain is searched.
fn refused_unapplied(error: &client::Error) -> bool {
    error.matches(&NOT_APPLIED)
}

/// `None` only for the server's "key not found"; every other failure is an error.
fn read_row(row: client::BatchRecord) -> BackendResult<Option<Bytes>> {
    match (row.result_code(), row.record) {
        (Some(ResultCode::Ok), Some(record)) => value_of(record.bins).map(Some),
        (Some(ResultCode::KeyNotFoundError), _) => Ok(None),
        (code, _) => Err(row_error(code, None)),
    }
}

/// `name=value;...` as `statistics` and `get-config` answer.
fn info_pairs(text: &str) -> BTreeMap<&str, &str> {
    text.split(';')
        .filter_map(|pair| pair.split_once('='))
        .collect()
}

/// The info answers of one node, in the order of [`info_commands`].
struct NodeInfo {
    build: String,
    edition: String,
    statistics: String,
    namespace: String,
    namespace_config: String,
    service_config: String,
}

fn info_commands(namespace: &str) -> [String; 6] {
    [
        "build".into(),
        "edition".into(),
        "statistics".into(),
        format!("namespace/{namespace}"),
        format!("get-config:context=namespace;namespace={namespace}"),
        "get-config:context=service".into(),
    ]
}

/// Admit one node and return its cluster key, which all nodes must share.
fn admit(node: &NodeInfo, options: &Options) -> BackendResult<String> {
    let want = |pairs: &BTreeMap<&str, &str>, name: &str, wanted: &str| -> BackendResult<()> {
        match pairs.get(name) {
            Some(got) if *got == wanted => Ok(()),
            got => Err(invalid(&format!(
                "Aerospike {name}: wanted {wanted}, running {got:?}"
            ))),
        }
    };
    if node.build != SERVER_VERSION {
        return Err(invalid(&format!(
            "Aerospike build {SERVER_VERSION} required, running {}",
            node.build
        )));
    }
    if !node.edition.contains("Community") {
        return Err(invalid("only the Community Edition is admitted"));
    }
    let nodes = options.nodes.len().to_string();
    let factor = options.required_replication_factor.to_string();
    let statistics = info_pairs(&node.statistics);
    want(&statistics, "cluster_size", &nodes)?;
    let namespace = info_pairs(&node.namespace);
    want(&namespace, "ns_cluster_size", &nodes)?;
    want(&namespace, "effective_replication_factor", &factor)?;
    let config = info_pairs(&node.namespace_config);
    want(&config, "replication-factor", &factor)?;
    want(&config, "storage-engine", "device")?;
    want(&config, "strong-consistency", "false")?;
    statistics
        .get("cluster_key")
        .map(|key| (*key).to_owned())
        .ok_or_else(|| invalid("statistics carry no cluster_key"))
}

pub struct AerospikeBackend {
    client: client::Client,
    namespace: String,
    read: ReadPolicy,
    write: WritePolicy,
    batch: BatchPolicy,
    batch_read: BatchReadPolicy,
    batch_write: BatchWritePolicy,
    info: BackendInfo,
    refusals: Refusals,
    /// How long one call may keep repeating a refused write: less than its
    /// deadline, so the refusal itself is what the run reports.
    refusal_limit: Duration,
}

impl AerospikeBackend {
    pub async fn open(value: &serde_json::Value) -> BackendResult<Self> {
        let options = Options::parse(value)?;
        let deadline = options.request_timeout_ms;
        let duration = Duration::from_millis(u64::from(deadline));
        let policy = ClientPolicy {
            timeout: deadline,
            conn_pools_per_node: CONNECTION_POOLS_PER_NODE,
            fail_if_not_connected: true,
            // Its breaker counts refused writes and then fails calls on its own,
            // which would cut the retries short.
            max_error_rate: 0,
            ..ClientPolicy::default()
        };
        let seeds = options.nodes.join(",");
        let (client, open_attempts) = within(OPEN_WAIT, OPEN_PAUSE, || async {
            timeout(duration, client::Client::new(&policy, &seeds))
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "cluster connection timed out")
                })?
                .map_err(client_error)
        })
        .await?;

        let admin = AdminPolicy { timeout: deadline };
        let commands = info_commands(&options.namespace);
        let commands: Vec<&str> = commands.iter().map(String::as_str).collect();
        let mut addresses = BTreeSet::new();
        let mut cluster_keys = BTreeSet::new();
        let mut node_evidence = Vec::new();
        for node in client.nodes() {
            let host = node.host();
            let address = format!("{}:{}", host.name, host.port);
            let mut answers = timeout(duration, node.info(&admin, &commands))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "node info timed out"))?
                .map_err(client_error)?;
            let mut answer = |index: usize| {
                answers
                    .swap_remove(commands[index])
                    .ok_or_else(|| invalid(&format!("no answer to {}", commands[index])))
            };
            let info = NodeInfo {
                build: answer(0)?,
                edition: answer(1)?,
                statistics: answer(2)?,
                namespace: answer(3)?,
                namespace_config: answer(4)?,
                service_config: answer(5)?,
            };
            cluster_keys.insert(admit(&info, &options)?);
            node_evidence.push(json!({
                "address": address,
                "name": node.name(),
                "build": info.build,
                "edition": info.edition,
                "namespace_config": info_pairs(&info.namespace_config),
                "service_config": info_pairs(&info.service_config),
            }));
            addresses.insert(address);
        }
        if addresses != options.nodes.iter().cloned().collect() {
            return Err(invalid(&format!(
                "cluster nodes {addresses:?} differ from the listed endpoints"
            )));
        }
        if cluster_keys.len() != 1 {
            return Err(invalid("cluster nodes do not agree on one cluster"));
        }

        let mut read = ReadPolicy::default();
        let mut write = WritePolicy {
            // Every write carries the whole record: no read before the write.
            record_exists_action: RecordExistsAction::Replace,
            ..WritePolicy::default()
        };
        let mut batch = BatchPolicy::default();
        for base in [
            &mut read.base_policy,
            &mut write.base_policy,
            &mut batch.base_policy,
        ] {
            base.total_timeout = deadline;
            base.socket_timeout = deadline;
            base.max_retries = 0;
        }
        let batch_write = BatchWritePolicy {
            record_exists_action: RecordExistsAction::Replace,
            ..BatchWritePolicy::default()
        };

        let info = BackendInfo {
            name: "aerospike".into(),
            server_version: SERVER_VERSION.into(),
            client_version: CLIENT_VERSION.into(),
            acknowledgement: "reply when the record is in the server's streaming write buffer in process memory; written to the data file through the page cache when the buffer is full or after flush-max-ms; a crash of the server process or of the host can lose acknowledged writes".into(),
            consistency: "one master copy per record, RF1, strong consistency off".into(),
            replication_factor: options.required_replication_factor,
            measurement_boundary: "async TCP commands through fully materialized responses".into(),
            get_many_strategy: "client batch read: one request per node, in parallel; not atomic".into(),
            batch_atomicity: BatchAtomicity::Independent,
            topology: json!({"nodes": options.nodes.len(), "partitions": 4096, "routing": "client partition map"}),
            configuration: json!({
                "transport": "plain TCP",
                "request_timeout_ms": deadline,
                "client_retries": 0,
                "open_attempts": open_attempts,
                "refused_write_retry": "DeviceOverload and KeyBusy (hot key) only: backoff 1 to 50 ms for at most four fifths of the request timeout, inside the call's latency",
                "connection_pools_per_node": CONNECTION_POOLS_PER_NODE,
                "put_batch_strategy": "client batch write: one request per node, in parallel; each record independent",
                "mutation_uncertainty": "a failed or timed out write, or a failed batch, can have stored some records",
                "nodes": node_evidence,
            }),
        };
        Ok(Self {
            client,
            namespace: options.namespace,
            read,
            write,
            batch,
            batch_read: BatchReadPolicy::default(),
            batch_write,
            info,
            refusals: Refusals::default(),
            refusal_limit: duration * 4 / 5,
        })
    }

    fn key(&self, key: &[u8]) -> BackendResult<Key> {
        Key::new(self.namespace.as_str(), SET, Value::Blob(key.to_vec())).map_err(client_error)
    }

    /// The client takes owned values, so the bytes are copied once here.
    fn bin(value: &Bytes) -> Bin {
        Bin::new(BIN, Value::Blob(value.to_vec()))
    }
}

impl KvBackend for AerospikeBackend {
    fn info(&self) -> BackendInfo {
        self.info.clone()
    }

    async fn get(&self, key: &[u8]) -> BackendResult<Option<Bytes>> {
        match self
            .client
            .get(&self.read, &self.key(key)?, Bins::All)
            .await
        {
            Ok(record) => value_of(record.bins).map(Some),
            Err(error) if error.server_result_code() == Some(ResultCode::KeyNotFoundError) => {
                Ok(None)
            }
            Err(error) => Err(client_error(error)),
        }
    }

    fn refusals(&self) -> RefusalCounts {
        self.refusals.counts()
    }

    async fn put(&self, key: Bytes, value: Bytes) -> BackendResult<()> {
        let (key, bins) = (self.key(&key)?, [Self::bin(&value)]);
        let mut refused = self.refusals.call(self.refusal_limit);
        loop {
            match self.client.put(&self.write, &key, &bins).await {
                Err(error) if refused_unapplied(&error) && refused.wait().await => {}
                outcome => return outcome.map_err(client_error),
            }
        }
    }

    async fn delete(&self, key: Bytes) -> BackendResult<()> {
        let key = self.key(&key)?;
        let mut refused = self.refusals.call(self.refusal_limit);
        loop {
            // `false` means the record did not exist, which is not a failure.
            match self.client.delete(&self.write, &key).await {
                Err(error) if refused_unapplied(&error) && refused.wait().await => {}
                outcome => return outcome.map(|_| ()).map_err(client_error),
            }
        }
    }

    async fn get_many(&self, keys: &[Bytes]) -> BackendResult<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut rows = keys
            .iter()
            .map(|key| {
                Ok(BatchOperation::read(
                    &self.batch_read,
                    self.key(key)?,
                    Bins::All,
                ))
            })
            .collect::<BackendResult<Vec<_>>>()?;
        // The client keeps the rows in the order given.
        self.client
            .batch(&self.batch, &mut rows)
            .await
            .map_err(client_error)?;
        rows.into_iter()
            .map(|row| read_row(row.into_batch_record()))
            .collect()
    }

    async fn put_batch(&self, entries: &[(Bytes, Bytes)]) -> BackendResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut pending: Vec<&(Bytes, Bytes)> = entries.iter().collect();
        let mut refused = self.refusals.call(self.refusal_limit);
        loop {
            let mut rows = pending
                .iter()
                .map(|(key, value)| {
                    Ok(BatchOperation::write(
                        &self.batch_write,
                        self.key(key)?,
                        vec![operations::put(&Self::bin(value))],
                    ))
                })
                .collect::<BackendResult<Vec<_>>>()?;
            match self.client.batch(&self.batch, &mut rows).await {
                Err(error) if refused_unapplied(&error) && refused.wait().await => continue,
                outcome => outcome.map_err(client_error)?,
            }
            // A successful batch call can still carry failed rows. Only the
            // refused ones are sent again.
            let mut busy = Vec::new();
            let mut refusal = None;
            for (row, entry) in rows.iter().zip(&pending) {
                let row = row.batch_record();
                match row.result_code() {
                    Some(ResultCode::Ok) => {}
                    code @ Some(found) if NOT_APPLIED.contains(&found) => {
                        busy.push(*entry);
                        refusal = Some(row_error(code, row.error()));
                    }
                    code => return Err(row_error(code, row.error())),
                }
            }
            match refusal {
                None => return Ok(()),
                Some(error) if !refused.wait().await => return Err(error),
                Some(_) => pending = busy,
            }
        }
    }

    async fn shutdown(self) -> BackendResult<()> {
        self.client.close().await.map_err(client_error)
    }
}

#[cfg(test)]
mod tests;
