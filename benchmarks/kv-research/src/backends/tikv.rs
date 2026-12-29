//! `TiKV` `RawKV` adapter. `RawKV` batch commands are not treated as transactions.

use std::{
    collections::HashMap,
    io,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use prometheus::Registry;
use reqwest::Client as HttpClient;
use serde::Deserialize;
use serde_json::Value as JsonValue;
use tidehunter::minibytes::Bytes;
use tikv_client::{Config, RawClient};

use super::refused::Refusals;
use crate::backend::{BackendInfo, BackendResult, BatchAtomicity, KvBackend, RefusalCounts};
use reqwest::Url;
use tonic::Code;

#[cfg(test)]
mod tests;

pub mod replay;

fn invalid(message: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    io::Error::new(io::ErrorKind::InvalidInput, message.into()).into()
}

fn validate_endpoint_url(endpoint: &str, allow_bare_host_port: bool) -> BackendResult<String> {
    let normalized = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_owned()
    } else if allow_bare_host_port {
        format!("http://{endpoint}")
    } else {
        return Err(invalid("pd_api_endpoints must be absolute http(s) URLs"));
    };
    let url = Url::parse(&normalized).map_err(|error| invalid(error.to_string()))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || url.port().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid(
            "PD endpoints must be host:port or root http(s) URLs without credentials",
        ));
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

fn normalize_tikv_error(error: tikv_client::Error) -> Box<dyn std::error::Error + Send + Sync> {
    if matches!(&error, tikv_client::Error::GrpcAPI(status) if status.code() == Code::DeadlineExceeded)
    {
        io::Error::new(io::ErrorKind::TimedOut, error).into()
    } else {
        error.into()
    }
}

/// TiKV's definite "not applied": it answered that it is too busy. The client
/// returns this region error without a retry of its own.
fn server_busy(error: &tikv_client::Error) -> bool {
    match error {
        tikv_client::Error::RegionError(region) => region.server_is_busy.is_some(),
        tikv_client::Error::ExtractedErrors(errors)
        | tikv_client::Error::MultipleKeyErrors(errors) => {
            !errors.is_empty() && errors.iter().all(server_busy)
        }
        _ => false,
    }
}

fn normalize_http_error(error: reqwest::Error) -> Box<dyn std::error::Error + Send + Sync> {
    if error.is_timeout() {
        io::Error::new(io::ErrorKind::TimedOut, error).into()
    } else {
        error.into()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    pd_endpoints: Vec<String>,
    #[serde(default)]
    pd_api_endpoints: Vec<String>,
    required_replication_factor: usize,
    #[serde(default = "default_timeout_ms")]
    request_timeout_ms: u64,
}

fn default_timeout_ms() -> u64 {
    5_000
}

pub struct TikvBackend {
    /// Each holds one gRPC channel per store; calls take them in turn.
    clients: Vec<RawClient>,
    next: AtomicUsize,
    info: BackendInfo,
    refusals: Refusals,
    /// How long one call may keep repeating a refused request: less than its
    /// deadline, so the refusal itself is what the run reports.
    refusal_limit: Duration,
    /// To open another client and ask PD about a key that was not found.
    pd_endpoints: Vec<String>,
    pd_api_endpoints: Vec<String>,
    http: HttpClient,
    request_timeout: Duration,
}

/// Client instances, so as many gRPC channels to each store: the Rust client
/// has one per instance, where the maker's Go client keeps four by default.
const CLIENT_INSTANCES: usize = 16;

impl TikvBackend {
    fn client(&self) -> &RawClient {
        // A round-robin counter: it publishes nothing.
        &self.clients[self.next.fetch_add(1, Ordering::Relaxed) % self.clients.len()]
    }
}

/// Run `$call`, repeating it while the server answers that it is busy. A batch
/// spanning regions may have stored some entries; they are put again unchanged.
macro_rules! unless_busy {
    ($backend:ident, $call:expr) => {{
        let mut refused = $backend.refusals.call($backend.refusal_limit);
        loop {
            match $call.await {
                Err(error) if server_busy(&error) && refused.wait().await => {}
                outcome => break outcome.map_err(normalize_tikv_error),
            }
        }
    }};
}

async fn pd_json(http: &HttpClient, endpoints: &[String], path: &str) -> BackendResult<JsonValue> {
    let mut errors = Vec::new();
    for endpoint in endpoints {
        let url = format!("{}/pd/api/v1/{path}", endpoint.trim_end_matches('/'));
        match http.get(url).send().await {
            Ok(response) => match response.error_for_status() {
                Ok(response) => match response.json().await {
                    Ok(value) => return Ok(value),
                    Err(error) if error.is_timeout() => return Err(normalize_http_error(error)),
                    Err(error) => errors.push(error.to_string()),
                },
                Err(error) if error.is_timeout() => return Err(normalize_http_error(error)),
                Err(error) => errors.push(error.to_string()),
            },
            Err(error) if error.is_timeout() => return Err(normalize_http_error(error)),
            Err(error) => errors.push(error.to_string()),
        }
    }
    Err(io::Error::other(format!(
        "could not read TiKV PD {path}: {}",
        errors.join("; ")
    ))
    .into())
}

fn parse_options(value: &JsonValue) -> BackendResult<Options> {
    let options = Options::deserialize(value)?;
    if options.pd_endpoints.is_empty() {
        return Err(invalid(
            "pd_endpoints must contain at least one PD endpoint",
        ));
    }
    for endpoint in &options.pd_endpoints {
        if endpoint.starts_with("https://") {
            return Err(invalid(
                "TiKV RawClient TLS is not configured; pd_endpoints must use host:port or plaintext http://",
            ));
        }
        validate_endpoint_url(endpoint, true)?;
    }
    let mut options = options;
    options.pd_api_endpoints = if options.pd_api_endpoints.is_empty() {
        options
            .pd_endpoints
            .iter()
            .map(|endpoint| validate_endpoint_url(endpoint, true))
            .collect::<BackendResult<Vec<_>>>()?
    } else {
        options
            .pd_api_endpoints
            .iter()
            .map(|endpoint| validate_endpoint_url(endpoint, false))
            .collect::<BackendResult<Vec<_>>>()?
    };
    if options.required_replication_factor == 0 {
        return Err(invalid("required_replication_factor must be nonzero"));
    }
    if options.request_timeout_ms == 0 {
        return Err(invalid("request_timeout_ms must be nonzero"));
    }
    Ok(options)
}

pub fn validate_options(value: &JsonValue) -> BackendResult<()> {
    parse_options(value).map(|_| ())
}

impl TikvBackend {
    pub async fn open(options: &JsonValue, _registry: &Registry) -> BackendResult<Self> {
        let options = parse_options(options)?;
        let api_endpoints = options.pd_api_endpoints;
        let http = HttpClient::builder()
            .timeout(Duration::from_millis(options.request_timeout_ms))
            .build()?;
        let replication: JsonValue = pd_json(&http, &api_endpoints, "config/replicate").await?;
        let observed_rf = replication
            .get("max-replicas")
            .or_else(|| replication.get("max_replicas"))
            .and_then(JsonValue::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| invalid("PD replication config did not expose max-replicas"))?;
        if observed_rf != options.required_replication_factor {
            return Err(invalid(format!(
                "PD reports max-replicas={observed_rf}, required_replication_factor={} (placement-rule peer count remains a separate observed property)",
                options.required_replication_factor
            )));
        }
        let pd_version = pd_json(&http, &api_endpoints, "version").await?;
        let stores = pd_json(&http, &api_endpoints, "stores").await?;
        let store_rows = stores
            .get("stores")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| invalid("PD stores API did not expose store metadata"))?;
        let store_versions: std::collections::BTreeSet<&str> = store_rows
            .iter()
            .filter_map(|entry| {
                entry
                    .get("store")
                    .and_then(|store| store.get("version"))
                    .and_then(JsonValue::as_str)
            })
            .collect();
        if store_rows.is_empty() || store_versions.is_empty() {
            return Err(invalid("PD stores API did not expose TiKV node versions"));
        }
        let server_version = format!(
            "TiKV {}; PD {}",
            store_versions.into_iter().collect::<Vec<_>>().join(","),
            pd_version
                .as_str()
                .or_else(|| pd_version.get("version").and_then(JsonValue::as_str))
                .unwrap_or("version unreported")
        );

        let mut clients = Vec::with_capacity(CLIENT_INSTANCES);
        for _ in 0..CLIENT_INSTANCES {
            clients.push(
                RawClient::new_with_config(
                    options.pd_endpoints.clone(),
                    Config::default()
                        .with_timeout(Duration::from_millis(options.request_timeout_ms)),
                )
                .await
                .map_err(normalize_tikv_error)?,
            );
        }
        Ok(Self {
            clients,
            next: AtomicUsize::new(0),
            info: BackendInfo {
                name: "tikv_raw".to_owned(),
                server_version,
                client_version: "tikv-client 0.4.0".to_owned(),
                acknowledgement: "RawKV request success; TiKV/PD acknowledgement policy is server-defined; device fsync is not independently verified".to_owned(),
                consistency: "TiKV RawKV single-key semantics; no transaction isolation; batch commands are non-atomic".to_owned(),
                replication_factor: observed_rf,
                measurement_boundary: "RawClient API call through fully materialized response value".to_owned(),
                get_many_strategy: "TiKV native RawKV batch_get; missing keys are restored as None and results reordered to caller order".to_owned(),
                batch_atomicity: BatchAtomicity::Independent,
                topology: serde_json::json!({"pd_endpoint_count": api_endpoints.len(), "observed_pd_replication_config": replication, "store_metadata": stores, "region_peer_count": "not observed; PD max-replicas is a configuration ceiling"}),
                configuration: serde_json::json!({"refused_call_retry": "ServerIsBusy only: backoff 1 to 50 ms for at most four fifths of the request timeout, inside the call's latency", "required_replication_factor": options.required_replication_factor, "observed_max_replicas": observed_rf, "rawkv_consistency": "server-defined", "transport_security": "plaintext; client TLS not configured", "acknowledgement_policy": "server-defined; disk persistence unverified", "compaction": "TiKV store config not queried", "value_separation_titan": "not queried; unverified"}),
            },
            refusals: Refusals::default(),
            refusal_limit: Duration::from_millis(options.request_timeout_ms) * 4 / 5,
            pd_endpoints: options.pd_endpoints,
            pd_api_endpoints: api_endpoints,
            http,
            request_timeout: Duration::from_millis(options.request_timeout_ms),
        })
    }
}

impl KvBackend for TikvBackend {
    fn info(&self) -> BackendInfo {
        self.info.clone()
    }

    fn refusals(&self) -> RefusalCounts {
        self.refusals.counts()
    }

    async fn get(&self, key: &[u8]) -> BackendResult<Option<Bytes>> {
        Ok(unless_busy!(self, self.client().get(key.to_vec()))?.map(Bytes::from))
    }

    /// Read the key ten times over a minute, with the pooled clients in turn
    /// and with a new one that has no region cached, beside what PD says of its
    /// region. Printed to stderr; the caller's error stands.
    async fn diagnose_missing(&self, id: u64, key: &[u8]) {
        let hex: String = key.iter().map(|byte| format!("{byte:02x}")).collect();
        let fresh = RawClient::new_with_config(
            self.pd_endpoints.clone(),
            Config::default().with_timeout(self.request_timeout),
        )
        .await;
        for attempt in 1..=10 {
            let unix = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0.0, |elapsed| elapsed.as_secs_f64());
            let pooled = self.client().get(key.to_vec()).await;
            let pooled = pooled.map(|value| value.map(|value| value.len()));
            let new = match &fresh {
                Ok(client) => format!(
                    "{:?}",
                    client
                        .get(key.to_vec())
                        .await
                        .map(|value| value.map(|value| value.len()))
                ),
                Err(error) => format!("no client: {error}"),
            };
            let path = format!("region/key/{hex}?format=hex");
            let region = match pd_json(&self.http, &self.pd_api_endpoints, &path).await {
                Ok(region) => serde_json::json!({
                    "id": region["id"], "epoch": region["epoch"], "leader": region["leader"],
                    "start_key": region["start_key"], "end_key": region["end_key"],
                })
                .to_string(),
                Err(error) => error.to_string(),
            };
            let operators = match pd_json(&self.http, &self.pd_api_endpoints, "operators").await {
                Ok(found) => found.as_array().map_or(0, Vec::len).to_string(),
                Err(error) => error.to_string(),
            };
            eprintln!(
                "missing-key id={id} key={hex} try={attempt} unix={unix:.3} pooled={pooled:?} new={new} region={region} pd_operators={operators}"
            );
            tokio::time::sleep(Duration::from_secs(6)).await;
        }
    }

    async fn put(&self, key: Bytes, value: Bytes) -> BackendResult<()> {
        unless_busy!(
            self,
            self.client()
                .put(key.as_ref().to_vec(), value.as_ref().to_vec())
        )
    }

    async fn delete(&self, key: Bytes) -> BackendResult<()> {
        unless_busy!(self, self.client().delete(key.as_ref().to_vec()))
    }

    async fn get_many(&self, keys: &[Bytes]) -> BackendResult<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let found = unless_busy!(
            self,
            self.client().batch_get(
                keys.iter()
                    .map(|key| key.as_ref().to_vec())
                    .collect::<Vec<_>>(),
            )
        )?;
        let mut by_key = HashMap::with_capacity(found.len());
        for tikv_client::KvPair(key, value) in found {
            let key: Vec<u8> = key.into();
            by_key.insert(key, Bytes::from(value));
        }
        Ok(keys
            .iter()
            .map(|key| by_key.get(key.as_ref()).cloned())
            .collect())
    }

    async fn put_batch(&self, entries: &[(Bytes, Bytes)]) -> BackendResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        unless_busy!(
            self,
            self.client().batch_put(entries.iter().map(|(key, value)| {
                tikv_client::KvPair::from((key.as_ref().to_vec(), value.as_ref().to_vec()))
            }))
        )
    }
}
pub async fn open(options: &JsonValue, registry: &Registry) -> BackendResult<TikvBackend> {
    TikvBackend::open(options, registry).await
}
