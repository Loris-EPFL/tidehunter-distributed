//! In-process cost of the client-to-worker hop that the Tidehunter adapter no
//! longer pays on a single-flight shard.
//!
//! The store call is a stub that returns immediately, so this isolates the
//! harness path only: request preparation, the dispatch, the thread hand-off and
//! completion channel, the sample row, and the reporter append. The caller arm
//! enables `execution.caller_dispatch`, which is opt-in per cell. It never
//! measures the engine, and it is not a cell result. Run it explicitly:
//!
//! `cargo test -p kv-research --release --features test-utils --lib -- \
//!  --ignored dispatch_hop --nocapture`

use super::*;
use crate::backend::BackendInfo;

/// Minimal synchronous backend: `get` completes in the calling thread, and the
/// hop arm is selected by `on_caller` so both arms run the same code.
struct HopBackend {
    info: BackendInfo,
    on_caller: bool,
}

impl HopBackend {
    fn new(on_caller: bool) -> Self {
        Self {
            info: BackendInfo {
                name: "hop-bench".to_owned(),
                server_version: "bench".to_owned(),
                client_version: "bench".to_owned(),
                acknowledgement: "in-process".to_owned(),
                consistency: "none".to_owned(),
                replication_factor: 1,
                measurement_boundary: "in process".to_owned(),
                get_many_strategy: "none".to_owned(),
                batch_atomicity: BatchAtomicity::SerializableTransaction,
                topology: serde_json::json!({"owners": 0}),
                configuration: serde_json::json!({}),
            },
            on_caller,
        }
    }
}

impl KvBackend for HopBackend {
    fn info(&self) -> BackendInfo {
        self.info.clone()
    }

    fn dispatches_on_caller(&self) -> bool {
        self.on_caller
    }

    async fn get(&self, _key: &[u8]) -> BackendResult<Option<Bytes>> {
        Ok(Some(Bytes::from_static(b"0123456789abcdef")))
    }

    async fn put(&self, _key: Bytes, _value: Bytes) -> BackendResult<()> {
        Ok(())
    }

    async fn delete(&self, _key: Bytes) -> BackendResult<()> {
        Ok(())
    }

    async fn get_many(&self, keys: &[Bytes]) -> BackendResult<Vec<Option<Bytes>>> {
        Ok(vec![None; keys.len()])
    }

    async fn put_batch(&self, _entries: &[(Bytes, Bytes)]) -> BackendResult<()> {
        Ok(())
    }
}

struct ArmMetrics {
    label: &'static str,
    calls: u64,
    wall_ns_per_call: f64,
    cpu_ns_per_call: f64,
    scheduling_mean_ns: f64,
    scheduling_p50_ns: u64,
    scheduling_p99_ns: u64,
    response_mean_ns: f64,
    response_p99_ns: u64,
}

fn process_cpu_ns() -> u128 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: `getrusage` writes one `rusage` for this process and reads nothing
    // else; the pointer is valid for the duration of the call.
    let code = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if code != 0 {
        return 0;
    }
    // SAFETY: a zero return means `getrusage` initialized the struct.
    let usage = unsafe { usage.assume_init() };
    let seconds = i128::from(usage.ru_utime.tv_sec) + i128::from(usage.ru_stime.tv_sec);
    let micros = i128::from(usage.ru_utime.tv_usec) + i128::from(usage.ru_stime.tv_usec);
    u128::try_from((seconds * 1_000_000 + micros) * 1_000).unwrap_or(0)
}

fn percentile(sorted: &[u64], percent: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let index = (sorted.len() - 1) * percent / 100;
    sorted[index]
}

async fn measure(on_caller: bool, calls: u64) -> ArmMetrics {
    let directory = tempfile::TempDir::with_prefix("kv-research-hop-bench")
        .expect("create the bench directory");
    let mut config: RunConfig = serde_json::from_str(include_str!("../../example.json"))
        .expect("the example configuration parses");
    config.execution.mode = ExecutionMode::ClosedLoop;
    // One in-flight call is the only topology where both arms replace exactly
    // one worker, so the comparison keeps the in-flight count constant.
    config.execution.concurrency = 1;
    config.execution.queue_capacity = 1;
    config.execution.caller_dispatch = on_caller;
    config.execution.request_timeout_ms = 60_000;
    let backend = Arc::new(HopBackend::new(on_caller));
    let oracle = Arc::new(KeyOracle::new(false, 0, false).expect("an untracked oracle"));
    let origin = Instant::now();
    let deadline = origin + Duration::from_secs(3_600);
    let recorder = Arc::new(crate::thread_cpu::ThreadCpuRecorder::default());
    let mut pool = WorkerPool::new(&backend, &config, &[7; 16], origin, &oracle, &recorder)
        .expect("the bench pool opens");
    let mut reporter = Reporter::create(
        &directory.path().join("result"),
        prometheus::Registry::new(),
        "hop-bench".to_owned(),
    )
    .expect("the bench reporter opens");

    let cpu_before = process_cpu_ns();
    let started = Instant::now();
    let mut scheduling = Vec::with_capacity(calls as usize);
    let mut response = Vec::with_capacity(calls as usize);
    for id in 0..calls {
        let scheduled = duration_ns(origin.elapsed());
        pool.try_dispatch(
            WorkItem {
                operation: OperationKind::Read,
                keys: vec![id % 8],
            },
            "measurement",
            scheduled,
            deadline,
            false,
            None,
        )
        .expect("the pool admits one call at a time");
        let completion = pool.receive().await.expect("the call completes");
        scheduling.push(completion.sample.scheduling_ns);
        response.push(completion.sample.response_ns);
        pool.record_completion(completion, &mut reporter)
            .await
            .expect("the sample row records");
    }
    let elapsed = started.elapsed();
    let cpu = process_cpu_ns().saturating_sub(cpu_before);
    pool.shutdown(true);

    let mean = |values: &[u64]| {
        if values.is_empty() {
            0.0
        } else {
            values.iter().sum::<u64>() as f64 / values.len() as f64
        }
    };
    let mut sorted = scheduling.clone();
    sorted.sort_unstable();
    let scheduling_p50_ns = percentile(&sorted, 50);
    let scheduling_p99_ns = percentile(&sorted, 99);
    let scheduling_mean_ns = mean(&scheduling);
    let mut sorted = response.clone();
    sorted.sort_unstable();
    let response_p99_ns = percentile(&sorted, 99);
    let response_mean_ns = mean(&response);
    ArmMetrics {
        label: if on_caller { "caller" } else { "worker" },
        calls,
        wall_ns_per_call: elapsed.as_nanos() as f64 / calls as f64,
        cpu_ns_per_call: cpu as f64 / calls as f64,
        scheduling_mean_ns,
        scheduling_p50_ns,
        scheduling_p99_ns,
        response_mean_ns,
        response_p99_ns,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "explicit local release-mode dispatch-hop measurement"]
async fn dispatch_hop_cost() {
    let calls = 100_000;
    let pooled = measure(false, calls).await;
    let direct = measure(true, calls).await;
    for arm in [&pooled, &direct] {
        println!(
            "dispatch_hop arm={} calls={} wall_ns_per_call={:.1} cpu_ns_per_call={:.1} scheduling_mean_ns={:.1} scheduling_p50_ns={} scheduling_p99_ns={} response_ns_per_call={:.1} response_p99_ns={}",
            arm.label,
            arm.calls,
            arm.wall_ns_per_call,
            arm.cpu_ns_per_call,
            arm.scheduling_mean_ns,
            arm.scheduling_p50_ns,
            arm.scheduling_p99_ns,
            arm.response_mean_ns,
            arm.response_p99_ns,
        );
    }
    println!(
        "dispatch_hop delta_hop_mean_ns={:.1} delta_response_ns_per_call={:.1} delta_cpu_ns_per_call={:.1}",
        pooled.scheduling_mean_ns - direct.scheduling_mean_ns,
        pooled.response_mean_ns - direct.response_mean_ns,
        pooled.cpu_ns_per_call - direct.cpu_ns_per_call,
    );
    assert!(
        direct.scheduling_mean_ns < pooled.scheduling_mean_ns,
        "caller dispatch removes the queueing term: worker mean {} ns, caller mean {} ns",
        pooled.scheduling_mean_ns,
        direct.scheduling_mean_ns
    );
}
