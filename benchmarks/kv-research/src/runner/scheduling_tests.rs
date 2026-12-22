//! E4: `scheduling_ns` measures the client-side term between admitting a call
//! and the engine seeing it. The worker pool pays a thread hand-off per call;
//! the direct pool (one in-flight call on the caller's own thread) removes the
//! hop. These tests fix both facts deterministically: a gated backend keeps
//! the single worker busy while the second call queues behind it, and the
//! direct arm records which thread ran the call.

use super::*;
use crate::backend::BackendInfo;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

/// A synchronous backend whose first `get` blocks until the test releases it
/// and that records the thread of every call. The blocking call mirrors the
/// real adapters, which complete inside the calling thread.
struct GatedBackend {
    info: BackendInfo,
    on_caller: bool,
    block_first: bool,
    started: AtomicUsize,
    gate: Mutex<(bool,)>,
    cond: Condvar,
    threads: Arc<Mutex<Vec<String>>>,
}

impl GatedBackend {
    fn new(on_caller: bool, block_first: bool) -> Self {
        Self {
            info: BackendInfo {
                name: "scheduling-test".to_owned(),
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
            block_first,
            started: AtomicUsize::new(0),
            gate: Mutex::new((false,)),
            cond: Condvar::new(),
            threads: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn release(&self) {
        let mut guard = self.gate.lock().expect("the gate mutex is unpoisoned");
        guard.0 = true;
        self.cond.notify_all();
    }
}

impl KvBackend for GatedBackend {
    fn info(&self) -> BackendInfo {
        self.info.clone()
    }

    fn dispatches_on_caller(&self) -> bool {
        self.on_caller
    }

    async fn get(&self, _key: &[u8]) -> BackendResult<Option<Bytes>> {
        self.threads
            .lock()
            .expect("the thread log is unpoisoned")
            .push(
                std::thread::current()
                    .name()
                    .unwrap_or("unnamed")
                    .to_owned(),
            );
        let call = self.started.fetch_add(1, Ordering::AcqRel) + 1;
        if self.block_first && call == 1 {
            let mut guard = self.gate.lock().expect("the gate mutex is unpoisoned");
            while !guard.0 {
                guard = self.cond.wait(guard).expect("the gate mutex is unpoisoned");
            }
        }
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

fn test_config(caller_dispatch: bool, mode: ExecutionMode) -> RunConfig {
    let mut config: RunConfig = serde_json::from_str(include_str!("../../example.json"))
        .expect("the example configuration parses");
    config.execution.mode = mode;
    config.execution.concurrency = 1;
    config.execution.queue_capacity = 2;
    config.execution.caller_dispatch = caller_dispatch;
    config.execution.request_timeout_ms = 60_000;
    config
}

fn read_work() -> WorkItem {
    WorkItem {
        operation: OperationKind::Read,
        keys: vec![0],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_pool_scheduling_ns_captures_the_queue_hop() {
    let backend = Arc::new(GatedBackend::new(false, true));
    let config = test_config(false, ExecutionMode::OpenLoop);
    let oracle = Arc::new(KeyOracle::new(false, 0, false).expect("an untracked oracle"));
    let origin = Instant::now();
    let deadline = origin + Duration::from_secs(3_600);
    let recorder = Arc::new(crate::thread_cpu::ThreadCpuRecorder::default());
    let mut pool = WorkerPool::new(&backend, &config, &[7; 16], origin, &oracle, &recorder)
        .expect("the pool opens");
    let scheduled_first = duration_ns(origin.elapsed());
    pool.try_dispatch(
        read_work(),
        "measurement",
        scheduled_first,
        deadline,
        false,
        None,
    )
    .expect("the first call admits");
    tokio::time::timeout(Duration::from_secs(120), async {
        while backend.started.load(Ordering::Acquire) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the worker reaches the gated call");
    assert_eq!(
        backend.started.load(Ordering::Acquire),
        1,
        "the worker reached the gated call"
    );
    let scheduled_second = duration_ns(origin.elapsed());
    pool.try_dispatch(
        read_work(),
        "measurement",
        scheduled_second,
        deadline,
        false,
        None,
    )
    .expect("the queued call admits");
    // The worker stays blocked on the gate while the second call waits in its
    // channel, so the queued call's scheduling term spans the block.
    tokio::time::sleep(Duration::from_millis(50)).await;
    backend.release();
    let first = pool.receive().await.expect("the first call completes");
    let second = pool.receive().await.expect("the queued call completes");
    pool.shutdown(true);
    assert!(
        second.sample.scheduling_ns >= 40_000_000,
        "the queued call waited for the busy worker: {} ns",
        second.sample.scheduling_ns
    );
    assert!(
        first.sample.scheduling_ns < second.sample.scheduling_ns,
        "the idle worker handed off faster: {} vs {} ns",
        first.sample.scheduling_ns,
        second.sample.scheduling_ns
    );
    for sample in [&first.sample, &second.sample] {
        assert!(
            sample.dispatch_observed,
            "every executed call reports its dispatch"
        );
        assert_eq!(
            sample.scheduling_ns,
            sample.dispatched_ns.saturating_sub(sample.scheduled_ns),
            "scheduling_ns is dispatched minus scheduled"
        );
    }
    let threads = backend
        .threads
        .lock()
        .expect("the thread log is unpoisoned")
        .clone();
    assert_eq!(threads.len(), 2);
    assert!(
        threads
            .iter()
            .all(|name| name.starts_with("kv-research-worker-")),
        "the worker pool runs calls on its workers: {threads:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_pool_runs_the_call_on_the_caller_thread() {
    let backend = Arc::new(GatedBackend::new(true, false));
    let config = test_config(true, ExecutionMode::ClosedLoop);
    let oracle = Arc::new(KeyOracle::new(false, 0, false).expect("an untracked oracle"));
    let origin = Instant::now();
    let deadline = origin + Duration::from_secs(3_600);
    let recorder = Arc::new(crate::thread_cpu::ThreadCpuRecorder::default());
    let mut pool = WorkerPool::new(&backend, &config, &[7; 16], origin, &oracle, &recorder)
        .expect("the pool opens");
    assert!(
        pool.is_direct(),
        "a single-flight shard dispatches on its caller"
    );
    let scheduled = duration_ns(origin.elapsed());
    pool.try_dispatch(read_work(), "measurement", scheduled, deadline, false, None)
        .expect("the call admits");
    // The direct pool executes the call at `receive`, so a known delay between
    // admission and execution must appear in the scheduling term.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let completion = pool.receive().await.expect("the call completes");
    pool.shutdown(true);
    let sample = &completion.sample;
    assert!(
        sample.dispatch_observed,
        "the direct call reports its dispatch"
    );
    assert_eq!(
        sample.scheduling_ns,
        sample.dispatched_ns.saturating_sub(sample.scheduled_ns),
        "scheduling_ns is dispatched minus scheduled"
    );
    assert_eq!(
        sample.scheduled_ns, scheduled,
        "the row keeps the admission clock"
    );
    assert!(
        sample.scheduling_ns >= 20_000_000,
        "the row counts the delay from admission to execution: {} ns",
        sample.scheduling_ns
    );
    let threads = backend
        .threads
        .lock()
        .expect("the thread log is unpoisoned")
        .clone();
    assert_eq!(threads.len(), 1);
    assert!(
        !threads[0].starts_with("kv-research-worker-"),
        "the direct pool never wakes a worker: {}",
        threads[0]
    );
}
