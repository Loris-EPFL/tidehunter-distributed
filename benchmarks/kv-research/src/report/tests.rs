/// Auxiliary primitive-cost check, not a store-throughput benchmark. All five
/// successful-call counter updates and three labelled histogram observations
/// match offered()/record(); raw output and private accumulators are excluded.
#[test]
#[ignore = "explicit local release-mode accounting measurement"]
fn client_metric_handle_cost() {
    for clients in [1, 2, 4] {
        for shared in [false, true] {
            let guard =
                tempfile::TempDir::with_prefix(format!("kv-client-metrics-{clients}-{shared}-"))
                    .expect("test tree");
            let root = guard.path().to_path_buf();
            let mut parents = (0..if shared { 1 } else { clients })
                .map(|index| {
                    Reporter::create(
                        &root.join(index.to_string()),
                        Registry::new(),
                        "test".into(),
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            let clients = (0..clients)
                .map(|index| parents[if shared { 0 } else { index }].fork_client())
                .collect::<Vec<_>>();
            let count = clients.len();
            let barrier = std::sync::Barrier::new(count + 1);
            let elapsed = std::thread::scope(|scope| {
                let mut threads = Vec::with_capacity(count);
                for mut client in clients {
                    let barrier = &barrier;
                    threads.push(scope.spawn(move || {
                        barrier.wait();
                        for _ in 0..200_000 / count {
                            client.offered("measurement", "read", 1);
                            let labels = ["test", "read", "success", "measurement"];
                            client.completed.with_label_values(&labels).inc();
                            client.succeeded.with_label_values(&labels).inc();
                            client.keys_completed.with_label_values(&labels).inc();
                            client
                                .response_latency
                                .with_label_values(&labels)
                                .observe(0.000_002);
                            client
                                .api_latency
                                .with_label_values(&labels)
                                .observe(0.000_001);
                            client
                                .scheduling_delay
                                .with_label_values(&labels)
                                .observe(0.000_001);
                        }
                    }));
                }
                let started = Instant::now();
                barrier.wait();
                for thread in threads {
                    thread.join().unwrap();
                }
                started.elapsed()
            });
            println!(
                "client_metric_handle_cost clients={count} shared={shared} aggregate_ns_per_call={:.3}",
                elapsed.as_nanos() as f64 / 200_000.0
            );
            for parent in &mut parents {
                parent.samples.take();
                parent
                    .sample_writer
                    .take()
                    .unwrap()
                    .join()
                    .unwrap()
                    .unwrap();
            }
        }
    }
}

#[tokio::test]
async fn client_reports_merge_counts_distributions_and_all_raw_rows_once() {
    let guard = tempfile::TempDir::with_prefix("kv-research-client-report-").expect("test tree");
    let path = guard.path().to_path_buf();
    let mut parent = Reporter::create(&path, Registry::new(), "test".into()).unwrap();
    for (index, latency) in [3, 255].into_iter().enumerate() {
        let mut client = parent.fork_client();
        let WriterMessage::Row(mut sample) = row("success") else {
            unreachable!()
        };
        sample.api_ns = latency;
        sample.response_ns = latency + 1;
        client.offered("measurement", "read", 1);
        client.record(sample).await.unwrap();
        assert_eq!(parent.totals().0, index as u64);
        parent.merge_client(client);
    }
    assert_eq!(parent.totals().0, 2);
    assert_eq!(parent.totals().1, 2);
    assert_eq!(parent.totals().6, 2);
    let summary = parent.distribution_summaries();
    assert_eq!(summary["measurement.read.api.success"]["count"], 2);
    assert_eq!(summary["measurement.read.api.success"]["min_ns"], 3);
    assert_eq!(summary["measurement.read.api.success"]["max_ns"], 255);
    assert_eq!(parent.realized_mix()["measurement.read"]["offered"], 2);
    assert_eq!(parent.realized_mix()["measurement.read"]["fraction"], 1.0);
    let receiver = parent.stall_sample_writer_for_test();
    assert_eq!(
        std::fs::read_to_string(path.join("samples.csv.tmp"))
            .unwrap()
            .lines()
            .count(),
        3
    );
    drop(receiver);
    drop(parent);
}

use super::*;

/// The label-set cache must keep the exact metric names, labels and values of a
/// direct labelled lookup, and add no child that the recording path never used.
#[tokio::test]
async fn completion_label_handles_reuse_one_child_per_label_set() {
    let guard = tempfile::TempDir::with_prefix("kv-research-handles-").expect("test tree");
    let path = guard.path().to_path_buf();
    let registry = Registry::new();
    let mut reporter = Reporter::create(&path, registry.clone(), "test".into()).unwrap();
    for _ in 0..3 {
        let WriterMessage::Row(sample) = row("success") else {
            unreachable!()
        };
        reporter.record(sample).await.unwrap();
    }
    assert_eq!(
        reporter.handles.len(),
        1,
        "one label set must own one entry"
    );
    let families = registry.gather();
    let counter_of = |name: &str| {
        families
            .iter()
            .find(|family| family.name() == name)
            .and_then(|family| {
                family
                    .get_metric()
                    .iter()
                    .find(|metric| {
                        metric
                            .get_label()
                            .iter()
                            .any(|label| label.name() == "outcome" && label.value() == "success")
                    })
                    .map(|metric| metric.get_counter().value())
            })
    };
    assert_eq!(
        counter_of("kv_comparison_completed_total"),
        Some(3.0),
        "every recorded completion must reach the completed counter"
    );
    assert_eq!(
        counter_of("kv_comparison_succeeded_total"),
        Some(3.0),
        "every successful completion must reach the succeeded counter"
    );
    assert!(
        counter_of("kv_comparison_timeout_total").is_none(),
        "a success label set must not create a timeout child"
    );
    assert!(
        counter_of("kv_comparison_error_total").is_none(),
        "a success label set must not create an error child"
    );
}

#[test]
fn latency_summary_is_bounded_and_uses_bucket_upper_bounds() {
    let mut summary = LatencyAccumulator::default();
    for value in [100, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10] {
        summary.observe(value);
    }
    let summary = summary.summary();
    assert_eq!(summary.count, 11);
    assert_eq!(summary.p50_upper_bound_ns, Some(6));
    assert_eq!(summary.max_ns, Some(100));
    let mut exact = LatencyAccumulator::default();
    exact.observe(3);
    assert_eq!(exact.quantile_upper_bound(99, 100), Some(3));
}

#[test]
fn latency_quantile_is_within_one_percent_above_the_value() {
    for value in [
        1_u64,
        255,
        256,
        1_000,
        49_999,
        1_000_000,
        3_000_000_001,
        u64::MAX,
    ] {
        let mut one = LatencyAccumulator::default();
        one.observe(value);
        let upper = one.quantile_upper_bound(50, 100).unwrap();
        assert!(
            upper >= value && upper - value <= value / 100,
            "{value} -> {upper}"
        );
    }
    // A merge keeps buckets that only the other side has.
    let mut low = LatencyAccumulator::default();
    low.observe(10);
    let mut high = LatencyAccumulator::default();
    high.observe(1_000_000);
    low.merge(high);
    assert!(low.quantile_upper_bound(99, 100).unwrap() >= 1_000_000);
}

#[tokio::test]
async fn stream_tails_and_outcomes_are_not_pooled_and_rejections_have_no_api_tail() {
    let guard = tempfile::TempDir::with_prefix("kv-research-tail-").expect("test tree");
    let path = guard.path().to_path_buf();
    let mut reporter = Reporter::create(&path, Registry::new(), "test".into()).unwrap();
    for (stream, operation, outcome, latency) in [
        (Stream::Read, "read", "success", 3),
        (Stream::Put, "put", "success", 255),
        (Stream::Read, "read", "timeout", 1023),
    ] {
        let WriterMessage::Row(mut sample) = row(outcome) else {
            unreachable!()
        };
        sample.stream = Some(stream);
        sample.operation = operation;
        sample.api_ns = latency;
        sample.completed_ns = sample.dispatched_ns + latency;
        sample.response_ns = sample.completed_ns;
        sample.released_ns = sample.completed_ns;
        reporter.offered("measurement", operation, 1);
        reporter.record(sample).await.unwrap();
    }
    let WriterMessage::Row(mut rejected) = row("rejected") else {
        unreachable!()
    };
    rejected.stream = Some(Stream::Read);
    rejected.dispatch_observed = false;
    rejected.dispatched_ns = 0;
    rejected.api_ns = 0;
    rejected.scheduling_ns = 0;
    reporter.offered("measurement", "read", 1);
    reporter.rejected(rejected).await.unwrap();
    let summary = reporter.distribution_summaries();
    for (key, expected) in [
        ("measurement.read.read.api.success", 3),
        ("measurement.put.put.api.success", 255),
        ("measurement.read.read.api.timeout", 1023),
    ] {
        assert_eq!(summary[key]["count"], 1);
        assert_eq!(summary[key]["p99_upper_bound_ns"], expected);
        assert_eq!(summary[key]["p999_upper_bound_ns"], expected);
    }
    assert!(summary.get("measurement.read.read.api.rejected").is_none());
    assert!(summary.get("measurement.read.api.success").is_none());
    // Finish the writer here so no queue or thread outlives the fixture.
    reporter.samples.take();
    reporter
        .sample_writer
        .take()
        .unwrap()
        .join()
        .unwrap()
        .unwrap();
}

#[test]
fn csv_fields_escape_commas_and_quotes() {
    assert_eq!(csv("a,\"b"), "\"a,\"\"b\"");
    assert_eq!(csv("plain"), "plain");
    assert_eq!(csv("a\rb"), "\"a\rb\"");
    assert_eq!(csv("a\nb"), "\"a\nb\"");
    assert!(matches!(csv("plain"), Cow::Borrowed("plain")));
    assert!(matches!(csv("a,b"), Cow::Owned(_)));
}

fn row(outcome: &'static str) -> WriterMessage {
    WriterMessage::Row(Sample {
        stream: None,
        phase: "measurement",
        operation: "read",
        outcome,
        caller_sample_id: None,
        scheduled_ns: 0,
        dispatched_ns: 1,
        dispatch_observed: true,
        completed_ns: 5,
        api_ns: 4,
        response_ns: 5,
        scheduling_ns: 1,
        released_ns: 9,
        logical_keys: 1,
        bytes: 0,
        error_kind: Cow::Borrowed(""),
    })
}

// The runtime has one thread. A blocking send would park it, the drain task below could
// never run, and this test would hang; an awaiting send lets the drain task free capacity.
#[tokio::test(flavor = "current_thread")]
async fn full_queue_suspends_only_the_sender_and_loses_no_sample() {
    let (sender, mut receiver) = mpsc::channel::<WriterMessage>(1);
    assert!(send_bounded(&sender, row("first")).await.delivered);
    let drain = async {
        tokio::task::yield_now().await;
        let mut outcomes = Vec::new();
        for _ in 0..2 {
            match receiver.recv().await {
                Some(WriterMessage::Row(sample)) => outcomes.push(sample.outcome),
                _ => break,
            }
        }
        outcomes
    };
    let (admission, outcomes) = tokio::join!(send_bounded(&sender, row("second")), drain);
    assert!(admission.delivered);
    assert!(admission.stalled_ns.is_some());
    assert_eq!(outcomes, ["first", "second"]);
}

#[tokio::test]
async fn stopped_writer_is_reported_not_delivered() {
    let (sender, receiver) = mpsc::channel::<WriterMessage>(1);
    drop(receiver);
    let admission = send_bounded(&sender, row("lost")).await;
    assert!(!admission.delivered);
    assert!(admission.stalled_ns.is_none());
}

#[test]
fn sample_row_keeps_release_clock_and_empty_replay_identity() {
    let WriterMessage::Row(sample) = row("success") else {
        unreachable!("row builds a sample message");
    };
    let mut line = Vec::new();
    write_sample_row(&mut line, &sample).unwrap();
    assert_eq!(
        String::from_utf8(line).unwrap(),
        "measurement,read,success,0,1,true,5,4,5,1,1,0,,,9,,,,,,,,,\n"
    );
}

fn timed_sample(phase: &'static str, outcome: &'static str, api_ns: u64) -> Sample {
    Sample {
        stream: None,
        phase,
        operation: "read",
        outcome,
        caller_sample_id: None,
        scheduled_ns: 0,
        dispatched_ns: if api_ns > 0 { 1 } else { 0 },
        dispatch_observed: api_ns > 0,
        completed_ns: 0,
        api_ns,
        response_ns: api_ns,
        scheduling_ns: 1,
        released_ns: 0,
        logical_keys: 1,
        bytes: 0,
        error_kind: Cow::Borrowed(""),
    }
}

fn observe_second(trace: &mut RateTrace, second: u64, count: u64, api_ns: u64) {
    for index in 0..count {
        let mut sample = timed_sample("measurement", "success", api_ns);
        sample.completed_ns = 1_000_000 + second * 1_000_000_000 + index * 1_000_000;
        trace.observe_completion(&sample);
    }
}

#[test]
fn rate_trace_buckets_completions_and_reports_a_steady_window() {
    let mut trace = RateTrace::new(1_000_000, 4);
    observe_second(&mut trace, 0, 10, 900);
    observe_second(&mut trace, 1, 10, 1_100);
    observe_second(&mut trace, 2, 11, 1_000);
    observe_second(&mut trace, 3, 11, 1_000);
    let steady = trace
        .steady_state()
        .expect("a four-second window has a verdict");
    assert_eq!(steady["first_half_completions"], 20);
    assert_eq!(steady["second_half_completions"], 22);
    assert_eq!(steady["first_half_rate_per_second"], 10.0);
    assert_eq!(steady["second_half_rate_per_second"], 11.0);
    assert_eq!(
        steady["per_second_completions"],
        serde_json::json!([10, 10, 11, 11])
    );
    assert_eq!(steady["steady"], true);
    let rows = trace.rows();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].completed, 10);
    assert_eq!(rows[2].completed, 11);
    assert!(
        rows[0].api_p50_ns.is_some_and(|value| value >= 900),
        "a per-second API p50 must reflect the observed calls"
    );
    assert!(
        rows[3].response_p99_ns.is_some(),
        "a per-second response p99 must reflect the observed calls"
    );
}

#[test]
fn rate_trace_labels_a_drifting_window_not_steady() {
    let mut trace = RateTrace::new(0, 4);
    observe_second(&mut trace, 0, 10, 1_000);
    observe_second(&mut trace, 1, 10, 1_000);
    observe_second(&mut trace, 2, 20, 1_000);
    observe_second(&mut trace, 3, 20, 1_000);
    let steady = trace.steady_state().unwrap();
    assert_eq!(steady["steady"], false);
    assert_eq!(
        steady["reasons"],
        serde_json::json!(["half_rate_ratio_exceeds_20_percent"])
    );
    // A completion after the window is drain evidence: it has a row but no half.
    let mut sample = timed_sample("measurement", "success", 1_000);
    sample.completed_ns = 5_000_000_000;
    trace.observe_completion(&sample);
    let steady = trace.steady_state().unwrap();
    assert_eq!(steady["drain_completions"], 1);
    assert_eq!(steady["second_half_completions"], 40);
    // Rows cover every second through the drain completion, so an empty second
    // 4 is a zero row rather than a missing one.
    let rows = trace.rows();
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[4].completed, 0);
    assert_eq!(rows[5].completed, 1);
}

#[test]
fn rate_trace_excludes_other_phases_and_bounds_its_retention() {
    let mut trace = RateTrace::new(0, 2);
    let mut warmup = timed_sample("warmup", "success", 1_000);
    warmup.completed_ns = 500_000;
    trace.observe_completion(&warmup);
    assert!(
        trace.buckets.is_empty(),
        "a warm-up call must not enter the trace"
    );
    let mut late = timed_sample("measurement", "success", 1_000);
    late.completed_ns = RATE_TRACE_MAX_SECONDS * 1_000_000_000;
    trace.observe_completion(&late);
    assert!(trace.truncated);
    assert!(trace.buckets.is_empty());
    let steady = trace.steady_state().unwrap();
    assert_eq!(steady["steady"], false);
    assert_eq!(
        steady["reasons"],
        serde_json::json!([
            "second_half_without_completions",
            "first_half_without_completions",
            "per_second_trace_truncated"
        ])
    );
    // A count-bound trace keeps its rows but has no half-rate verdict.
    let mut count_bound = RateTrace::new(0, 0);
    observe_second(&mut count_bound, 0, 3, 1_000);
    assert!(count_bound.steady_state().is_none());
    assert_eq!(count_bound.rows().len(), 1);
}

fn observe_reporter_second(reporter: &mut Reporter, second: u64, count: u64, api_ns: u64) {
    for index in 0..count {
        let mut sample = timed_sample("measurement", "success", api_ns);
        sample.completed_ns = second * 1_000_000_000 + index * 1_000_000;
        reporter.record_metrics(&sample);
    }
}

#[tokio::test]
async fn reporter_merges_client_traces_and_writes_the_rate_trace_artifact() {
    let guard = tempfile::TempDir::with_prefix("kv-research-trace-").expect("test tree");
    let root = guard.path().to_path_buf();
    let mut reporter = Reporter::create(&root, Registry::new(), "test".into()).unwrap();
    let mut client = reporter.fork_client();
    client.begin_rate_trace(0, 2);
    observe_reporter_second(&mut client, 0, 4, 1_000);
    observe_reporter_second(&mut client, 1, 4, 1_000);
    reporter.merge_client(client);
    assert_eq!(
        reporter.steady_state().unwrap()["first_half_completions"],
        4,
        "a client trace must reach the parent"
    );
    let summary = RunSummary {
        status: "completed".to_owned(),
        durability: serde_json::json!({}),
        started_unix_seconds: 0.0,
        finished_unix_seconds: 1.0,
        backend: BackendInfo {
            name: "test".into(),
            server_version: String::new(),
            client_version: String::new(),
            acknowledgement: String::new(),
            consistency: String::new(),
            replication_factor: 1,
            measurement_boundary: String::new(),
            get_many_strategy: String::new(),
            batch_atomicity: crate::backend::BatchAtomicity::CrashRecovery,
            topology: serde_json::json!({}),
            configuration: serde_json::json!({}),
        },
        execution: serde_json::json!({}),
        phase_counts: serde_json::json!({}),
        relocation_fuel: None,
        oracle_presence: None,
        distributions: serde_json::json!({}),
        steady_state: reporter.steady_state(),
        limitations: Vec::new(),
    };
    reporter
        .finish(&summary, false, &serde_json::json!({}))
        .unwrap();
    let trace = std::fs::read_to_string(root.join("rate-trace.csv")).unwrap();
    let mut lines = trace.lines();
    assert_eq!(lines.next(), Some(RATE_TRACE_HEADER));
    let rows: Vec<_> = lines.collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].split(',').next(), Some("0"));
    assert_eq!(rows[0].split(',').nth(5), Some("4"));
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["rate_trace"]["path"], "rate-trace.csv");
    assert_eq!(manifest["rate_trace"]["truncated"], false);
}
