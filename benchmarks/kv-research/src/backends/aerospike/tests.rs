use super::*;

fn options() -> Options {
    Options::parse(
        &json!({"nodes": ["10.0.0.1:3000", "10.0.0.2:3000", "10.0.0.3:3000"],
        "namespace": "kv", "required_replication_factor": 1, "request_timeout_ms": 10_000}),
    )
    .unwrap()
}

fn node() -> NodeInfo {
    NodeInfo {
        build: SERVER_VERSION.into(),
        edition: "Aerospike Community Edition".into(),
        statistics: "cluster_size=3;cluster_key=AB12;uptime=1".into(),
        namespace: "ns_cluster_size=3;effective_replication_factor=1".into(),
        namespace_config: "replication-factor=1;storage-engine=device;strong-consistency=false"
            .into(),
        service_config: "service-threads=80".into(),
    }
}

#[test]
fn a_node_as_planned_is_admitted() {
    assert_eq!(admit(&node(), &options()).unwrap(), "AB12");
}

#[test]
fn a_node_that_differs_is_refused() {
    type Change = fn(&mut NodeInfo);
    let differences: [(&str, Change); 6] = [
        ("build", |n| n.build = "8.1.2.6".into()),
        ("edition", |n| {
            n.edition = "Aerospike Enterprise Edition".into()
        }),
        ("split cluster", |n| {
            n.statistics = "cluster_size=2;cluster_key=AB12".into()
        }),
        ("two copies", |n| {
            n.namespace = "ns_cluster_size=3;effective_replication_factor=2".into()
        }),
        ("memory storage", |n| {
            n.namespace_config =
                "replication-factor=1;storage-engine=memory;strong-consistency=false".into()
        }),
        ("missing setting", |n| {
            n.namespace_config = "replication-factor=1".into()
        }),
    ];
    for (name, change) in differences {
        let mut changed = node();
        change(&mut changed);
        assert!(admit(&changed, &options()).is_err(), "{name} was admitted");
    }
}

#[test]
fn only_key_not_found_reads_as_absent() {
    let key = Key::new("kv", SET, Value::Blob(vec![1; 32])).unwrap();
    // No answer for the row: the batch must fail, not report a missing key.
    let unanswered = client::BatchRecord::new(key, false);
    assert!(read_row(unanswered).is_err());
}

#[test]
fn a_record_without_a_blob_value_is_refused() {
    assert!(value_of(IndexMap::new()).is_err());
    let text = IndexMap::from_iter([(BIN.to_owned(), Value::String("x".into()))]);
    assert!(value_of(text).is_err());
    let blob = IndexMap::from_iter([(BIN.to_owned(), Value::Blob(vec![7, 8]))]);
    assert_eq!(value_of(blob).unwrap().as_ref(), [7, 8]);
}

#[test]
fn a_timed_out_row_stays_a_timeout() {
    let error = row_error(Some(ResultCode::Timeout), None);
    let kind = error.downcast_ref::<io::Error>().map(io::Error::kind);
    assert_eq!(kind, Some(io::ErrorKind::TimedOut));
}

#[tokio::test]
async fn the_open_retries_and_gives_up_after_its_wait() {
    let mut tries = 0;
    let (value, attempts) = within(Duration::from_secs(5), Duration::ZERO, || {
        tries += 1;
        let ok = tries == 3;
        async move { ok.then_some(7).ok_or_else(|| invalid("not yet")) }
    })
    .await
    .unwrap();
    assert_eq!((value, attempts), (7, 3));

    let error = within(Duration::ZERO, Duration::ZERO, || async {
        Err::<(), _>(invalid("refused"))
    })
    .await
    .unwrap_err();
    assert!(error.to_string().contains("after 1 attempts"), "{error}");
    assert!(error.to_string().contains("refused"), "{error}");
}

#[test]
fn options_refuse_a_second_copy_and_repeated_nodes() {
    let base = |nodes: serde_json::Value, factor: u64| {
        validate_options(&json!({"nodes": nodes, "namespace": "kv",
            "required_replication_factor": factor, "request_timeout_ms": 1}))
    };
    assert!(base(json!(["a:3000"]), 1).is_ok());
    assert!(base(json!(["a:3000"]), 2).is_err());
    assert!(base(json!(["a:3000", "a:3000"]), 1).is_err());
    assert!(base(json!(["a"]), 1).is_err());
}
