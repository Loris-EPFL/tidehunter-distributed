use super::*;
use tidehunter::distributed::nvmeof::live_storage::archive_shard_nqn;

fn scope_prefix(database: [u8; 16], partition: u32) -> String {
    format!(
        "nqn.2026-01.local.tidehunter:{}",
        tidehunter::distributed::tcp::host::identity::subsystem_scope(&database, partition)
    )
}

#[test]
fn local_file_qualification_persists_and_recovers_real_frames() {
    let guard = tempfile::TempDir::with_prefix("live-file-qualification-").expect("test tree");
    let root = guard.path().to_path_buf();
    let input = root.join("input.json");
    fs::write(
        &input,
        serde_json::to_vec(&serde_json::json!({
            "coordinator_path": root.join("stream"),
            "namespace": [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],
            "expected_route": "local_file",
            "durability_tier": "synchronous",
            "value_bytes": 256
        }))
        .unwrap(),
    )
    .unwrap();
    let output = root.join("result");
    run(&input, &output).unwrap();
    let proof: serde_json::Value =
        serde_json::from_slice(&fs::read(output.join("qualification.json")).unwrap()).unwrap();
    assert_eq!(proof["kind"], "live_nvmeof_file_component_qualification");
    assert_eq!(proof["frame_count"], 3);
    assert_eq!(proof["owner_validate_persist_retry_recovery"], true);
}

#[test]
fn qualification_requires_explicit_valid_tier() {
    let base = serde_json::json!({
        "coordinator_path": "/unused",
        "namespace": vec![1; 16],
        "expected_route": "local_file",
        "value_bytes": 256
    });
    assert!(serde_json::from_value::<Input>(base.clone()).is_err());
    for tier in ["native", "synchronous", "invalid"] {
        let mut value = base.clone();
        value["durability_tier"] = serde_json::json!(tier);
        let input: Input = serde_json::from_value(value).unwrap();
        assert_eq!(validate_tier(&input).is_ok(), tier != "invalid");
    }
}

#[test]
fn qualification_rejects_fixture_fences_and_unverified_routes() {
    let mut sample = serde_json::json!({
        "route_evidence_dropped": 0, "fence_evidence_dropped": 0,
        "routes": [{
            "transport":"rdma", "address":"10.0.0.2", "service":4420,
            "namespace_identity":{"namespace_path":"/dev/nvme0n1",
                "nqn":"nqn.2026-01.test:wal", "nsid":1, "bytes":4096,
                "controller_instance":0, "block_size":4096, "uuid":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],
                "controller":{"queue_count":2, "sqsize":31, "sysfs_device":22, "sysfs_inode":9}}
        }],
        "fences":[{"partition":0,"authority_epoch":2,
            "target":{"fixture_only":false,"fence_count":1,
                "write_protect_successes":1,"errors":0}}]
    });
    assert!(verify_routes(&sample, "rdma").is_ok());
    assert!(verify_routes(&sample, "tcp").is_err());
    assert!(verify_fences(&sample, &[0]).is_ok());
    sample["fences"][0]["target"]["fixture_only"] = serde_json::json!(true);
    assert!(verify_fences(&sample, &[0]).is_err());
    sample["fences"][0]["target"]["fixture_only"] = serde_json::json!(false);
    sample["fences"][0]["target"]["write_protect_successes"] = serde_json::json!(0);
    assert!(verify_fences(&sample, &[0]).is_err());
    sample["fences"][0]["target"]["write_protect_successes"] = serde_json::json!(1);
    sample["fences"][0]["target"]["fence_count"] = serde_json::json!(0);
    assert!(verify_fences(&sample, &[0]).is_err());
    sample["fences"][0]["target"]["fence_count"] = serde_json::json!(1);
    assert!(verify_fences(&sample, &[0]).is_ok());
    sample["route_evidence_dropped"] = serde_json::json!(1);
    assert!(verify_routes(&sample, "rdma").is_err());
    sample["route_evidence_dropped"] = serde_json::json!(0);
    let record = sample["routes"][0]["namespace_identity"]["controller"].clone();
    for key in ["queue_count", "sqsize", "sysfs_device", "sysfs_inode"] {
        for bad in [serde_json::json!(0), serde_json::Value::Null] {
            let mut broken = sample.clone();
            broken["routes"][0]["namespace_identity"]["controller"][key] = bad;
            assert!(verify_routes(&broken, "rdma").is_err(), "{key} accepted");
        }
        let mut missing = sample.clone();
        missing["routes"][0]["namespace_identity"]["controller"]
            .as_object_mut()
            .unwrap()
            .remove(key);
        assert!(verify_routes(&missing, "rdma").is_err(), "{key} optional");
    }
    sample["routes"][0]["namespace_identity"]["controller"] = serde_json::Value::Null;
    assert!(verify_routes(&sample, "rdma").is_err());
    sample["routes"][0]["namespace_identity"]["controller"] = record;
    assert!(verify_routes(&sample, "rdma").is_ok());
}

#[test]
fn progress_events_carry_elapsed_time_and_detail() {
    let guard = tempfile::TempDir::with_prefix("live-qualification-progress-").expect("test tree");
    let root = guard.path().to_path_buf();
    let mut progress = QualificationProgress {
        directory: root.clone(),
        file_name: "progress.json",
        started: Instant::now(),
        events: Vec::new(),
    };
    progress.mark_value("phase", None);
    progress.record(
        "phase_writes",
        None,
        serde_json::json!({ "writes_acknowledged": 8 }),
    );
    let document: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("progress.json")).unwrap()).unwrap();
    let events = document["events"].as_array().unwrap();
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| event["elapsed_ms"].is_u64()));
    assert!(events[0]["detail"].is_null());
    assert_eq!(events[1]["phase"], "phase_writes");
    assert_eq!(events[1]["detail"]["writes_acknowledged"], 8);
}

#[test]
fn adoption_window_counts_only_the_child_initiator_controller() {
    let window = AdoptionWindow {
        nqns: ["nqn.2026-01.test:sub".to_string()].into(),
        host_nqns: ["nqn.2026-01.test:p0-host".to_string()].into(),
        services: ["addr 127.0.0.1:4420".to_string()].into(),
        instances: ["nvme3".to_string()].into(),
    };
    assert!(
        window.is_churn(
            "nvmet: Created nvm controller 2 for subsystem nqn.2026-01.test:sub for NQN nqn.2026-01.test:p0-host"
        ),
        "the target-side create of the child's initiator is churn"
    );
    assert!(
        window.is_churn(r#"nvme nvme3: new ctrl: NQN "nqn.2026-01.test:sub", addr 127.0.0.1:4420"#),
        "a public host connect of the child's subsystem is churn"
    );
    assert!(
        window.is_churn(r#"nvme nvme3: Removing ctrl: NQN "nqn.2026-01.test:sub""#),
        "removing the child's public controller is churn"
    );
    assert!(
        !window.is_churn(
            "nvmet: Created nvm controller 3 for subsystem nqn.2026-01.test:sub for NQN nqn.2026-01.test:commission"
        ),
        "the owner's commissioning controller uses another host NQN"
    );
    assert!(
        !window
            .is_churn(r#"nvme nvme7: new ctrl: NQN "nqn.2026-01.test:sub", addr 127.0.0.1:4421"#),
        "the owner's commissioning controller uses another service"
    );
    assert!(
        !window.is_churn(r#"nvme nvme7: Removing ctrl: NQN "nqn.2026-01.test:sub""#),
        "the owner's commissioning controller uses another host instance"
    );
    assert!(
        !window.is_churn(r#"nvme nvme3: Removing ctrl: NQN "nqn.2026-01.test:other""#),
        "another subsystem's churn is not the child's"
    );
}

#[test]
fn controller_loss_is_opt_in_and_never_implicit() {
    let base = serde_json::json!({
        "coordinator_path": "/unused",
        "namespace": vec![1; 16],
        "expected_route": "tcp",
        "durability_tier": "native",
        "value_bytes": 256
    });
    let input: Input = serde_json::from_value(base.clone()).unwrap();
    assert!(
        !input.controller_loss,
        "a caller that does not supervise the loss must not request it"
    );
    let mut enabled = base.clone();
    enabled["controller_loss"] = serde_json::json!(true);
    let input: Input = serde_json::from_value(enabled).unwrap();
    assert!(input.controller_loss, "the supervisor opts in explicitly");
    let mut unknown = base;
    unknown["controller-loss"] = serde_json::json!(true);
    assert!(
        serde_json::from_value::<Input>(unknown).is_err(),
        "an unknown key stays rejected"
    );
}

#[test]
fn controller_loss_targets_the_current_writer_route() {
    let mut sample = serde_json::json!({
        "route_evidence_dropped": 0,
        "routes": [
            {"transport": "tcp", "address": "10.0.0.2", "service": 4420, "writer": null,
             "namespace_identity": {"nqn": "nqn.2026-01.test:read", "nsid": 1,
                 "uuid": [9,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}},
            {"transport": "tcp", "address": "10.0.0.2", "service": 4420,
             "writer": {"epoch": 1, "file_index": 0},
             "namespace_identity": {"nqn": "nqn.2026-01.test:sub", "nsid": 1,
                 "uuid": [1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}},
            {"transport": "tcp", "address": "10.0.0.2", "service": 4420,
             "writer": {"epoch": 1, "file_index": 1},
             "namespace_identity": {"nqn": "nqn.2026-01.test:sub", "nsid": 2,
                 "uuid": [2,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}}
        ]
    });
    // The member transition leaves two writer routes; the newest one is the
    // member the write path opened last.
    let route = current_write_route(&sample).expect("the last writer route is current");
    assert_eq!(
        route["writer"]["file_index"], 1,
        "the post-transition member is the current one"
    );
    assert_eq!(
        route["namespace_identity"]["nsid"], 2,
        "the current route names the transitioned member"
    );
    // A read route is never a controller-loss target.
    let read_only = sample["routes"][0].clone();
    sample["routes"] = serde_json::json!([read_only]);
    assert!(
        current_write_route(&sample).is_err(),
        "a read route does not name a write controller"
    );
    // Dropped evidence breaks the append order, so the selection is refused.
    sample["routes"] = serde_json::json!([]);
    sample["route_evidence_dropped"] = serde_json::json!(1);
    assert!(
        current_write_route(&sample).is_err(),
        "dropped route evidence cannot name the current writer"
    );
}

#[test]
fn read_controller_loss_targets_the_current_read_route() {
    let read = |nqn: &str, nsid: u64| {
        serde_json::json!({
            "transport": "tcp", "address": "10.0.0.2", "service": 4420,
            "writer": null,
            "namespace_identity": {"nqn": nqn, "nsid": nsid}
        })
    };
    let mut sample = serde_json::json!({
        "route_evidence_dropped": 0,
        "routes": [
            {"transport": "tcp", "address": "10.0.0.2", "service": 4420,
             "writer": {"epoch": 1, "file_index": 0},
             "namespace_identity": {"nqn": "nqn.2026-01.test:sub", "nsid": 1}},
            read("nqn.2026-01.test:read-a", 1),
            read("nqn.2026-01.test:read-b", 2)
        ]
    });
    // A reconnect appends a route: the newest read route is the live one.
    let route = current_read_route(&sample).expect("the newest read route is current");
    assert_eq!(
        route["namespace_identity"]["nqn"], "nqn.2026-01.test:read-b",
        "the read loss targets the controller the read path opened last"
    );
    assert_eq!(
        route["namespace_identity"]["nsid"], 2,
        "the current route names the member the read path opened last"
    );
    // A writer route is never a read-loss target.
    let writer_only = sample["routes"][0].clone();
    sample["routes"] = serde_json::json!([writer_only]);
    assert!(
        current_read_route(&sample).is_err(),
        "a writer-only snapshot names no read controller"
    );
    // Dropped evidence breaks the append order, so the selection is refused.
    sample["routes"] = serde_json::json!([read("nqn.2026-01.test:read-a", 1)]);
    sample["route_evidence_dropped"] = serde_json::json!(1);
    assert!(
        current_read_route(&sample).is_err(),
        "dropped route evidence cannot name the current read controller"
    );
}

#[test]
fn a_resumed_read_route_is_proved_from_its_own_new_route() {
    let read = |nqn: &str, nsid: u64, inode: u64| {
        serde_json::json!({
            "transport": "tcp", "address": "10.0.0.2", "service": 4420,
            "writer": null,
            "namespace_identity": {"nqn": nqn, "nsid": nsid,
                "controller_instance": 7, "controller": {"sysfs_inode": inode}}
        })
    };
    let write = |nqn: &str, inode: u64| {
        serde_json::json!({
            "transport": "tcp", "address": "10.0.0.2", "service": 4420,
            "writer": {"epoch": 1, "file_index": 0},
            "namespace_identity": {"nqn": nqn, "nsid": 1,
                "controller_instance": 8, "controller": {"sysfs_inode": inode}}
        })
    };
    // Routes present before the loss, then the writer's post-loss resume on the
    // same NQN and the read path's reconnect after it.
    let mut sample = serde_json::json!({
        "route_evidence_dropped": 0,
        "routes": [read("nqn.2026-01.test:sub", 1, 11),
                   write("nqn.2026-01.test:sub", 12)]
    });
    let prior = sample["routes"]
        .as_array()
        .expect("the fixture holds routes")
        .len();
    sample["routes"]
        .as_array_mut()
        .expect("the fixture holds routes")
        .extend([
            write("nqn.2026-01.test:sub", 21),
            read("nqn.2026-01.test:sub", 1, 22),
        ]);
    let resumed =
        resumed_read_route(&sample, prior).expect("the post-loss read route proves the resume");
    assert_eq!(
        resumed["namespace_identity"]["controller"]["sysfs_inode"], 22,
        "the inode comes from the read route, not from the writer route on the same NQN"
    );
    // A writer route alone never proves that the read path resumed.
    sample["routes"] = serde_json::json!([
        read("nqn.2026-01.test:sub", 1, 11),
        write("nqn.2026-01.test:sub", 31)
    ]);
    assert!(
        resumed_read_route(&sample, 1).is_err(),
        "a writer route cannot prove the read path resumed"
    );
    // No route at or after the loss is no resume either.
    assert!(
        resumed_read_route(&sample, 2).is_err(),
        "a snapshot that lost routes before the loss cannot prove a resume"
    );
    // Dropped evidence breaks the append order, so the selection is refused.
    sample["routes"] = serde_json::json!([read("nqn.2026-01.test:sub", 1, 41)]);
    sample["route_evidence_dropped"] = serde_json::json!(1);
    assert!(
        resumed_read_route(&sample, 0).is_err(),
        "dropped route evidence cannot prove the read path resumed"
    );
}

#[test]
fn churn_after_child_excludes_async_own_creation() {
    let window = AdoptionWindow {
        nqns: ["nqn.2026-01.test:sub".to_string()].into(),
        host_nqns: ["nqn.2026-01.test:p0-host".to_string()].into(),
        services: ["addr 127.0.0.1:4420".to_string()].into(),
        instances: ["nvme1".to_string()].into(),
    };
    let child = BTreeMap::from([("nqn.2026-01.test:sub".to_string(), (1, 200))]);
    let log = "\
[ 100.0] nvme nvme1: new ctrl: NQN \"nqn.2026-01.test:sub\", addr 127.0.0.1:4420, hostnqn: nqn.2026-01.test:p0-host
[ 101.0] nvmet: Created nvm controller 1 for subsystem nqn.2026-01.test:sub for NQN nqn.2026-01.test:p0-host.
[ 102.0] nvme nvme1: Removing ctrl: NQN \"nqn.2026-01.test:sub\"";
    let (churn, removed, created) = split_churn_since(&window, 100_500_000, &child, log);
    assert_eq!(churn, 1, "only the removal is churn");
    assert_eq!(
        removed,
        BTreeSet::from(["nqn.2026-01.test:sub".to_string()])
    );
    assert!(
        created.is_empty(),
        "the child's own asynchronous creation is not churn"
    );
}

#[test]
fn churn_cursor_uses_timestamp_across_lag_and_rotation() {
    let window = AdoptionWindow {
        nqns: ["nqn.2026-01.test:sub".to_string()].into(),
        host_nqns: ["nqn.2026-01.test:p0-host".to_string()].into(),
        services: ["addr 127.0.0.1:4420".to_string()].into(),
        instances: ["nvme1".to_string()].into(),
    };
    let child = BTreeMap::from([("nqn.2026-01.test:sub".to_string(), (1, 200))]);
    // Ring rotation dropped the child's earlier creation; the removal after
    // the cursor is still counted even though it is now the first line.
    let rotated = "\
[ 102.000000] nvme nvme1: Removing ctrl: NQN \"nqn.2026-01.test:sub\"
";
    let (churn, removed, created) = split_churn_since(&window, 101_000_000, &child, rotated);
    assert_eq!(churn, 1, "a rotated ring still counts post-cursor churn");
    assert_eq!(
        removed,
        BTreeSet::from(["nqn.2026-01.test:sub".to_string()])
    );
    assert!(created.is_empty());
    // A late-ingested line carries its kernel timestamp; only timestamps
    // after the cursor count, regardless of file position.
    let lagging = "\
[ 100.900000] nvme nvme1: Removing ctrl: NQN \"nqn.2026-01.test:sub\"
[ 102.100000] nvme nvme1: Removing ctrl: NQN \"nqn.2026-01.test:sub\"";
    let (churn, removed, created) = split_churn_since(&window, 101_000_000, &child, lagging);
    assert_eq!(churn, 1, "only the post-cursor timestamp is churn");
    assert_eq!(
        removed,
        BTreeSet::from(["nqn.2026-01.test:sub".to_string()])
    );
    assert!(created.is_empty());
}

#[test]
fn kernel_line_timestamp_parses_dmesg_and_short_monotonic_prefixes() {
    assert_eq!(
        kernel_line_timestamp("[  125.674917] host kernel: x"),
        Some(125_674_917)
    );
    assert_eq!(
        kernel_line_timestamp("[  125] host kernel: x"),
        Some(125_000_000)
    );
    assert_eq!(kernel_line_timestamp("no timestamp"), None);
}

#[test]
fn adoption_classification_accounts_for_archive_retirement_and_new_epoch() {
    let database = [0xab; 16];
    let partition = 0;
    let child_archive = archive_shard_nqn(database, partition, 3, 0);
    let child_current = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 3, 0).nqn;
    let new_archive = archive_shard_nqn(database, partition, 4, 0);
    let new_current = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 4, 0).nqn;
    let child = BTreeMap::from([
        (child_archive.clone(), (0, 100)),
        (child_current.clone(), (1, 200)),
    ]);
    let reopened = BTreeMap::from([(new_archive.clone(), (0, 300))]);
    let attached = BTreeMap::from([(new_archive.clone(), 0)]);
    let removed = BTreeSet::from([child_archive.clone(), child_current.clone()]);
    let created = BTreeSet::new();
    let expected_new = |nqn: &str| {
        parse_archive_shard_epoch(nqn, database, partition) == Some(4) || nqn == new_current
    };
    let classification = classify_adoption(
        &child,
        &reopened,
        &attached,
        &removed,
        &created,
        &scope_prefix(database, partition),
        &expected_new,
    );
    assert_eq!(classification.adopted, BTreeSet::new());
    assert_eq!(
        classification.retired,
        BTreeSet::from([child_archive, child_current])
    );
    assert_eq!(classification.expected_new, BTreeSet::from([new_archive]));
    assert!(classification.recreated.is_empty());
    assert!(classification.leaked.is_empty());
    assert!(classification.unexpected_created.is_empty());
}

#[test]
fn adoption_classification_rejects_recreated_same_nqn() {
    let database = [0xab; 16];
    let partition = 0;
    let current = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 4, 0).nqn;
    let child = BTreeMap::from([(current.clone(), (1, 200))]);
    let reopened = BTreeMap::from([(current.clone(), (1, 201))]);
    let attached = BTreeMap::from([(current.clone(), 1)]);
    let removed = BTreeSet::new();
    let created = BTreeSet::new();
    let expected_new = |nqn: &str| nqn == current;
    let classification = classify_adoption(
        &child,
        &reopened,
        &attached,
        &removed,
        &created,
        &scope_prefix(database, partition),
        &expected_new,
    );
    assert_eq!(classification.recreated, BTreeSet::from([current]));
    assert!(classification.adopted.is_empty());
    assert!(classification.expected_new.is_empty());
}

#[test]
fn adoption_classification_rejects_leaked_previous_epoch_archive() {
    let database = [0xab; 16];
    let partition = 0;
    let child_archive = archive_shard_nqn(database, partition, 3, 0);
    let child = BTreeMap::from([(child_archive.clone(), (0, 100))]);
    let reopened = BTreeMap::new();
    let attached = BTreeMap::new();
    let removed = BTreeSet::new();
    let created = BTreeSet::new();
    let expected_new = |_nqn: &str| false;
    let classification = classify_adoption(
        &child,
        &reopened,
        &attached,
        &removed,
        &created,
        &scope_prefix(database, partition),
        &expected_new,
    );
    assert_eq!(classification.leaked, BTreeSet::from([child_archive]));
    assert!(classification.retired.is_empty());
}

#[test]
fn adoption_classification_rejects_attached_child_controller_marked_removed() {
    let database = [0xab; 16];
    let partition = 0;
    let child_archive = archive_shard_nqn(database, partition, 3, 0);
    let child = BTreeMap::from([(child_archive.clone(), (0, 100))]);
    let reopened = BTreeMap::new();
    let attached = BTreeMap::from([(child_archive.clone(), 0)]);
    let removed = BTreeSet::from([child_archive.clone()]);
    let created = BTreeSet::new();
    let expected_new = |_nqn: &str| false;
    let classification = classify_adoption(
        &child,
        &reopened,
        &attached,
        &removed,
        &created,
        &scope_prefix(database, partition),
        &expected_new,
    );
    assert_eq!(
        classification.leaked,
        BTreeSet::from([child_archive]),
        "a child controller still attached is leaked even if the kernel log shows a Removing line"
    );
    assert!(classification.retired.is_empty());
}

#[test]
fn adoption_classification_rejects_unexpected_created_controller() {
    let database = [0xab; 16];
    let partition = 0;
    let unexpected = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 5, 0).nqn;
    let child = BTreeMap::new();
    let reopened = BTreeMap::from([(unexpected.clone(), (2, 400))]);
    let attached = BTreeMap::from([(unexpected.clone(), 2)]);
    let removed = BTreeSet::new();
    let created = BTreeSet::new();
    let expected_new = |_nqn: &str| false;
    let classification = classify_adoption(
        &child,
        &reopened,
        &attached,
        &removed,
        &created,
        &scope_prefix(database, partition),
        &expected_new,
    );
    assert_eq!(
        classification.unexpected_created,
        BTreeSet::from([unexpected])
    );
}

#[test]
fn adoption_classification_ignores_unrelated_attached_controller() {
    let database = [0xab; 16];
    let partition = 0;
    let unrelated =
        "nqn.2014-08.org.nvmexpress:uuid:12345678-1234-1234-1234-123456789abc".to_string();
    let child = BTreeMap::new();
    let reopened = BTreeMap::new();
    let attached = BTreeMap::from([(unrelated, 7)]);
    let removed = BTreeSet::new();
    let created = BTreeSet::new();
    let expected_new = |_nqn: &str| false;
    let classification = classify_adoption(
        &child,
        &reopened,
        &attached,
        &removed,
        &created,
        &scope_prefix(database, partition),
        &expected_new,
    );
    assert!(classification.unexpected_created.is_empty());
    assert!(classification.leaked.is_empty());
}

#[test]
fn adoption_classification_adopts_same_nqn_orphan() {
    let database = [0xab; 16];
    let partition = 0;
    let current = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 4, 0).nqn;
    let child = BTreeMap::from([(current.clone(), (1, 200))]);
    let reopened = BTreeMap::from([(current.clone(), (1, 200))]);
    let attached = BTreeMap::from([(current.clone(), 1)]);
    let removed = BTreeSet::new();
    let created = BTreeSet::new();
    let expected_new = |_nqn: &str| false;
    let classification = classify_adoption(
        &child,
        &reopened,
        &attached,
        &removed,
        &created,
        &scope_prefix(database, partition),
        &expected_new,
    );
    assert_eq!(classification.adopted, BTreeSet::from([current]));
    assert!(classification.recreated.is_empty());
    assert!(classification.expected_new.is_empty());
}
