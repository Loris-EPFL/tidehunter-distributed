//! The coordinator config document: map keys round trip, unknown keys fail at
//! parse.

use super::pipeline_tests::coordinator_config;
use super::*;
use std::path::PathBuf;

fn document() -> RemoteDatabaseConfig {
    let mut config = coordinator_config(
        1,
        64,
        8,
        TlsFiles {
            transport: crate::distributed::tcp::Transport::TcpTrusted,
            ca: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            server_name: "config-fixture".into(),
        },
    );
    config.endpoints = vec![RemoteEndpoint {
        partition: 0,
        address: "127.0.0.1:1".into(),
        server_name: "config-fixture".into(),
    }];
    config
}

/// A document that still names a removed or renamed key is refused by that
/// name, never read with the key ignored.
#[test]
fn removed_and_renamed_keys_fail_as_unknown_fields() {
    for (key, value) in [
        ("target_inflight", "8"),
        ("leased_seal_mode", "work_conserving"),
        ("max_wait_us", "0"),
        ("leased_min_batches_per_frame", "2.0"),
    ] {
        let mut yaml = serde_yaml::to_string(&document()).expect("serialize the config");
        yaml.push_str(&format!("{key}: {value}\n"));
        let error = serde_yaml::from_str::<RemoteDatabaseConfig>(&yaml)
            .expect_err("a removed key must fail at parse")
            .to_string();
        assert!(
            error.contains(&format!("unknown field `{key}`")),
            "the refusal must name the key: {error}"
        );
    }
}

#[test]
fn json_owner_identities_round_trip_and_unknown_keys_fail() {
    let mut config = document();
    config.live_nvme.owner_identities.insert(
        0,
        crate::distributed::tcp::LiveInitiatorIdentity {
            host_nqn: "nqn.2026-01.test:identity".into(),
            host_id: [7; 16],
        },
    );
    let json = serde_json::to_string(&config).expect("serialize the config as JSON");
    let parsed: RemoteDatabaseConfig =
        serde_json::from_str(&json).expect("JSON integer map keys must parse");
    assert_eq!(
        parsed.live_nvme.owner_identities,
        config.live_nvme.owner_identities
    );
    let yaml = serde_yaml::to_string(&config).expect("serialize the config as YAML");
    let parsed: RemoteDatabaseConfig =
        serde_yaml::from_str(&yaml).expect("YAML must parse the same config");
    assert_eq!(
        parsed.live_nvme.owner_identities,
        config.live_nvme.owner_identities
    );
    let mut value: serde_json::Value =
        serde_json::from_str(&json).expect("parse the JSON document");
    value["pipelined_writes"] = serde_json::Value::Bool(true);
    let document = serde_json::to_string(&value).expect("rewrite the JSON document");
    let error = serde_json::from_str::<RemoteDatabaseConfig>(&document)
        .expect_err("an unknown key in JSON must fail")
        .to_string();
    assert!(
        error.contains("unknown field `pipelined_writes`"),
        "the refusal must name the key: {error}"
    );
}
