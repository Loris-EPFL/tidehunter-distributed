//! The `leased_seal_mode` key of the coordinator config document and the
//! refusal of the removed publication mode keys.
//!
//! Absent `leased_seal_mode` means `work_conserving`, the default: every
//! assembled frame seals on the turn that found it. Unknown values fail at
//! parse. The removed `parallel_publication`, `publication_defer_finalize` and
//! `publication_combine_budget_us` keys fail at parse with their named removal
//! messages; new documents never write them.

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
            server_name: "seal-mode-fixture".into(),
        },
    );
    config.endpoints = vec![RemoteEndpoint {
        partition: 0,
        address: "127.0.0.1:1".into(),
        server_name: "seal-mode-fixture".into(),
    }];
    config
}

/// An absent seal key means the work-conserving default, and the document
/// round-trips without any removed publication key.
#[test]
fn absent_seal_key_means_the_work_conserving_default() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    value
        .as_mapping_mut()
        .expect("a mapping")
        .remove(serde_yaml::Value::from("leased_seal_mode"));
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("absent seal parses");
    assert_eq!(
        parsed.leased_seal_mode,
        LeasedSealMode::WorkConserving,
        "an absent seal mode is the work-conserving default"
    );
    assert!(
        LeasedSealMode::default().is_default(),
        "the default variant names itself"
    );
    let yaml = serde_yaml::to_string(&parsed).expect("serialize the default seal document");
    assert!(
        yaml.contains("leased_seal_mode: work_conserving"),
        "the default seal mode names itself:\n{yaml}"
    );
    for removed in [
        "parallel_publication",
        "publication_defer_finalize",
        "publication_combine_budget_us",
    ] {
        assert!(
            !yaml.contains(removed),
            "a new document never names {removed}:\n{yaml}"
        );
    }
}

#[test]
fn the_seal_mode_round_trips_by_name() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    value.as_mapping_mut().expect("a mapping").insert(
        "leased_seal_mode".into(),
        serde_yaml::Value::from("work_conserving"),
    );
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("the value parses");
    assert_eq!(parsed.leased_seal_mode, LeasedSealMode::WorkConserving);
    let yaml = serde_yaml::to_string(&parsed).expect("serialize the selected mode");
    assert!(
        yaml.contains("leased_seal_mode: work_conserving"),
        "a selected mode must name itself:\n{yaml}"
    );
    assert!(
        serde_yaml::from_str::<RemoteDatabaseConfig>(&yaml.replace(
            "leased_seal_mode: work_conserving",
            "leased_seal_mode: hold"
        ))
        .is_err(),
        "an unknown mode value must fail at parse"
    );
}

#[test]
fn removed_serial_publication_mode_is_refused_with_its_name() {
    for value in [
        serde_yaml::Value::from(false),
        serde_yaml::Value::from(true),
    ] {
        let mut document = serde_yaml::to_value(document()).expect("a document value");
        document
            .as_mapping_mut()
            .expect("a mapping")
            .insert("parallel_publication".into(), value);
        let error = serde_yaml::from_value::<RemoteDatabaseConfig>(document)
            .expect_err("a removed publication mode key must fail at parse")
            .to_string();
        assert!(
            error.contains("remote_db.parallel_publication") && error.contains("remove the key"),
            "the refusal must name the removed setting and the action: {error}"
        );
        if error.contains("false") {
            assert!(
                error.contains("serial publication is gone"),
                "the false value must say that serial publication is removed: {error}"
            );
        }
    }
}

#[test]
fn removed_publication_knobs_are_refused_with_their_names() {
    for (key, value) in [
        ("publication_defer_finalize", serde_yaml::Value::from(false)),
        ("publication_combine_budget_us", serde_yaml::Value::from(20)),
    ] {
        let mut document = serde_yaml::to_value(document()).expect("a document value");
        document
            .as_mapping_mut()
            .expect("a mapping")
            .insert(key.into(), value);
        let error = serde_yaml::from_value::<RemoteDatabaseConfig>(document)
            .expect_err("a removed publication knob must fail at parse")
            .to_string();
        assert!(
            error.contains(&format!("remote_db.{key}"))
                && error.contains("removed")
                && error.contains("remove the key"),
            "the refusal must name the removed setting: {error}"
        );
    }
}

#[test]
fn json_owner_identities_round_trip_and_removed_key_is_named() {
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
    for removed in [false, true] {
        let mut value: serde_json::Value =
            serde_json::from_str(&json).expect("parse the JSON document");
        value["parallel_publication"] = serde_json::Value::Bool(removed);
        let document = serde_json::to_string(&value).expect("rewrite the JSON document");
        let error = serde_json::from_str::<RemoteDatabaseConfig>(&document)
            .expect_err("a removed publication key in JSON must fail")
            .to_string();
        assert!(
            error.contains("remote_db.parallel_publication") && error.contains("remove the key"),
            "the JSON refusal must name the removed key: {error}"
        );
    }
}
