//! The `visibility` key of the coordinator config document was removed.
//!
//! The only visibility is native: a live read resolves behind the batch fence
//! and an acknowledgement resolves on the batch's own outcome. A document that
//! names `visibility` fails at parse, including the old native and global_prefix
//! values; a document without the key opens the one native path.

use super::pipeline_tests::{Fixture, coordinator_config};
use super::*;
use std::path::PathBuf;

fn document() -> RemoteDatabaseConfig {
    coordinator_config(
        1,
        64,
        8,
        TlsFiles {
            transport: crate::distributed::tcp::Transport::TcpTrusted,
            ca: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            server_name: "contract-fixture".into(),
        },
    )
}

#[test]
fn an_absent_visibility_key_opens_and_is_not_serialized() {
    let config = document();
    let yaml = serde_yaml::to_string(&config).expect("serialize a default config");
    assert!(
        !yaml.lines().any(|line| line.starts_with("visibility:")),
        "a new config must not name visibility:\n{yaml}"
    );
    let mut value = serde_yaml::to_value(&config).expect("a document value");
    let removed = value
        .as_mapping_mut()
        .expect("a mapping")
        .remove(serde_yaml::Value::from("visibility"));
    assert!(
        removed.is_none(),
        "the serialized document already omits visibility: {removed:?}"
    );
    serde_yaml::from_value::<RemoteDatabaseConfig>(value).expect("an absent key parses");
    let fixture = Fixture::new();
    let db = fixture.open();
    let live = db.core.table.live_cut();
    assert_eq!(
        (live.epoch, live.sequence),
        (u64::MAX, u64::MAX),
        "the one native visibility resolves live reads behind the batch fence"
    );
    db.shutdown().unwrap();
}

#[test]
fn both_old_visibility_values_are_refused_with_the_removal_message() {
    for mode in ["native", "global_prefix"] {
        let mut value = serde_yaml::to_value(document()).expect("a document value");
        value
            .as_mapping_mut()
            .expect("a mapping")
            .insert("visibility".into(), serde_yaml::Value::from(mode));
        let error = serde_yaml::from_value::<RemoteDatabaseConfig>(value)
            .expect_err("a removed visibility key must fail at parse")
            .to_string();
        assert!(
            error.contains("remote_db.visibility was removed from the main line")
                && error.contains("only visibility is native")
                && error.contains("Remove the key"),
            "{mode}: the refusal must name the removal: {error}"
        );
    }
}

#[test]
fn a_json_visibility_key_is_refused_with_the_removal_message() {
    let mut value = serde_json::to_value(document()).expect("a JSON document value");
    value
        .as_object_mut()
        .expect("a JSON object")
        .insert("visibility".into(), serde_json::json!("global_prefix"));
    let document = serde_json::to_string(&value).expect("serialize the JSON document");
    let error = serde_json::from_str::<RemoteDatabaseConfig>(&document)
        .expect_err("a removed visibility key in JSON must fail at parse")
        .to_string();
    assert!(
        error.contains("remote_db.visibility was removed from the main line")
            && error.contains("only visibility is native")
            && error.contains("Remove the key"),
        "the JSON refusal must name the removed visibility key: {error}"
    );
}

#[test]
fn an_unknown_visibility_value_is_refused_at_parse() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    value
        .as_mapping_mut()
        .expect("a mapping")
        .insert("visibility".into(), serde_yaml::Value::from("owner_prefix"));
    let error = serde_yaml::from_value::<RemoteDatabaseConfig>(value)
        .expect_err("a visibility key must fail");
    assert!(
        error
            .to_string()
            .contains("remote_db.visibility was removed"),
        "any value of the removed key fails with its removal message: {error}"
    );
}
