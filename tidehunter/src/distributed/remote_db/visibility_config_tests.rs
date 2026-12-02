//! The `visibility` key of the coordinator config document and its two modes.
//!
//! The key is user-visible: absent means `native` (single-host parity), and
//! `global_prefix` is the explicit earlier contract. These tests pin what a
//! document depends on: the absent key resolves to the default and is not
//! serialized, both names round-trip, a misspelt value fails at parse, and the
//! selected mode reaches the live read cut.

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
fn an_absent_visibility_key_means_native_and_is_not_serialized() {
    let config = document();
    assert!(
        config.visibility.is_native(),
        "a document without the key must select native visibility"
    );
    let yaml = serde_yaml::to_string(&config).expect("serialize a default config");
    assert!(
        !yaml.lines().any(|line| line.starts_with("visibility:")),
        "a default config must not grow a visibility key:\n{yaml}"
    );
    let mut value = serde_yaml::to_value(&config).expect("a document value");
    let removed = value
        .as_mapping_mut()
        .expect("a mapping")
        .remove(serde_yaml::Value::from("visibility"));
    assert!(
        removed.is_none(),
        "a default config must already omit the key: {removed:?}"
    );
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("an absent key parses");
    assert!(
        parsed.visibility.is_native(),
        "an absent key must select native visibility"
    );
}

#[test]
fn both_visibility_modes_round_trip_by_name() {
    for mode in [VisibilityMode::Native, VisibilityMode::GlobalPrefix] {
        let mut value = serde_yaml::to_value(document()).expect("a document value");
        value
            .as_mapping_mut()
            .expect("a mapping")
            .insert("visibility".into(), serde_yaml::Value::from(mode.as_str()));
        let parsed: RemoteDatabaseConfig =
            serde_yaml::from_value(value).expect("a named mode parses");
        assert_eq!(parsed.visibility, mode, "{}", mode.as_str());
    }
}

#[test]
fn an_unknown_visibility_mode_is_refused_at_parse() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    value
        .as_mapping_mut()
        .expect("a mapping")
        .insert("visibility".into(), serde_yaml::Value::from("owner_prefix"));
    let error = serde_yaml::from_value::<RemoteDatabaseConfig>(value)
        .expect_err("a removed or misspelt mode must fail");
    assert!(
        error.to_string().contains("owner_prefix"),
        "the error must name the refused value: {error}"
    );
}

#[test]
fn the_modes_have_distinct_labels_and_the_default_is_native() {
    assert_eq!(VisibilityMode::default(), VisibilityMode::Native);
    assert_eq!(VisibilityMode::Native.as_str(), "native");
    assert_eq!(VisibilityMode::GlobalPrefix.as_str(), "global_prefix");
    assert!(VisibilityMode::Native.is_default());
    assert!(!VisibilityMode::GlobalPrefix.is_default());
}

#[test]
fn the_selected_mode_reaches_the_live_read_cut() {
    for mode in [VisibilityMode::Native, VisibilityMode::GlobalPrefix] {
        let fixture = Fixture::new();
        let mut config = fixture.config.clone();
        config.visibility = mode;
        let db = fixture.try_open_with(config).expect("open the fixture");
        let core = &db.core;
        let live = core.table.live_cut();
        match mode {
            VisibilityMode::Native => assert_eq!(
                (live.epoch, live.sequence),
                (u64::MAX, u64::MAX),
                "native visibility reads every inserted entry behind the batch fence"
            ),
            VisibilityMode::GlobalPrefix => assert_eq!(
                live,
                core.table.current(),
                "global_prefix reads the published watermark"
            ),
        }
    }
}
