//! The `frame_packing` key of the coordinator config document.
//!
//! An absent key resolves to `pack`, which matches single-host exact-length
//! WAL appends. An explicit value wins.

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
            server_name: "packing-fixture".into(),
        },
    );
    config.endpoints = vec![RemoteEndpoint {
        partition: 0,
        address: "127.0.0.1:1".into(),
        server_name: "packing-fixture".into(),
    }];
    config
}

#[test]
fn an_absent_frame_packing_key_resolves_by_tier_and_is_not_serialized() {
    let native = document();
    assert_eq!(native.frame_packing, None, "an absent key stays absent");
    assert_eq!(
        native.effective_frame_packing(),
        FramePacking::Pack,
        "the native tier defaults to the exact-length packed layout"
    );
    native
        .validate()
        .expect("an absent key at the native tier selects pack and validates");
    let yaml = serde_yaml::to_string(&native).expect("serialize a default config");
    assert!(
        !yaml.lines().any(|line| line.starts_with("frame_packing:")),
        "a default config must not grow a frame_packing key:\n{yaml}"
    );
    let mut value = serde_yaml::to_value(&native).expect("a document value");
    value
        .as_mapping_mut()
        .expect("a mapping")
        .remove(serde_yaml::Value::from("frame_packing"));
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("an absent key parses");
    assert_eq!(parsed.frame_packing, None, "an absent key stays absent");
    assert_eq!(
        parsed.effective_frame_packing(),
        FramePacking::Pack,
        "an absent key must select the packed native layout"
    );

}

#[test]
fn an_explicit_off_layout_stays_off_under_native_and_round_trips() {
    let mut config = document();
    config.frame_packing = Some(FramePacking::Off);
    assert_eq!(
        config.effective_frame_packing(),
        FramePacking::Off,
        "an explicit off overrides the native default"
    );
    config
        .validate()
        .expect("an explicit off layout is valid at the native tier");
    let yaml = serde_yaml::to_string(&config).expect("serialize the explicit layout");
    assert!(
        yaml.contains("frame_packing: off"),
        "an explicit layout must name itself:\n{yaml}"
    );
    let parsed: RemoteDatabaseConfig =
        serde_yaml::from_str(&yaml).expect("an explicit layout re-parses");
    assert_eq!(parsed.frame_packing, Some(FramePacking::Off));
    assert_eq!(
        parsed.effective_frame_packing(),
        FramePacking::Off,
        "an explicit off survives a serialization round trip"
    );
}

#[test]
fn the_pack_layout_round_trips_by_name() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    value
        .as_mapping_mut()
        .expect("a mapping")
        .insert("frame_packing".into(), serde_yaml::Value::from("pack"));
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("the value parses");
    assert_eq!(
        parsed.frame_packing,
        Some(FramePacking::Pack),
        "`pack` must select the packed layout"
    );
    assert_eq!(parsed.effective_frame_packing(), FramePacking::Pack);
    let yaml = serde_yaml::to_string(&parsed).expect("serialize the selected layout");
    assert!(
        yaml.contains("frame_packing: pack"),
        "a selected layout must name itself:\n{yaml}"
    );
    assert!(
        serde_yaml::from_str::<RemoteDatabaseConfig>(
            &yaml.replace("frame_packing: pack", "frame_packing: blocked")
        )
        .is_err(),
        "an unknown layout value must fail at parse"
    );
}

