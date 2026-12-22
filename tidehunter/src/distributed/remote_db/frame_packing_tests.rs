//! The `frame_packing` key of the coordinator config document.
//!
//! An absent key resolves by tier: `pack` at the native tier, which matches
//! single-host exact-length WAL appends, and `off` at the synchronous tier,
//! which cannot rewrite a page. An explicit value wins. `pack` is refused at
//! the synchronous tier.

use super::pipeline_tests::coordinator_config;
use super::*;
use crate::distributed::durability::DurabilityTier;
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

    let mut synchronous = native;
    synchronous.live_nvme.leased_durability = DurabilityTier::Synchronous;
    assert_eq!(
        synchronous.frame_packing, None,
        "an absent key stays absent at the synchronous tier"
    );
    assert_eq!(
        synchronous.effective_frame_packing(),
        FramePacking::Off,
        "the synchronous tier keeps the block layout when the key is absent"
    );
    synchronous
        .validate()
        .expect("an absent key at the synchronous tier selects off and validates");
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

#[test]
fn an_explicit_pack_at_the_synchronous_tier_is_refused() {
    let mut config = document();
    config.frame_packing = Some(FramePacking::Pack);
    config.live_nvme.leased_durability = DurabilityTier::Synchronous;
    let error = config
        .validate()
        .expect_err("the synchronous tier cannot rewrite an exported 4 KiB page");
    assert!(
        error.to_string().contains("frame_packing=pack requires"),
        "the refusal names the constraint: {error}"
    );
    config.live_nvme.leased_durability = DurabilityTier::Native;
    config
        .validate()
        .expect("the native tier accepts packed pages");
}
