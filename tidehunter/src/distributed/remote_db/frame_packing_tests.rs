//! The `frame_packing` key of the coordinator config document.
//!
//! Absent means `off`, the block layout that is byte-identical to the earlier
//! writer. `pack` selects exact-length frames and page rewrites, which are safe
//! only under the native tier's page-cache acknowledgement rule.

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
fn an_absent_frame_packing_key_means_off_and_is_not_serialized() {
    let config = document();
    assert_eq!(config.frame_packing, FramePacking::Off);
    let yaml = serde_yaml::to_string(&config).expect("serialize a default config");
    assert!(
        !yaml.lines().any(|line| line.starts_with("frame_packing:")),
        "a default config must not grow a frame_packing key:\n{yaml}"
    );
    let mut value = serde_yaml::to_value(&config).expect("a document value");
    value
        .as_mapping_mut()
        .expect("a mapping")
        .remove(serde_yaml::Value::from("frame_packing"));
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("an absent key parses");
    assert_eq!(parsed.frame_packing, FramePacking::Off);
}

#[test]
fn the_pack_layout_round_trips_by_name() {
    let mut value = serde_yaml::to_value(document()).expect("a document value");
    value
        .as_mapping_mut()
        .expect("a mapping")
        .insert("frame_packing".into(), serde_yaml::Value::from("pack"));
    let parsed: RemoteDatabaseConfig = serde_yaml::from_value(value).expect("the value parses");
    assert_eq!(parsed.frame_packing, FramePacking::Pack);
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
fn packed_pages_are_refused_at_the_synchronous_tier() {
    let mut config = document();
    config.frame_packing = FramePacking::Pack;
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
