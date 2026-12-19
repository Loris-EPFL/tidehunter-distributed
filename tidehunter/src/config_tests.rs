//! Config fields that must stay compatible with stored and prepared documents.

use super::*;

#[test]
fn memory_gauge_interval_defaults_to_30_seconds() {
    assert_eq!(Config::default().memory_gauge_interval_secs, 30);
    assert_eq!(Config::small().memory_gauge_interval_secs, 30);
    let mut document = serde_yaml::to_value(Config::small()).expect("serialize the config");
    document
        .as_mapping_mut()
        .expect("the config serializes as a mapping")
        .remove("memory_gauge_interval_secs");
    let decoded: Config =
        serde_yaml::from_value(document).expect("an old config without the field loads");
    assert_eq!(
        decoded.memory_gauge_interval_secs, 30,
        "a config written before the field existed uses the 30 s default"
    );
}
