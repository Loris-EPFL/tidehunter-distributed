use super::*;
use crate::key_shape::{KeyIndexing, KeyShapeBuilder, KeySpaceConfig, KeyType};

fn shape(entries: &[(&str, KeyIndexing, usize)]) -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    for (name, indexing, value_cache_size) in entries {
        builder.add_key_space_config_indexing(
            *name,
            indexing.clone(),
            1,
            KeyType::uniform(1),
            KeySpaceConfig::new().with_value_cache_size(*value_cache_size),
        );
    }
    builder.build()
}

#[test]
fn compatibility_ignores_runtime_key_space_settings() {
    let stored = shape(&[("root", KeyIndexing::fixed(4), 1)]);
    let requested = shape(&[("root", KeyIndexing::fixed(4), 9)]);
    assert!(same_compatible(&stored, &requested).is_ok());
    assert!(!prefix_extension(&stored, &requested).expect("same shape is a prefix"));
}

#[test]
fn prefix_extension_rejects_a_live_to_tombstone_change() {
    let stored = shape(&[("root", KeyIndexing::fixed(4), 1)]);
    let requested = shape(&[("root", KeyIndexing::fixed(4), 1)]);
    requested
        .iter_ks()
        .next()
        .expect("one key space")
        .mark_destroyed();
    let error = prefix_extension(&stored, &requested).expect_err("tombstone is refused");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(
        error.to_string().contains("cannot become destroyed"),
        "{error}"
    );
    assert!(same_compatible(&stored, &requested).is_err());
    assert!(prefix_extension(&requested, &stored).is_err());
}

#[test]
fn compatibility_rejects_a_layout_change() {
    let stored = shape(&[("root", KeyIndexing::fixed(4), 1)]);
    let requested = shape(&[("root", KeyIndexing::fixed(8), 1)]);
    let error = same_compatible(&stored, &requested).expect_err("the key size changed");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    let error = prefix_extension(&stored, &requested).expect_err("the key size changed");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    let error = reconcile(requested, Some(&stored))
        .err()
        .expect("layout mismatch");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
fn prefix_extension_allows_only_appended_keyspaces() {
    let stored = shape(&[
        ("alpha", KeyIndexing::fixed(4), 1),
        ("beta", KeyIndexing::fixed(4), 1),
    ]);
    let extended = shape(&[
        ("alpha", KeyIndexing::fixed(4), 2),
        ("beta", KeyIndexing::fixed(4), 2),
        ("gamma", KeyIndexing::fixed(4), 2),
    ]);
    assert!(prefix_extension(&stored, &extended).expect("gamma is appended"));
    let reordered = shape(&[
        ("beta", KeyIndexing::fixed(4), 1),
        ("alpha", KeyIndexing::fixed(4), 1),
    ]);
    assert!(prefix_extension(&stored, &reordered).is_err());
}

#[test]
fn reconcile_reorders_retains_and_appends_by_name() {
    let registry = shape(&[
        ("alpha", KeyIndexing::fixed(4), 1),
        ("beta", KeyIndexing::fixed(4), 1),
    ]);
    let declared = shape(&[
        ("beta", KeyIndexing::fixed(4), 2),
        ("alpha", KeyIndexing::fixed(4), 3),
        ("gamma", KeyIndexing::fixed(4), 4),
    ]);
    let reconciled = reconcile(declared, Some(&registry)).expect("compatible declaration");
    let names: Vec<_> = reconciled.shape.iter_ks().map(|desc| desc.name()).collect();
    assert_eq!(names, ["alpha", "beta", "gamma"]);
    assert!(reconciled.appended);
    assert_eq!(reconciled.exposed.len(), 3);
    let alpha = reconciled.exposed["alpha"];
    let beta = reconciled.exposed["beta"];
    let gamma = reconciled.exposed["gamma"];
    assert_eq!(
        (alpha.as_usize(), beta.as_usize(), gamma.as_usize()),
        (0, 1, 2)
    );
    assert_eq!(
        reconciled.shape.ks(alpha).value_cache_size(),
        std::num::NonZeroUsize::new(3)
    );
    assert_eq!(
        reconciled.shape.ks(beta).value_cache_size(),
        std::num::NonZeroUsize::new(2)
    );
    assert_eq!(
        reconciled.shape.ks(gamma).value_cache_size(),
        std::num::NonZeroUsize::new(4)
    );

    let only_beta = shape(&[("beta", KeyIndexing::fixed(4), 7)]);
    let retained = reconcile(only_beta, Some(&registry)).expect("retain alpha");
    let names: Vec<_> = retained.shape.iter_ks().map(|desc| desc.name()).collect();
    assert_eq!(names, ["alpha", "beta"]);
    assert!(!retained.appended);
    assert_eq!(retained.exposed.len(), 1);
    assert_eq!(retained.exposed["beta"].as_usize(), 1);
    assert_eq!(
        retained
            .shape
            .ks(retained.exposed["beta"])
            .value_cache_size(),
        std::num::NonZeroUsize::new(7)
    );
}

#[test]
fn validate_shape_rejects_more_than_255_keyspaces() {
    let base = KeyShape::new_single(4, 1, KeyType::uniform(1));
    let mut value: serde_yaml::Value =
        serde_yaml::from_str(&base.to_yaml().expect("base shape yaml")).expect("yaml value");
    let spaces = value
        .as_mapping_mut()
        .expect("shape mapping")
        .get_mut(serde_yaml::Value::from("key_spaces"))
        .expect("key_spaces field")
        .as_sequence_mut()
        .expect("key_spaces sequence");
    let template = spaces[0].clone();
    let mut entries = Vec::with_capacity(256);
    for index in 0..=255u64 {
        let mut entry = template.clone();
        let inner = entry
            .as_mapping_mut()
            .expect("entry mapping")
            .get_mut(serde_yaml::Value::from("inner"))
            .expect("inner field")
            .as_mapping_mut()
            .expect("inner mapping");
        inner.insert(
            serde_yaml::Value::from("id"),
            serde_yaml::Value::from(index),
        );
        inner.insert(
            serde_yaml::Value::from("name"),
            serde_yaml::Value::from(format!("ks-{index}")),
        );
        entries.push(entry);
    }
    *spaces = entries;
    let yaml = serde_yaml::to_string(&value).expect("oversized shape yaml");
    let oversized = KeyShape::from_yaml(&yaml).expect("deserialize oversized shape");
    let error = validate_shape(&oversized).expect_err("256 key spaces exceed the limit");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(error.to_string().contains("maximum is 255"), "{error}");
}
