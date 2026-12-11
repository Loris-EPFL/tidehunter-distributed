use super::*;

#[test]
fn working_dir_parsed_from_settings() {
    let yaml = "testbed_id: x\nworking_dir: /data/db\nmonitoring: false\n";
    assert_eq!(
        working_dir_from_settings(yaml).unwrap().as_deref(),
        Some("/data/db")
    );
    // Trailing slash is normalized away.
    let yaml = "working_dir: /data/db/\n";
    assert_eq!(
        working_dir_from_settings(yaml).unwrap().as_deref(),
        Some("/data/db")
    );
}

#[test]
fn working_dir_absent_yields_none() {
    assert_eq!(working_dir_from_settings("testbed_id: x\n").unwrap(), None);
}

#[test]
fn working_dir_env_vars_resolved() {
    // SAFETY: test-only; no other thread reads the environment here.
    unsafe { std::env::set_var("GTC_TEST_DB_ROOT", "/mnt/fast") };
    let yaml = "working_dir: ${GTC_TEST_DB_ROOT}/db\n";
    assert_eq!(
        working_dir_from_settings(yaml).unwrap().as_deref(),
        Some("/mnt/fast/db")
    );
}

#[test]
fn working_dir_unresolved_env_is_terse_error() {
    let yaml = "working_dir: ${GTC_TEST_UNSET_VAR}/db\nsecret: token-abc\n";
    let err = working_dir_from_settings(yaml).unwrap_err().to_string();
    assert!(err.contains("unresolved"));
    // Never echo file contents (the real file holds access tokens).
    assert!(!err.contains("token-abc"));
}
