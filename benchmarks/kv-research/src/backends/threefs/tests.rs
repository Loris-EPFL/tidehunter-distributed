use super::*;

#[test]
fn options_refuse_a_second_copy_and_unbounded_buffers() {
    let options = |copies: u64, value: u64, batch: u64| {
        validate_options(
            &json!({"launcher": "l.toml", "table": "t", "max_value_bytes": value,
            "max_batch": batch, "request_timeout_ms": 1, "required_replication_factor": copies}),
        )
    };
    assert!(options(1, 65_536, 64).is_ok());
    assert!(options(2, 65_536, 64).is_err());
    assert!(options(1, 0, 64).is_err());
    assert!(options(1, 65_536, 4096).is_err());
}
