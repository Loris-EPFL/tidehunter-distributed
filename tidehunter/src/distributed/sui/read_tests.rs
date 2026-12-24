use super::*;

/// Sui issues thousands of empty batch pages per checkpoint during catch-up.
/// They are not reads: the adapter must answer them without a kv capture, a
/// counter increment or an output vector, and a non-empty page must keep its
/// behaviour and counters.
#[test]
fn an_empty_batch_page_is_not_a_read_call() {
    let temp = tempdir::TempDir::new("sui-empty-batch").expect("scratch directory");
    let shape = KeyShape::new_single(4, 1, crate::key_shape::KeyType::uniform(1));
    let mut config = Config::small();
    config.snapshot_written_bytes = u64::MAX;
    let db = Db::open_native(
        temp.path(),
        shape,
        Arc::new(config),
        Metrics::new_in_enabled(&prometheus::Registry::new(), false),
    )
    .expect("open the native database");
    let ks = db.ks("root");
    let calls = db.read_calls.load(Ordering::Relaxed);
    let keys = db.read_keys.load(Ordering::Relaxed);
    let no_keys: [Vec<u8>; 0] = [];

    assert!(
        db.multi_get::<Vec<u8>>(ks, &[]).is_empty(),
        "an empty multi_get page has no results",
    );
    assert!(
        db.multi_exists(ks, &no_keys).is_empty(),
        "an empty multi_exists page has no results",
    );
    assert_eq!(
        db.read_calls.load(Ordering::Relaxed),
        calls,
        "an empty page is not a read call",
    );
    assert_eq!(
        db.read_keys.load(Ordering::Relaxed),
        keys,
        "an empty page counts no keys",
    );

    db.insert(ks, 7u32.to_be_bytes().to_vec(), vec![1u8])
        .expect("the native insert succeeds");
    let values = db.multi_get(ks, &[7u32.to_be_bytes().to_vec()]);
    assert_eq!(values.len(), 1, "a non-empty page is still answered");
    match &values[0] {
        Ok(Some(value)) => assert_eq!(
            value.as_ref(),
            &[1u8][..],
            "the answered value is the inserted one",
        ),
        other => panic!("expected the inserted value, got {other:?}"),
    }
    assert_eq!(
        db.read_calls.load(Ordering::Relaxed),
        calls + 1,
        "a non-empty page is one call",
    );
    db.wait_for_background_threads_to_finish()
        .expect("the database threads stop");
}

#[test]
fn remote_errors_keep_kind_and_uncertain_version() {
    use crate::distributed::storage::LocalDbError;
    use crate::distributed::types::BatchVersion;
    let version = BatchVersion {
        epoch: 7,
        sequence: 11,
    };
    let error = remote_error(LocalDbError::unknown(version, "append reply lost"));
    let DbError::Io(io_error) = error else {
        panic!("a remote error is an I/O error with a typed cause");
    };
    assert_eq!(io_error.kind(), std::io::ErrorKind::Other);
    let cause = io_error
        .get_ref()
        .and_then(|error| error.downcast_ref::<LocalDbError>())
        .expect("the remote error payload is retained");
    assert_eq!(cause.uncertain_version, Some(version));
    assert!(cause.to_string().contains("append reply lost"));

    let invalid = LocalDbError::with_kind(std::io::ErrorKind::InvalidInput, "bad key");
    let error = remote_error(invalid);
    let DbError::Io(io_error) = error else {
        panic!("a remote input error is an I/O error");
    };
    assert_eq!(io_error.kind(), std::io::ErrorKind::InvalidInput);
}
