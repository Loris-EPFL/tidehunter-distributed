//! Exactness of the owner's version lookup over the WAL-replay window.
use super::*;

#[test]
fn version_lookups_stay_exact_under_concurrent_appends() {
    let temp = tempdir::TempDir::new("storage-conflict-concurrent").unwrap();
    let config = live_config();
    let log = PartitionLog::create_live(
        &temp.path().join("stream"),
        config.clone(),
        &shape(),
        metrics(),
    )
    .unwrap();
    let count = 32u64;
    // A stream has one writer; lookups run beside it.
    let receipts: Vec<_> = std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                for n in 0..count {
                    if let Some(receipt) = log.lookup(id_for(&config, n)).unwrap() {
                        assert_eq!(receipt.id(), id_for(&config, n));
                    }
                }
            });
        }
        (0..count)
            .map(|n| append_live_fixture(&log, &config, n))
            .collect()
    });
    assert_eq!(log.receipt_count() as u64, count);
    for receipt in &receipts {
        assert_eq!(log.lookup(receipt.id()).unwrap(), Some(*receipt));
        assert_eq!(
            log.lookup_version(receipt.version()).unwrap(),
            Some(*receipt)
        );
    }
}
