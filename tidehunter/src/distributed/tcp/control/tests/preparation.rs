use super::super::*;

/// A seal syncs a whole file; the next file is prepared meanwhile.
#[test]
fn a_parked_seal_does_not_hold_up_preparation() {
    use crate::distributed::tcp::leased_tests::Fixture;
    let fixture = Fixture::single_partition(64 * 1024);
    let mut client = fixture.writer();
    let log = fixture.node.log_for_test(1);
    let (entered, release) = log.pause_before_seal_sync();
    let mut sequence = 0;
    let mut write = || {
        sequence += 1;
        // Several files of the fixture: a premise that never holds fails here.
        assert!(sequence < 400, "the owner did not get there");
        client
            .submit_and_drain_leased_group(1, vec![fixture.big_batch(sequence)])
            .expect("a leased write");
    };
    while entered.try_recv().is_err() {
        write();
    }
    let prepared = log.live_file_preparation_stats().live_files_prepared;
    // A grant that finds its file unprepared allocates it and counts nothing.
    while log.live_file_preparation_stats().live_files_prepared == prepared {
        write();
    }
    release.send(()).unwrap();
}

#[test]
fn preparation_triggers_coalesce_when_the_worker_is_busy() {
    use crate::distributed::storage::LivePausePoint;
    use crate::distributed::tcp::leased_tests::Fixture;
    let fixture = Fixture::new(16 * 1024);
    let _client = fixture.writer();
    let log = fixture.node.log_for_test(1);
    // Fencing the epoch starts the first-file preparation in the background.
    // Let it publish before leasing: reserving the first fragment then makes
    // the explicitly triggered preparation the next eligible target, so the
    // pause below always catches that preparation and not the fence's worker.
    let settled = std::time::Instant::now() + crate::distributed::test_bounds::PROGRESS_CAP;
    loop {
        let stats = log.live_file_preparation_stats();
        if stats.live_files_prepared >= 1 && stats.live_files_published >= 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < settled,
            "the fenced epoch's first file did not publish: {stats:?}"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    log.lease_live_extent(RequestAuthority { epoch: 1 })
        .unwrap();
    let (entered, release) = log.pause_live(LivePausePoint::PrepareBeforePublish);
    let shared = &fixture.node.control.shared;
    shared.trigger_file_preparation(&log);
    entered
        .recv_timeout(crate::distributed::test_bounds::PROGRESS_CAP)
        .unwrap();
    for _ in 0..128 {
        shared.trigger_file_preparation(&log);
    }
    {
        let slots = shared.preparers.lock();
        assert_eq!(slots.len(), 1);
        assert!(matches!(
            slots[0].trigger.try_send(()),
            Err(mpsc::TrySendError::Full(()))
        ));
    }
    release.send(()).unwrap();
    // The 128 busy triggers coalesced into one pending trigger, so the worker
    // publishes the paused file and prepares exactly one successor before it
    // goes idle.
    let deadline = std::time::Instant::now() + crate::distributed::test_bounds::PROGRESS_CAP;
    while log.live_file_preparation_stats().live_files_prepared < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "the coalesced trigger did not prepare the successor file"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    shared.retire_syncer(&log).unwrap();
    assert!(shared.preparers.lock().is_empty());
    assert_eq!(log.live_file_preparation_stats().live_files_prepared, 2);
}
