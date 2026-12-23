use super::*;
use crate::distributed::test_bounds::PROGRESS_CAP;

#[test]
fn leased_round_publishes_the_contiguous_prefix_under_one_state_acquisition() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    for sequence in 0..4 {
        let (_, frame) = encoded(&config, vec![batch(&config, sequence)], end);
        write(&extent, end, &frame);
        end += frame.len() as u64;
    }
    let adoption = log
        .adopt_live_extent(authority(&config), extent.token, end, false)
        .unwrap()
        .0;
    assert_eq!(
        adoption.adopted_end, end,
        "the whole declared prefix is adopted"
    );
    assert_eq!(adoption.receipt_count, 4, "one receipt per frame");
    let diagnostics = log.live_test_diagnostics().adoption;
    assert_eq!(diagnostics.rounds, 1, "four frames fit one bounded round");
    assert_eq!(diagnostics.frames, 4, "every planned frame was published");
    assert_eq!(
        diagnostics.publish_locks, 1,
        "the validated prefix publishes under one state acquisition"
    );
    assert_eq!(log.receipt_count(), 4);
}

#[test]
fn leased_crc_failure_mid_round_keeps_only_the_validated_prefix() {
    let (_temp, config, log) = fixture();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let mut end = 0;
    let mut valid_end = 0;
    for sequence in 0..3 {
        let (_, mut frame) = encoded(&config, vec![batch(&config, sequence)], end);
        if sequence == 2 {
            // Damage one payload byte. The boundary probe cannot attest this
            // frame's CRC, so the round must stop before it.
            frame[100] ^= 1;
            valid_end = end;
        }
        write(&extent, end, &frame);
        end += frame.len() as u64;
    }
    assert!(
        matches!(
            log.adopt_live_extent(authority(&config), extent.token, end, false),
            Err(StorageError::IncompleteLiveFrame)
        ),
        "a declared range over a corrupt frame is refused"
    );
    assert_eq!(
        log.receipt_count(),
        2,
        "the two frames validated before the corrupt one stay published"
    );
    assert_eq!(
        log.appended_frontier(),
        valid_end,
        "the cursor advances only through the contiguous validated prefix"
    );
    assert!(
        matches!(
            log.state.lock().poison,
            Some(WriterPoison::IncompleteLiveFrame)
        ),
        "a declared corrupt frame fences further writes"
    );
    assert_eq!(log.persist_appended().unwrap(), valid_end);
}

#[test]
fn leased_partial_round_stops_at_a_torn_frame_and_stays_retryable() {
    let (_temp, config, log) = fixture();
    let frontier = log.attach_frontier(&DurabilityConfig::default()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, first) = encoded(&config, vec![batch(&config, 0)], 0);
    let first_end = first.len() as u64;
    let (_, second) = encoded(&config, vec![batch(&config, 1)], first_end);
    let end = first_end + second.len() as u64;
    write(&extent, 0, &first);
    write(&extent, first_end, &second[..100]);
    // The opportunistic scan sees a torn tail below the extent end and adopts
    // only the complete frame. The prefix holds: the next round retries.
    log.self_adopt_live_extent().unwrap();
    assert_eq!(log.receipt_count(), 1, "only the complete frame is adopted");
    assert_eq!(log.appended_frontier(), first_end);
    assert!(
        log.state.lock().poison.is_none(),
        "a torn tail below a declared frontier is not a writer fault"
    );
    write(&extent, first_end, &second);
    log.self_adopt_live_extent().unwrap();
    assert_eq!(log.receipt_count(), 2, "the retried frame is adopted");
    assert_eq!(log.appended_frontier(), end);
    assert_eq!(frontier.appended(), end);
}

#[test]
fn leased_adoption_during_an_unlocked_close_is_refused_and_publishes_nothing() {
    use crate::distributed::storage::LivePausePoint;
    let (_temp, config, log) = fixture();
    let log = Arc::new(log);
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    let adopted = frame.len() as u64;
    write(&extent, 0, &frame);
    log.adopt_live_extent(authority(&config), extent.token, adopted, false)
        .unwrap();
    // A zero skip marker finishes the extent after the adopted frontier, so the
    // concurrent close below is a legal close at the adopted frontier.
    skip(&extent, adopted);
    let (entered, resume) = log.pause_live(LivePausePoint::CloseSuffix);
    let closer = log.clone();
    let token = extent.token;
    let auth = authority(&config);
    let close = std::thread::spawn(move || closer.adopt_live_extent(auth, token, adopted, true));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    // The extent is closing but its unlocked suffix scan has not finished. An
    // adoption that would publish past the close frontier is refused with the
    // retryable class, and it publishes nothing.
    assert!(
        matches!(
            log.adopt_live_extent(authority(&config), extent.token, 8192, false),
            Err(StorageError::LiveCloseInProgress)
        ),
        "an adoption past a closing frontier is refused, not applied"
    );
    assert_eq!(log.receipt_count(), 1);
    assert_eq!(log.appended_frontier(), adopted);
    assert!(log.state.lock().poison.is_none());
    resume.send(()).unwrap();
    let closed = close.join().unwrap().unwrap().0;
    assert!(closed.closed);
    assert_eq!(closed.adopted_end, adopted);
    assert_eq!(log.receipt_count(), 1);
    // Once the close is durable, a stale adoption of that extent is a typed
    // refusal; it can never publish into a retired extent.
    assert!(
        log.adopt_live_extent(authority(&config), extent.token, 8192, false)
            .is_err(),
        "a closed extent accepts no further adoption"
    );
    assert_eq!(log.receipt_count(), 1);
}

#[test]
fn leased_position_proof_completes_while_an_adoption_round_validates() {
    use crate::distributed::storage::LivePausePoint;
    let (_temp, config, log) = fixture();
    let log = Arc::new(log);
    log.attach_frontier(&DurabilityConfig::default()).unwrap();
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, frame) = encoded(&config, vec![batch(&config, 0)], 0);
    let through = frame.len() as u64;
    write(&extent, 0, &frame);
    let (entered, resume) = log.pause_live(LivePausePoint::ValidatedBeforePublish);
    let adopter = log.clone();
    let token = extent.token;
    let auth = authority(&config);
    let adopt = std::thread::spawn(move || adopter.adopt_live_extent(auth, token, through, false));
    entered.recv_timeout(PROGRESS_CAP).unwrap();
    // The adoption holds its round gate but no state lock while it validates.
    // A checkpoint position proof therefore completes without waiting for it.
    assert_eq!(log.persist_wal_through(0).unwrap(), 0);
    assert_eq!(
        log.receipt_count(),
        0,
        "the concurrent proof adopts nothing by itself"
    );
    resume.send(()).unwrap();
    assert_eq!(adopt.join().unwrap().unwrap().0.receipt_count, 1);
    assert_durable_position_covers(&log, through);
}

fn assert_durable_position_covers(log: &PartitionLog, through: u64) {
    assert!(
        log.persist_wal_through(through).unwrap() >= through,
        "the position proof covers the adopted frame"
    );
}

/// A probe of the adopted prefix is answered from memory while a background
/// round holds the extent gate across a stalled read. Before the memory answer
/// moved above that gate, the probe waited for the whole round.
#[test]
fn adopted_prefix_probe_answers_above_a_held_round_gate() {
    let (_temp, config, log) = fixture();
    let log = std::sync::Arc::new(log);
    let extent = log.lease_live_extent(authority(&config)).unwrap().0;
    let (_, first) = encoded(&config, vec![batch(&config, 0)], 0);
    write(&extent, 0, &first);
    let first_end = first.len() as u64;
    let adopted = log
        .adopt_live_extent(authority(&config), extent.token, first_end, false)
        .unwrap()
        .0;
    assert_eq!(adopted.adopted_end, first_end);
    // A second frame gives a background round work. The pause lands after that
    // round took the extent gate and while it validates the frame.
    let (_, second) = encoded(&config, vec![batch(&config, 1)], first_end);
    write(&extent, first_end, &second);
    let end = first_end + second.len() as u64;
    let (entered, resume) = log.pause_live(LivePausePoint::ValidateUnlocked);
    let token = extent.token;
    let (probe_reply, probe_done) = std::sync::mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let round = scope.spawn(|| {
            log.adopt_live_extent(authority(&config), token, end, false)
                .map(|(summary, _)| summary)
        });
        entered
            .recv_timeout(PROGRESS_CAP)
            .expect("the background round holds the extent gate");
        scope.spawn(|| {
            let result = log
                .adopt_live_extent(authority(&config), token, adopted.adopted_end, false)
                .map(|(summary, _)| summary);
            let _ = probe_reply.send(result);
        });
        let probe = probe_done.recv_timeout(PROGRESS_CAP);
        resume.send(()).expect("release the background round");
        let summary = round
            .join()
            .expect("the background round joins")
            .expect("the background round adopts the second frame");
        let probe = probe
            .expect("the adopted-prefix probe is answered while the gate is held")
            .expect("the probe succeeds");
        assert_eq!(
            probe.adopted_end, adopted.adopted_end,
            "the probe returns the published adopted prefix"
        );
        assert_eq!(
            probe.receipt_count, adopted.receipt_count,
            "the probe returns the published receipt count"
        );
        assert_eq!(
            probe.receipt_digest, adopted.receipt_digest,
            "the probe returns the published receipt digest"
        );
        assert_eq!(
            summary.adopted_end, end,
            "the held round still publishes its declared prefix"
        );
    });
}
