//! The revision wait for archive retirement status.

use super::*;

#[test]
fn archive_retirement_status_wait_replies_immediately_on_change() {
    let (_temp, config, node, entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-immediate");
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let Response::RetireArchiveFilesAccepted(accepted) = live_fencing::extent_exchange(
        &node,
        Request::RetireArchiveFiles {
            epoch: 2,
            request_id: 1,
            victims,
            proofs,
        },
    ) else {
        panic!("expected archive retirement accepted");
    };
    assert!(accepted.durable_root, "the durable root must be installed");
    let asked = std::time::Instant::now();
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::WaitLiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: false,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
            wait_after_revision: 0,
            max_wait_ms: 5_000,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    // The deadline reply carries the same status, only later.
    assert!(
        asked.elapsed() < Duration::from_secs(5),
        "the wait replied at its deadline"
    );
    assert_eq!(
        status.status_revision,
        entries.len() as u64,
        "the wait must reply immediately with the new revision"
    );
    assert_eq!(
        status.retired.len(),
        entries.len(),
        "the reply must carry the retired entries"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_status_wait_replies_at_deadline() {
    let (_temp, _config, node, _entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-deadline");
    let Response::LiveArchiveRetirementStatus(status) = live_fencing::extent_exchange(
        &node,
        Request::WaitLiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: false,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
            wait_after_revision: 0,
            max_wait_ms: 50,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    assert_eq!(
        status.status_revision, 0,
        "the deadline reply must carry the unchanged revision"
    );
    assert!(
        status.retired.is_empty(),
        "no retirement happened before the deadline"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_status_wait_wakes_many_waiters() {
    let (_temp, config, node, entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-many");
    let waiters = 8u64;
    let mut channels = Vec::new();
    let parked = std::time::Instant::now();
    for id in 1..=waiters {
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(
            command(
                &node,
                id,
                Request::WaitLiveArchiveRetirementStatus {
                    epoch: 2,
                    include_carryover: false,
                    after_status_revision: None,
                    after_retired: None,
                    limit: 256,
                    wait_after_revision: 0,
                    max_wait_ms: 5_000,
                },
                4096,
                &completed,
            )
            .is_ok()
        );
        channels.push((id, completions));
    }
    let (victims, proofs) = archive_retirement_victims(&entries, config.partition.wal_file_bytes);
    let (retire_completed, retire_completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            waiters + 1,
            Request::RetireArchiveFiles {
                epoch: 2,
                request_id: 1,
                victims,
                proofs,
            },
            4096,
            &retire_completed,
        )
        .is_ok()
    );
    let retire = receive(&retire_completions, waiters + 1);
    assert!(
        matches!(retire.response, Ok(Response::RetireArchiveFilesAccepted(_))),
        "the retirement must be accepted"
    );
    for (id, completions) in channels {
        let completion = receive(&completions, id);
        let Response::LiveArchiveRetirementStatus(status) = completion
            .response
            .unwrap_or_else(|error| panic!("waiter {id} failed: {error}"))
        else {
            panic!("waiter {id} must receive a status reply");
        };
        assert_eq!(
            status.status_revision,
            entries.len() as u64,
            "waiter {id} must wake on the status change"
        );
        assert_eq!(
            status.retired.len(),
            entries.len(),
            "waiter {id} must carry the retired entries"
        );
    }
    // A waiter nobody wakes carries the same status at its deadline.
    assert!(
        parked.elapsed() < Duration::from_secs(5),
        "the status change did not wake the waiters before their deadline"
    );
    live_fencing::shutdown(&node, 2);
}

#[test]
fn archive_retirement_status_wait_released_on_fence() {
    let (_temp, _config, node, _entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-fence");
    let (waiter_completed, waiter_completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            1,
            Request::WaitLiveArchiveRetirementStatus {
                epoch: 2,
                include_carryover: false,
                after_status_revision: None,
                after_retired: None,
                limit: 256,
                wait_after_revision: 0,
                max_wait_ms: 5_000,
            },
            4096,
            &waiter_completed,
        )
        .is_ok()
    );
    let (fence_completed, fence_completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            2,
            Request::Fence {
                holder: Default::default(),
                epoch: 3,
                starts: Vec::new(),
                unsynced_bytes: 0,
            },
            4096,
            &fence_completed,
        )
        .is_ok()
    );
    let fence = receive(&fence_completions, 2);
    assert!(
        matches!(fence.response, Ok(Response::Status(_))),
        "the fence must succeed"
    );
    let waiter = waiter_completions
        .recv_timeout(Duration::from_secs(2))
        .expect("fence must release the parked waiter before its deadline");
    assert_eq!(waiter.id, 1);
    let error = match waiter.response {
        Err(error) => error,
        Ok(_) => panic!("fence must close the archive epoch"),
    };
    assert!(
        error
            .to_string()
            .contains("archive snapshot is not open for this epoch"),
        "fence must return the epoch error: {error}"
    );
    live_fencing::shutdown(&node, 3);
}

#[test]
fn archive_retirement_status_wait_refuses_past_bound() {
    let (_temp, _config, node, _entries, _ready) =
        archive_retirement_fixture("archive-retire-wait-bound");
    let mut channels = Vec::new();
    for id in 1..=16u64 {
        let (completed, completions) = mpsc::sync_channel(1);
        assert!(
            command(
                &node,
                id,
                Request::WaitLiveArchiveRetirementStatus {
                    epoch: 2,
                    include_carryover: false,
                    after_status_revision: None,
                    after_retired: None,
                    limit: 256,
                    wait_after_revision: 0,
                    max_wait_ms: 5_000,
                },
                4096,
                &completed,
            )
            .is_ok()
        );
        channels.push((id, completions));
    }
    // A control queued after the waiters confirms all 16 are parked before the
    // seventeenth wait is submitted.
    let Response::LiveArchiveRetirementStatus(_) = live_fencing::extent_exchange(
        &node,
        Request::LiveArchiveRetirementStatus {
            epoch: 2,
            include_carryover: false,
            after_status_revision: None,
            after_retired: None,
            limit: 256,
        },
    ) else {
        panic!("expected archive retirement status");
    };
    let (refused_completed, refused_completions) = mpsc::sync_channel(1);
    assert!(
        command(
            &node,
            17,
            Request::WaitLiveArchiveRetirementStatus {
                epoch: 2,
                include_carryover: false,
                after_status_revision: None,
                after_retired: None,
                limit: 256,
                wait_after_revision: 0,
                max_wait_ms: 5_000,
            },
            4096,
            &refused_completed,
        )
        .is_ok()
    );
    let refused = receive(&refused_completions, 17);
    let error = match refused.response {
        Err(error) => error,
        Ok(_) => panic!("a wait past the bound must be refused"),
    };
    assert_eq!(
        error.kind(),
        io::ErrorKind::WouldBlock,
        "a wait past the bound must be a typed WouldBlock: {error}"
    );
    assert!(
        error.to_string().contains("waiters are full"),
        "the refusal must name the waiter bound: {error}"
    );
    live_fencing::shutdown(&node, 2);
}
