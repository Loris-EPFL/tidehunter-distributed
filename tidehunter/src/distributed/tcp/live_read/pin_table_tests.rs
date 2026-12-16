//! The lane pin table (design P1): one owner pin per `(authority, session,
//! generation, file)`, held by the lane and not by the grant.
//!
//! A grant is a ring and a namespace attachment; the pin is what defers the
//! file's retirement. The idle close keeps the pin, so reopening a grant of the
//! same file runs no `ResolveLiveRecords` exchange. The table is bounded and
//! evicts least recently used entries, but only after dropping every grant of
//! the victim file: a read is never admitted against a released pin.

use super::*;

/// Owner control exchanges the lane sent, plus the fixture resolve below.
/// `metadata_requests` counts every request the lane's client sends, so a
/// release is visible here and a resolve is counted by `pin_resolves`.
fn metadata_requests(lane: &Lane) -> u64 {
    lane.metrics.snapshot().counts.metadata_requests
}

/// A lane whose serving-generation members all take `open_permanent`: no
/// cached grant, a real controller pool fixture for two local WAL files, and a
/// covered export list.
fn permanent_lane() -> Lane {
    use crate::distributed::nvmeof::NvmeofTransport;
    use crate::distributed::nvmeof::live_connect::{LiveConnectionRegistry, RegistryMode};
    use crate::distributed::tcp::LiveExportInfo;
    let mut lane = lane(4);
    lane.cache.grants.clear();
    lane.cache.pins.clear();
    lane.client.expected.wal_file_bytes = 8192;
    lane.client.live_exports = Some((
        1,
        LiveExportInfo {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            wal_file_bytes: 8192,
            block_size: 4096,
            exported_files: 2,
        },
        2,
    ));
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(&lane._dir.path().join("registry"), RegistryMode::Retire)
                .unwrap(),
            8,
            4,
        )
        .unwrap(),
    );
    lane.client.set_live_pool(pool.clone());
    for (file, position) in [(0u64, lane.a), (1, lane.b)] {
        let path = lane._dir.path().join(format!("wal-{file}"));
        register_permanent_local(&lane.client, &position, &path);
        let target = permanent_local_target(&lane.client, &position);
        let config = lane.client.live_config.as_ref().unwrap();
        pool.cache_local_shared_namespace(&target, &config.host_nqn, config.host_id, &path)
            .unwrap();
    }
    // The client owns the pool, so it outlives this helper.
    drop(pool);
    lane
}

/// Publish the real owner pin a resolve of this fixture file returns, so the
/// owner's own `victims_pinned` predicate names the file and accepts the
/// lane's `ReleaseLiveEpochPin`.
///
/// The pin names session 0, which no control connection ever uses (real
/// sessions start at 1), so the owner's close sweep
/// (`release_session_pins`) cannot remove the fixture pin under the test: the
/// lane releases it explicitly.
fn publish_owner_pin(lane: &Lane, file: u64, token: [u8; 16]) {
    use crate::distributed::nvmeof::live_storage::{LiveEpochPin, LiveReadPin};
    let pin = LiveReadPin::new(
        fixture_segment(lane, file),
        Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    );
    let replaced = lane._running.node.inventory.lock().live_pins.insert(
        token,
        LiveEpochPin {
            epoch: 1,
            session: 0,
            files: vec![pin],
        },
    );
    assert!(
        replaced.is_none(),
        "the fixture pin token {token:?} is unique"
    );
}

/// The WAL file `file` of the lane fixture's generation 1.
fn fixture_segment(lane: &Lane, file: u64) -> LiveWalSegment {
    LiveWalSegment {
        database: [51; 16],
        partition: 2,
        epoch: 1,
        generation: 1,
        file_index: file,
        path: lane._dir.path().join(format!("wal-{file}")),
        bytes: 8192,
        device: 0,
        inode: 0,
        block_size: 4096,
    }
}

/// A file grant over the lane fixture's WAL `file`, without a pin: the caller
/// owns the table entries so it can place them in the LRU order it needs.
fn fixture_grant(lane: &mut Lane, file: u64, _position: VersionPosition) {
    let segment = fixture_segment(lane, file);
    let namespace = Arc::new(
        LiveNamespace::open_local_file(
            &segment.path,
            8192,
            4096,
            LiveNamespaceAccess::ReadOnly,
        )
        .unwrap(),
    );
    let ring = lane.cache.ring.get_or_insert_with(|| {
        LiveIo::new_shared(4096, 4, 65536, false).unwrap()
    });
    let slot = ring.attach(namespace).unwrap();
    lane.cache.grants.push(Grant {
        id: lane.cache.next_grant,
        scope: GrantScope {
            generation: 1,
            partition: 2,
            subsystem: file,
            files_per_subsystem: 1,
            file_bytes: 8192,
            slots: vec![Some(slot)],
        },
        authority: 1,
        session: 1,
        active: 0,
        ring_epoch: 0,
        last_used: 0,
        broken: false,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    });
    lane.cache.next_grant += 1;
}

/// One read of `position` through the lane, returning its result.
fn read(lane: &mut Lane, position: VersionPosition) -> Result<Vec<Bytes>, TcpError> {
    lane.submit(vec![position]);
    lane.collect(1).pop().expect("the read completes").result
}

/// The owner pin of `file` in the lane table, if any.
fn lane_pin(lane: &Lane, file: u64) -> Option<[u8; 16]> {
    lane.cache
        .pins
        .iter()
        .find(|pin| pin.file == file && pin.generation == 1)
        .map(|pin| pin.token)
}

#[test]
fn cold_grant_reuses_the_lane_pin_across_grant_close() {
    let mut lane = permanent_lane();
    let token = [0x51; 16];
    lane.cache.fixture_pins.push_back(token);
    let a = lane.a;
    let expected = member_frame(&lane.first, &a);
    assert_eq!(
        read(&mut lane, a).unwrap(),
        vec![expected.clone()],
        "the first cold grant serves the exact member bytes"
    );
    assert_eq!(
        lane.cache.pin_resolves, 1,
        "one ResolveLiveRecords published the lane pin"
    );
    assert_eq!(
        lane.cache
            .pins
            .iter()
            .map(|pin| pin.token)
            .collect::<Vec<_>>(),
        vec![token],
        "the lane holds exactly the one owner pin"
    );
    assert_eq!(
        metadata_requests(&lane),
        0,
        "the open and the read send no release exchange"
    );
    // The idle close in `live_lane`: grants die, the pin stays.
    lane.cache.close(&mut lane.client).expect("the idle close");
    assert!(lane.cache.grants.is_empty(), "the idle close drops grants");
    assert_eq!(
        lane_pin(&lane, 0),
        Some(token),
        "the idle close keeps the lane pin"
    );
    assert_eq!(
        read(&mut lane, a).unwrap(),
        vec![expected],
        "the reopened grant serves the same member bytes"
    );
    assert_eq!(
        lane.cache.pin_resolves, 1,
        "the reopened grant reuses the pin: no second ResolveLiveRecords"
    );
    assert_eq!(
        metadata_requests(&lane),
        0,
        "reopening the grant releases no pin"
    );
}

#[test]
fn lane_pin_table_is_cleared_on_session_advance() {
    let mut lane = permanent_lane();
    let old = [0x52; 16];
    lane.cache.fixture_pins.push_back(old);
    let a = lane.a;
    read(&mut lane, a).unwrap();
    assert_eq!(lane.cache.pins.len(), 1, "one pin before the advance");
    // The read lane aborts its session on a failed exchange; the next read
    // replaces it. The owner releases the closed session's pins itself.
    lane.client.broken = true;
    lane.client
        .replace_read_session(Instant::now() + Duration::from_secs(1))
        .unwrap();
    let session = lane.client.read_session();
    assert_eq!(session, 2, "premise: the replacement advances the session");
    let exchanges = metadata_requests(&lane);
    lane.cache.sync_client_session(&lane.client);
    assert!(
        lane.cache.pins.is_empty(),
        "the dead session's entries are dropped"
    );
    assert_eq!(
        metadata_requests(&lane),
        exchanges,
        "a closed session's pins need no release exchange"
    );
    // The next grant resolves once under the new session. Its pin is
    // published, because the retirement below releases it to the owner.
    let token = [0x53; 16];
    publish_owner_pin(&lane, 0, token);
    lane.cache.fixture_pins.push_back(token);
    assert_eq!(
        read(&mut lane, a).unwrap(),
        vec![member_frame(&lane.first, &a)],
        "the new session serves the member"
    );
    assert_eq!(lane.cache.pin_resolves, 2, "exactly one new resolve");
    assert_eq!(
        lane.cache
            .pins
            .iter()
            .map(|pin| pin.session)
            .collect::<Vec<_>>(),
        vec![session],
        "the pin belongs to the new session only"
    );
    // Retirement of file 0 then succeeds: the lane gives up the grant and the
    // pin, and no pin of the earlier session can block it.
    lane.cache
        .evict_retirement_files(&mut lane.client, 1, &[0])
        .expect("the retirement eviction");
    assert!(lane.cache.pins.is_empty(), "no pin is retained for file 0");
    assert_eq!(
        metadata_requests(&lane),
        exchanges + 1,
        "one release exchange for the retained pin"
    );
}

#[test]
fn retirement_still_blocks_on_a_retained_lane_pin() {
    let mut lane = permanent_lane();
    let token = [0x54; 16];
    publish_owner_pin(&lane, 0, token);
    assert!(
        lane._running.node.inventory.lock().victims_pinned(1, &[0]),
        "the owner pin names file 0"
    );
    // Seed the table with the pin a resolve published. The next grant hits it,
    // so this read runs no owner exchange at all.
    assert!(
        lane.cache
            .adopt_pin(&mut lane.client, 1, 1, 0, token)
            .unwrap(),
        "the lane adopts the published pin"
    );
    let a = lane.a;
    let expected = member_frame(&lane.first, &a);
    assert_eq!(
        read(&mut lane, a).unwrap(),
        vec![expected.clone()],
        "the pinned file serves its exact member bytes"
    );
    assert_eq!(lane.cache.pin_resolves, 0, "the hit runs no resolve");
    // The idle close drops the grant and keeps the pin: retirement still
    // defers on the pin alone.
    lane.cache.close(&mut lane.client).expect("the idle close");
    assert_eq!(lane.cache.pins.len(), 1, "the pin outlives the grant");
    assert!(
        lane._running.node.inventory.lock().victims_pinned(1, &[0]),
        "the retained lane pin still names file 0"
    );
    // The lane's retirement eviction releases it, after dropping every grant
    // of that file, so the owner may retire the file.
    lane.cache
        .evict_retirement_files(&mut lane.client, 1, &[0])
        .expect("the retirement eviction");
    assert!(
        !lane._running.node.inventory.lock().victims_pinned(1, &[0]),
        "the lane gave the pin up"
    );
    assert!(
        !owner_holds_live_pin(&lane._running.node, token),
        "the owner released the token the lane released"
    );
}

#[test]
fn pin_table_lru_bound_releases_the_victim() {
    let mut lane = permanent_lane();
    // File 0 holds an in-flight read, so its pin is never chosen. File 1 is
    // idle and is the next oldest entry.
    let a = lane.a;
    fixture_grant(&mut lane, 0, a);
    {
        let ring = lane.cache.ring.as_mut().expect("shared lane ring");
        let slot = lane.cache.grants[0]
            .scope
            .slot(&a)
            .expect("the file 0 slot is attached");
        let plan = ring
            .plan_read_request_at(slot, &[(0, 1)])
            .expect("the busy read plans");
        ring.submit_planned_reads_traced(
            99,
            plan,
            Instant::now() + Duration::from_secs(10),
            None,
        )
        .unwrap();
    }
    lane.cache.grants[0].active = 1;
    assert_eq!(
        lane.cache.grants[0].outstanding(),
        1,
        "the file 0 read is in flight"
    );
    let busy = [0x60; 16];
    let victim = [0x61; 16];
    // The victim's pin is published, because eviction releases it.
    publish_owner_pin(&lane, 1, victim);
    assert!(
        lane.cache
            .adopt_pin(&mut lane.client, 1, 1, 0, busy)
            .unwrap()
    );
    assert!(
        lane.cache
            .adopt_pin(&mut lane.client, 1, 1, 1, victim)
            .unwrap()
    );
    let b = lane.b;
    fixture_grant(&mut lane, 1, b);
    for file in 2..LIVE_READ_PIN_TABLE as u64 {
        let token = [u8::try_from(file).unwrap(); 16];
        assert!(
            lane.cache
                .adopt_pin(&mut lane.client, 1, 1, file, token)
                .unwrap(),
            "the table fills to its bound at file {file}"
        );
    }
    assert_eq!(lane.cache.pins.len(), LIVE_READ_PIN_TABLE, "the bound");
    let exchanges = metadata_requests(&lane);
    let next = [0x7f; 16];
    assert!(
        lane.cache
            .adopt_pin(&mut lane.client, 1, 1, 64, next)
            .unwrap(),
        "one more file fits by evicting a victim"
    );
    assert_eq!(
        lane.cache.pins.len(),
        LIVE_READ_PIN_TABLE,
        "the table stays at its bound"
    );
    assert_eq!(
        lane_pin(&lane, 0),
        Some(busy),
        "the file with a read in flight keeps its pin"
    );
    assert_eq!(
        lane_pin(&lane, 1),
        None,
        "the least recently used idle file is the victim"
    );
    assert_eq!(lane_pin(&lane, 64), Some(next), "the new file is pinned");
    assert_eq!(
        metadata_requests(&lane),
        exchanges + 1,
        "exactly one release exchange for the victim"
    );
    assert!(
        !lane
            .cache
            .grants
            .iter()
            .any(|grant| grant.scope.serves_file(1, 1)),
        "the victim's idle grant was retired before its pin was released"
    );
    // Drain the file-0 operation: a ring must never drop with DMA outstanding.
    let deadline = Instant::now() + PROGRESS_CAP;
    while lane
        .cache
        .ring
        .as_ref()
        .is_some_and(|ring| ring.outstanding() > 0)
    {
        let _ = lane.cache.ring.as_mut().unwrap().progress();
        assert!(Instant::now() < deadline, "the busy read drains");
        let _ = lane
            .cache
            .ring
            .as_mut()
            .unwrap()
            .wait(Duration::from_millis(1));
    }
    lane.cache.grants[0].active = 0;
}

#[test]
fn a_read_after_session_advance_and_retirement_fails_closed() {
    let mut lane = permanent_lane();
    let token = [0x55; 16];
    lane.cache.fixture_pins.push_back(token);
    let a = lane.a;
    let before = member_frame(&lane.first, &a);
    assert_eq!(
        read(&mut lane, a).unwrap(),
        vec![before],
        "the pre-retirement read serves the member"
    );
    // A new session: the old entries are dropped without a release exchange.
    lane.client.broken = true;
    lane.client
        .replace_read_session(Instant::now() + Duration::from_secs(1))
        .unwrap();
    lane.cache.sync_client_session(&lane.client);
    assert!(lane.cache.pins.is_empty(), "no token of the dead session");
    // Retirement of file 0 completes: the lane drops the grant and the owner
    // may release the file.
    lane.cache
        .evict_retirement_files(&mut lane.client, 1, &[0])
        .expect("the retirement eviction");
    assert!(lane.cache.grants.is_empty(), "the victim grant is gone");
    // Rewrite the member's bytes: a read served from the retired grant would
    // return them, so the failure proves the grant is gone.
    let offset = a.address.offset % 8192;
    std::fs::OpenOptions::new()
        .write(true)
        .open(lane._dir.path().join("wal-0"))
        .unwrap()
        .write_all_at(&vec![0; a.address.len as usize], offset)
        .unwrap();
    // No fixture token is armed and the control exchange is capped at zero,
    // so the read must run a real resolve and that exchange fails. It must not
    // serve the rewritten bytes from a grant of the retired session.
    lane.client.reactor.control_cap = Some(Duration::ZERO);
    read(&mut lane, a).expect_err("a retired file cannot be re-served");
    assert!(
        lane.cache.pin_resolves > 1,
        "the read re-resolved instead of reusing the dead session's pin, done {} times",
        lane.cache.pin_resolves
    );
    assert!(lane.cache.pins.is_empty(), "no pin was adopted");
    lane.client.reactor.control_cap = None;
}

/// A failed idle release must not outlive its control session. The owner
/// releases a closed session's pins with the session, so the queued release is
/// discarded without an exchange: the next read succeeds and a retirement
/// eviction still returns true instead of deferring on a token the owner no
/// longer holds.
#[test]
fn a_failed_idle_release_is_dropped_when_the_session_advances() {
    let mut lane = permanent_lane();
    let stale = [0x59; 16];
    publish_owner_pin(&lane, 0, stale);
    // A release under the wrong authority fails and stays queued, exactly as a
    // refused idle release does.
    lane.cache.unreleased.push(UnreleasedPin {
        authority: 2,
        session: 1,
        token: stale,
    });
    assert!(lane.cache.close(&mut lane.client).is_err());
    assert_eq!(
        lane.cache.unreleased.len(),
        1,
        "the refused release is retained for the owning session"
    );
    // The read lane replaces its aborted session; the owner releases the old
    // session's pins with it.
    lane.client.broken = true;
    lane.client
        .replace_read_session(Instant::now() + Duration::from_secs(1))
        .unwrap();
    let exchanges = metadata_requests(&lane);
    let token = [0x5a; 16];
    // Published, because the retirement eviction below releases it.
    publish_owner_pin(&lane, 0, token);
    lane.cache.fixture_pins.push_back(token);
    let a = lane.a;
    assert_eq!(
        read(&mut lane, a).unwrap(),
        vec![member_frame(&lane.first, &a)],
        "the read after the session advance succeeds"
    );
    assert!(
        lane.cache.unreleased.is_empty(),
        "the closed session's release was dropped"
    );
    assert_eq!(
        metadata_requests(&lane),
        exchanges,
        "no exchange was spent on a closed session"
    );
    // No pin of the dead session remains, so retirement of its file proceeds.
    lane.cache
        .evict_retirement_files(&mut lane.client, 1, &[0])
        .expect("the retirement eviction returns true");
    assert!(
        lane.cache.pins.is_empty(),
        "the retirement eviction released the file's pin"
    );
}

/// A subsystem grant serves only the files it attached. Its 1024-file scope
/// must not claim every pin as served: 17 files of one subsystem then fit by
/// evicting a detached file's pin, instead of retiring the whole grant or
/// parking for a slot that never frees.
#[test]
fn a_subsystem_grant_serves_only_attached_slots() {
    let mut lane = permanent_lane();
    // One busy subsystem grant with only file 0 attached: a detached file's pin
    // is not served by it, and the grant itself is not idle.
    let handle = Arc::new(
        LiveNamespace::open_local_file(
            &lane._dir.path().join("wal-0"),
            8192,
            4096,
            LiveNamespaceAccess::ReadShared,
        )
        .unwrap(),
    );
    let io = lane.cache.ring.as_mut().expect("shared lane ring");
    let mut slots = vec![None; 1024];
    slots[0] = Some(io.attach(handle).unwrap());
    let attached_slot = slots[0].expect("attached slot");
    lane.cache.grants.push(Grant {
        id: lane.cache.next_grant,
        scope: GrantScope {
            generation: 1,
            partition: 2,
            subsystem: 0,
            files_per_subsystem: 1024,
            file_bytes: 8192,
            slots,
        },
        authority: 1,
        session: 1,
        active: 0,
        ring_epoch: 0,
        last_used: 0,
        broken: false,
        lost: false,
        #[cfg(test)]
        controller_lost: None,
        lease: None,
    });
    lane.cache.next_grant += 1;
    {
        let ring = lane.cache.ring.as_mut().expect("shared lane ring");
        let plan = ring
            .plan_read_request_at(attached_slot, &[(0, 1)])
            .expect("the busy read plans");
        ring.submit_planned_reads_traced(
            99,
            plan,
            Instant::now() + Duration::from_secs(10),
            None,
        )
        .unwrap();
    }
    lane.cache.grants[0].active = 1;
    assert_eq!(lane.cache.grants[0].outstanding(), 1, "the grant is busy");
    // File 1 is the least recently used detached entry, so eviction releases
    // its pin: publish it so that release succeeds.
    publish_owner_pin(&lane, 1, [0xa1; 16]);
    // Sixteen pins of detached files fill the table.
    for file in 1..=LIVE_READ_PIN_TABLE as u64 {
        let token = [u8::try_from(0xa0 + file).unwrap(); 16];
        assert!(
            lane.cache
                .adopt_pin(&mut lane.client, 1, 1, file, token)
                .unwrap(),
            "the table fills at file {file}"
        );
    }
    assert_eq!(lane.cache.pins.len(), LIVE_READ_PIN_TABLE, "the bound");
    // One more detached file fits by evicting a detached pin: the busy grant
    // is neither retired nor treated as serving it.
    let next_file = LIVE_READ_PIN_TABLE as u64 + 1;
    let next = [0xbf; 16];
    assert!(
        lane.cache
            .adopt_pin(&mut lane.client, 1, 1, next_file, next)
            .unwrap(),
        "a detached slot leaves the pin evictable, no retry park"
    );
    assert_eq!(lane.cache.pins.len(), LIVE_READ_PIN_TABLE, "the bound");
    assert_eq!(lane.cache.grants.len(), 1, "the busy grant is not retired");
    assert_eq!(
        lane.cache.grants[0].outstanding(),
        1,
        "the grant keeps its in-flight read"
    );
    assert_eq!(
        lane_pin(&lane, next_file),
        Some(next),
        "the new file is pinned"
    );
    // Drain the grant: a ring must never drop with DMA outstanding.
    let deadline = Instant::now() + PROGRESS_CAP;
    while lane
        .cache
        .ring
        .as_ref()
        .is_some_and(|ring| ring.outstanding() > 0)
    {
        let _ = lane.cache.ring.as_mut().unwrap().progress();
        assert!(Instant::now() < deadline, "the busy read drains");
        let _ = lane
            .cache
            .ring
            .as_mut()
            .unwrap()
            .wait(Duration::from_millis(1));
    }
    lane.cache.grants[0].active = 0;
}

/// A pin table whose eviction fails must not lose the freshly resolved token:
/// `adopt_pin` hands it to the same release path, so no owner pin outlives the
/// failed admission. Here one queued release names the wrong authority epoch
/// (the owner refuses it) and the eviction's release returns that error.
#[test]
fn a_failed_eviction_hands_the_fresh_token_back() {
    let mut lane = permanent_lane();
    // File 0 is the least recently used entry, so eviction releases its pin;
    // that release must succeed, or the failure would not be the stale one.
    publish_owner_pin(&lane, 0, [0x80; 16]);
    // A published pin released under the wrong epoch: the owner refuses it, so
    // `release_pending` reports an error and keeps it queued.
    let stale = [0x71; 16];
    publish_owner_pin(&lane, 99, stale);
    lane.cache.unreleased.push(UnreleasedPin {
        authority: 2,
        session: 1,
        token: stale,
    });
    for file in 0..LIVE_READ_PIN_TABLE as u64 {
        let token = [u8::try_from(0x80 + file).unwrap(); 16];
        assert!(
            lane.cache
                .adopt_pin(&mut lane.client, 1, 1, file, token)
                .unwrap(),
            "the table fills at file {file}"
        );
    }
    assert_eq!(lane.cache.pins.len(), LIVE_READ_PIN_TABLE, "the bound");
    let fresh = [0x72; 16];
    publish_owner_pin(&lane, 64, fresh);
    let room = lane.cache.adopt_pin(&mut lane.client, 1, 1, 64, fresh);
    assert!(
        room.is_err(),
        "the refused release is reported, not hidden: {room:?}"
    );
    assert!(
        !owner_holds_live_pin(&lane._running.node, fresh),
        "the fresh token was handed back through the lane's release path"
    );
    assert!(
        lane.cache.pins.iter().all(|pin| pin.token != fresh),
        "no entry holds the fresh token"
    );
    assert_eq!(
        lane.cache.pins.len(),
        LIVE_READ_PIN_TABLE - 1,
        "the victim entry went and the fresh one was not admitted"
    );
    assert_eq!(
        lane.cache.unreleased,
        vec![UnreleasedPin {
            authority: 2,
            session: 1,
            token: stale,
        }],
        "only the wrong-epoch token stays queued"
    );
}

/// The idle release empties the table, and the read after it resolves again:
/// the released token is never reused. This is the cache half of the lane
/// worker's idle bound (`LANE_PIN_IDLE_RELEASE`).
#[test]
fn release_pins_empties_the_table_and_the_next_read_resolves() {
    let mut lane = permanent_lane();
    let first = [0x57; 16];
    // Published, because the idle release below releases it to the owner.
    publish_owner_pin(&lane, 0, first);
    lane.cache.fixture_pins.push_back(first);
    let a = lane.a;
    let expected = member_frame(&lane.first, &a);
    assert_eq!(
        read(&mut lane, a).unwrap(),
        vec![expected.clone()],
        "the first read holds the lane pin"
    );
    assert_eq!(lane.cache.pin_resolves, 1);
    lane.cache.close(&mut lane.client).expect("the idle close");
    lane.cache
        .release_pins(&mut lane.client)
        .expect("the idle release");
    assert!(
        lane.cache.pins.is_empty(),
        "the release empties the pin table"
    );
    assert_eq!(
        metadata_requests(&lane),
        1,
        "one release exchange, none for the grant close"
    );
    let next = [0x58; 16];
    lane.cache.fixture_pins.push_back(next);
    assert_eq!(
        read(&mut lane, a).unwrap(),
        vec![expected],
        "the read after the release serves the same bytes"
    );
    assert_eq!(
        lane.cache.pin_resolves, 2,
        "the read after the release resolves again"
    );
    assert_eq!(
        lane_pin(&lane, 0),
        Some(next),
        "the new window holds the new pin"
    );
}

/// The idle close of a lane keeps its pins, so closing the database must
/// release them through the owning session before the owner's Seal. The owner
/// refuses a seal while a pin of the sealed generation exists
/// (`NodeInventory::seal_epoch`), so a retained pin would fail the close.
#[test]
fn shutdown_releases_retained_lane_pins() {
    let mut lane = permanent_lane();
    let token = [0x56; 16];
    publish_owner_pin(&lane, 0, token);
    assert!(
        lane.cache
            .adopt_pin(&mut lane.client, 1, 1, 0, token)
            .unwrap()
    );
    let a = lane.a;
    read(&mut lane, a).unwrap();
    lane.cache.close(&mut lane.client).expect("the idle close");
    assert_eq!(
        lane.cache.pins.len(),
        1,
        "premise: the idle close retains the pin"
    );
    assert!(
        owner_holds_live_pin(&lane._running.node, token),
        "premise: the owner still holds the retained pin"
    );
    let mut done = Vec::new();
    lane.cache
        .shutdown(&mut lane.client, 1, &mut done)
        .expect("the lane stops");
    assert!(
        lane.cache.pins.is_empty(),
        "the stop releases every lane pin"
    );
    assert!(
        !owner_holds_live_pin(&lane._running.node, token),
        "the owner released the pin through its session"
    );
    assert!(
        lane._running.node.inventory.lock().live_pins.is_empty(),
        "the owner holds no pin, so its Seal cannot refuse"
    );
}
