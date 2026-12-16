//! Owner-wide shared live-pin set, lane release handshake and atomic leases.

use super::*;

fn fixture_location() -> PinLocation {
    PinLocation {
        bytes: 8192,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
        path: None,
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

fn ready(result: Result<PinAcquire, crate::distributed::tcp::TcpError>) -> (PinLocation, PinLease) {
    match result.expect("the owner pin resolve finishes") {
        PinAcquire::Ready { location, lease } => (location, lease),
        PinAcquire::Wait => panic!("the owner pin resolve unexpectedly waits"),
    }
}

fn waited(result: Result<PinAcquire, crate::distributed::tcp::TcpError>) {
    match result.expect("the owner pin resolve finishes") {
        PinAcquire::Wait => {}
        other => panic!("expected full-set wait, got {other:?}"),
    }
}

fn pending_state(position: VersionPosition) -> InFlightRequest {
    InFlightRequest {
        positions: vec![position],
        deadline: Instant::now() + Duration::from_secs(10),
        retries: 0,
        controller_losses: 0,
        io_deadline: None,
        trace: None,
        slots: vec![Slot::Pending],
        output: vec![None],
        pending: 1,
        first_pending: 0,
        flights: 0,
        error: None,
        submitted_at: None,
        last_cqe: None,
        waiting_pool: false,
        waiting_pins: false,
        open_controller_loss: false,
        connect_since: None,
    }
}

#[test]
fn shared_pin_is_refcounted_across_lanes() {
    let mut lane = lane(4);
    let pins = Arc::new(OwnerPins::new(4, None).unwrap());
    pins.push_fixture_pin([0; 16]);
    let key = (1, 2, 1, 0);
    let (_, lease) = ready(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        0,
        lane.a.address,
        None,
        deadline(),
    ));
    assert_eq!(pins.refs(key), 1, "resolve takes one reference atomically");
    assert!(pins.attach(key), "a second lane references the same file");
    assert_eq!(pins.refs(key), 2);
    drop(lease);
    assert_eq!(pins.refs(key), 1, "dropping a lease releases one reference");
    assert!(
        pins.contains(key),
        "one lane still holds the slot reference"
    );
    pins.detach(key);
    assert_eq!(pins.refs(key), 0);
    assert!(pins.contains(key), "the unreferenced entry stays cached");
    assert_eq!(pins.count(), 1);
}

#[test]
fn full_pin_set_requests_one_release_episode_and_evicts_after_detach() {
    let mut lane = lane(4);
    let pins = Arc::new(OwnerPins::new(1, None).unwrap());
    pins.push_fixture_pin([0; 16]);
    pins.push_fixture_pin([0; 16]);
    let first = (1, 2, 1, 0);
    let second = (1, 2, 1, 1);
    let (_, first_lease) = ready(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        0,
        lane.a.address,
        Some(0),
        deadline(),
    ));
    let requester = Arc::new(AtomicBool::new(false));
    let other = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let flag = Arc::clone(&requester);
    pins.register_lane(0, Arc::new(move || flag.store(true, Ordering::Release)));
    let flag = Arc::clone(&other);
    pins.register_lane(
        1,
        Arc::new(move || {
            flag.fetch_add(1, Ordering::Release);
        }),
    );
    waited(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        1,
        lane.b.address,
        Some(0),
        deadline(),
    ));
    assert!(
        !requester.load(Ordering::Acquire),
        "the requester's own lane is not woken through its inbox waker"
    );
    assert_eq!(
        other.load(Ordering::Acquire),
        1,
        "another lane is asked to detach one idle slot once"
    );
    let fd = pins
        .wake_fd()
        .expect("the owner pin set has a release waiter eventfd");
    assert!(
        !readable(fd),
        "a Wait without a release does not signal the release eventfd"
    );
    // A second Wait while all entries are still referenced must not rebroadcast.
    waited(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        1,
        lane.b.address,
        Some(0),
        deadline(),
    ));
    assert_eq!(
        other.load(Ordering::Acquire),
        1,
        "the full-set episode is broadcast once until an actual release"
    );
    assert!(
        pins.take_release_request(),
        "the episode flag stays set until a release consumes it"
    );
    drop(first_lease);
    let (_, second_lease) = ready(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        1,
        lane.b.address,
        Some(0),
        deadline(),
    ));
    assert!(pins.contains(second));
    assert!(
        !pins.contains(first),
        "the unreferenced LRU entry is evicted for the new file"
    );
    assert_eq!(pins.count(), 1);
    drop(second_lease);
    assert_eq!(pins.count(), 1, "the cached second entry remains counted");
}

#[test]
fn release_one_idle_slot_detaches_only_that_files_slot() {
    let mut lane = lane(4);
    let first = (1, 2, 1, 0);
    let second = (1, 2, 1, 1);
    for (key, token) in [(first, [0x31; 16]), (second, [0x32; 16])] {
        lane.cache
            .owner_pins
            .install_test_pin(key, token, fixture_location(), 1);
        assert!(lane.cache.owner_pins.attach(key));
    }
    assert_eq!(lane.cache.grants.len(), 2);
    assert!(lane.cache.release_one_idle_slot(None));
    let attached = lane
        .cache
        .grants
        .iter()
        .map(|grant| {
            grant
                .scope
                .slots
                .iter()
                .filter(|slot| slot.is_some())
                .count()
        })
        .sum::<usize>();
    assert_eq!(attached, 1, "exactly one namespace slot is detached");
    assert_eq!(lane.cache.grants.len(), 2, "no whole grant is retired");
    let refs: Vec<usize> = [first, second]
        .into_iter()
        .map(|key| lane.cache.owner_pins.refs(key))
        .collect();
    assert_eq!(
        refs.iter().sum::<usize>(),
        1,
        "only the detached file's pin reference is released: {refs:?}"
    );
}

#[test]
fn lane_ensure_pin_waits_then_releases_one_slot_and_resolves_again() {
    let mut lane = lane(4);
    let pins = Arc::new(OwnerPins::new(1, None).unwrap());
    lane.cache.set_owner_pins(Arc::clone(&pins));
    lane.cache.set_owner_lane(0);
    let requester = Arc::new(AtomicBool::new(false));
    let other = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&requester);
    pins.register_lane(0, Arc::new(move || flag.store(true, Ordering::Release)));
    let flag = Arc::clone(&other);
    pins.register_lane(1, Arc::new(move || flag.store(true, Ordering::Release)));
    pins.push_fixture_pin([0; 16]);
    let key0 = (1, 2, 1, 0);
    let (_, mut lease) = match lane
        .cache
        .ensure_pin(&mut lane.client, 1, 2, lane.a.address, 1, 0, deadline())
        .expect("first file pins")
    {
        PinReady::Ready { location, lease } => (location, lease),
        PinReady::Wait => panic!("the empty pin set admits the first file"),
    };
    lease.disarm();
    assert_eq!(pins.refs(key0), 1);
    let wait = lane
        .cache
        .ensure_pin(&mut lane.client, 1, 2, lane.b.address, 1, 1, deadline())
        .expect("full pin set yields a wait");
    assert!(matches!(wait, PinReady::Wait));
    assert!(
        !requester.load(Ordering::Acquire),
        "the requester lane is not self-woken"
    );
    assert!(
        other.load(Ordering::Acquire),
        "another lane receives the release request"
    );
    assert_eq!(
        pins.refs(key0),
        0,
        "ensure_pin releases one of its own idle slots locally on Wait"
    );
    assert!(
        lane.cache.grants[0].scope.slots[0].is_none(),
        "release_one_idle_slot detached exactly the idle namespace slot"
    );
    pins.push_fixture_pin([0; 16]);
    let (_, mut lease1) = match lane
        .cache
        .ensure_pin(&mut lane.client, 1, 2, lane.b.address, 1, 1, deadline())
        .expect("second file resolves after the slot release")
    {
        PinReady::Ready { location, lease } => (location, lease),
        PinReady::Wait => panic!("the released slot made room"),
    };
    lease1.disarm();
    assert!(pins.contains((1, 2, 1, 1)));
    assert!(
        !pins.contains(key0),
        "the unreferenced old entry was evicted"
    );
}

#[test]
fn lane_open_grant_sets_waiting_pins_through_ensure_pin() {
    let mut lane = lane(4);
    let pins = Arc::new(OwnerPins::new(1, None).unwrap());
    lane.cache.set_owner_pins(Arc::clone(&pins));
    lane.cache.set_owner_lane(0);
    lane.cache
        .set_authority_handle(Arc::new(std::sync::atomic::AtomicU64::new(2)));
    lane.cache.grants[0].authority = 2;
    lane.cache.grants[0].scope.slots[0] = None;
    pins.push_fixture_pin([0; 16]);
    let _blocker = ready(pins.resolve(
        &mut lane.client,
        2,
        2,
        1,
        99,
        lane.a.address,
        Some(0),
        deadline(),
    ))
    .1;
    let a = lane.a;
    let mut state = pending_state(a);
    let opened = lane
        .cache
        .open_grant(
            &mut lane.client,
            2,
            &mut state,
            0,
            Duration::from_millis(1000),
        )
        .expect("full pin set returns a retry, not a failure");
    assert!(
        matches!(opened, Opened::Retry),
        "the request retries when ensure_pin waits"
    );
    assert!(
        state.waiting_pins,
        "waiting_pins routes the lane wait to the owner release eventfd"
    );
}

#[test]
fn owner_pin_set_holds_over_64_files_across_seven_generations_without_eviction() {
    let mut lane = lane(4);
    let pins = Arc::new(OwnerPins::new(OWNER_PIN_CAPACITY, None).unwrap());
    let mut keys = Vec::new();
    let mut leases = Vec::new();
    for generation in 1..=7u64 {
        for file in 0..12u64 {
            pins.push_fixture_pin([0; 16]);
            let key = (1, 2, generation, file);
            let (_, lease) = ready(pins.resolve(
                &mut lane.client,
                1,
                2,
                generation,
                file,
                lane.a.address,
                None,
                deadline(),
            ));
            keys.push(key);
            leases.push(lease);
        }
    }
    assert_eq!(keys.len(), 84);
    assert_eq!(
        pins.count(),
        84,
        "distinct files, not lanes times files: {keys:?}"
    );
    assert!(keys.iter().all(|key| pins.contains(*key)));
    drop(leases);
    assert!(
        keys.iter().all(|key| pins.contains(*key)),
        "cached pins remain reusable with no fallback churn"
    );
    assert_eq!(pins.resolves(), 84);
}

#[test]
fn requester_wakes_on_owner_pin_release_eventfd_not_a_timer() {
    let mut lane = lane(4);
    let pins = Arc::new(OwnerPins::new(1, None).unwrap());
    pins.push_fixture_pin([0; 16]);
    let (_, first_lease) = ready(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        0,
        lane.a.address,
        Some(0),
        deadline(),
    ));
    waited(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        1,
        lane.b.address,
        Some(0),
        deadline(),
    ));
    let fd = pins
        .wake_fd()
        .expect("the owner pin set has a release waker");
    let waiter = std::thread::spawn(move || {
        super::super::wait_ready(
            std::iter::empty::<&mut LiveIo>(),
            None,
            None,
            Some(fd),
            Duration::from_secs(5),
        )
    });
    drop(first_lease);
    let waited = waiter
        .join()
        .expect("the release waiter thread completes")
        .expect("the owner pin release wake is readable");
    assert_eq!(
        waited,
        LiveReadWait::Woken,
        "the requester wakes on the release eventfd, not at the deadline"
    );
}

#[test]
fn dedicated_pin_client_replaces_a_broken_session_before_control_rpc() {
    let first_lane = lane(4);
    let mut broken = first_lane.client;
    broken.broken = true;
    let pins = Arc::new(OwnerPins::new(1, Some(broken)).unwrap());
    let mut caller = lane(4);
    let err = pins
        .resolve(
            &mut caller.client,
            1,
            2,
            1,
            0,
            caller.a.address,
            None,
            Instant::now(),
        )
        .expect_err("expired control deadline");
    assert_eq!(
        err.kind(),
        std::io::ErrorKind::TimedOut,
        "the dedicated pin client replaced its broken session with the resolve deadline: {err}"
    );
    pins.push_unreleased(1, 1, [0x55; 16]);
    let err = pins
        .flush_unreleased_until(&mut caller.client, Instant::now())
        .expect_err("expired flush deadline");
    assert_eq!(
        err.kind(),
        std::io::ErrorKind::TimedOut,
        "the dedicated pin client replaced its broken session with a bounded flush deadline: {err}"
    );
    assert_eq!(
        pins.unreleased_len(),
        1,
        "the failed flush keeps the token queued for a later release"
    );
}

/// A failed eviction must hand the freshly resolved token back through the
/// release queue and never insert it above the owner pin bound.
#[test]
fn a_failed_eviction_hands_the_fresh_token_back() {
    let mut lane = lane(4);
    let pins = Arc::new(OwnerPins::new(1, None).unwrap());
    let victim = (9, 2, 1, 0);
    let victim_token = [0x71; 16];
    pins.install_test_pin(victim, victim_token, fixture_location(), 1);
    pins.push_fixture_pin([0x72; 16]);
    let fresh_key = (1, 2, 1, 1);
    let result = pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        1,
        lane.b.address,
        Some(0),
        deadline(),
    );
    assert!(
        result.is_err(),
        "a refused victim release fails the resolve: {result:?}"
    );
    assert!(
        !pins.contains(fresh_key),
        "the fresh token was not admitted into the pin table"
    );
    let queued = pins.unreleased_tokens();
    assert!(
        queued.contains(&victim_token),
        "the victim token stays queued for a later release: {queued:?}"
    );
    assert!(
        queued.contains(&[0x72; 16]),
        "the fresh token was handed back through the release path: {queued:?}"
    );
    assert_eq!(
        pins.count(),
        2,
        "both failed releases keep their owner reservations counted"
    );
}

#[test]
fn referenced_ready_lease_cannot_be_evicted_before_its_attach() {
    let mut lane = lane(4);
    let pins = Arc::new(OwnerPins::new(1, None).unwrap());
    pins.push_fixture_pin([0; 16]);
    pins.push_fixture_pin([0; 16]);
    let first = (1, 2, 1, 0);
    let (_, lease) = ready(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        0,
        lane.a.address,
        None,
        deadline(),
    ));
    assert_eq!(lease.key(), first);
    assert_eq!(pins.refs(first), 1);
    waited(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        1,
        lane.b.address,
        None,
        deadline(),
    ));
    assert!(
        pins.contains(first),
        "resolve's atomic reference prevents eviction before attach"
    );
    drop(lease);
    let (_, second) = ready(pins.resolve(
        &mut lane.client,
        1,
        2,
        1,
        1,
        lane.b.address,
        None,
        deadline(),
    ));
    assert!(pins.contains((1, 2, 1, 1)));
    assert!(
        !pins.contains(first),
        "the eviction happens only after detach"
    );
    drop(second);
}

#[test]
fn startup_prefetch_preopens_both_namespaces_without_ready_slots() {
    use crate::distributed::nvmeof::NvmeofTransport;
    use crate::distributed::nvmeof::live_connect::{LiveConnectTarget, LiveConnectionRegistry};
    use crate::distributed::nvmeof::live_pool::LiveControllerPool;
    use crate::distributed::nvmeof::live_storage::{FILES_PER_SUBSYSTEM, wal_export_name};
    let mut lane = lane(4);
    lane.cache.grants.clear();
    lane.cache
        .set_authority_handle(Arc::new(std::sync::atomic::AtomicU64::new(2)));
    let pool = Arc::new(
        LiveControllerPool::new(
            LiveConnectionRegistry::open(
                &lane._dir.path().join("prefetch-registry"),
                crate::distributed::nvmeof::live_connect::RegistryMode::Retire,
            )
            .unwrap(),
            8,
            4,
        )
        .unwrap(),
    );
    lane.client.set_live_pool(pool.clone());
    let config = lane
        .client
        .live_config
        .clone()
        .expect("the lane client is configured");
    let partition = lane.client.expected.partition;
    let database = lane.client.expected.inventory.database;
    let path0 = lane._dir.path().join("wal-0");
    let path1 = lane._dir.path().join("wal-1");
    let name0 = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 2, 0);
    let name1 = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 2, 1);
    let target0 = LiveConnectTarget {
        nqn: name0.nqn.clone(),
        uuid: name0.uuid,
        nsid: name0.nsid,
        bytes: 8192,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: config.queue_geometry,
    };
    pool.cache_local_shared_namespace(&target0, &config.host_nqn, config.host_id, &path0)
        .unwrap();
    pool.register_local_namespace(&target0.nqn, name1.nsid, path1)
        .unwrap();
    lane.client.live_exports = Some((
        2,
        crate::distributed::tcp::LiveExportInfo {
            address: "127.0.0.1".into(),
            service: 4420,
            transport: NvmeofTransport::Tcp,
            wal_file_bytes: 8192,
            block_size: 4096,
            exported_files: 2,
        },
        2,
    ));
    lane.client.expected.wal_file_bytes = 8192;
    lane.cache.prefetch_current_grants(
        &mut lane.client,
        2,
        Instant::now() + Duration::from_secs(1),
    );
    assert_eq!(lane.cache.grants.len(), 1, "both files share one grant");
    assert!(
        lane.cache.grants[0].scope.slots.iter().all(Option::is_none),
        "prefetch opens namespaces but marks no slot ready without a pin"
    );
    let lease = lane.cache.grants[0]
        .lease
        .clone()
        .expect("the prefetched grant owns a controller lease");
    let cached = lease.namespace(
        name1.nsid,
        name1.uuid,
        LiveNamespaceAccess::ReadShared,
        Instant::now() - Duration::from_secs(1),
    );
    assert!(
        cached.is_ok(),
        "the second namespace was pre-opened during startup: {:?}",
        cached.err().map(|error| error.to_string())
    );
    drop(cached);
    drop(lease);
    lane.cache.grants.clear();
    lane.client.live_pool = None;
    pool.shutdown(Instant::now() + Duration::from_secs(1))
        .unwrap();
}
