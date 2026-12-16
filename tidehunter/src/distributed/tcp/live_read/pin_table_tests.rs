//! Owner-wide shared live-pin set and lane-local slot release.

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

#[test]
fn shared_pin_is_refcounted_across_lanes() {
    let mut lane = lane(4);
    let pins = OwnerPins::new(4, None).unwrap();
    pins.push_fixture_pin([0x11; 16]);
    let key = (1, 2, 1, 0);
    let (acquired, location) = pins
        .resolve(&mut lane.client, 1, 2, 1, 0, lane.a.address, deadline())
        .unwrap();
    assert_eq!(acquired, PinAcquire::Ready);
    assert!(location.is_some());
    assert!(pins.attach(key));
    assert!(pins.attach(key), "two lanes take references to one file");
    assert_eq!(pins.refs(key), 2);
    pins.detach(key);
    assert_eq!(pins.refs(key), 1);
    assert!(
        pins.contains(key),
        "one lane still holds the slot reference"
    );
    pins.detach(key);
    assert_eq!(pins.refs(key), 0);
    assert!(
        pins.contains(key),
        "the unreferenced entry stays cached for reuse"
    );
    assert_eq!(pins.count(), 1);
}

#[test]
fn full_pin_set_requests_lane_release_then_evicts_unreferenced_lru() {
    let mut lane = lane(4);
    let pins = OwnerPins::new(1, None).unwrap();
    pins.push_fixture_pin([0x21; 16]);
    pins.push_fixture_pin([0x22; 16]);
    let first = (1, 2, 1, 0);
    let second = (1, 2, 1, 1);
    let (acquired, _) = pins
        .resolve(&mut lane.client, 1, 2, 1, 0, lane.a.address, deadline())
        .unwrap();
    assert_eq!(acquired, PinAcquire::Ready);
    assert!(pins.attach(first));
    let released = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&released);
    pins.register_lane(Arc::new(move || {
        flag.store(true, Ordering::Release);
    }));
    let (acquired, _) = pins
        .resolve(&mut lane.client, 1, 2, 1, 1, lane.b.address, deadline())
        .unwrap();
    assert_eq!(acquired, PinAcquire::Wait);
    assert!(
        released.load(Ordering::Acquire),
        "a full set wakes every lane to release one idle slot"
    );
    assert!(pins.take_release_request());
    pins.detach(first);
    let (acquired, _) = pins
        .resolve(&mut lane.client, 1, 2, 1, 1, lane.b.address, deadline())
        .unwrap();
    assert_eq!(acquired, PinAcquire::Ready);
    assert!(pins.contains(second));
    assert!(
        !pins.contains(first),
        "the unreferenced LRU entry is evicted for the new file"
    );
    assert_eq!(pins.count(), 1);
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
fn owner_pin_set_holds_over_64_files_across_seven_generations_without_eviction() {
    let mut lane = lane(4);
    let pins = OwnerPins::new(OWNER_PIN_CAPACITY, None).unwrap();
    let mut keys = Vec::new();
    let mut token = 0u8;
    for generation in 1..=7u64 {
        for file in 0..12u64 {
            token = token.wrapping_add(1).max(1);
            pins.push_fixture_pin([token; 16]);
            let key = (1, 2, generation, file);
            let (acquired, _) = pins
                .resolve(
                    &mut lane.client,
                    1,
                    2,
                    generation,
                    file,
                    lane.a.address,
                    deadline(),
                )
                .unwrap();
            assert_eq!(
                acquired,
                PinAcquire::Ready,
                "generation {generation} file {file}"
            );
            assert!(pins.attach(key));
            keys.push(key);
        }
    }
    assert_eq!(keys.len(), 84);
    assert_eq!(pins.count(), 84, "distinct files, not lanes times files");
    assert!(keys.iter().all(|key| pins.contains(*key)));
    for key in &keys {
        pins.detach(*key);
    }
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
    pins.push_fixture_pin([0x41; 16]);
    pins.push_fixture_pin([0x42; 16]);
    let first = (1, 2, 1, 0);
    let (acquired, _) = pins
        .resolve(&mut lane.client, 1, 2, 1, 0, lane.a.address, deadline())
        .unwrap();
    assert_eq!(acquired, PinAcquire::Ready);
    assert!(pins.attach(first));
    let (acquired, _) = pins
        .resolve(&mut lane.client, 1, 2, 1, 1, lane.b.address, deadline())
        .unwrap();
    assert_eq!(
        acquired,
        PinAcquire::Wait,
        "the full pin set asks for a release"
    );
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
    pins.detach(first);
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
