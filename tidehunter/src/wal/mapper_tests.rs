//! Which WAL maps pre-fault their pages (`MAP_POPULATE`).
//!
//! The single-host engine writes through its writer map and sizes the
//! lookahead for it, so it populates. A distributed owner does not pre-fault
//! eagerly: native owners never prefault (their mapper never receives the
//! trigger), and synchronous owners prefault their open-path maps only after
//! `attach_frontier` sends the deferred `PrefaultOwnerMaps` trigger.
//! `Map::populated` records the policy that was used and is the observable
//! this file checks.

use super::*;
use crate::wal::layout::WalKind;
use std::time::Instant;

/// Upper bound for the mapper to publish the writer map and its two lookahead
/// maps. Those are three `mmap`s of 64 KiB with no I/O expected, so a longer
/// wait means a stuck mapper thread, not a slow machine.
const MAP_PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);

fn layout(frag_size: u64) -> WalLayout {
    WalLayout {
        frag_size,
        max_maps: INITIAL_MAPS_BUFFER + 1,
        direct_io: false,
        wal_file_size: 8 * frag_size,
        label: "wal".to_string(),
        kind: WalKind::Replay,
    }
}

/// Read the published maps once the mapper has created the writer fragment and
/// its lookahead. The mapper publishes each map as it creates it, so the wait
/// follows that progress rather than sleeping for a fixed time.
fn wait_for_full_lookahead(wal: &Wal) -> Arc<WalMaps> {
    let expected = INITIAL_MAPS_BUFFER + 1;
    let deadline = Instant::now() + MAP_PUBLISH_TIMEOUT;
    loop {
        let maps = wal.maps.load_full();
        if maps.len() == expected {
            return maps;
        }
        assert!(
            Instant::now() < deadline,
            "mapper published {} maps, expected {expected}: {:?}",
            maps.len(),
            maps.maps.keys().collect::<Vec<_>>(),
        );
        thread::yield_now();
    }
}

/// The single-host WAL keeps the writer's map and its lookahead resident.
#[test]
fn a_single_host_wal_populates_its_writer_and_lookahead_maps() {
    const FRAG: u64 = 64 * 1024;
    let dir = tempdir::TempDir::new("wal-populate-native").expect("temp dir");
    let wal = Wal::open(dir.path(), layout(FRAG), Metrics::new()).expect("open the WAL");
    let writer = wal.writer_after(None).expect("first writer");
    let maps = wait_for_full_lookahead(&wal);
    assert_eq!(
        maps.len(),
        INITIAL_MAPS_BUFFER + 1,
        "the writer map and both lookahead maps are present"
    );
    for (id, map) in &maps.maps {
        assert!(
            map.populated,
            "single-host map {id:?} must pre-fault its pages"
        );
    }
    drop(writer);
}

/// An owner partition log pre-faults its open-path maps only after the deferred
/// synchronous-tier trigger. A live owner receives its frames through NVMe-oF
/// writes to the target file, and a non-live append writes through the writer
/// map and faults those pages on demand, so an owner's maps are not eagerly
/// populated: opening a fresh WAL leaves the writer fragment and both lookahead
/// fragments unpopulated. After `attach_frontier` sends `PrefaultOwnerMaps` for
/// a synchronous-tier owner, the mapper prefaults those maps and records
/// `populated`. A native-tier owner never sends the trigger, so its maps stay
/// unpopulated (the native write tier is unchanged).
#[cfg(feature = "experimental-distributed")]
#[test]
fn an_owner_prefaults_its_maps_only_after_the_deferred_tier_message() {
    const FRAG: u64 = 64 * 1024;
    let dir = tempdir::TempDir::new("wal-populate-owner-deferred").expect("temp dir");
    let wal = Wal::open_owner(dir.path(), layout(FRAG), Metrics::new(), false)
        .expect("open the owner WAL");
    let writer = wal.writer_after(None).expect("first owner writer");
    let maps = wait_for_full_lookahead(&wal);
    assert_eq!(
        maps.len(),
        INITIAL_MAPS_BUFFER + 1,
        "the owner still maps its writer fragment and both lookahead fragments"
    );
    for (id, map) in &maps.maps {
        assert!(
            !map.populated,
            "owner map {id:?} must not be pre-faulted before the deferred trigger"
        );
    }
    // The deferred synchronous-tier trigger: the mapper prefaults the open-path
    // maps and records `populated`.
    writer.external_file_preparer().prefault_owner_maps();
    let maps = wait_for_owner_prefault(&wal);
    for (id, map) in &maps.maps {
        assert!(
            !map.writeable || map.populated,
            "owner map {id:?} must be pre-faulted after the deferred trigger"
        );
    }
    drop(writer);
}

/// Read the published maps once the mapper has prefaulted the owner's
/// open-path maps. The mapper publishes after the prefault, so this follows
/// that progress rather than sleeping for a fixed time.
#[cfg(feature = "experimental-distributed")]
fn wait_for_owner_prefault(wal: &Wal) -> Arc<WalMaps> {
    let expected = INITIAL_MAPS_BUFFER + 1;
    let deadline = Instant::now() + MAP_PUBLISH_TIMEOUT;
    loop {
        let maps = wal.maps.load_full();
        if maps.len() == expected && maps.maps.values().all(|m| !m.writeable || m.populated) {
            return maps;
        }
        assert!(
            Instant::now() < deadline,
            "owner prefault did not complete: {} maps, {:?}",
            maps.len(),
            maps.maps
                .values()
                .map(|m| (!m.writeable, m.populated))
                .collect::<Vec<_>>(),
        );
        thread::yield_now();
    }
}
