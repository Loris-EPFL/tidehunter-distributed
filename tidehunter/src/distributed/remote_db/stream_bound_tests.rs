//! F2 at engine level: the retained-generation table is bounded by the control
//! region (`MAX_REGION_STREAMS`), and the open enforces the bound before it
//! reserves a generation. Only served generations count: a reservation that
//! never served holds no data and gets no stream, so failed opens cannot use
//! the bound up.
//!
//! The retained list is crafted into the authority manifest, as a long history
//! of opens would leave it. With two owners the bound is
//! `2 x (retained + 1) <= 4096`, so 2,047 served generations still reserve and
//! 2,048 are refused. The padded served generations exist on no owner, so an
//! open that passes the bound fails after its reservation.
//!
//! Negative controls (mutation runs of production code): remove the
//! `check_stream_bound` call before `reserve` in the open and
//! `a_reservation_at_the_bound_is_refused...` fails (the open reserves and then
//! fails with another message and a changed manifest); change the comparison to
//! `>=` and the bound-minus-one test fails; count the whole retained list and
//! the failed-opens test is refused.

use super::pipeline_tests::Fixture;
use super::tests::checkpoint_put;
use super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::distributed::hybrid::region::{MAX_REGION_STREAMS, PRODUCTION_REGION_STREAMS};
use crate::key_shape::KeyType;

const OWNERS: usize = 2;
/// Retained generations that still fit: `OWNERS x (retained + 1) <= bound`.
const MAX_RETAINED: usize = MAX_REGION_STREAMS / OWNERS - 1;

fn fixture() -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new("remote-stream-bound").unwrap(),
        OWNERS,
        128,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
        |_| {},
    )
}

fn manifest_path(fixture: &Fixture) -> PathBuf {
    fixture.authority().join(MANIFEST)
}

fn read_manifest(fixture: &Fixture) -> AuthorityManifest {
    read_metadata(&manifest_path(fixture)).expect("manifest")
}

/// Opens and cleanly closes once with data, then pads the retained list with
/// generations in `state` until it holds exactly `retained` entries
/// (generation 1 is the one with data).
fn crafted(retained: usize, state: GenerationState) -> Fixture {
    let fixture = fixture();
    let db = fixture.open();
    on_owner(0, || db.write_batch(vec![checkpoint_put(1, 7)])).expect("write");
    db.shutdown().expect("shutdown");
    drop(db);
    let mut manifest = read_manifest(&fixture);
    assert_eq!(manifest.generations.len(), 1);
    let first = manifest.next_generation;
    for generation in first..first + (retained - 1) as u64 {
        manifest
            .generations
            .push(AuthorityGeneration { generation, state });
    }
    manifest.next_generation = first + (retained - 1) as u64;
    fencing_generations::validate(&manifest).expect("a valid crafted history");
    persist_manifest(&fixture.authority(), &manifest, CoordinatorIoCategory::Open)
        .expect("persist the crafted manifest");
    assert_eq!(read_manifest(&fixture).generations.len(), retained);
    fixture
}

fn high_waters(fixture: &Fixture) -> Vec<u64> {
    fixture
        .nodes
        .iter()
        .map(|node| node.status().unwrap().highest_fenced_generation)
        .collect()
}

/// One below the bound the reservation is accepted: the open goes on and fails
/// at the first owner, which holds none of the padded generations.
#[test]
fn a_reservation_one_generation_below_the_bound_is_accepted() {
    let fixture = crafted(MAX_RETAINED, GenerationState::Served);
    let error = match fixture.try_open_with(fixture.config.clone()) {
        Ok(_) => panic!("no owner holds the padded generations"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("served generation 2 is absent"),
        "{error}"
    );
    assert_eq!(
        read_manifest(&fixture).generations.len(),
        MAX_RETAINED + 1,
        "the reservation was persisted"
    );
}

/// More failed opens than the bound holds: their aborted reservations do not
/// count, the next open serves and trims them, and they never get a stream.
#[test]
fn many_failed_opens_do_not_use_up_the_bound() {
    let fixture = crafted(MAX_RETAINED + 10, GenerationState::Aborted);
    let mut db = fixture.open();
    assert_eq!(
        db.get(KeySpace(0), &1u32.to_be_bytes())
            .expect("read")
            .as_deref(),
        Some([7u8; 32].as_slice())
    );
    let manifest = read_manifest(&fixture);
    assert!(
        manifest.generations.len() <= 3,
        "the open trimmed the aborted generations: {} retained",
        manifest.generations.len()
    );
    assert!(
        manifest
            .generations
            .iter()
            .any(|entry| entry.generation == 1)
    );
    assert!(
        manifest
            .generations
            .iter()
            .any(|entry| entry.generation == db.epoch())
    );
    assert!(
        !db.core.stream_pressure().is_soft(),
        "aborted reservations take no streams"
    );
    db.shutdown().expect("shutdown");
    drop(db);
    let db = fixture.open();
    for endpoint in &fixture.config.endpoints {
        assert_eq!(
            db.core.table.locations().location_id(endpoint.partition, 2),
            None,
            "an aborted generation got a location row"
        );
    }
}

/// The soft-pressure signal on a live database: the gauge value
/// (`StreamPressure::is_soft`, exported as `retained_stream_pressure`) is 0 one
/// stream below 75 % of the bound and 1 at it, computed from the table the
/// retirement and snapshot passes use. The streams are injected into the
/// publisher's position table, as retained generations would be.
///
/// Negative control (mutation run): change `>=` to `>` in `is_soft`, or make
/// `stream_pressure` count `retained_epochs` instead of `positions`, and this
/// fails.
#[test]
fn the_pressure_gauge_fires_at_75_percent_of_the_bound_and_not_below() {
    let fixture = fixture();
    let db = fixture.open();
    // The publisher's position table is filled by the first publication.
    on_owner(0, || db.write_batch(vec![checkpoint_put(1, 7)])).expect("write");
    // The position table is filled by the tracker's crossings, which parallel
    // publication runs after the acknowledgement: settle so the first batch is
    // crossed before the closure below reads the table.
    db.core.wait_settled().unwrap();
    let soft = MAX_REGION_STREAMS * super::stream_positions::SOFT_PRESSURE_PERCENT / 100;
    let mut generation = 1_000_000u64;
    let mut grow_to = |target: usize| {
        let added = db
            .core
            .with_publisher(move |state| {
                let positions = &mut state.positions;
                let template = positions
                    .values()
                    .next()
                    .cloned()
                    .expect("the serving stream has a position");
                let mut added = 0usize;
                while positions.len() < target {
                    positions.insert((0, generation + added as u64), template.clone());
                    added += 1;
                }
                added
            })
            .expect("grow the position table");
        generation += added as u64;
    };
    grow_to(soft - 1);
    let below = db.core.stream_pressure();
    assert_eq!(below.streams, soft - 1);
    assert!(!below.is_soft());
    grow_to(soft);
    let at = db.core.stream_pressure();
    assert_eq!(at.streams, soft);
    assert!(at.is_soft());
}

/// At the bound the open is refused before anything is persisted: the manifest
/// bytes are unchanged, no owner was fenced, no owner generation directory
/// appeared, the error is the operator-facing one, and the refusal repeats
/// identically. The database on disk stays valid: a manual shrink of the
/// retained list (the stand-in for the unbuilt offline tool) opens it with its
/// data intact.
#[test]
fn a_reservation_at_the_bound_is_refused_with_nothing_persisted_or_fenced() {
    let fixture = crafted(MAX_RETAINED + 1, GenerationState::Served);
    let bytes = std::fs::read(manifest_path(&fixture)).unwrap();
    let waters = high_waters(&fixture);
    for _ in 0..2 {
        let error = match fixture.try_open_with(fixture.config.clone()) {
            Ok(_) => panic!("an open at the bound must be refused"),
            Err(error) => error,
        };
        let text = error.to_string();
        for part in [
            "refusing this open",
            "No generation was reserved",
            "no in-band recovery",
            "retained_stream_pressure",
        ] {
            assert!(text.contains(part), "missing {part:?}: {text}");
        }
        assert_eq!(
            std::fs::read(manifest_path(&fixture)).unwrap(),
            bytes,
            "the manifest is byte-for-byte unchanged"
        );
        assert_eq!(high_waters(&fixture), waters, "no owner was fenced");
    }
    fencing_generations::validate(&read_manifest(&fixture)).expect("valid on disk");

    let mut manifest = read_manifest(&fixture);
    manifest.generations.retain(|entry| entry.generation == 1);
    persist_manifest(&fixture.authority(), &manifest, CoordinatorIoCategory::Open)
        .expect("manual shrink");
    let mut db = fixture.open();
    assert_eq!(
        db.get(KeySpace(0), &1u32.to_be_bytes())
            .expect("read")
            .as_deref(),
        Some([7u8; 32].as_slice())
    );
}

/// The authority manifest of a database at the production stream bound, with
/// one owner (the most generations) and the widest numbers, still persists and
/// reads back.
#[test]
fn a_manifest_at_the_production_stream_bound_persists_and_reads_back() {
    let fixture = crafted(1, GenerationState::Served);
    let mut manifest = read_manifest(&fixture);
    let generations = PRODUCTION_REGION_STREAMS as u64 - 1;
    let first = u64::MAX - generations;
    manifest.generations = (first..u64::MAX)
        .map(|generation| AuthorityGeneration {
            generation,
            state: GenerationState::Reserved,
        })
        .collect();
    manifest.callback_starts = (first..u64::MAX)
        .map(|fencing_generation| CallbackStart {
            partition: u32::MAX,
            fencing_generation,
            from: u64::MAX,
        })
        .collect();
    persist_manifest(&fixture.authority(), &manifest, CoordinatorIoCategory::Open)
        .expect("persist at the bound");
    let read = read_manifest(&fixture);
    assert_eq!(read.generations.len(), generations as usize);
    assert_eq!(read.callback_starts, manifest.callback_starts);
}
