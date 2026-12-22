//! A read of a generation the owner may retire holds an owner pin.
//!
//! Window W0: the read service chose the unpinned permanent export for a
//! member of the generation it was built for. A competing open can fence the
//! owner to a newer generation while a read of an earlier, now-sealed
//! generation is in flight, so that read must resolve a pinned grant instead
//! of the permanent export. Both routes now hold an owner pin, and a
//! retirement of the generation answers `Busy` while the pin lives.
//!
//! Ordinary-file fixture only: the kernel namespace drain is the lab's to
//! prove; here the owner's control path and pin accounting are real.

use super::*;
use crate::distributed::codec::Mutation;
use crate::key_shape::KeySpace;

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn value(db: &mut RemoteDatabase, key: u32) -> Option<Vec<u8>> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .unwrap()
        .map(|fetched| fetched.to_vec())
}

/// A serving-generation export is pinned too: the serving stream retires
/// durably sealed files of the current generation, so an unpinned read of such
/// a file could meet `enable=0`.
#[test]
fn a_serving_generation_read_holds_an_owner_pin() {
    let mut fixture = super::pipeline_tests::Fixture::new();
    // The lane route is the path under test, not an inline cached read.
    fixture.config.live_nvme.inline_reads = false;
    let mut db = fixture.open();
    db.submit(fixture.operation(0, 0), vec![put(0, 1)]).unwrap();
    db.drain().unwrap();
    db.clear_read_cache();
    assert_eq!(value(&mut db, 0), Some(vec![1; 32]));
    let generation = db.epoch();
    let pins = fixture.nodes[0].live_pin_tokens();
    assert!(
        pins.iter().any(|(_, epoch)| *epoch == generation),
        "a serving-generation read holds an owner pin: {pins:?}"
    );
}

/// The regression: a real reopen reserves the next authority generation and
/// builds a new read service. The index still names the earlier generation's
/// position, so its read must resolve a pinned grant under the new authority,
/// never the unpinned permanent export of the earlier generation.
#[test]
fn a_sealed_generation_read_after_a_reopen_holds_an_owner_pin() {
    let mut fixture = super::pipeline_tests::Fixture::new();
    fixture.config.live_nvme.inline_reads = false;
    let mut db = fixture.open();
    db.submit(fixture.operation(0, 0), vec![put(0, 1)]).unwrap();
    db.drain().unwrap();
    db.clear_read_cache();
    assert_eq!(value(&mut db, 0), Some(vec![1; 32]));
    let sealed = db.epoch();

    db.shutdown().unwrap();
    drop(db);
    let mut reopened = fixture.open();
    let serving = reopened.epoch();
    assert_eq!(
        serving,
        sealed + 1,
        "premise: a reopen reserves the next generation"
    );
    let cut = reopened.core.table.live_cut();
    let position = reopened
        .core
        .table
        .get(KeySpace(0), &0u32.to_be_bytes(), cut)
        .unwrap()
        .expect("the index keeps the earlier generation's position");
    let position_generation = reopened
        .core
        .table
        .locations()
        .resolve(position.location_id())
        .expect("the position names a location")
        .generation;
    assert_eq!(
        position_generation, sealed,
        "premise: the indexed position names the earlier, now-sealed generation"
    );

    assert_eq!(value(&mut reopened, 0), Some(vec![1; 32]));
    let pins = fixture.nodes[0].live_pin_tokens();
    assert!(
        pins.iter().any(|(_, epoch)| *epoch == serving),
        "the earlier-generation read holds an owner pin under generation {serving}: {pins:?}"
    );
}

/// The lane keeps its owner pin when it closes an idle grant, so the pin lives
/// past the grant. Closing the database must stop the read lanes first and
/// release every retained pin through its session: the owner refuses a seal
/// while a pin of the sealed generation exists (`NodeInventory::seal_epoch`),
/// and a failed seal fails the close.
#[test]
fn close_releases_retained_lane_pins_before_seal() {
    let mut fixture = super::pipeline_tests::Fixture::new();
    // The lane route is the path under test, not an inline cached read.
    fixture.config.live_nvme.inline_reads = false;
    let mut db = fixture.open();
    db.submit(fixture.operation(0, 0), vec![put(0, 1)]).unwrap();
    db.drain().unwrap();
    db.clear_read_cache();
    assert_eq!(value(&mut db, 0), Some(vec![1; 32]));
    let pins = fixture.nodes[0].live_pin_tokens();
    assert!(
        !pins.is_empty(),
        "the lane retains the read's owner pin past its grant: {pins:?}"
    );
    db.shutdown()
        .expect("the owner seals once the lanes released their pins");
    assert!(
        fixture.nodes[0].live_pin_tokens().is_empty(),
        "closing the database releases every lane pin through its session"
    );
}
