//! A direct read of a generation the owner may retire holds an owner pin.
//!
//! A competing open can fence the owner to a newer generation while a read of
//! an earlier, now-sealed generation is in flight. The read opens a direct
//! file slot and holds an owner pin, so retirement of that file cannot drop
//! the bytes under the read. Closing the database releases the retained pins
//! before the owner seals the generation.
//!
//! Ordinary-file fixture only: the kernel namespace drain is the lab's to
//! prove; here the owner control path and pin accounting are real.

use super::write_core::write::owner_pin::on_owner;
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

/// Reads through a cache that is empty after `clear_read_cache`: no hit and
/// at least one miss prove the value reached an owner instead of the
/// coordinator's derivative cache.
fn cold_read(db: &mut RemoteDatabase, key: u32) -> Option<Vec<u8>> {
    let before = db.read_cache_stats();
    let fetched = value(db, key);
    let after = db.read_cache_stats();
    assert_eq!(after.hits, before.hits, "the value hit the read cache");
    assert!(
        after.misses > before.misses,
        "the value did not miss the read cache"
    );
    fetched
}

/// A serving-generation export is pinned too: the serving stream retires
/// durably sealed files of the current generation, so an unpinned read of such
/// a file could meet `enable=0`.
#[test]
fn a_serving_generation_read_holds_an_owner_pin() {
    let fixture = super::pipeline_tests::Fixture::new();
    let mut db = fixture.open();
    on_owner(0, || db.submit(vec![put(0, 1)])).unwrap();
    db.drain().unwrap();
    super::pipeline_tests::wait_publication_tails(&db.core, 1);
    db.clear_read_cache();
    assert_eq!(cold_read(&mut db, 0), Some(vec![1; 32]));
    let generation = db.epoch();
    let pins = fixture.nodes[0].live_pin_tokens();
    assert!(
        pins.iter().any(|(_, epoch)| *epoch == generation),
        "a serving-generation read that missed the coordinator cache holds an owner pin: {pins:?}"
    );
}

/// The regression: a real reopen reserves the next authority generation and
/// builds a new read service. The index still names the earlier generation's
/// position, so its read must resolve a pinned grant under the new authority,
/// never the unpinned permanent export of the earlier generation.
#[test]
fn a_sealed_generation_read_after_a_reopen_holds_an_owner_pin() {
    let fixture = super::pipeline_tests::Fixture::new();
    let mut db = fixture.open();
    on_owner(0, || db.submit(vec![put(0, 1)])).unwrap();
    db.drain().unwrap();
    super::pipeline_tests::wait_publication_tails(&db.core, 1);
    db.clear_read_cache();
    assert_eq!(cold_read(&mut db, 0), Some(vec![1; 32]));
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

    reopened.clear_read_cache();
    assert_eq!(cold_read(&mut reopened, 0), Some(vec![1; 32]));
    let pins = fixture.nodes[0].live_pin_tokens();
    assert!(
        pins.iter().any(|(_, epoch)| *epoch == serving),
        "the earlier-generation read that missed the coordinator cache holds an owner pin under generation {serving}: {pins:?}"
    );
}

/// A read retains its owner pin in the shared owner pin set after the read
/// completes. Closing the database must release every retained pin through
/// its session: the owner refuses a seal while a pin of the sealed generation
/// exists (`NodeInventory::seal_epoch`), and a failed seal fails the close.
#[test]
fn close_releases_retained_pins_before_seal() {
    let fixture = super::pipeline_tests::Fixture::new();
    let mut db = fixture.open();
    on_owner(0, || db.submit(vec![put(0, 1)])).unwrap();
    db.drain().unwrap();
    super::pipeline_tests::wait_publication_tails(&db.core, 1);
    db.clear_read_cache();
    assert_eq!(cold_read(&mut db, 0), Some(vec![1; 32]));
    let pins = fixture.nodes[0].live_pin_tokens();
    assert!(
        !pins.is_empty(),
        "the owner read retained its pin until close: {pins:?}"
    );
    db.shutdown()
        .expect("the owner seals after the database releases every read pin");
    assert!(
        fixture.nodes[0].live_pin_tokens().is_empty(),
        "closing the database releases every retained owner pin"
    );
}
