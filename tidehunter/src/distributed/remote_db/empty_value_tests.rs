//! A zero-length value is answered from the index position without an owner
//! read, matching native `Db::read_record_check_key`'s empty-value shortcut.

use super::RemoteDatabase;
use super::pipeline_tests::Fixture;
use crate::distributed::codec::Mutation;
use crate::key_shape::KeySpace;
use minibytes::Bytes;

fn put(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: Bytes::copy_from_slice(key),
        value: Bytes::copy_from_slice(value),
    }
}

#[test]
fn a_zero_length_value_is_answered_from_the_index_without_an_owner_read() {
    let fixture = Fixture::new();
    let ks = KeySpace(0);
    let empty = [1u8, 2, 3, 4];
    let nonempty = [5u8, 6, 7, 8];
    let mut db: RemoteDatabase = fixture.open();
    db.write_batch([1; 16], vec![put(&empty, &[]), put(&nonempty, &[9])])
        .expect("write");
    db.drain().expect("drain");
    db.core.wait_settled().expect("settled");
    let published = db.stats().published_batches;
    super::pipeline_tests::wait_publication_tails(&db.core, published);
    db.clear_read_cache();

    let before = db.reader.cache_misses();
    assert_eq!(
        db.get(ks, &empty).unwrap().as_deref(),
        Some(&[][..]),
        "the zero-length value is returned as an empty value",
    );
    assert_eq!(
        db.reader.cache_misses(),
        before,
        "the empty value was answered from its index position without an owner fetch",
    );
    let values = db.get_many(ks, &[empty.to_vec()]).expect("get_many");
    assert_eq!(values.len(), 1);
    assert_eq!(
        values[0].as_deref(),
        Some(&[][..]),
        "the batch read answers the zero-length value too",
    );
    assert_eq!(
        db.reader.cache_misses(),
        before,
        "the batch read of the empty value used no owner fetch",
    );

    assert_eq!(
        db.get(ks, &nonempty).unwrap().as_deref(),
        Some(&[9u8][..]),
        "a non-empty value still comes from its owner",
    );
    assert_eq!(
        db.reader.cache_misses(),
        before + 1,
        "the non-empty value needs exactly one owner fetch",
    );
}
