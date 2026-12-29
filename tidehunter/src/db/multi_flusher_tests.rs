use super::*;
use crate::key_shape::{KeyShapeBuilder, KeyType};
use tempdir::TempDir;

#[test]
fn test_multi_flusher_threads() {
    let dir = TempDir::new("test_multi_flusher").unwrap();

    // Test with different numbers of flusher threads
    for num_threads in [1, 2, 4, 8] {
        let mut config = Config::small();
        config.num_flusher_threads = num_threads;

        let mut builder = KeyShapeBuilder::new();
        builder.add_key_space("test", 8, 16, KeyType::uniform(16));
        let key_shape = builder.build();

        let db = Db::open(dir.path(), key_shape, Arc::new(config), Metrics::new()).unwrap();

        // Perform some operations to ensure the DB works
        for i in 0..100 {
            let key = format!("key{:05}", i);
            let value = format!("value{}", i);
            db.insert(KeySpace(0), key, value).unwrap();
        }

        // Wait for all flusher threads to finish
        db.large_table.flusher.barrier();

        // Verify we can read back the data
        for i in 0..100 {
            let key = format!("key{:05}", i);
            let value = db.get(KeySpace(0), key.as_bytes()).unwrap();
            assert!(value.is_some());
            assert_eq!(value.unwrap().as_ref(), format!("value{}", i).as_bytes());
        }
    }
}
