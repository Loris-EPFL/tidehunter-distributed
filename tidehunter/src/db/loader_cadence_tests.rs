use super::*;
use crate::key_shape::{KeyShapeBuilder, KeyType};
use tempdir::TempDir;

/// Natively the byte cadence of a cut is the cut's own byte position, for
/// both loaders (the live `Db` and the replay-time `Wal`): the cadence is
/// compared against byte thresholds (`snapshot_written_bytes`), so any
/// other mapping would shift every snapshot and unload decision.
#[test]
fn native_flushed_at_bytes_is_the_cuts_byte_position() {
    let dir = TempDir::new("native_flushed_at_bytes").unwrap();
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space("test", 8, 16, KeyType::uniform(16));
    let db = Db::open(
        dir.path(),
        builder.build(),
        Arc::new(Config::small()),
        Metrics::new(),
    )
    .unwrap();
    for offset in [0, 1, 4096, u64::MAX >> 1] {
        let cut = LastProcessed::new(offset);
        assert_eq!(db.flushed_at_bytes(cut), offset);
        assert_eq!(db.wal.flushed_at_bytes(cut), offset);
    }
}
