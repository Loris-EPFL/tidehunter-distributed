//! Native entry layout keeps upstream's fields and uses a zero-sized extra.

use super::*;

#[allow(
    dead_code,
    reason = "layout mirror of the upstream entry; fields are never read"
)]
struct UpstreamEntryShape {
    cell: CellId,
    data: ArcCow<IndexTable<WalPosition>>,
    pending_data: PendingTable<WalPosition>,
    state: LargeTableEntryState,
    levels: IndexLevels,
    context: KsContext,
    bloom_filter: Option<BloomFilter>,
    unload_jitter: usize,
    last_processed: LastProcessed,
    pending_last_processed: Option<LastProcessed>,
    value_lru: Option<LruCache<Bytes, (Bytes, Bytes)>>,
    last_reported_key_bytes: i64,
    last_reported_flat_bytes: i64,
    last_reported_dirty_count: i64,
}

#[test]
fn native_entry_extra_is_zero_sized_and_layout_matches_upstream() {
    assert_eq!(
        std::mem::size_of::<crate::index::position::NativeEntryExtra>(),
        0,
        "native entry extra must not add storage"
    );
    assert_eq!(
        std::mem::size_of::<LargeTableEntry<WalPosition>>(),
        std::mem::size_of::<UpstreamEntryShape>(),
        "native LargeTableEntry must match upstream field layout"
    );
    assert_eq!(
        std::mem::align_of::<LargeTableEntry<WalPosition>>(),
        std::mem::align_of::<UpstreamEntryShape>(),
        "native LargeTableEntry alignment must match upstream"
    );
}

#[allow(dead_code, reason = "layout mirror of the upstream flush enum")]
enum UpstreamFlushKindShape {
    Flush {
        dirty: Arc<IndexTable<WalPosition>>,
        current_levels: IndexLevels,
        loaded: bool,
        relocate_positions: HashSet<WalPosition>,
    },
    ForceRelocate {
        levels: IndexLevels,
        relocate_positions: HashSet<WalPosition>,
    },
}

#[test]
fn native_flush_command_keeps_upstream_layout() {
    assert_eq!(
        std::mem::size_of::<<WalPosition as IndexPosition>::RequestCut>(),
        0
    );
    assert_eq!(
        std::mem::size_of::<FlushKind<WalPosition>>(),
        std::mem::size_of::<UpstreamFlushKindShape>(),
        "native FlushKind carries only upstream's fields"
    );
    assert_eq!(
        std::mem::align_of::<FlushKind<WalPosition>>(),
        std::mem::align_of::<UpstreamFlushKindShape>(),
        "native FlushKind alignment matches upstream"
    );
}

#[cfg(feature = "experimental-distributed")]
#[test]
fn version_entry_extra_carries_three_fields() {
    assert_eq!(
        std::mem::size_of::<
            crate::index::position::CadenceEntryExtra<crate::distributed::types::BatchVersion>,
        >(),
        std::mem::size_of::<u64>()
            + std::mem::size_of::<Option<u64>>()
            + std::mem::size_of::<crate::distributed::types::BatchVersion>()
    );
}
