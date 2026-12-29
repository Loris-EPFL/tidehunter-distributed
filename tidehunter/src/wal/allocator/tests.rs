use super::*;
use crate::wal::layout::WalKind;

#[test]
fn test_basic_allocation() {
    let layout = l(1024);

    let allocator = WalAllocator::new(layout, 0);

    // First allocation (100 bytes aligns to 104 with 8-byte alignment)
    let result1 = allocator.allocate(100);
    assert_eq!(result1.allocated_position, 0);
    assert_eq!(result1.previous_position, 0);
    assert_eq!(allocator.position(), 104);

    // Second allocation (200 bytes is already 8-byte aligned)
    let result2 = allocator.allocate(200);
    assert_eq!(result2.allocated_position, 104);
    assert_eq!(result2.previous_position, 104);
    assert_eq!(allocator.position(), 304);
}

#[test]
fn test_fragment_boundary() {
    let layout = l(1024);

    let allocator = WalAllocator::new(layout, 900);

    // This allocation would cross fragment boundary, so it should skip to next fragment
    let result = allocator.allocate(200);
    assert_eq!(result.allocated_position, 1024); // Should skip to start of next fragment
    assert_eq!(result.previous_position, 900); // Previous position before allocation
    assert_eq!(allocator.position(), 1024 + 200);
}

#[test]
fn test_concurrent_allocation() {
    use std::sync::Arc;
    use std::thread;

    let layout = l(1024 * 1024);

    let allocator = Arc::new(WalAllocator::new(layout, 0));
    let mut handles = vec![];

    // Spawn 10 threads, each allocating 100 times
    for _ in 0..10 {
        let allocator_clone = Arc::clone(&allocator);
        let handle = thread::spawn(move || {
            let mut positions = vec![];
            for _ in 0..100 {
                let result = allocator_clone.allocate(100);
                positions.push(result.allocated_position);
            }
            positions
        });
        handles.push(handle);
    }

    // Collect all positions
    let mut all_positions = vec![];
    for handle in handles {
        all_positions.extend(handle.join().unwrap());
    }

    // All positions should be unique
    all_positions.sort_unstable();
    for i in 1..all_positions.len() {
        assert_ne!(
            all_positions[i],
            all_positions[i - 1],
            "Duplicate position detected"
        );
    }

    // Final position should be 1000 * 104 = 104000 (100 bytes aligns to 104)
    assert_eq!(allocator.position(), 104_000);
}

#[test]
fn test_need_skip_marker() {
    let layout = l(1024);
    let allocator = WalAllocator::new(layout, 0);
    let r = allocator.allocate(10);
    assert!(r.need_skip_marker().is_none());
    assert_eq!(0, r.allocated_position());

    let r = allocator.allocate(1020);
    assert_eq!(1024, r.allocated_position());
    assert_eq!(Some(16), r.need_skip_marker());
}

fn l(frag_size: u64) -> WalLayout {
    WalLayout {
        frag_size,
        max_maps: 10,
        direct_io: false,
        wal_file_size: frag_size * 10,
        kind: WalKind::Replay,
        label: WalKind::Replay.name().to_string(),
        random_maps: false,
    }
}
