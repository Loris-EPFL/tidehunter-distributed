//! Native CellId layout matches upstream: 16 inline bytes for the byte prefix.

use crate::cell::CellIdBytesContainer;

#[test]
fn native_cell_id_keeps_the_upstream_inline_capacity() {
    let inline = CellIdBytesContainer::from_slice(&[1u8; 16]);
    assert!(!inline.spilled(), "a 16-byte prefix stays inline");
    let spill = CellIdBytesContainer::from_slice(&[1u8; 17]);
    assert!(spill.spilled(), "a 17-byte prefix must spill");
    assert_eq!(
        std::mem::size_of::<CellIdBytesContainer>(),
        std::mem::size_of::<smallvec::SmallVec<[u8; 16]>>(),
        "CellId uses SmallVec<[u8; 16]> with its enabled features",
    );
}
