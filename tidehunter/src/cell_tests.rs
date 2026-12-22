//! Native CellId layout matches upstream: 16 inline bytes for the byte prefix.

use crate::cell::{CellId, CellIdBytesContainer};

#[test]
fn native_cell_id_keeps_the_upstream_inline_capacity() {
    #[cfg(target_pointer_width = "64")]
    {
        assert_eq!(
            std::mem::size_of::<CellIdBytesContainer>(),
            24,
            "SmallVec<[u8; 16]> is one pointer, one length and 16 inline bytes",
        );
        assert_eq!(
            std::mem::size_of::<CellId>(),
            32,
            "CellId layout equals upstream's 16-byte-inline container",
        );
    }
}
