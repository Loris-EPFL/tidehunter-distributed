use super::*;

fn test_cell_id_serialization(cell: CellId, expected_size: usize) {
    let mut buf = BytesMut::new();
    cell.write_into_bytes(&mut buf);
    assert_eq!(buf.len(), expected_size);

    let mut reader = &buf[..];
    let decoded = CellId::from_bytes(&mut reader);
    assert_eq!(cell, decoded);
}

#[test]
fn test_cell_id_integer_serialization() {
    test_cell_id_serialization(CellId::Integer(12345), 9); // 1 byte type + 8 bytes u64
}

#[test]
fn test_cell_id_bytes_serialization() {
    let bytes = SmallVec::from_slice(&[0x12, 0x34, 0x56, 0x78]);
    test_cell_id_serialization(CellId::Bytes(bytes), 7); // 1 byte type + 2 bytes len + 4 bytes data
}

#[test]
fn test_cell_id_empty_bytes_serialization() {
    test_cell_id_serialization(CellId::Bytes(SmallVec::new()), 3); // 1 byte type + 2 bytes len + 0 bytes data
}

#[test]
fn test_cell_id_large_bytes_serialization() {
    let bytes = SmallVec::from_slice(&[0xAB; 256]);
    test_cell_id_serialization(CellId::Bytes(bytes), 259); // 1 byte type + 2 bytes len + 256 bytes data
}

#[test]
#[should_panic(expected = "Cell ID bytes length 65536 exceeds u16::MAX")]
fn test_cell_id_too_large_bytes_panic() {
    let bytes = SmallVec::from_vec(vec![0xAB; 65536]);
    let cell = CellId::Bytes(bytes);
    let mut buf = BytesMut::new();
    cell.write_into_bytes(&mut buf); // Should panic
}
