use super::*;

#[test]
fn test_u16_var_int_serialization() {
    use bytes::{Bytes, BytesMut};

    let values = [
        0u16,
        MAX_SINGLE_BYTE_EXCLUDED - 1,
        MAX_SINGLE_BYTE_EXCLUDED + 1,
        MAX_SINGLE_BYTE_EXCLUDED,
        300,
        255,
        32767,
    ];

    for &val in &values {
        let mut buf = BytesMut::new();
        serialize_u16_varint(val, &mut buf);
        if val < MAX_SINGLE_BYTE_EXCLUDED {
            assert_eq!(buf.len(), 1);
        } else {
            assert_eq!(buf.len(), 2);
        }

        let mut read_buf = Bytes::from(buf);
        let decoded = deserialize_u16_varint(&mut read_buf);

        assert_eq!(val, decoded);
    }
}
