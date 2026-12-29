use super::*;
use bytes::BufMut;

#[test]
pub fn crc_test() {
    let data = vec![1u8, 2, 3];
    let crc = CrcFrame::new(&data);
    assert_eq!(
        &[1, 2, 3],
        &CrcFrame::read_from_bytes(&crc.bytes, 0).unwrap().as_ref()
    );
    let mut bm = BytesMut::with_capacity(1024);
    bm.put_u64(u64::MAX);
    bm.put_slice(&crc.bytes);
    let bytes = bytes::Bytes::from(bm.clone()).into();
    assert_eq!(
        &[1, 2, 3],
        &CrcFrame::read_from_bytes(&bytes, 8).unwrap().as_ref()
    );
    let bytes = bytes.slice(..bytes.len() - 1);
    assert_eq!(
        CrcFrame::read_from_bytes(&bytes, 8),
        Err(CrcReadError::OutOfBoundsBody(3))
    );
    let pos = bm.len() - 1;
    bm[pos] = 15;
    let bytes = bytes::Bytes::from(bm).into();
    assert_eq!(
        CrcFrame::read_from_bytes(&bytes, 8),
        Err(CrcReadError::CrcMismatch)
    );
}
