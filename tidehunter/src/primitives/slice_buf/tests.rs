use super::*;

#[test]
fn test_slice_n_basic() {
    let mut buf = SliceBuf::new(Bytes::from("abcdef"));
    let chunk = buf.slice_n(3);
    assert_eq!(chunk, Bytes::from("abc"));
    assert_eq!(buf.remaining(), 3);
}

#[test]
fn test_slice_n_exact() {
    let mut buf = SliceBuf::new(Bytes::from("12345"));
    let _ = buf.slice_n(5);
    assert_eq!(buf.remaining(), 0);
}

#[test]
#[should_panic(expected = "Requested 10 bytes")]
fn test_slice_n_panic_on_overread() {
    let mut buf = SliceBuf::new(Bytes::from("data"));
    let _ = buf.slice_n(10); // Should panic
}

#[test]
fn test_chunk_and_advance() {
    let mut buf = SliceBuf::new(Bytes::from("xyz"));
    assert_eq!(buf.chunk(), b"xyz");
    buf.advance(1);
    assert_eq!(buf.chunk(), b"yz");
    assert_eq!(buf.remaining(), 2);
}
