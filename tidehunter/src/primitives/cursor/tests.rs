use super::*;

#[test]
fn test_slice_cursor_chunk_and_advance() {
    let v = vec![1u8, 2, 3, 4, 5];
    let mut cur = SliceCursor::new(&v);
    assert_eq!(cur.chunk(), &[1, 2, 3, 4, 5]);
    cur.advance(1);
    assert_eq!(cur.chunk(), &[2, 3, 4, 5]);
    assert_eq!(cur.remaining(), 4);
    assert_eq!(cur.offset(), 1);
    cur.advance(1);
    assert_eq!(cur.chunk(), &[3, 4, 5]);
    assert_eq!(cur.remaining(), 3);
    assert_eq!(cur.offset(), 2);
}

#[test]
fn test_slice_cursor_take_slice() {
    let v = vec![1u8, 2, 3, 4, 5];
    let mut cur = SliceCursor::new(&v);
    assert_eq!(cur.chunk(), &[1, 2, 3, 4, 5]);

    assert_eq!(&[1], cur.take_slice(1));
    assert_eq!(cur.chunk(), &[2, 3, 4, 5]);
    assert_eq!(cur.remaining(), 4);
    assert_eq!(cur.offset(), 1);

    assert_eq!(&[2, 3], cur.take_slice(2));
    assert_eq!(cur.chunk(), &[4, 5]);
    assert_eq!(cur.remaining(), 2);
    assert_eq!(cur.offset(), 3);

    assert_eq!(&[4, 5], cur.take_slice(2));
    assert!(cur.chunk().is_empty());
    assert_eq!(cur.remaining(), 0);
    assert_eq!(cur.offset(), 5);
}
