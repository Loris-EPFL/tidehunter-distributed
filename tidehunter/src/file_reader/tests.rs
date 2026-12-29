use super::*;
use bytes::BufMut;
use std::fs::OpenOptions;
use std::path::Path;

#[test]
fn test_align_range() {
    #[track_caller]
    fn assert_align(range: Range<u64>, expected_read: Range<u64>, expected_map: Range<usize>) {
        let (actual_read, actual_map) = align_range(range);
        assert_eq!(actual_read, expected_read, "Read range mismatch");
        assert_eq!(actual_map, expected_map, "Map range mismatch");
    }

    assert_align(0..10, 0..512, 0..10);
    assert_align(0..512, 0..512, 0..512);
    assert_align(5..512, 0..512, 5..512);
    assert_align(5..20, 0..512, 5..20);

    assert_align(1024..1034, 1024..(1024 + 512), 0..10);
    assert_align(1024..(1024 + 512), 1024..(1024 + 512), 0..512);
    assert_align(1034..(1024 + 512), 1024..(1024 + 512), 10..512);
    assert_align(1034..1044, 1024..(1024 + 512), 10..20);
}

#[test]
fn test_align_value() {
    const A: u64 = 512;
    assert_eq!(align_down(0, A), 0);
    assert_eq!(align_down(1, A), 0);
    assert_eq!(align_down(10, A), 0);
    assert_eq!(align_down(511, A), 0);
    assert_eq!(align_down(512, A), 512);
    assert_eq!(align_down(513, A), 512);
    assert_eq!(align_down(1023, A), 512);
    assert_eq!(align_down(1024, A), 1024);
    assert_eq!(align_down(1025, A), 1024);

    assert_eq!(align_up(0, A), 0);
    assert_eq!(align_up(1, A), 512);
    assert_eq!(align_up(10, A), 512);
    assert_eq!(align_up(511, A), 512);
    assert_eq!(align_up(512, A), 512);
    assert_eq!(align_up(513, A), 1024);
    assert_eq!(align_up(1023, A), 1024);
    assert_eq!(align_up(1024, A), 1024);
    assert_eq!(align_up(1025, A), 1024 + 512);
}

#[test]
fn test_file_reader() {
    let dir = tempdir::TempDir::new("test_file_reader").unwrap();
    let path = dir.path().join("file");
    let mut buf = BytesMut::zeroed(12 * 1024);
    let mut writer = &mut buf[..];
    for i in 0..3 * 1024 {
        writer.put_u32(i);
    }
    std::fs::write(&path, &buf).unwrap();
    test_file_reader_impl(&path, false);
    test_file_reader_impl(&path, true);
}

fn test_file_reader_impl(path: &Path, direct_io: bool) {
    println!("test_file_reader_impl direct_io: {direct_io}");
    let mut options = OpenOptions::new();
    options.read(true);
    set_direct_options(&mut options, direct_io);
    let file = options.open(path).unwrap();
    let reader = FileReader::new(Arc::new(file), direct_io);
    #[track_caller]
    fn test_read(reader: &FileReader, v: u32) {
        let pos = (v as u64) * 4;
        let buf = reader.read_exact_at(pos, 4).unwrap();
        let mut sbuf = [0u8; 4];
        sbuf.copy_from_slice(&buf);
        assert_eq!(u32::from_be_bytes(sbuf), v);
    }

    test_read(&reader, 0);
    test_read(&reader, 1);
    test_read(&reader, 15);
    test_read(&reader, 1024);
    test_read(&reader, 1025);
    test_read(&reader, 2048);
    test_read(&reader, 2047);
    test_read(&reader, 2049);
    test_read(&reader, 3 * 1024 - 1);
}
