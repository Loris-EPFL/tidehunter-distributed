use super::*;

#[test]
fn test_gen_watermark_round_trip() {
    let dir = tempdir::TempDir::new("test_gen_watermark").unwrap();
    assert_eq!(read(dir.path()).unwrap(), 0, "missing file reads as 0");
    save(dir.path(), 12345).unwrap();
    assert_eq!(read(dir.path()).unwrap(), 12345);
    save(dir.path(), 99999).unwrap();
    assert_eq!(read(dir.path()).unwrap(), 99999);
}
