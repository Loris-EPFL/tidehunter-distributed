use super::*;
use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt};

#[test]
fn copy_file_preserves_holes_inode_permissions_and_skips_removed_sources() {
    let root = tempdir::TempDir::new("crash-image-copy").unwrap();
    let from = root.path().join("from");
    let to = root.path().join("to");
    let source = File::create(&from).unwrap();
    let len = 8 * 1024 * 1024u64;
    source.set_len(len).unwrap();
    source.write_all_at(b"head", 0).unwrap();
    source.write_all_at(b"tail", len - 4).unwrap();
    source
        .set_permissions(std::fs::Permissions::from_mode(0o640))
        .unwrap();
    let existing = File::create(&to).unwrap();
    let inode = existing.metadata().unwrap().ino();
    drop(existing);

    copy_file(&from, &to);

    let image = File::open(&to).unwrap();
    let metadata = image.metadata().unwrap();
    assert_eq!(metadata.ino(), inode, "the existing target inode changed");
    assert_eq!(metadata.permissions().mode() & 0o777, 0o640);
    let mut bytes = [0u8; 4];
    image.read_exact_at(&mut bytes, 0).unwrap();
    assert_eq!(&bytes, b"head");
    image.read_exact_at(&mut bytes, len - 4).unwrap();
    assert_eq!(&bytes, b"tail");
    assert!(
        metadata.blocks().saturating_mul(512) < len,
        "the sparse source was materialised densely"
    );
    assert!(metadata.blocks() > 0, "the copied data lost its allocation");

    let missing = root.path().join("missing");
    let absent = root.path().join("absent");
    copy_file(&missing, &absent);
    assert!(!absent.exists(), "a removed source created an image file");

    let empty = root.path().join("empty");
    let empty_copy = root.path().join("empty-copy");
    File::create(&empty).unwrap();
    copy_file(&empty, &empty_copy);
    assert_eq!(empty_copy.metadata().unwrap().len(), 0);
}

#[test]
fn copy_file_keeps_a_dense_source_allocated() {
    let root = tempdir::TempDir::new("crash-image-dense").unwrap();
    let from = root.path().join("from");
    let to = root.path().join("to");
    let source = File::create(&from).unwrap();
    let len = 128 * 1024u64;
    crate::distributed::sys::allocate(&source, len).unwrap();
    drop(source);

    copy_file(&from, &to);

    let image = File::open(&to).unwrap();
    let metadata = image.metadata().unwrap();
    assert!(
        metadata.blocks().saturating_mul(512) >= len,
        "the dense source became sparse: {} allocated of {len}",
        metadata.blocks().saturating_mul(512)
    );
}
