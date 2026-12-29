use super::*;

#[test]
fn wal_export_names_are_stable_and_cover_subsystem_boundaries() {
    for (file, subsystem, nsid) in [(0, 0, 1), (1, 0, 2), (1023, 0, 1024), (1024, 1, 1)] {
        let name = wal_export_name(1024, [1; 16], 2, 3, file);
        assert_eq!((name.subsystem, name.nsid), (subsystem, nsid));
        assert_eq!(name, wal_export_name(1024, [1; 16], 2, 3, file));
        let one = wal_export_name(1, [1; 16], 2, 3, file);
        assert_eq!((one.subsystem, one.nsid), (file, 1));
    }
    let base = wal_export_name(1024, [1; 16], 2, 3, 0);
    assert_eq!(base.nqn, wal_export_name(1024, [1; 16], 2, 3, 1).nqn);
    for changed in [
        wal_export_name(1024, [2; 16], 2, 3, 0),
        wal_export_name(1024, [1; 16], 4, 3, 0),
        wal_export_name(1024, [1; 16], 2, 4, 0),
        wal_export_name(1024, [1; 16], 2, 3, 1),
    ] {
        assert_ne!(base.uuid, changed.uuid);
    }
    assert_ne!(base.nqn, wal_export_name(1024, [1; 16], 2, 3, 1024).nqn);
}

/// Both sides derive the names, and configfs objects of an earlier process are
/// found by them: the derivation must not change.
#[test]
fn export_names_keep_their_derivation() {
    let current = wal_export_name(1024, [1; 16], 2, 3, 1025);
    assert_eq!(
        current.nqn,
        "nqn.2026-01.local.tidehunter:db-01010101010101010101010101010101-p00000002-sub-e352a704-8106-d00a-9ab7-20b986605677"
    );
    assert_eq!(
        current.uuid,
        [
            45, 33, 49, 208, 158, 95, 239, 26, 54, 62, 114, 35, 166, 148, 97, 6
        ]
    );
    let archive = archive_export_name([1; 16], 2, 3, 4, 5, 6, 7);
    assert_eq!(
        (archive.subsystem_id, archive.uuid),
        (
            [
                191, 213, 5, 54, 204, 49, 81, 233, 24, 166, 94, 196, 135, 94, 201, 216
            ],
            [
                23, 212, 6, 34, 100, 252, 107, 102, 57, 225, 164, 118, 12, 236, 242, 190
            ],
        )
    );
}
