use super::{
    FILES_PER_SUBSYSTEM, archive_export_name, archive_shard_nqn, parse_archive_shard_epoch,
    wal_export_name,
};

#[test]
fn archive_shard_nqn_keeps_scope_prefix_and_separates_epoch_and_shard() {
    let database = [3; 16];
    let base = archive_shard_nqn(database, 2, 7, 0);
    assert!(base.contains(":") && base.contains("sub-arch-"));
    assert_eq!(base, archive_export_name(database, 2, 7, 0, 0, 1, 0).nqn);
    assert_ne!(base, archive_shard_nqn(database, 2, 8, 0));
    assert_ne!(base, archive_shard_nqn(database, 2, 7, 1));
    assert_ne!(base, archive_shard_nqn(database, 3, 7, 0));
    assert_ne!(base, archive_shard_nqn([4; 16], 2, 7, 0));
    assert!(base.starts_with("nqn.2026-01.local.tidehunter:"));
    assert_ne!(
        base,
        wal_export_name(FILES_PER_SUBSYSTEM, database, 2, 7, 0).nqn
    );
}

#[test]
fn parse_archive_shard_epoch_accepts_only_canonical_archive_names() {
    let database = [7; 16];
    let partition = 3;
    let epoch = 0x2a;
    let nqn = archive_shard_nqn(database, partition, epoch, 5);
    assert_eq!(
        parse_archive_shard_epoch(&nqn, database, partition),
        Some(epoch),
        "the canonical archive shard name round-trips"
    );
    assert_eq!(
        parse_archive_shard_epoch(&nqn, [8; 16], partition),
        None,
        "another database's archive shard is not matched"
    );
    assert_eq!(
        parse_archive_shard_epoch(&nqn, database, partition + 1),
        None,
        "another partition's archive shard is not matched"
    );
    let uppercase = nqn.replace("sub-arch-000000000000002a", "sub-arch-000000000000002A");
    assert_eq!(
        parse_archive_shard_epoch(&uppercase, database, partition),
        None,
        "an uppercase hex form is not canonical"
    );
    let plus = nqn.replace("sub-arch-000000000000002a", "sub-arch-+00000000000002a");
    assert_eq!(
        parse_archive_shard_epoch(&plus, database, partition),
        None,
        "a leading plus is not canonical"
    );
    let trailing = format!("{nqn}-extra");
    assert_eq!(
        parse_archive_shard_epoch(&trailing, database, partition),
        None,
        "trailing junk is rejected"
    );
    let wal = wal_export_name(FILES_PER_SUBSYSTEM, database, partition, 1, 0).nqn;
    assert_eq!(
        parse_archive_shard_epoch(&wal, database, partition),
        None,
        "a per-generation WAL NQN is not an archive shard"
    );
}

#[test]
fn archive_entry_names_are_stable_by_file_identity_and_slot() {
    let database = [5; 16];
    let first = archive_export_name(database, 1, 7, 0, 0, 3, 9);
    let same = archive_export_name(database, 1, 7, 0, 0, 3, 9);
    assert_eq!(first.nqn, same.nqn);
    assert_eq!(first.nsid, same.nsid);
    assert_eq!(first.uuid, same.uuid);
    assert_eq!(first.nsid, 1);
    let next_slot = archive_export_name(database, 1, 7, 0, 1, 3, 10);
    assert_eq!(next_slot.nqn, first.nqn);
    assert_eq!(next_slot.nsid, 2);
    assert_ne!(next_slot.uuid, first.uuid);
    let next_open = archive_export_name(database, 1, 8, 0, 0, 3, 9);
    assert_ne!(next_open.nqn, first.nqn);
    assert_eq!(next_open.uuid, first.uuid);
    let next_generation = archive_export_name(database, 1, 7, 0, 0, 4, 9);
    assert_ne!(next_generation.uuid, first.uuid);
    let next_file = archive_export_name(database, 1, 7, 0, 0, 3, 10);
    assert_ne!(next_file.uuid, first.uuid);
}
