use super::{CommitLedger, CommitRecord, MODE_CONTIGUOUS, MODE_WITNESS, RECORD_LEN};
use std::io::Write as _;

fn record(epoch: u64, token: [u8; 16], end: u64, count: u64) -> CommitRecord {
    CommitRecord {
        mode: MODE_WITNESS,
        epoch,
        token,
        committed_end: end,
        frame_count: count,
        receipt_digest: [end as u8; 32],
    }
}

fn temp_path(name: &str) -> (tempdir::TempDir, std::path::PathBuf) {
    let directory = tempdir::TempDir::new(name).expect("a unique ledger directory");
    let path = directory.path().join("commit-0.log");
    (directory, path)
}

#[test]
fn a_commit_record_round_trips_through_its_encoding() {
    let original = record(7, [3; 16], 8192, 2);
    let encoded = original.encode();
    assert_eq!(
        CommitRecord::decode(&encoded),
        Some(original),
        "a record must decode to exactly the record it encoded"
    );
}

#[test]
fn a_torn_tail_is_ignored_and_the_next_append_is_read_back() {
    let (_directory, path) = temp_path("commit-torn-tail");
    {
        let mut ledger = CommitLedger::open(&path).expect("open a fresh ledger");
        ledger.append(record(1, [1; 16], 4096, 1)).expect("append");
        ledger.append(record(1, [1; 16], 8192, 2)).expect("append");
        ledger.sync().expect("sync");
    }
    // A crash during an append leaves a strict prefix of the third record.
    {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open for the torn tail");
        file.write_all(&[0xab; RECORD_LEN / 2])
            .expect("write a torn tail");
    }
    let mut ledger = CommitLedger::open(&path).expect("reopen");
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(8192),
        "a torn tail must not move the recovered prefix"
    );
    ledger.append(record(1, [1; 16], 12288, 3)).expect("append");
    ledger.sync().expect("sync");
    drop(ledger);
    let ledger = CommitLedger::open(&path).expect("reopen after the overwrite");
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(12288),
        "the append after a torn tail must be readable"
    );
    assert_eq!(
        ledger.durable(1).map(|record| record.frame_count),
        Some(3),
        "the recovered record must carry its own receipt count"
    );
}

#[test]
fn the_highest_valid_record_wins_regardless_of_append_order() {
    // A recovery reader can see two records of one epoch in either physical
    // order (a late append after a crash); the higher committed end is the cut.
    let (_directory, path) = temp_path("commit-out-of-order");
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&record(1, [1; 16], 8192, 2).encode());
    bytes.extend_from_slice(&record(1, [1; 16], 4096, 1).encode());
    std::fs::write(&path, &bytes).expect("write both records");
    let ledger = CommitLedger::open(&path).expect("reopen");
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(8192),
        "an out-of-order record must never regress the committed prefix"
    );
}

#[test]
fn a_corrupt_record_is_ignored_and_the_prefix_never_regresses() {
    let (_directory, path) = temp_path("commit-corrupt");
    {
        let mut ledger = CommitLedger::open(&path).expect("open");
        ledger.append(record(1, [1; 16], 4096, 1)).expect("append");
        ledger.append(record(1, [1; 16], 8192, 2)).expect("append");
        ledger.sync().expect("sync");
    }
    {
        // Corrupt the payload of the second record without touching its length.
        let mut bytes = std::fs::read(&path).expect("read the ledger");
        let second = RECORD_LEN + 20;
        bytes[second] ^= 0xff;
        std::fs::write(&path, &bytes).expect("write the corrupt record");
    }
    let ledger = CommitLedger::open(&path).expect("reopen");
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(4096),
        "a corrupt record must leave the previous valid prefix standing"
    );
}

#[test]
fn epochs_do_not_share_a_committed_prefix() {
    let (_directory, path) = temp_path("commit-epochs");
    {
        let mut ledger = CommitLedger::open(&path).expect("open");
        ledger.append(record(1, [1; 16], 4096, 1)).expect("append");
        ledger.append(record(2, [2; 16], 8192, 2)).expect("append");
        ledger.sync().expect("sync");
    }
    let ledger = CommitLedger::open(&path).expect("reopen");
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(4096),
        "epoch 1 keeps its own cut"
    );
    assert_eq!(
        ledger.durable(2).map(|record| record.committed_end),
        Some(8192),
        "epoch 2 keeps its own cut"
    );
    assert_eq!(
        ledger.durable(3),
        None,
        "an epoch with no record has no cut"
    );
}

#[test]
fn a_lower_record_for_an_epoch_is_refused() {
    let (_directory, path) = temp_path("commit-monotone");
    let mut ledger = CommitLedger::open(&path).expect("open");
    ledger.append(record(1, [1; 16], 8192, 2)).expect("append");
    ledger
        .append(record(1, [1; 16], 4096, 1))
        .expect("a regression is not an I/O error");
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(8192),
        "an append can never move the epoch's prefix backwards"
    );
    assert_eq!(
        ledger.offset(),
        RECORD_LEN as u64,
        "a refused record is not written to the file"
    );
}

#[test]
fn compaction_keeps_one_record_per_epoch_and_recovery_agrees() {
    let (_directory, path) = temp_path("commit-compact");
    {
        let mut ledger = CommitLedger::open(&path).expect("open");
        for sequence in 1..=64u64 {
            ledger
                .append(record(1, [1; 16], sequence * 4096, sequence))
                .expect("append");
        }
        ledger.append(record(2, [2; 16], 4096, 1)).expect("append");
        ledger.sync().expect("sync");
        ledger.compact().expect("compact");
        assert_eq!(
            std::fs::metadata(&path)
                .map(|meta| meta.len())
                .expect("stat"),
            (2 * RECORD_LEN) as u64,
            "compaction leaves one record per epoch"
        );
        assert_eq!(
            ledger.durable(1).map(|record| record.committed_end),
            Some(64 * 4096),
            "compaction keeps the highest record of the first epoch"
        );
    }
    let ledger = CommitLedger::open(&path).expect("reopen the compacted ledger");
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(64 * 4096),
        "a compacted record recovers to the same prefix"
    );
    assert_eq!(
        ledger.durable(2).map(|record| record.committed_end),
        Some(4096),
        "every epoch survives compaction"
    );
}

#[test]
fn an_interrupted_compaction_leaves_the_previous_ledger() {
    // A crash before the atomic rename leaves the old file and a stray temp
    // file: recovery reads the old file, never the half-written replacement.
    let (_directory, path) = temp_path("commit-compaction-crash");
    {
        let mut ledger = CommitLedger::open(&path).expect("open");
        ledger.append(record(1, [1; 16], 8192, 2)).expect("append");
        ledger.sync().expect("sync");
    }
    let mut temporary = path.clone();
    temporary.set_extension("log.tmp");
    std::fs::write(&temporary, b"a half-written replacement").expect("write the temp file");
    let ledger = CommitLedger::open(&path).expect("reopen");
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(8192),
        "an interrupted compaction must not lose the durable record"
    );
}

#[test]
fn a_contiguous_record_is_never_a_witness_cut() {
    let (_directory, path) = temp_path("commit-contiguous");
    let mut contiguous = record(1, [1; 16], 0, 0);
    contiguous.mode = MODE_CONTIGUOUS;
    {
        let mut ledger = CommitLedger::open(&path).expect("open");
        ledger.append(contiguous).expect("append");
        ledger.sync().expect("sync");
    }
    let ledger = CommitLedger::open(&path).expect("reopen");
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(0),
        "the record itself is retained"
    );
    assert_eq!(
        ledger.witness_end(1),
        None,
        "a contiguous epoch must never bound recovery by its install record"
    );
    assert_eq!(
        ledger.mode(1),
        Some(MODE_CONTIGUOUS),
        "the mode is the record's"
    );
}

#[test]
fn reopening_compacts_the_growth_of_a_previous_run() {
    // A process appends fewer than `COMPACT_RECORDS` records per run, so the
    // in-run trigger never fires. `open` must still collapse the file.
    let (_directory, path) = temp_path("commit-restart-growth");
    {
        let mut ledger = CommitLedger::open(&path).expect("open");
        for sequence in 1..=3u64 {
            ledger
                .append(record(1, [1; 16], sequence * 4096, sequence))
                .expect("append");
        }
        ledger.sync().expect("sync");
        assert_eq!(
            std::fs::metadata(&path)
                .map(|meta| meta.len())
                .expect("stat"),
            (3 * RECORD_LEN) as u64,
            "three redundant records before the restart"
        );
    }
    let ledger = CommitLedger::open(&path).expect("reopen");
    assert_eq!(
        std::fs::metadata(&path)
            .map(|meta| meta.len())
            .expect("stat"),
        RECORD_LEN as u64,
        "a restart rewrites the file to one record per epoch"
    );
    assert_eq!(
        ledger.durable(1).map(|record| record.committed_end),
        Some(3 * 4096),
        "the highest record survives the rewrite"
    );
}

#[test]
fn retaining_from_an_epoch_forgets_older_epochs() {
    let (_directory, path) = temp_path("commit-retain");
    {
        let mut ledger = CommitLedger::open(&path).expect("open");
        for epoch in 1..=3u64 {
            ledger
                .append(record(epoch, [epoch as u8; 16], 4096, 1))
                .expect("append");
        }
        ledger.sync().expect("sync");
    }
    let mut ledger = CommitLedger::open(&path).expect("reopen");
    ledger.retain_from(2).expect("prune the trimmed epoch");
    assert_eq!(ledger.durable(1), None, "an unretained epoch is forgotten");
    assert_eq!(
        ledger.durable(2).map(|record| record.committed_end),
        Some(4096),
        "a retained epoch is kept"
    );
    drop(ledger);
    let _ledger = CommitLedger::open(&path).expect("reopen the pruned ledger");
    assert_eq!(
        std::fs::metadata(&path)
            .map(|meta| meta.len())
            .expect("stat"),
        (2 * RECORD_LEN) as u64,
        "pruning rewrites one record per retained epoch"
    );
}
