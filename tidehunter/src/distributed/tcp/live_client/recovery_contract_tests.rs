//! The recovery-contract gate of the leased write path.
//!
//! The default contract is `native`: the release gate is the tier's own
//! durability rule and the owner's contiguous CRC-valid prefix is the recovery
//! bound, so the write path writes no ledger record at all. The
//! `committed_witness` contract is the opt-in that adds the record. These
//! tests prove the gate in both directions, so neither assertion is vacuous:
//! the same setup writes a record only after the contract is selected, and the
//! recovery reader of `remote_db` open sees the cut only under the opt-in.

use super::leased_tests::Fixture;
use crate::distributed::durability::DurabilityTier;
use crate::distributed::remote_db::RecoveryContract;
use crate::distributed::write_timeline::WriteTimeline;

/// Open a ledger path for `client` and return the directory that owns it.
fn ledger(
    client: &mut crate::distributed::tcp::Client,
    name: &str,
) -> (tempdir::TempDir, std::path::PathBuf) {
    let directory = tempdir::TempDir::new(name).expect("a unique ledger directory");
    let path = directory.path().join("commit-2.log");
    client
        .set_live_commit_ledger(&path)
        .expect("open the commit ledger");
    (directory, path)
}

/// What one acknowledged frame left behind on the ledger.
struct Observed {
    acknowledged: u64,
    epoch: u64,
    ledger_bytes: u64,
    /// The record the writer holds for the epoch, if any.
    record: Option<u64>,
    /// The cut this client reports for the epoch. Under the opt-in contract
    /// the writer has handed its ledger to its committer, so its own copy is
    /// empty; `remote_db` reads the cut from a client that holds the file.
    cut: Option<u64>,
    path: std::path::PathBuf,
    /// Keeps the ledger directory alive for the assertions.
    _directory: tempdir::TempDir,
}

fn release_one_frame(fixture: &Fixture, contract: RecoveryContract, name: &str) -> Observed {
    let mut client = fixture.writer();
    client.set_recovery_contract(contract);
    let (directory, path) = ledger(&mut client, name);
    let leased = client.lease_live_extent(1).expect("lease");
    let epoch = leased.extent.segment.epoch;
    let start = leased.extent.start;
    client.install_leased_extent(leased).expect("install");
    let before = std::fs::metadata(&path).expect("stat the ledger").len();
    client
        .submit_and_drain_leased_group(1, vec![fixture.batch(0)], &WriteTimeline::default(), 2)
        .expect("the frame is released");
    let after = std::fs::metadata(&path).expect("stat the ledger").len();
    let acknowledged = client.leased_test_frontier().0;
    assert!(
        acknowledged > start,
        "{name}: the fixture must release a frame, got {acknowledged} from start {start}"
    );
    let observed = Observed {
        acknowledged,
        epoch,
        ledger_bytes: after - before,
        record: client.leased_test_commit(epoch).map(|(end, _, _)| end),
        cut: client.live_committed_end(epoch),
        path,
        _directory: directory,
    };
    // Drop the writer (and, in the opt-in case, its committer) before a
    // reader opens the same file: the committer's append offset must not race
    // the reader's compaction.
    drop(client);
    observed
}

#[test]
fn the_default_contract_acknowledges_without_writing_a_ledger_or_a_cut() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let observed = release_one_frame(&fixture, RecoveryContract::Native, "native-contract");
    assert_eq!(
        observed.ledger_bytes, 0,
        "the default contract must add no ledger byte to the release path"
    );
    assert_eq!(
        observed.record, None,
        "no commit record exists under the default contract"
    );
    assert_eq!(
        observed.cut, None,
        "the default contract has no recovery cut: the contiguous prefix applies"
    );
    // A recovery reader of the same file applies no cut either, so the gate is
    // in the contract and not in the file's content.
    let mut reader = fixture.client();
    reader.set_recovery_contract(RecoveryContract::Native);
    reader
        .set_live_commit_ledger(&observed.path)
        .expect("open the ledger for reading");
    assert_eq!(
        reader.live_committed_end(observed.epoch),
        None,
        "a native recovery reader must ignore a ledger file entirely"
    );
}

#[test]
fn the_opt_in_contract_writes_the_record_and_publishes_the_cut() {
    let fixture = Fixture::new(DurabilityTier::Synchronous, 16384);
    let observed = release_one_frame(
        &fixture,
        RecoveryContract::CommittedWitness,
        "witness-contract",
    );
    assert!(
        observed.ledger_bytes > 0,
        "the opt-in contract must write a ledger record for the release group"
    );
    assert_eq!(
        observed.record,
        Some(observed.acknowledged),
        "the opt-in contract witnesses exactly the acknowledged prefix"
    );
    // `remote_db` open reads the cut from a client that holds the file itself,
    // before any worker owns the stream: that is this reader.
    let mut reader = fixture.client();
    reader.set_recovery_contract(RecoveryContract::CommittedWitness);
    reader
        .set_live_commit_ledger(&observed.path)
        .expect("open the ledger for reading");
    assert_eq!(
        reader.live_committed_end(observed.epoch),
        Some(observed.acknowledged),
        "the recovery reader must apply the acknowledged prefix as its cut"
    );
}
