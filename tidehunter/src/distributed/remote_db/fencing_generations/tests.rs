//! L1 fencing generations: monotone allocation, bounded retained state and
//! crash cuts at every persisted step. Two owners, so partial fences are real.
//! An injected coordinator crash returns an error at a durable boundary;
//! every earlier step was installed with a synced rename, so the next open
//! sees exactly the durable state at that boundary. Owner crash points restart
//! the owners.
//!
//! Trim eligibility is the native value watermark, not an index root: the
//! durable control region must cover each stream of the candidate and no
//! adopted relocation start may leave a suffix. Native reclaims owner WAL only
//! from relocation, so a cycle first seeds both terms at the stream ends
//! ([`Harness::settle`]) and retires the sealed files; a generation whose files
//! never retire stays retained, which is asserted too.

use super::super::durable_cut;
use super::super::pipeline_tests::Fixture;
use super::super::tests::fail_stop_without_checkpoint;
use super::super::write_core::write::owner_pin::on_owner;
use super::*;
use crate::distributed::codec::Mutation;
use crate::distributed::tcp::OwnerTrimCrash;
use crate::key_shape::KeyType;
use std::fs;

struct Harness {
    fixture: Fixture,
    root: PathBuf,
}

impl Harness {
    fn new() -> Self {
        Self::configured(|_| {})
    }

    fn configured(configure: impl FnOnce(&mut RemoteDatabaseConfig)) -> Self {
        let fixture = Fixture::new_with_root(
            tempdir::TempDir::new("remote-fencing-generations").unwrap(),
            2,
            128,
            KeyShape::new_single(4, 1, KeyType::uniform(1)),
            2,
            configure,
            |_| {},
        );
        let root = fixture.temp.path().join("authority");
        Self { fixture, root }
    }

    fn open(&self) -> Result<RemoteDatabase, LocalDbError> {
        self.fixture.try_open_with(self.fixture.config.clone())
    }

    fn open_with(&self, interruption: OpenInterruption) -> Result<RemoteDatabase, LocalDbError> {
        RemoteDatabase::open_inner_local_fixture(
            &self.root,
            &self.fixture.shape,
            self.fixture.config.clone(),
            Some(interruption),
        )
    }

    fn fail_after_one_fence(&self) {
        assert_injected(
            self.open_with(OpenInterruption::AfterFences(1)),
            "injected coordinator interruption during partial fencing",
        );
    }

    fn manifest(&self) -> AuthorityManifest {
        let manifest = read_metadata(&self.root.join(MANIFEST)).unwrap();
        validate(&manifest).unwrap();
        manifest
    }

    fn manifest_bytes(&self) -> u64 {
        fs::metadata(self.root.join(MANIFEST)).unwrap().len()
    }

    fn put(&self, db: &RemoteDatabase, key: u32, value: u8) {
        on_owner(key % 2, || {
            db.write_batch(vec![Mutation::Put {
                keyspace: KeySpace(0),
                key: key.to_be_bytes().to_vec().into(),
                value: vec![value; 32].into(),
            }])
        })
        .unwrap();
    }

    /// Owner generation directories, per owner.
    fn owner_generations(&self) -> Vec<Vec<u64>> {
        (0..2)
            .map(|owner| {
                let mut generations: Vec<u64> =
                    fs::read_dir(self.fixture.owner_database_root(owner))
                        .unwrap()
                        .filter_map(|entry| {
                            let name = entry.unwrap().file_name();
                            let name = name.to_str()?.strip_prefix("epoch_")?.to_owned();
                            u64::from_str_radix(&name, 16).ok()
                        })
                        .collect();
                generations.sort_unstable();
                generations
            })
            .collect()
    }

    fn high_waters(&self) -> Vec<u64> {
        self.fixture
            .nodes
            .iter()
            .map(|node| node.status().unwrap().highest_fenced_generation)
            .collect()
    }

    /// Open, check the seeded values, close cleanly.
    ///
    /// No watermark is seeded here: a generation that holds live values can
    /// only be reclaimed by a real relocation pass, and the empty or aborted
    /// generations that this matrix trims are already `EmptySealed`/`Absent`
    /// on the owners without any retirement.
    fn cycle(&self) -> u64 {
        let mut db = self.open().unwrap();
        assert_eq!(value(&mut db, 1), Some(vec![7; 32]));
        assert_eq!(value(&mut db, 2), Some(vec![9; 32]));
        let generation = db.epoch();
        db.shutdown().unwrap();
        generation
    }

    /// Generation 1 holds data that is never overwritten; generation 2 is an
    /// empty served generation, the trim candidate of the next open.
    fn seeded() -> Self {
        Self::seeded_with(Seed::RootByOne)
    }

    fn seeded_with(seed: Seed) -> Self {
        let harness = Self::new();
        let db = harness.open().unwrap();
        harness.put(&db, 1, 7);
        harness.put(&db, 2, 9);
        match seed {
            Seed::RootByOne => {
                db.shutdown().unwrap();
                drop(db);
            }
            Seed::RootByTwo => fail_stop_without_checkpoint(db),
        }
        assert_eq!(harness.cycle(), 2);
        harness
    }
}

/// Whether generation 1 left a durable snapshot behind for generation 2.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Seed {
    /// Generation 1 closed cleanly and stored its snapshot.
    RootByOne,
    /// Generation 1 stopped without a snapshot, so the open of generation 2
    /// commits the recovery baseline itself.
    RootByTwo,
}

fn value(db: &mut RemoteDatabase, key: u32) -> Option<Vec<u8>> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .unwrap()
        .map(|value| value.to_vec())
}

fn reserved(manifest: &AuthorityManifest) -> Vec<u64> {
    manifest
        .generations
        .iter()
        .filter(|entry| entry.state == GenerationState::Reserved)
        .map(|entry| entry.generation)
        .collect()
}

fn ids(manifest: &AuthorityManifest) -> Vec<u64> {
    manifest
        .generations
        .iter()
        .map(|entry| entry.generation)
        .collect()
}

fn sample_manifest() -> AuthorityManifest {
    let harness = Harness::new();
    drop(harness.open().unwrap());
    harness.manifest()
}

#[test]
fn reservation_folds_the_previous_reservation_and_never_reuses_a_generation() {
    let mut manifest = sample_manifest();
    assert_eq!(manifest.next_generation, 2);
    assert_eq!(reserve(&mut manifest, [1; 16]).unwrap(), 2);
    assert_eq!(reserve(&mut manifest, [1; 16]).unwrap(), 3);
    assert_eq!(
        manifest.generations,
        vec![
            AuthorityGeneration {
                generation: 1,
                state: GenerationState::Served,
            },
            AuthorityGeneration {
                generation: 3,
                state: GenerationState::Reserved,
            },
        ]
    );
    assert_eq!(manifest.next_generation, 4);
    validate(&manifest).unwrap();
    assert!(mark_served(&mut manifest, 2).is_err());
    mark_served(&mut manifest, 3).unwrap();
    assert_eq!(served_below(&manifest, 4), vec![1, 3]);

    let mut two_reserved = manifest.clone();
    for entry in &mut two_reserved.generations {
        entry.state = GenerationState::Reserved;
    }
    assert!(validate(&two_reserved).is_err());
    let mut pending_retained = manifest.clone();
    pending_retained.trim_pending = Some(1);
    assert!(validate(&pending_retained).is_err());
    let mut unsorted = manifest.clone();
    unsorted.generations.swap(0, 1);
    assert!(validate(&unsorted).is_err());

    let mut exhausted = manifest.clone();
    exhausted.next_generation = u64::MAX;
    let before = exhausted.clone();
    assert!(
        reserve(&mut exhausted, [0xab; 16])
            .unwrap_err()
            .to_string()
            .starts_with("database abab")
    );
    assert_eq!(exhausted.generations, before.generations);
    assert_eq!(exhausted.next_generation, u64::MAX);

    // The last generation a position holds is accepted; the next reservation
    // is refused before mutating the manifest.
    let mut at_cap = manifest.clone();
    at_cap.next_generation = MAX_EPOCH;
    assert_eq!(reserve(&mut at_cap, [0xab; 16]).unwrap(), MAX_EPOCH);
    let before = at_cap.clone();
    let refused = reserve(&mut at_cap, [0xab; 16]).unwrap_err().to_string();
    assert!(
        refused.contains("fencing generations of its life"),
        "{refused}"
    );
    assert_eq!(at_cap.generations, before.generations);
    assert_eq!(at_cap.next_generation, before.next_generation);
}

#[test]
fn a_restarted_refused_open_waits_longer_each_time() {
    let mut manifest = sample_manifest();
    let first = reserve(&mut manifest, [0xab; 16]).unwrap();
    mark_served(&mut manifest, first).unwrap();
    assert_eq!(unserved_reservations(&manifest), 0);
    let waits: Vec<u64> = (0..16)
        .map(|_| {
            let wait = reopen_wait(&manifest).as_secs();
            reserve(&mut manifest, [0xab; 16]).unwrap();
            wait
        })
        .collect();
    assert_eq!(waits, [0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 4, 8, 16, 32, 60, 60]);
    let last = manifest.next_generation - 1;
    mark_served(&mut manifest, last).unwrap();
    assert!(
        reopen_wait(&manifest).is_zero(),
        "a served open resets the wait"
    );
}

#[test]
fn a_trim_is_one_manifest_replacement_with_no_index_root() {
    let mut manifest = sample_manifest();
    reserve(&mut manifest, [1; 16]).unwrap();
    mark_served(&mut manifest, 2).unwrap();
    // The durable commit excludes the generation and names it as pending in
    // the same replacement; no index root takes part (there is none).
    manifest.generations.retain(|entry| entry.generation != 1);
    manifest.trim_pending = Some(1);
    let staged: AuthorityManifest =
        serde_yaml::from_str(&serde_yaml::to_string(&manifest).unwrap()).unwrap();
    assert_eq!(ids(&staged), vec![2]);
    assert_eq!(staged.trim_pending, Some(1));
    validate(&staged).unwrap();
    let mut cleared = staged.clone();
    cleared.trim_pending = None;
    assert_eq!(ids(&cleared), vec![2]);
    validate(&cleared).unwrap();
}

/// The injected checkpoint must be the failure a crash test observes; an
/// unrelated open error must not pass for it and leave the durable state the
/// assertions below do not expect.
fn assert_injected(result: Result<RemoteDatabase, LocalDbError>, marker: &str) {
    match result {
        Ok(_) => panic!("expected the injected failure {marker:?}, but the open succeeded"),
        Err(error) => assert!(
            error.message().contains(marker),
            "expected the injected failure {marker:?}, got {error}"
        ),
    }
}

fn cut_record_entries(harness: &Harness) -> Vec<(u64, u64)> {
    let path = harness.root.join(durable_cut::RECORD);
    if !path.exists() {
        return Vec::new();
    }
    let value: serde_yaml::Value = read_metadata(&path).unwrap();
    value["truncations"]
        .as_sequence()
        .map_or_else(Vec::new, |entries| {
            entries
                .iter()
                .map(|entry| {
                    (
                        entry["epoch"].as_u64().unwrap(),
                        entry["next"].as_u64().unwrap(),
                    )
                })
                .collect()
        })
}

/// The error the maintenance step injects at `point`.
fn trim_marker(point: TrimCrash) -> &'static str {
    match point {
        TrimCrash::AfterArchiveRetire => "injected coordinator crash after archive retire",
        TrimCrash::AfterArchiveRetireRequest => {
            "injected coordinator crash after archive retire request"
        }
        TrimCrash::ArchiveAckTimeout | TrimCrash::StallBeforeArchiveAck => {
            unreachable!("{point:?} injects no crash")
        }
        TrimCrash::AfterPartialArchiveAck => {
            "injected coordinator crash after a partial archive acknowledgement"
        }
        TrimCrash::BeforeArchiveShardDelete => {
            "injected coordinator crash before the archive shard delete"
        }
        TrimCrash::BeforeCommit => "injected coordinator crash before trim commit",
        TrimCrash::AfterCommit => "injected coordinator crash after trim commit",
        TrimCrash::AfterOwnerAcks(_) => {
            "injected coordinator crash after owner trim acknowledgements"
        }
        TrimCrash::BeforeClear => "injected coordinator crash before trim intent clear",
    }
}

fn cycles(cycles: usize, failed: usize) {
    // Every open trims its predecessor: the cycle seeded both watermark terms
    // and retired its sealed files before closing.
    let harness = Harness::seeded_with(Seed::RootByTwo);
    let base_bytes = harness.manifest_bytes();
    let mut next = harness.manifest().next_generation;
    let mut high_waters = harness.high_waters();
    let every = (cycles / failed.max(1)).max(1);
    let mut failures = 0;
    for cycle in 0..cycles {
        if failures < failed && cycle % every == 0 {
            harness.fail_after_one_fence();
            failures += 1;
            let manifest = harness.manifest();
            assert_eq!(manifest.next_generation, next + 1);
            assert_eq!(reserved(&manifest), vec![next]);
            let after = harness.high_waters();
            assert_eq!(after, vec![next, high_waters[1]]);
            next += 1;
            high_waters = after;
        }
        assert_eq!(harness.cycle(), next);
        let manifest = harness.manifest();
        assert_eq!(manifest.next_generation, next + 1);
        assert!(reserved(&manifest).is_empty());
        assert_eq!(manifest.trim_pending, None);
        // Generation 1 stays referenced; every older empty or aborted
        // generation was trimmed by this open.
        assert_eq!(ids(&manifest), vec![1, next]);
        let after = harness.high_waters();
        assert!(after.iter().zip(&high_waters).all(|(new, old)| new > old));
        assert_eq!(after, vec![next, next]);
        high_waters = after;
        assert_eq!(harness.owner_generations(), vec![vec![1, next]; 2]);
        assert!(durable_cut::truncation_count_for_test(&harness.root) <= 2);
        assert!(
            harness.manifest_bytes() <= base_bytes + 256,
            "manifest grew from {base_bytes} to {} bytes",
            harness.manifest_bytes()
        );
        next += 1;
    }
    assert_eq!(failures, failed);
}

#[test]
fn open_close_cycles_and_failed_opens_keep_retained_state_bounded() {
    cycles(48, 8);
}

#[test]
#[ignore = "L1 acceptance: 5,000 open/close cycles and 100 failed opens; run explicitly"]
fn five_thousand_cycles_and_one_hundred_failed_opens_keep_retained_state_bounded() {
    cycles(5_000, 100);
}

/// After the reopen, the authority and both owners hold exactly generation 1
/// and the new served generation, with no pending intent.
fn assert_recovered(harness: &Harness) {
    let generation = harness.cycle();
    let manifest = harness.manifest();
    assert_eq!(ids(&manifest), vec![1, generation]);
    assert_eq!(manifest.trim_pending, None);
    assert_eq!(harness.owner_generations(), vec![vec![1, generation]; 2]);
    // A second reopen sees the same durable state.
    let again = harness.cycle();
    assert_eq!(again, generation + 1);
    assert_eq!(ids(&harness.manifest()), vec![1, again]);
}

#[test]
fn coordinator_crash_cuts_before_and_during_reservation_and_fencing() {
    // After the reservation is durable, before any fence.
    let harness = Harness::seeded();
    assert_injected(
        harness.open_with(OpenInterruption::AfterReservation),
        "injected interruption after reservation",
    );
    let manifest = harness.manifest();
    assert_eq!(reserved(&manifest), vec![3]);
    assert_eq!(harness.high_waters(), vec![2, 2]);
    assert_recovered(&harness);

    // Two consecutive partial fences: the second drops the first reservation,
    // so no durable manifest holds two of them and no owner receives the same
    // generation twice. A failed open trims nothing on an owner.
    let harness = Harness::seeded();
    harness.fail_after_one_fence();
    assert_eq!(harness.high_waters(), vec![3, 2]);
    harness.fail_after_one_fence();
    let manifest = harness.manifest();
    assert_eq!(reserved(&manifest), vec![4]);
    assert_eq!(ids(&manifest), vec![1, 2, 4]);
    assert_eq!(harness.high_waters(), vec![4, 2]);
    assert_eq!(
        harness.owner_generations(),
        vec![vec![1, 2, 3, 4], vec![1, 2]]
    );
    assert_recovered(&harness);

    // After the open-time cut record, before Served(g).
    let harness = Harness::seeded();
    assert_injected(
        harness.open_with(OpenInterruption::AfterCutRecord),
        "injected interruption after cut record",
    );
    assert_eq!(reserved(&harness.manifest()), vec![3]);
    assert_eq!(harness.high_waters(), vec![3, 3]);
    assert_recovered(&harness);

    // After Served(g), before any trim: g is never aborted or reused.
    let harness = Harness::seeded();
    assert_injected(
        harness.open_with(OpenInterruption::AfterServed),
        "injected interruption after served",
    );
    let manifest = harness.manifest();
    assert_eq!(ids(&manifest), vec![1, 2, 3]);
    assert!(
        manifest
            .generations
            .iter()
            .any(|entry| { entry.generation == 3 && entry.state == GenerationState::Served })
    );
    assert_recovered(&harness);
}

#[test]
fn coordinator_crash_cuts_inside_the_trim_transaction() {
    let points = [
        TrimCrash::BeforeCommit,
        TrimCrash::AfterCommit,
        TrimCrash::AfterOwnerAcks(1),
        TrimCrash::AfterOwnerAcks(2),
        TrimCrash::BeforeClear,
    ];
    for seed in [Seed::RootByOne, Seed::RootByTwo] {
        for point in points {
            let harness = Harness::seeded_with(seed);
            assert_injected(
                harness.open_with(OpenInterruption::Trim(point)),
                trim_marker(point),
            );
            let manifest = harness.manifest();
            let owners = harness.owner_generations();
            if point == TrimCrash::BeforeCommit {
                assert_eq!(ids(&manifest), vec![1, 2, 3]);
                assert_eq!(manifest.trim_pending, None);
                assert_eq!(owners, vec![vec![1, 2, 3]; 2]);
            } else if point == TrimCrash::AfterCommit {
                // The exclusion and the pending trim are durable together;
                // generation 2 is never planned for default replay again.
                assert_eq!(ids(&manifest), vec![1, 3]);
                assert_eq!(manifest.trim_pending, Some(2));
                assert_eq!(owners, vec![vec![1, 2, 3]; 2]);
            } else if point == TrimCrash::AfterOwnerAcks(1) {
                assert_eq!(manifest.trim_pending, Some(2));
                assert_eq!(owners, vec![vec![1, 3], vec![1, 2, 3]]);
            } else {
                assert_eq!(manifest.trim_pending, Some(2));
                assert_eq!(owners, vec![vec![1, 3]; 2]);
            }
            assert_recovered(&harness);
        }
    }
}

#[test]
fn trim_retry_forgets_trimmed_generation_when_recovery_changed_nothing() {
    let harness = Harness::seeded_with(Seed::RootByOne);
    assert_injected(
        harness.open_with(OpenInterruption::Trim(TrimCrash::AfterCommit)),
        trim_marker(TrimCrash::AfterCommit),
    );
    let manifest = harness.manifest();
    assert_eq!(ids(&manifest), vec![1, 3]);
    assert_eq!(manifest.trim_pending, Some(2));
    let before = cut_record_entries(&harness);
    assert!(
        before.iter().any(|(epoch, _)| *epoch == 2),
        "premise: the cut record still names the committed trim victim: {before:?}"
    );
    let mut db = harness.open().unwrap();
    assert_eq!(value(&mut db, 1), Some(vec![7; 32]));
    assert_eq!(value(&mut db, 2), Some(vec![9; 32]));
    db.shutdown().unwrap();
    drop(db);
    let manifest = harness.manifest();
    assert_eq!(manifest.trim_pending, None);
    assert!(!ids(&manifest).contains(&2));
    let after = cut_record_entries(&harness);
    assert!(
        !after.iter().any(|(epoch, _)| *epoch == 2),
        "a trim retry after an unchanged recovery must forget generation 2: {after:?}"
    );
    assert_recovered(&harness);
}

#[test]
fn owner_crash_inside_trim_resumes_at_owner_restart() {
    let points = [OwnerTrimCrash::AfterLedger, OwnerTrimCrash::AfterUnlink];
    for point in points {
        let mut harness = Harness::seeded_with(Seed::RootByTwo);
        harness.fixture.nodes[0].fail_next_generation_trim(point);
        assert!(harness.open().is_err());
        let manifest = harness.manifest();
        assert_eq!(manifest.trim_pending, Some(2));
        harness.fixture.stop_owners();
        harness.fixture.restart_owners().unwrap();
        // Owner restart finished the named deletion before serving.
        assert_eq!(harness.owner_generations()[0], vec![1, 3]);
        assert_recovered(&harness);
    }
}

#[test]
fn retained_generation_unknown_to_the_authority_fails_closed() {
    let harness = Harness::seeded();
    let mut manifest = harness.manifest();
    manifest.generations.retain(|entry| entry.generation != 1);
    persist_manifest(&harness.root, &manifest).unwrap();
    let error = harness.open().err().unwrap();
    assert!(
        error
            .to_string()
            .contains("fencing inventory disagrees: unknown generation 1"),
        "{error}"
    );
}

#[test]
fn exhausted_generation_counter_mutates_nothing() {
    let harness = Harness::seeded();
    let mut manifest = harness.manifest();
    manifest.next_generation = u64::MAX;
    persist_manifest(&harness.root, &manifest).unwrap();
    let before = fs::read(harness.root.join(MANIFEST)).unwrap();
    let error = harness.open().err().unwrap();
    assert!(
        error
            .to_string()
            .contains("fencing generations of its life"),
        "{error}"
    );
    assert_eq!(fs::read(harness.root.join(MANIFEST)).unwrap(), before);
    assert_eq!(harness.high_waters(), vec![2, 2]);
}

#[test]
fn aborted_generation_with_accepted_data_fails_closed() {
    let harness = Harness::new();
    let db = harness.open().unwrap();
    harness.put(&db, 1, 7);
    db.core.test_hooks.lock().skip_shutdown_checkpoint = true;
    drop(db);
    let mut manifest = harness.manifest();
    manifest.generations[0].state = GenerationState::Aborted;
    persist_manifest(&harness.root, &manifest).unwrap();
    let error = harness.open().err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
    // The error names the generation and the owner that holds the data.
    assert!(
        error
            .to_string()
            .contains("unknown generation 1 holds accepted WAL data"),
        "{error}"
    );
}

/// Two authority directories of one database that both pass the status check.
/// The one that lacks the other's served generation fails on the owner that
/// holds its data and must leave the owner that holds none unchanged.
#[test]
fn a_failed_open_of_a_diverged_authority_trims_nothing() {
    let harness = Harness::new();
    // Data on both owners and no checkpoint keep generation 1 retained.
    let db = harness.open().unwrap();
    harness.put(&db, 0, 5);
    harness.put(&db, 1, 5);
    fail_stop_without_checkpoint(db);
    let diverged = harness.fixture.temp.path().join("diverged");
    copy_tree(&harness.root, &diverged);
    let open_diverged = |interruption| {
        RemoteDatabase::open_inner_local_fixture(
            &diverged,
            &harness.fixture.shape,
            harness.fixture.config.clone(),
            interruption,
        )
    };
    // The copy's counter reaches generation 2, which the authority then
    // serves with data on one owner only.
    assert!(open_diverged(Some(OpenInterruption::AfterReservation)).is_err());
    let db = harness.open().unwrap();
    assert_eq!(db.epoch(), 2);
    harness.put(&db, 1, 7);
    fail_stop_without_checkpoint(db);
    // One reservation no owner saw keeps the authority's counter ahead of the
    // generation the copy fences next.
    assert!(
        harness
            .open_with(OpenInterruption::AfterReservation)
            .is_err()
    );
    let error = open_diverged(None).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("unknown generation 2 holds accepted WAL data"),
        "{error}"
    );
    let mut db = harness.open().unwrap();
    assert_eq!(value(&mut db, 1), Some(vec![7; 32]));
}

/// The generation of an open that failed late leaves preallocated files, which
/// the next open's archive exports when a fragment is a whole file. That open's
/// trim revokes those archive namespaces with the generation's other bindings
/// and every owner stays healthy.
#[test]
fn the_next_open_trims_the_generation_of_an_open_that_failed_late() {
    let harness = Harness::configured(|config| {
        config.storage.fragment_bytes = config.storage.wal_file_bytes;
    });
    let db = harness.open().unwrap();
    harness.put(&db, 1, 7);
    harness.put(&db, 2, 9);
    fail_stop_without_checkpoint(db);
    assert_injected(
        harness.open_with(OpenInterruption::AfterReadSetup),
        "injected interruption after read setup",
    );
    let db = harness.open().unwrap();
    assert_eq!(db.epoch(), 3);
    // The premise: this open's archive did export the generation's files.
    for worker in &db.core.clients {
        let client = worker.client.lock();
        let archive = client.live_archive(3).unwrap();
        assert!(
            archive
                .entries()
                .any(|((generation, _), _)| *generation == 2)
        );
    }
    harness.put(&db, 1, 3);
    harness.put(&db, 2, 4);
    for node in &harness.fixture.nodes {
        assert!(node.status().unwrap().healthy);
    }
    for generations in harness.owner_generations() {
        assert!(!generations.contains(&2), "{generations:?}");
    }
}

/// Data on both owners keeps generation 1 retained, so the open-time
/// maintenance trims nothing; owner 0 then holds an unused generation 2.
fn with_unused_generation_on_owner_zero() -> Harness {
    let harness = Harness::new();
    let db = harness.open().unwrap();
    harness.put(&db, 0, 5);
    harness.put(&db, 1, 5);
    fail_stop_without_checkpoint(db);
    harness.fail_after_one_fence();
    harness
}

/// An owner that refuses the trim stays healthy: the open succeeds, the owner
/// takes writes and the next open trims the generation.
#[test]
fn a_refused_unused_trim_does_not_fail_the_open_and_the_next_one_retries() {
    let harness = with_unused_generation_on_owner_zero();
    // A second partial fence seals generation 2. A handle on its log held
    // elsewhere then makes the owner refuse the trim.
    harness.fail_after_one_fence();
    let held = harness.fixture.nodes[0].sealed_log_for_test(2);
    let db = harness.open().unwrap();
    assert!(harness.owner_generations()[0].contains(&2));
    harness.put(&db, 0, 6);
    drop(held);
    fail_stop_without_checkpoint(db);
    let mut db = harness.open().unwrap();
    assert!(!harness.owner_generations()[0].contains(&2));
    assert_eq!(value(&mut db, 0), Some(vec![6; 32]));
}

/// A trim that fails past its ledger step leaves the owner unhealthy, as at
/// every other trim. The open still succeeds, but that owner takes no write
/// until it restarts, which finishes the deletion.
#[test]
fn an_unused_trim_that_fails_after_its_ledger_step_needs_an_owner_restart() {
    let mut harness = with_unused_generation_on_owner_zero();
    harness.fixture.nodes[0].fail_next_generation_trim(OwnerTrimCrash::AfterLedger);
    let db = harness.open().unwrap();
    assert!(harness.fixture.nodes[0].status().is_err());
    let write = on_owner(0, || {
        db.write_batch(vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: 0u32.to_be_bytes().to_vec().into(),
            value: vec![6; 32].into(),
        }])
    });
    assert!(write.is_err());
    drop(db);
    harness.fixture.stop_owners();
    harness.fixture.restart_owners().unwrap();
    assert!(!harness.owner_generations()[0].contains(&2));
    let mut db = harness.open().unwrap();
    assert_eq!(value(&mut db, 0), Some(vec![5; 32]));
}

fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    fs::create_dir_all(to).unwrap();
    // The connection registry must stay private.
    fs::set_permissions(to, fs::metadata(from).unwrap().permissions()).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).unwrap();
        }
    }
}

#[test]
fn failed_opens_leave_one_reservation_and_the_next_open_trims_the_fenced_one() {
    let harness = Harness::seeded();
    // Two reservations that no owner saw, then one partial fence: owner 0
    // activated generation 5, owner 1 never heard of 3, 4 or 5.
    for _ in 0..2 {
        assert!(
            harness
                .open_with(OpenInterruption::AfterReservation)
                .is_err()
        );
    }
    harness.fail_after_one_fence();
    let manifest = harness.manifest();
    assert_eq!(
        manifest.generations,
        vec![
            AuthorityGeneration {
                generation: 1,
                state: GenerationState::Served,
            },
            AuthorityGeneration {
                generation: 2,
                state: GenerationState::Served,
            },
            AuthorityGeneration {
                generation: 5,
                state: GenerationState::Reserved,
            },
        ]
    );
    assert_eq!(manifest.next_generation, 6);
    assert_eq!(harness.high_waters(), vec![5, 2]);
    assert_eq!(harness.owner_generations(), vec![vec![1, 2, 5], vec![1, 2]]);
    // The next open drops 5, serves 6 and trims it from owner 0, where it is
    // an empty sealed stream, and 2, which needs no replay.
    assert_eq!(harness.cycle(), 6);
    let manifest = harness.manifest();
    assert_eq!(ids(&manifest), vec![1, 6]);
    assert_eq!(manifest.trim_pending, None);
    assert_eq!(harness.high_waters(), vec![6, 6]);
    assert_eq!(harness.owner_generations(), vec![vec![1, 6]; 2]);
    assert_recovered(&harness);
}

#[test]
fn unreferenced_generation_with_data_stays_retained_until_its_files_retire() {
    let harness = Harness::seeded();
    // Generation 3 overwrites every key of generation 1, so no index value
    // names generation 1 any more; its WAL files still exist on the owners.
    let mut db = harness.open().unwrap();
    assert_eq!(db.epoch(), 3);
    harness.put(&db, 1, 8);
    harness.put(&db, 2, 10);
    assert_eq!(value(&mut db, 1), Some(vec![8; 32]));
    db.shutdown().unwrap();
    drop(db);
    assert_eq!(ids(&harness.manifest()), vec![1, 3]);
    for expected in [4, 5] {
        let mut db = harness.open().unwrap();
        assert_eq!(db.epoch(), expected);
        assert_eq!(value(&mut db, 1), Some(vec![8; 32]));
        assert_eq!(value(&mut db, 2), Some(vec![10; 32]));
        db.shutdown().unwrap();
        drop(db);
        // Generation 1 is never trimmed while its files are present (the
        // owner reports it Blocked); generation 3 holds the live values;
        // the empty generation before this open is gone.
        let manifest = harness.manifest();
        assert_eq!(ids(&manifest), vec![1, 3, expected]);
        assert_eq!(manifest.trim_pending, None);
        assert_eq!(harness.owner_generations(), vec![vec![1, 3, expected]; 2]);
    }
}

#[test]
fn empty_generation_without_data_is_trimmed() {
    let harness = Harness::new();
    // Generation 1 writes and stores its snapshot. Generation 2 starts
    // after it and writes nothing, so it needs no replay and no owner file.
    let db = harness.open().unwrap();
    harness.put(&db, 1, 7);
    db.core.table.snapshot().unwrap();
    fail_stop_without_checkpoint(db);
    let db = harness.open().unwrap();
    assert_eq!(db.epoch(), 2);
    fail_stop_without_checkpoint(db);

    let mut db = harness.open().unwrap();
    assert_eq!(db.epoch(), 3);
    assert_eq!(value(&mut db, 1), Some(vec![7; 32]));
    // One plain manifest replacement trimmed generation 2: no replay of it
    // is planned and no index root takes part.
    let manifest = harness.manifest();
    assert_eq!(ids(&manifest), vec![1, 3]);
    assert_eq!(manifest.trim_pending, None);
    assert_eq!(harness.owner_generations(), vec![vec![1, 3]; 2]);
    db.shutdown().unwrap();
    drop(db);
    let mut db = harness.open().unwrap();
    assert_eq!(db.epoch(), 4);
    assert_eq!(value(&mut db, 1), Some(vec![7; 32]));
    db.shutdown().unwrap();
    assert_eq!(ids(&harness.manifest()), vec![1, 4]);
}

// ---------------------------------------------------------------------------
// Trim eligibility on the native watermark (pure predicate cases).
// ---------------------------------------------------------------------------

fn stream_position(
    partition: u32,
    generation: u64,
    durable_end: u64,
    complete: bool,
) -> ((u32, u64), StreamPosition) {
    (
        (partition, generation),
        StreamPosition {
            partition,
            epoch: generation,
            last_offset: None,
            durable_end,
            complete,
        },
    )
}

fn front(partition: u32, generation: u64, replay_from: u64) -> StreamFront {
    StreamFront {
        partition,
        generation,
        replay_from,
        synced_end: 0,
    }
}

#[test]
fn a_generation_whose_streams_are_covered_is_unused() {
    let positions = BTreeMap::from([
        stream_position(0, 3, 8 << 20, true),
        stream_position(1, 3, 4 << 20, true),
    ]);
    let fronts = [front(0, 3, 8 << 20), front(1, 3, 4 << 20)];
    let starts = BTreeMap::from([((0, 3), 8 << 20), ((1, 3), 4 << 20)]);
    assert!(generation_unused(&positions, &starts, &fronts, 3, &[0, 1]));
}

/// The old predicate was `!positions.any(blocking)`: an absent entry never
/// blocked. This is that logic, kept only so the fail-closed tests below can
/// show they fail against it.
fn fail_open_predicate(
    positions: &BTreeMap<(u32, u64), StreamPosition>,
    callback_starts: &BTreeMap<(u32, u64), u64>,
    fronts: &[StreamFront],
    generation: u64,
) -> bool {
    !positions
        .iter()
        .filter(|(key, _)| key.1 == generation)
        .any(|(key, position)| {
            let covered = fronts
                .iter()
                .find(|front| (front.partition, front.generation) == *key)
                .map_or(position.durable_end == 0, |front| {
                    front.replay_from >= position.durable_end
                });
            !position.complete
                || !covered
                || callback_starts.get(key).copied().unwrap_or(0) < position.durable_end
        })
}

#[test]
fn a_generation_with_no_position_entry_is_not_unused() {
    let positions = BTreeMap::from([stream_position(0, 5, 8 << 20, true)]);
    let fronts = [front(0, 5, 8 << 20)];
    let starts = BTreeMap::new();
    assert!(!generation_unused(&positions, &starts, &fronts, 3, &[0]));
    // Negative control: the old predicate calls the same state unused.
    assert!(fail_open_predicate(&positions, &starts, &fronts, 3));
    // No owner at all is no proof either.
    assert!(!generation_unused(&BTreeMap::new(), &starts, &[], 3, &[]));
}

#[test]
fn a_position_for_only_some_owner_partitions_is_not_unused() {
    let positions = BTreeMap::from([stream_position(0, 3, 8 << 20, true)]);
    let fronts = [front(0, 3, 8 << 20)];
    let starts = BTreeMap::from([((0, 3), 8 << 20)]);
    assert!(!generation_unused(&positions, &starts, &fronts, 3, &[0, 1]));
    // Negative control: the old predicate retires it on the strength of the
    // one owner that happened to have an entry.
    assert!(fail_open_predicate(&positions, &starts, &fronts, 3));
    // With the second owner's entry present and covered it is unused.
    let positions = BTreeMap::from([
        stream_position(0, 3, 8 << 20, true),
        stream_position(1, 3, 0, true),
    ]);
    assert!(generation_unused(&positions, &starts, &fronts, 3, &[0, 1]));
}

#[test]
fn a_control_region_front_below_the_stream_end_blocks() {
    let positions = BTreeMap::from([stream_position(0, 3, 8 << 20, true)]);
    // The relocation term is satisfied, so only the region term decides.
    let starts = BTreeMap::from([((0, 3), 8 << 20)]);
    let fronts = [front(0, 3, (8 << 20) - 4096)];
    assert!(!generation_unused(&positions, &starts, &fronts, 3, &[0]));
    // A non-empty stream the durable region never named cannot be proven
    // replay-free.
    assert!(!generation_unused(&positions, &starts, &[], 3, &[0]));
}

#[test]
fn a_relocation_start_below_the_stream_end_blocks() {
    let positions = BTreeMap::from([stream_position(0, 3, 8 << 20, true)]);
    let fronts = [front(0, 3, 8 << 20)];
    let starts = BTreeMap::from([((0, 3), (8 << 20) - 4096)]);
    assert!(!generation_unused(&positions, &starts, &fronts, 3, &[0]));
    // A start at the stream end leaves no suffix to scan.
    let starts = BTreeMap::from([((0, 3), 8 << 20)]);
    assert!(generation_unused(&positions, &starts, &fronts, 3, &[0]));
}

#[test]
fn an_incomplete_position_blocks() {
    let positions = BTreeMap::from([stream_position(0, 3, 8 << 20, false)]);
    let fronts = [front(0, 3, 8 << 20)];
    // The other terms are satisfied, so only completeness decides.
    let starts = BTreeMap::from([((0, 3), 8 << 20)]);
    assert!(!generation_unused(&positions, &starts, &fronts, 3, &[0]));
}

#[test]
fn another_generations_state_never_blocks_or_proves() {
    // The serving generation's own state must not make an older generation
    // look retained: only keys of the candidate count.
    let positions = BTreeMap::from([
        stream_position(0, 5, 8 << 20, true),
        stream_position(0, 3, 8 << 20, true),
    ]);
    let fronts = [front(0, 5, 8 << 20), front(0, 3, 8 << 20)];
    let starts = BTreeMap::from([((0, 5), 0), ((0, 3), 8 << 20)]);
    assert!(generation_unused(&positions, &starts, &fronts, 3, &[0]));
    assert!(!generation_unused(&positions, &starts, &fronts, 5, &[0]));
}

#[test]
fn an_empty_stream_needs_no_control_region_front() {
    // An empty stream holds no byte to replay, so a region that never named it
    // still covers it; a stream with bytes and no front does not.
    let positions = BTreeMap::from([stream_position(0, 3, 0, true)]);
    assert!(generation_unused(
        &positions,
        &BTreeMap::new(),
        &[],
        3,
        &[0]
    ));
    let positions = BTreeMap::from([stream_position(0, 3, 4096, true)]);
    assert!(!generation_unused(
        &positions,
        &BTreeMap::new(),
        &[],
        3,
        &[0]
    ));
}
