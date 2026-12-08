# PrefaultFix: Deferred Tier-Gated Owner WAL Prefault (fix for PR #256)

## Problem
PR #256 (8f5f1ba1, "Prefault owner WAL fragment maps on the mapper thread
instead of at open") regressed the native write tier: 75K to 13-43K calls/s,
p99 335us to 4.3-5.0ms. It kept the synchronous-tier gain (p50 2.49 to
1.69ms).

Root cause: #256 eagerly prefaulted every owner fragment map with
`MAP_POPULATE` on the single mapper thread. Under fi13-era 4KiB-aligned
grants (~300MB/s WAL), a 20s cell crosses dozens of 128MiB fragments; each
crossing runs `make_map` with `MAP_POPULATE` on that one thread, and the
grant path waits on it, so the native write tier stalls for milliseconds.

## Fix: deferred tier-gated prefault
- A native-tier owner never receives `PrefaultOwnerMaps`, so its `populate`
  stays false and the native path is identical to noprefault by construction.
  The regression cannot occur.
- A synchronous-tier owner: `attach_frontier` (storage.rs) fires
  `ExternalFilePreparer::prefault_owner_maps()`, a fire-and-forget
  `sender.send(PrefaultOwnerMaps)` into the mapper, which runs independently
  of the state lock.
- The mapper handler (`PrefaultOwnerMaps` arm) sets `self.populate = true`
  (future maps prefault), runs `prefault_open_path_maps()`
  (`MADV_POPULATE_READ` over existing writeable unpopulated maps), then
  `self.publish_maps()`. Publish is required: `populated` must reach the
  published `wal.maps` ArcSwap that `frame_source` and the tests read. Without
  it the deferred test times out.

## Changed files (same fix on two bases)
- fi13-based, for fi14: commit `3b8be6fb9178376d70ae72d17ca641eb4b977506` (reworded from `9fb31b3c`),
  branch `wave3/67-owner-populate-fi13`, parent = fi13 HEAD `0ca3a5d8`.
- PR #256 port, d127765a-based: worktree `scratch/Wave3/owner-populate`;
  amended and force-pushed once the port chk passed. PR base branch
  `wave3/48-owner-map-populate` verified to tip at d127765a (merge-base ==
  d127765a), so the amend yields a clean 4-file PR diff. The PR has no human
  review comments; the only reviewer is the Codex bot, whose review failed on
  a usage limit (no findings).
- Files: `wal/mapper.rs` (PrefaultOwnerMaps variant, prefault_owner_maps,
  handler arm, prefault_open_path_maps + non-linux stub),
  `wal/mapper_tests.rs` (deferred owner test + wait_for_owner_prefault
  helper), `wal/mod.rs` (populate_maps / populated / frame_source docs),
  `distributed/storage.rs` (attach_frontier trigger, synchronous tier only).

## Validation
- fi13 chk (pf13-fix1, 157b1943+fix): all 4 test filters rc=0 (wal,
  distributed::storage, distributed::durability,
  distributed::remote_db::write_core);
  `an_owner_prefaults_its_maps_only_after_the_deferred_tier_message ... ok`.
  Distributed clippy rc=101 = pre-existing `err_expect` in test files (not one
  of mine; AdoptStall fixed it upstream in fi13 0ca3a5d8).
- Measurement (ABBA, arm-pf13-fix vs arm-fi13 noprefault, real Sui checkpoint
  workload, desktop):
  - Native: A 74304 / 76170 vs B 74436 / 75211 calls/s; resp p99 A 371 / 338us
    vs B 345 / 331us. A equals B: no regression. Baseline ~72K / ~360us; the
    #256 collapse is eliminated.
  - Synchronous: resp p50 A 1.691 / 1.705ms vs B 2.472 / 2.463ms. Acceptance
    <= 1.8ms MET. Sync measCPS A ~5.5K vs B ~4.0K.
  - Win reported to Main; Main accepted.
- PR port chk (d127765a+fix, pf13-pr2): done. Fix validated on this base -
  deferred prefault test green; distributed::storage / distributed::durability /
  remote_db::write_core rc=0; all 4 clippy configs rc=0. One failure, a known
  pre-existing flake on the older bases (Main's known-flakes list, fixed in
  fi13), not this change: the dead_wal_files test
  a_pinned_serving_file_is_retired_only_after_its_session_closes. It runs at
  DurabilityTier::Native (the synchronous-only trigger never fires), lives in
  dead_wal_files_tests.rs (untouched here), and fi13 rewrote that test to fix
  a directory-view race. Main chose to push (option a).
- PR #256 final: port amended + force-pushed, head 1e6139ff, subject reworded
  to "Prefault owner WAL maps only for synchronous owners, after the tier is
  known" (tree identical to the validated fix). Flake evidence comment posted
  (pull/256#issuecomment-7496831547). fi13-based commit reworded the same way:
  new hash 3b8be6fb9178376d70ae72d17ca641eb4b977506 (branch
  wave3/67-owner-populate-fi13, local only, for fi14). Post-run desktop kernel
  check: journalctl -k 0 matches for Bad page|BUG:|Oops|general protection.

## Citations
- rustguides: `#e418c5` (Rust Book ch.16, mpsc channels / fire-and-forget
  send), `#014caf` (Effective Rust, channels). rustguides has no mmap/madvise
  content (queried).
- Rule IDs (docs/RUST_GUIDELINES.md): OWN (mapper-private `self.maps` clone +
  publish; no shared-state mutation), ERR (madvise failure -> eprintln +
  graceful skip, not a panic; the prefault is an optimization), BK11-2 /
  BK11-4 (deferred test: unique fixture, assertion messages show values).

## Risks / notes
- Kernel before 5.14 lacks `MADV_POPULATE_READ`: graceful skip (eprintln +
  return); pages fault on first use as before. Correctness preserved.
- Fire-and-forget: if the mapper is already stopped the send is dropped and the
  prefault is silently skipped. Acceptable (optimization only).
- The `err_expect` distributed clippy failures are specific to the fi13-era
  test files (pf13-fix1 showed rc=101 there). The d127765a PR base is not
  affected: the PR chk ran distributed clippy rc=0.
- The trigger holds the state lock across a non-blocking channel send (the
  mapper consumes independently); no deadlock, confirmed by the measurement
  runs.