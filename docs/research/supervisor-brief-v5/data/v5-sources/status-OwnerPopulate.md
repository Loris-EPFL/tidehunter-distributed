# Status: OwnerPopulate (wave3/67-owner-populate) — in-flight, do not restart desktop work blindly

Written 2026-12-07 ~03:40 desktop time by OwnerPopulate2. Resuming agent: read handoff-OwnerPopulate.md first, then this file. The driver and watchers may still be running on the desktop.

## Task (unchanged)

Approved design: prefault owner WAL maps from the mapper thread in the background; open never waits on it; the prefault holds no lock the write/grant/validation path needs. Implement, mapper_tests, chk.sh, build arm (fi8 + diff), then `PREWRITE=1 ~/th/sync-cell.sh` 2x arm + 2x control (alternate). Report synchronous p50/p99/calls/s, owner open-to-ready both arms (from lab logs), mechanism with file:line (inference marked). Target synchronous p50 <= 1.8 ms.

## Implementation — DONE, validated

Worktree: scratch/Wave3/owner-populate (branch wave3/67-owner-populate, base d127765a). UNCOMMITTED (parent commits). 4 files changed:

1. tidehunter/src/wal/mapper.rs — removed `WalMapperThread.populate` field; `run_loop` first statement `self.prefault_open_path_maps()?;` (mapper.rs:445-446); `make_map` passes `true` literal for MAP_POPULATE (mapper.rs:708-718); new `prefault_open_path_maps` (linux: MADV_POPULATE_READ over writeable && !populated maps of the thread's private `self.maps` clone, sets `populated=true`; non-linux stub) at mapper.rs:724-771; native `run()` expect reason/message updated (prefault is a no-op in native: every writable map populated at creation).
2. tidehunter/src/wal/mapper_tests.rs — module doc updated; owner test replaced: `an_owner_partition_log_populates_its_maps_from_the_mapper_thread_off_the_open_path` asserts ALL owner maps `populated == true` after `wait_for_full_lookahead` (unique tempdir "wal-populate-owner-mapper"); native test unchanged.
3. tidehunter/src/wal/mod.rs — docs only: `Wal::populate_maps` (synchronous paths only; mapper ignores it), `Map::populated` (MAP_POPULATE at creation or mapper startup MADV_POPULATE_READ), `frame_source` (owner whole-frame reads use pread until mapper prefault, then resident map).
4. tidehunter/src/distributed/storage.rs — create_inner comment (storage.rs:839-845): open stays non-blocking; mapper prefaults in background.

Validation done:
- `cargo fmt -p tidehunter -- --check` clean (laptop).
- `cargo check -p tidehunter --features experimental-distributed,test-utils,test_methods --all-targets` clean (laptop).
- Desktop chk.sh opop-wt: run 1 FAILED only on `distributed::remote_db::dead_wal_files_tests::r1_events::r1_events_skip_target_steps_for_a_victim_without_a_binding` with EADDRINUSE (port-bind flake in a test that restarts an owner listener; unrelated to this diff). Run 2 (opop-wt2 log, final tree): ALL 7 steps rc=0. Logs: ~/th/logs/opop-wt2-20261207T022708.log.
- Test-layout: 0 inline #[test] added (mod.rs's 25 are pre-existing, DEC-4).
- rustguides qmd query "madvise MAP_POPULATE prefault mmap page residency": corpus has NO mmap/madvise content (hits #5b1d3a/#ffd530/#014caf all irrelevant). MADV_POPULATE_READ semantics from man page; in-tree precedent: mapper.rs `discard_resident_pages_for_benchmark` (MADV_DONTNEED, same SAFETY-comment pattern).

## Arm build — DONE

- Desktop trees: ~/th/src/opop-wt (worktree rsync, for chk), ~/th/src/opop (fi8 + patch, for build). Patch: /tmp/opop.diff on laptop AND desktop (284 lines, final version incl. expect-message update; applied with offsets only, no rejects).
- Arm: /home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/arm-opop (BUILD.DONE 02:23:33, build rc=0; binary sha256 a1165cc7427d5061bfe65bbcf42b1839fc0c6501e21b94a5b0fce98b9444bfd2).
- Provenance verified: snapshot/source.json sha256 for mapper.rs (59dbbcb8bc07b835), mapper_tests.rs (184ca31afaa19af7), mod.rs (fc1d019cf6eac1d7), storage.rs (d7c7bf5218c8cbdc) all match the patched ~/th/src/opop tree. NOTE: arm built from the diff BEFORE the native-only expect-message update; that code is cfg(not(experimental-distributed)) and the arm is a distributed build, so the arm binary is unaffected.
- Control arm: /home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/fix-18d8cd63 (pre-built, kv-research 13402288 B, Dec 6 20:07).

## Measurement — COMPLETE (driver finished 04:02:16; supplementary opop-x1 ABORTED per Main advisory — ReadTail2 run3 holds slots ~2 h; arm-A ns open-to-ready not obtained)

ABAB, PREWRITE=1, c16 64 B synchronous, 5 owners, aligned placement; evidence dir = OUT (see Desktop access below).

| tag | arm | ok | calls/s | p50 µs | p99 µs | p999 µs | n |
|---|---|---|---|---|---|---|---|
| opop-r1 | arm (opop) | completed | 5485 | 1703.4 | 3460.5 | 5596.9 | 140000 |
| fix-r1 | control (fix-18d8cd63) | completed | 3902 | 2503.3 | 4943.0 | 7222.6 | 140000 |
| opop-r2 | arm | completed | 5573 | 1667.2 | 3339.0 | 3913.5 | 140000 |
| fix-r2 | control | completed | 3981 | 2475.7 | 4832.4 | 5745.8 | 140000 |

TARGET MET: arm p50 1703.4/1667.2 µs (mean 1685.3) <= 1800 µs; control mean 2489.5 µs matches the regression band. Means delta: p50 -32.3%, p99 -30.6%, p999 -32.9%, calls/s +40.5%.

- Binary provenance: receipt binary_blake2b5 — opop runs a464e93651e64f94f64d5921a48f7660ba5a1421 (arm-opop), fix runs b45e2c3cfefac0b896588a0e21a50935861e3810 (control). run.json source_revision=1430937def55 for all four (inherited perflab metadata; receipts + per-run arm mount paths are the identity proof).
- dmesg stop condition: 0 before/after every run; host count 0 at 04:05.
- Cell-window IE classification: opop-r1 8 IE {16×7, 68×1}; fix-r1 7 IE {16×6, 68×1}; opop-r2 7 IE {16×5, 68×2}; fix-r2 0 IE. ALL probe LBAs at controller connect; NON-PROBE (engine-path): NONE in all four windows. (Non-whitelist LBAs 4/8/40/257/1092/2159 appeared host-wide during the parent chain's activity, never inside my windows.)
- Open-to-ready (mtime(ready) − mtime(launch.yaml)): fix-r2 ns-captured: 43.6-58.2 ms across 5 owners (median ~51 ms). fix-r1/opop-r2: same-second mtimes (sub-second; GNU stat %N prints nothing for zero-ns mtimes — use %y). opop-r1: lost (teardown before capture existed). Supplementary cell opop-x1 (arm, NOT part of the 2x2) launched 04:04 with capture container opop-openready-capture3 (~/th/opop-capture3.sh → $OUT/open-ready-live3.txt) + ~/th/opop-mini-driver.sh ($OUT/opop-x1.log) for arm-A ns values. Perflab teardown deletes node dirs seconds after the cell; capture must be live.
- Driver's own open-ready stat lines are 0 for all tags (glob lacked perflab's "reh-" prefix) — superseded by the capture loops. Analysis tools: ~/th/opop-analyze.py, ~/th/opop-dmesg-window.py.

## Rules in force (from Main)

- Desktop dmesg: stop condition "Bad page|BUG:|Oops|general protection" count must stay 0; log per-run Internal Error counts and LBAs other than 0/1/16/68 and end-of-device (engine-path reads); report, do not stop. Engine-path EIO => run VOID => report, never silently retry.
- NEVER send SIGSTOP/SIGKILL/kill to any process I did not start (Main rule, 03:33). Slot order first-come via flock; ask Main if slots needed sooner. Do not pause the parent chain.
- ReadTail2: run2 died 03:21:11 on engine-path EIO (VOID), on standby for wave3/72 read-retry fix; no readtail slot contention. SuiAB6: fi9 rebuild + ab5 chain (8 runs) queue via slots; no file conflicts.
- Open-to-ready definition (Main): mtime(ready) - mtime(launch.yaml) per owner node dir.
- Main mechanism hint (parent inference): nvmet buffered sub-page writes into a non-resident page force read-modify-write (4 KiB device read inside the FUA write) on the ack path; MAP_POPULATE/prefault residency avoids it. Also: nvmet reads with IOCB_NOWAIT on partially cached ranges fail with Internal Error (kernel bug, confirmed; NvmetReadErr adding engine read retry on wave3/72) — residency also reduces those errors.
- Main correction: for a MAP_SHARED file mapping a read fault on a HOLE allocates a zeroed page-cache page (shared mappings do not use the zero page) — that is what makes later sub-page nvmet writes RMW-free. Use this wording, not "maps zero pages".
- Prefault-before-first-frame verification (answered to Main): lookahead fragments mapped 1-2 ahead with MAP_POPULATE at creation (run_loop + MapFinalized arm); writer fragment prewritten at open (resident+clean, external.rs:47-79) then MADV_POPULATE_READ at mapper startup inside into_writer (mod.rs:1555), before ready publishes; [INFERENCE] no synchronization vs the first frame — a frame landing mid-madvise pays one RMW for that page, the write itself makes it resident.

## Mechanism file:line refs (final worktree tree)

- Owner open path: storage.rs:846 `Wal::open_owner` (populate_maps=false), storage.rs:851 `wal.writer_after(None)`; mod.rs:1419 writer fragment map created with `wal.populate_maps` (false); mod.rs:1548 maps stored, mod.rs:1555 mapper thread started.
- New prefault: mapper.rs:445-446 run_loop startup call; mapper.rs:724-771 prefault_open_path_maps (MADV_POPULATE_READ, linux); mapper.rs:708-718 make_map MAP_POPULATE literal true.
- frame_source: mod.rs:987-1000 (owner whole-frame reads pread until prefault, then Mapped).
- Target export: live_target.rs:861 device_path = owner WAL file itself, live_target.rs:863 buffered_io=1 (shared inode page cache between target writes and owner maps).
- Prewrite: external.rs:47 prepare, :66/:79 zero_and_sync (1 MiB chunks + sync_data) at open for registered files.
- Adoption/validation reads use pread on the file fd, not the maps: storage.rs:1958, 2349, 2383 (probe_adoption_frame :2420/:2442), 2486 (read_frame_owned :2467).
- [INFERENCE] Regression mechanism: without prefault, owner fragment pages are clean+reclaimable; under the owner cgroup memory limit (run.json preconditions: owner_memory_limit_bytes ~943 MiB) + 16 GiB coordinator pressure, clean pages get reclaimed, and the target's per-frame buffered FUA writes pay a 4 KiB read-modify-write device read on the ack path (Main's hint). Prefault restores residency off the open path. A/B numbers settle it: opop-r1 p50 1.703 ms vs chain's own sync cell p50 2.480 ms (transport3/v0a1 raw run.json, rev 1430937def55, same host/day) and handoff bisect bands (good 1.64-1.69, bad 2.42-2.52, populate=true 1.69-1.71).

## Remaining steps — ALL DONE (session complete ~04:30)

1. opop-x1: ABORTED (kill 557533/557540 + docker rm -f opop-openready-capture3 verified; ReadTail2 run3 holds slots for its ~2 h matrix; arm-A open-to-ready reported as "<1 s (same-second mtime in opop-r2; opop-r1 lost)").
2. Final host dmesg stop check: 0 (04:28). Per-run windows: probe LBAs only, no engine-path IEs, no VOID runs.
3. Cleanup verified: no opop containers, no opop processes, watchers killed.
4. Final report sent to Main as the session's final message.
5. Worktree NOT committed (parent does): branch wave3/67-owner-populate, 4 modified files.

## Post-report supplements (verified from aggregated review, ~04:40)

- pkill safety: the exit-255 cleanup killed my own ssh session (pkill -f self-matched the remote zsh command line); the mini-driver died with it, and sync-cell/with_slots (PIDs 557533/557540, verified mine first) were killed by exact PID. No foreign process matched: patterns were unique to my job names. Sibling wrappers alive afterwards (630234 at 04:38); `docker ps -a --filter name=opop` empty; final stop-condition dmesg count 0.
- Per-cell load1 at slot acquisition (from each $TAG.stdout "quiet wait bypassed" line): opop-r1 6.59, fix-r1 5.63, opop-r2 3.03, fix-r2 2.19. with_slots bypasses the quiet gate by design (slots give measurement exclusivity; residual load is non-measured background containers incl. flop-testnet). ABAB pairing interleaves load; the arm advantage persists across load levels (best arm p50 1667.2 at load 3.03; worst arm p50 1703.4 at load 6.59 vs control 2503.3 at 5.63).
- Fence handle_ms proxy (preserved attempts/*/node-*.owner.log, "control slow" lines only — owners below the slow threshold emit none): opop-r1 {1177,1341,1518,1581,1581}, fix-r1 {1209,1209,1209,1375,1423}, opop-r2 {883,970,976,976,1006}, fix-r2 {1115,1115,1115,1115,1128} ms. Ranges overlap; both arms comparable — consistent with owner open not waiting on prefault. Proxy only, NOT open-to-ready.
- open-to-ready caveats (report refinement): fix-r2's ready mtimes are nearly identical across owners (.369931776/.371931913 ×5) — likely harness-batched publication, so the metric may measure time-to-all-owners-ready rather than per-owner open. The sub-second/50 ms numbers are "consistent with" open-never-waits; the proof is code structure (prefault runs on the mapper thread; open never joins it). No like-for-like ms comparison between arms (ns precision for control only).
- fi8 interaction (confirmed in ~/th/src/opop/tidehunter/src/wal/external.rs): `materialize_fragment` (:145) calls `distributed::sys::drop_page_cache` (:164) over the filled lease-fragment range, on the mapper thread — at grant time this can evict the prefault residency of that fragment; the fill serializes after the startup prefault (same thread, bounded channel). The prewrite-off + synchronous path is UNMEASURED (the 2x2 protocol used PREWRITE=1, the production default). The measured A/B delta stands regardless; the kernel-level mechanism story remains [INFERENCE].
- No code change resulted from the review: the 2x2 target was met with the reported bytes; changing prefault now would invalidate the measured arm.

## Desktop access

ssh -i /home/hybr1d/cachy_os -o ControlPath=none hybr1d@192.168.1.3 (host key known; ControlPath=none required). Root reads of /var/lib/th-reh need the docker nsenter pattern above. OUT dir: /home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/gate/desktop-2026-12-07-postreboot/opop.
