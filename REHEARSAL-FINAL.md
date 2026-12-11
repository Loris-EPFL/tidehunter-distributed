# Final desktop rehearsal before the GCP launch

Worktree `scratch/W4/fair-rehearsal`, branch `feat/fair-rehearsal`, base
`12db4780` plus the `desktop-final` profile and write-evidence checks
(`c329c825`). Desktop only: no GCP launch, no AWS call. Desktop numbers are
correctness evidence only.

## Binary

The 418-cell run uses the cloud package sealed from `0441c4bd`:

- binary `~/th/fl/package/package/runtime/bin/kv-research`,
  sha256 `569b49fa579f9dcaf9ee545a8e5bfa53eded82d31ea7807a79213db91dbf9d85`
  (verified before the run);
- package manifest `e09c3fc67eb8ecc3e466b1b2029fdce011b2ef5e996497a0d64032b4ffb703bd`,
  source tree `cdf3b1a2ab720412d09971ddd73e959cf090f24c841634455eae87e453885622`,
  built from `0441c4bd` by the documented docker build route
  (`tidehunter-gcp-build` image, `cargo build --release --target
  x86_64-unknown-linux-gnu`), sealed by `package.sh`;
- the package runtime carries `libfdb_c.so` only, so the run library path is a
  local directory with the package libraries plus `libfabric.so.1` from the
  sealed fabric prefix the binary was built against.

The package was re-sealed after the run from `eb592a4b`
(`eb592a4bde4ffee7af86b24d9eee79df55e2c45e`) at the same path: binary sha256
`5d3f8dc1d8c0b4a9f43b78888f4ff460ea645d4f3526a65043405d0f0c13e03e`, source tree
`c1fa806b283432a64d4c8f52acc595b20f4d9a6f85a78f5094b697c0ddaa052d`, bundle
`f0e81a2d3ad09313f0dfb4572adeb5761916d7dfa3670800ee88b5224d0fa992`, manifest
`f0b806b6abdce1b09375225040350abb607839c801f620ce1d1f8cd95d3be695`. The digest
changed only because the build path is embedded in panic-location strings;
`git diff 0441c4bd eb592a4b -- tidehunter benchmarks` is empty (0 lines,
verified), so the engine is identical and these measurements apply to the new
package. A post-run acceptance ran one distributed rehearsal chunk (tag `p1`,
`put-new-s64-c1-o1` and its pack arm) with the new binary: `exit 0, 2 of 2
cells checkpointed`. The same binary re-ran one native cell
(`put-new-s64-c1-o1`); its stored config keeps the run's recorded revision
`0441c4bd` so the matched twin contract stays uniform across the 418 cells, and
the engine is identical. A final validation after that run reports 418 cells,
0 failed, 0 memory-limit overruns, 96 series groups and 0 twin-parity
differences.

## Matrix

`fair_campaign.matrix("desktop-final")`: 418 cells, 220 distributed and 198
native twins (193 synthetic twins plus 5 replay twins), one repetition.

| arm | cells | notes |
|---|---|---|
| Q1 service cost | 344 | 180 distributed (88 o1, 88 o2, 4 o5) + 164 native twins |
| Q2 capacity | 30 | 18 distributed (9 o1, 9 o2) + 12 native twins |
| Q5 write shape | 34 | 17 distributed (8 o1, 8 o2, 1 o5) + 17 native twins |
| Q6 replay | 10 | 5 distributed (2 o1, 2 o2, 1 o5) + 5 native twins |
| pack arm | 22 | inside Q1 and Q2, distributed only, `frame_packing: pack` |
| five-owner subset | 12 | inside Q1, Q2, Q5 and Q6, distributed with native twins |

The four questions sum to 418 cells; the pack and subset arms are subsets of
them and are counted once.

The matrix gives every synthetic cell 262144 keys (4 GiB / value size, capped
by `DESKTOP_IN_MEMORY_KEYS_MAX`); `prepare --max-keys 8192` caps every prepared
cell to 8192 keys (`rehearse_kv.prepare_cell`, lines 435-438 of the desktop
copy), so the synthetic cells hold 0.5 MiB (64 B) to 64 MiB (8 KiB) and the Q6
replay cells hold 4096 keys (4 MiB). All working sets are cache-resident: the
run exercises the full code path, not disk-bound behaviour.

Q3 and Q4 are not part of the desktop profiles. `fair_campaign._validate_profile`
expects them only for the `cloud` and `cloud-fit` profiles (lines 940-941), and
the desktop matrix returns q1, q2, q5 and q6 only (418 cells). Their datasets
are 0.5x, 2x and 4x one cloud host's RAM (`LARGE_DATASET_FRACTIONS`, line 53),
which a single host cannot hold.

## Commands

```sh
ssh hybr1d@192.168.1.47
P=$HOME/th/fl/package/package/runtime
L=$HOME/th/fr/final-libs          # package libs + libfabric.so.1
sha256sum $P/bin/kv-research      # 569b49fa...
export TH_REHEARSAL_CPUSET=0-4,6-12,16-20,22-28
export TH_REHEARSAL_WRITE_BPS=200mb
export TH_LOCAL_UNREVIEWED_CELLS=1
export TH_SOURCE_REVISION=0441c4bdcfffee94869ff5b6ae0e5a8f64a38e9f
export TH_SOURCE_SHA256=cdf3b1a2ab720412d09971ddd73e959cf090f24c841634455eae87e453885622
D=$HOME/th/src/fair-rehearsal/experiments/kv-comparison/fair_rehearsal.py
W=$HOME/Desktop/PDM/TideHunter/scratch/Wave3/gate/desktop-2026-12-06-d9630726/reg-gate-r3/with_slots_4h.sh

python3 $D prepare --root $HOME/th/fr/final --max-keys 8192 --profile desktop-final
$W python3 $D distributed --root $HOME/th/fr/final --binary $P/bin/kv-research \
  --libs $L --tag f2 --hours 4
$W python3 $D native --root $HOME/th/fr/final --binary $P/bin/kv-research \
  --libs $L --revision 0441c4bdcfffee94869ff5b6ae0e5a8f64a38e9f
python3 $D validate --root $HOME/th/fr/final
```

`distributed` writes one rehearsal chunk (`rehearse_kv.py --jobs ... --tag f2
--hours 4.0 --max-keys 8192 --root-setup-ok`) and runs it in the driver
container; the driver owns the six-container NVMe/TCP fleet on the ext4 loop.
`native` runs the twins with the campaign's own config builder and the same CPU
set; it samples the native logical WAL at both measurement gates exactly as the
controller does.

## Results

| run | cells | pass | wall time | record |
|---|---|---|---|---|
| distributed chunk f2 | 220 | 220 | 19:22:49-21:01:52 | `[chunk f2] exit 0, 220 of 220 cells checkpointed` |
| native set | 198 | 198 | 21:07:09-21:23:29 | `{"cells": 198, "failures": 0}` |
| native write rerun (WAL artifact) | 89 | 89 | 21:43-21:49 | 89 `native-wal-evidence.json`, all `available: true` |
| native subset rerun | 6 | 3 run + 3 reused | 21:55-21:56 | `{"cells": 198, "failures": 0}` |
| validate | 418 | 418 | 22:08-22:15 | `{"cells": 418, "failed": 0, "memory_over_limit": [], "series": 96}` |

Per question and owner count (all pass):

| question | distributed o1 | o2 | o5 | native twin |
|---|---|---|---|---|
| Q1 | 88 | 88 | 4 | 164 |
| Q2 | 9 | 9 | 0 | 12 |
| Q5 | 8 | 8 | 1 | 17 |
| Q6 | 2 | 2 | 1 | 5 |

Q2 is open loop: the distributed arm rejected 38,913 offered calls because the
fixed ladder offers more than its capacity; the native arm rejected none. All
other cells rejected 0. Errors or wrong values: 0 in all 418 cells; timeouts or
unknown mutations: 0; outstanding at finalization: 0.

## Artifacts

Every one of the 418 cells reports `completed: true` and `missing: []`. Each
case holds `summary.json`, `samples.csv`, `manifest.json`, `thread-cpu.json` and
`measurement-read-evidence.json`. Closed-loop time-window cells also hold
`rate-trace.csv`, and write cells must hold `device-counters.json`. Replay cells
write neither, and the check accepts their absence.

Steady-state verdict: 378 closed-loop cells carry the count-bound trace verdict
(`absent: count-bound window`; the desktop closed loop is call-count bound, so
the analyser states that no time-window degradation test applies); 10 replay
cells state `absent: replay window`; the 30 Q2 cells are open loop and have no
steady verdict by design.

Series and qualification, 96 closed-loop groups, 376 points: all groups report
`has saturated points`; 37 points qualified. Disqualification reasons:
scheduling above 5 % of the API p50 (203 points), API p50 above 1.2x its c1
value (260), throughput below 0.8x linear (253). The desktop is CPU-capped and
shared, so the scheduler share of the API time disqualifies most points. That
is expected on this host and is the reason desktop numbers are correctness
evidence only.

Write evidence (`put-new`, payload = measurement operations x value size):

| size | native logical WAL / payload | distributed encoded / payload c1 / c16 | leased footprint c1 / c16 (o1) | frame padding c1 / c16 | pack leased c1 / c16 |
|---|---|---|---|---|---|
| 64 B | 1.69 | 3.75 / 3.43-3.66 | 64.0 / 10.06 | 0.94 / 0.66 | 3.75 / 3.42-3.66 |
| 512 B | 1.086 | 1.34 / 1.30-1.33 | 8.0 / 2.10 | 0.83 / 0.38 | - |
| 1 KiB | 1.043 | 1.17 / 1.15-1.17 | 4.0 / 1.51 | 0.71 / 0.24 | 1.17 / 1.15-1.17 |
| 8 KiB | 1.0054 | 1.02 / 1.02 | 1.5 / 1.09 | 0.32 / 0.07 | - |

The native figure is the logical WAL delta over payload (written bytes, sampled
at both gates), not the preallocated WAL file size (384 MiB at any payload,
recorded separately as `value_wal_file_bytes`). The distributed encoded figure
is `frame_encoded_bytes` over payload: the written bytes, frame header plus
payload (`write_amplification`). The leased footprint is the reservation on the
owner device (`leased_amplification`); with
packing off it carries block padding (one block per 64 B record at c1), and the
pack arm removes that padding: 3.75x at 64 B and 1.17x at 1 KiB, so the pack
benefit is in the leased footprint, not the encoded bytes. At two owners the
leased footprint is 64.0 / 48.37 (64 B), 8.0 / 6.19 (512 B), 4.0 / 3.05 (1 KiB)
and 1.5 / 1.41 (8 KiB) at c1 and c16. In-memory owner anon peaks stayed at
78-94 MB; the cgroup file cache is reported below.

## Twin parity

193 twins compared field for field after dropping the six documented identity
and backend fields (`backend`, `case_id`, `namespace`, `key_namespace_hex`,
`measurement_gate`, `measurement_completion_gate`): 0 differences. The 22 pack
cells have no native twin by design; their native counterpart is the unpacked
cell of the same shape.

## Memory

- Native: 195 sampled cells, worst anon peak 4.02 GB against a 17.18 GB
  configured limit (the Q6 depth-4 replay); 0 cells over a limit.
- Distributed, 0 cells over a limit and 0 OOM kills. The counters are
  `memory.max` hits (the dump's `events.max`), not soft-limit throttling
  (`events.high` is 0). Coordinator limit 8 GiB: anon peak 4.67 GB, file cache
  peak 7.15 GB, current peak 8.59 GB equal to the limit, 2,232 `memory.max`
  hits. Owners limit 900 MiB: anon 78-94 MB, file cache 921 MB, current peak
  944 MB at the limit, 70,369 (o0) and 21,296 (o1) `memory.max` hits. The
  pressure is page cache, not the engine's anonymous memory, and no OOM kill
  happened.
- The loop ext4 image grew to 78 GB during the run; `fstrim` on the mounted
  loop released the freed blocks and root free space returned to 131 GiB at
  22:05; it stands at 124 GiB after the final validation (see Cleanup).

## Kernel

`journalctl -k` from 12:00 to 22:00 on 2026-12-11: 0 matches of
`Bad page|BUG:|Oops|general protection`. No host-wide kernel setting was
changed and no module was loaded.

## Defects found and fixed in this branch

1. `rehearse_kv.prepare_cell` forced `owner_count=5`, so 1- and 2-owner cells
   could not run on the local route. It now honours the cell's owner count (1,
   2 or 5) only under `TH_LOCAL_UNREVIEWED_CELLS=1`; the reviewed cloud
   admission is unchanged. The regression tests, added by an earlier harness
   commit, are `test_the_local_rehearsal_honors_one_two_or_five_owners` and
   `test_a_non_default_owner_count_needs_the_local_guard` in
   `test_rehearse_kv_owner_count.py`.
2. The artifact check required `device-counters.json` from replay cells.
   Replays write no device counters, so the check now exempts them.
3. The local native runner had no `native-wal-evidence.json`: the cloud
   controller writes it from the paused client at both gates, and a native cell
   run by the rehearsal's own runner bypassed the controller. The runner now
   samples `native_wal_snapshot` at the ready and completion gates and writes
   the interval, so cloud native windows and local runs produce the same
   artifact.
4. Native write amplification reported the preallocated WAL file size (31x)
   instead of written bytes. The comparison now uses the logical WAL delta; the
   file size stays in the evidence as a capacity figure.
5. A filtered native rerun died on an existing case directory. Completed
   evidence is now reused, and the receipt records `reused: true`.
6. Validation extraction required the rehearsal store. After the store was
   cleaned, the already extracted case dirs were the only copy and the
   validator could not resolve them. Extraction now reuses an existing
   `distributed/<case>` directory before reading the store.
7. The Q2 open-loop ladder overshoots the distributed capacity (38,913
   rejections) while the native arm rejects none. The ladder rates are fixed by
   the profile, not by a per-backend pilot. Recorded, not changed: the cloud
   harness selects rates from pilot runs.

## Cells that could not run

- Q3 large datasets (0.5x, 2x, 4x host RAM) and Q4 equal resources: excluded
  from both desktop profiles by design; the datasets do not fit one host. They
  are cloud-profile cells.

## Cleanup

The f2 store (4.2 GB on the loop) was deleted after its evidence was extracted.
The extracted distributed and native evidence moved to the loop ext4 and the
evidence paths are symlinks, so root keeps its free space. Verified after the
run: 0 `reh-f2` containers (`docker ps -a`), and `ip link show reh-f2` reports no
such device, so the dummy link is gone. Desktop root free space: 124 GiB
(measured 2026-12-11 23:15, floor 120 GiB). Every measurement ran to completion
before the next started (chunk f2 19:22-21:01, native 21:07-21:23, write rerun
21:43-21:49, subset rerun 21:55-21:56); the validation passes are build-class
jobs and ran between them, under the wrapper CPU set and the 200 MB/s write cap.
