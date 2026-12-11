# Final desktop rehearsal before the GCP launch

Worktree `scratch/W4/fair-rehearsal`, branch `feat/fair-rehearsal`, base
`12db4780` plus the `desktop-final` profile and write-evidence checks
(`c329c825`). Desktop only: no GCP launch, no AWS call. Desktop numbers are
correctness evidence only.

## Binary

The rehearsal runs the sealed cloud package, not a local build:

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

## Matrix

`fair_campaign.matrix("desktop-final")`: 418 cells, 220 distributed and 198
native twins (193 synthetic twins plus 5 replay twins), one repetition.

| arm | cells | notes |
|---|---|---|
| Q1 service cost | 320 | 4 sizes x 5 mixes x c1/c4/c8/c16 x owners 1 and 2, each with a native twin |
| Q2 capacity | 24 | read-1k and put-new-64 ladders, 10 s window, 2 s warm-up, owners 1 and 2 |
| Q5 write shape | 34 | put_batch 32 and 256, c1/c4/c8/c16, owners 1 and 2 |
| Q6 replay | 10 | Sui mainnet, depth 1 and 4, owners 1 and 2 |
| pack arm | 22 | put-new 64 B and 1 KiB Q1 at c1/c4/c8/c16 and the Q2 put-new ladder, `frame_packing: pack`, owners 1 and 2, distributed only |
| five-owner subset | 12 | put-new 1 KiB c1/c16, read-uniform 1 KiB c1/c16, one put_batch 32 cell, one replay depth 4, all at 5 owners, with native twins |

Every dataset is capped at 8192 keys by the rehearsal runner (`--max-keys
8192`), so the synthetic cells hold 0.5 MiB (64 B) to 64 MiB (8 KiB). The run
exercises the full code path, not dataset-size effects.

Q3 and Q4 are not in the desktop profiles by design: their cells need 0.5x, 2x
and 4x one cloud host's RAM, which a single 128 GiB host cannot hold. The matrix
validator refuses them (`omit_questions`); the cloud profile runs them.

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
case holds `summary.json`, `samples.csv`, `manifest.json`, `thread-cpu.json`,
`measurement-read-evidence.json`; non-replay cells add `rate-trace.csv` and
`device-counters.json`. Replay cells have no device counters or rate trace by
design and the check accepts their absence.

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

| size | native logical WAL / payload | distributed o1 c1 / c16 | o2 c1 / c16 | frame block padding c1 / c16 |
|---|---|---|---|---|
| 64 B | 1.69 | 64.0 / 10.06 | 64.0 / 48.37 | 0.94 / 0.66 |
| 512 B | 1.086 | 8.0 / 2.10 | 8.0 / 6.19 | 0.83 / 0.38 |
| 1 KiB | 1.043 | 4.0 / 1.51 | 4.0 / 3.05 | 0.71 / 0.24 |
| 8 KiB | 1.0054 | 1.5 / 1.09 | 1.5 / 1.41 | 0.32 / 0.07 |

The native figure is the logical WAL delta (written bytes, sampled at both
gates), not the preallocated WAL file size (384 MiB at any payload, recorded
separately as `value_wal_file_bytes`). The distributed figure is leased frame
bytes over payload. The unpacked leased path writes one block per record, so a
64 B record costs one 4 KiB block; the pack arm (`frame_packing: pack`) carries
exact-length records with no block padding: 3.75x at 64 B (c1), 3.42-3.66x at
c4-c16, and 1.17x at 1 KiB. In-memory owner peaks stayed at 44-94 MB of the
900 MiB owner limit.

## Twin parity

193 twins compared field for field after dropping the six documented identity
and backend fields (`backend`, `case_id`, `namespace`, `key_namespace_hex`,
`measurement_gate`, `measurement_completion_gate`): 0 differences. The 22 pack
cells have no native twin by design; their native counterpart is the unpacked
cell of the same shape.

## Memory

- Native: 195 sampled cells, worst peak 4.02 GB against a 17.18 GB configured
  limit (the Q6 depth-4 replay); 0 cells over a limit.
- Distributed: 0 cells over a limit. Coordinator limit 8 GiB, peak 4.67 GB,
  2,232 `memory.high` events, 0 OOM kills. Owners limit 900 MiB, peaks 44-94 MB,
  0 OOM kills. The owner `memory.high` counters (70,369 on o0, 21,296 on o1)
  are far below the limit and did not cause a kill.
- The loop ext4 image grew to 78 GB during the run; `fstrim` on the mounted
  loop released the freed blocks and root free space returned to 131 GiB.

## Kernel

`journalctl -k` from 12:00 to 22:00 on 2026-12-11: 0 matches of
`Bad page|BUG:|Oops|general protection`. No host-wide kernel setting was
changed and no module was loaded.

## Defects found and fixed in this branch

1. `rehearse_kv.prepare_cell` forced `owner_count=5`, so 1- and 2-owner cells
   could not run on the local route. It now honours the cell's owner count (1,
   2 or 5) only under `TH_LOCAL_UNREVIEWED_CELLS=1`; the reviewed cloud
   admission is unchanged. Test: `test_rehearsal_cell_honours_owner_count`.
2. The validator required `device-counters.json` and `rate-trace.csv` from
   replay cells, which never write them. Replays are now admitted without
   them.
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
evidence paths are symlinks, so root keeps its free space. No container of this
run remains (`docker ps -a` shows none of `reh-f2-*`); the dummy link and the
scopes were removed by the driver. Desktop root free space: 134 GiB (floor
120 GiB). The wrapper CPU set, the 200 MB/s write cap and the build-class
`sleep 10 && run-slot` scheduling were used for every run; no measurement
overlapped another.
